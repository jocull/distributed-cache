(ns raftcache.tests
  "Six Jepsen test suites for RaftCache (design/JEPSEN.md §5).

  Suites (in recommended run order):
    register           – 1 key, conc 1, no nemesis (baseline linearizability)
    register-multi     – 5 keys, conc 10, occasional kill
    kill-leader        – 5 keys, conc 10, repeated random-node kills
    partition-halves   – 5 keys, conc 10, 2 v 3 partition then heal, repeat
    partition-random   – 5 keys, conc 10, single-node isolation then heal, repeat
    mixed              – 5 keys, conc 10, interleaved kills + partitions

  Bar (checker):
    WGL linearizability over the Register model. Both writes AND the return
    values of reads are validated: WGL rejects a read whose value no linearization
    could produce (verified: a stale-after-write or never-written value is flagged
    :valid? false). Liveness is enforced by the driver contract, not the checker:
    ops retry to :ok and no :fail data op may ever reach the history)."

(:require [jepsen.checker           :as checker]
          [jepsen.control.sshj     :as sshj]
          [jepsen.generator        :as gen]
          [jepsen.independent      :as independent]
          [jepsen.nemesis          :as nem]
          [jepsen.os               :as os]
          [jepsen.util             :as util]
          [jepsen.random           :as rand]
          [knossos.model           :as model]
          [raftcache.client        :as client]
          [raftcache.db            :as db]
          [raftcache.nemesis       :as nemy]))

;; ── Shared constants ──────────────────────────────────────────────────────────

(def nodes [:node1 :node2 :node3 :node4 :node5])

(defn- strip-nemesis
  "Remove nemesis ops (`:process :nemesis`) from a history.

   Knossos's WGL checker calls `knossos.history/complete`, which enforces a
   single-threaded invariant: a process cannot run `:invoke` → `:info` →
   `:invoke` (an `:info` does NOT clear the pending-invoke index in
   `complete-fold-op`). The nemesis process journals exactly that shape —
   each `:kill`/`:start`/`:partition` is an `:invoke` paired with an `:info`
   completion — so a second nemesis op in the same history makes `complete`
   throw.

   Nemesis ops carry no read/write data semantics (they are `:kill`/`:start`/
   `:partition`, not `:write`/`:read`), so dropping them does not weaken the
   bar: WGL still validates every `put`/`get`/`delete`/`expire` data op."
  [history]
  (remove #(= :nemesis (:process %)) history))

(defn- nemesis-free
  "Wrap a `Checker` so nemesis ops are stripped from the history before it is
   delegated to `inner`."
  [inner]
  (reify checker/Checker
    (check [this test history opts]
      (checker/check inner test (strip-nemesis history) opts))))

(defn- checker []
  "Wrap the single-register linearizable checker in `independent/checker`.
   That splits the history into one subhistory per key and unwraps each op's
   `[k v]` tuple to the raw `v` — the form the Register model expects. Nemesis
   ops (non-tuple values) land in every subhistory, so we strip them first (see
   `strip-nemesis`) to keep WGL's `complete` from choking on the nemesis
   process's `:invoke` → `:info` → `:invoke` shape."
  (independent/checker
    (nemesis-free
      (checker/linearizable
        {:algorithm :wgl
         :model     (model/register)}))))

;; ── Per-key generators (emit RAW values, not tuples) ────────────────────────

(defn- fgen [_]
  "Returns a finite generator producing 10 random read/write ops for the key."
  (vec (for [_ (range 10)]
         (gen/limit 1
                    (gen/mix [(fn [] {:type :invoke :f :write :value (rand/long 1000)})
                              (fn [] {:type :invoke :f :read})])))))

;; ── Nemesis branches (plain Clojure lists of op maps + gen/sleep) ───────────

(defn- nemesis-kill-leader []
  (let [n (rand/long 5)]
    [(assoc {:f :kill  :value (nth nodes n)} :type :invoke)
     (gen/sleep 3)
     (assoc {:f :start :value (nth nodes n)} :type :invoke)
     (gen/sleep 3)
     (assoc {:f :kill  :value (nth nodes n)} :type :invoke)
     (gen/sleep 3)
     (assoc {:f :start :value (nth nodes n)} :type :invoke)
     (gen/sleep 3)]))

(defn- nemesis-partition-halves []
  [(assoc {:f :partition :value [:node1 :node2]} :type :invoke)
   (gen/sleep 5)
   (assoc {:f :heal-partition} :type :invoke)
   (gen/sleep 3)
   (assoc {:f :partition :value [:node4 :node5]} :type :invoke)
   (gen/sleep 5)
   (assoc {:f :heal-partition} :type :invoke)
   (gen/sleep 3)])

(defn- nemesis-partition-random []
  (let [n (rand/long 5)
        m (rand/long 5)]
    [(assoc {:f :partition :value [(nth nodes n)]} :type :invoke)
     (gen/sleep 5)
     (assoc {:f :heal-partition} :type :invoke)
     (gen/sleep 3)
     (assoc {:f :partition :value [(nth nodes m)]} :type :invoke)
     (gen/sleep 5)
     (assoc {:f :heal-partition} :type :invoke)
     (gen/sleep 3)]))

(defn- nemesis-mixed []
  (let [n (rand/long 5)
        m (rand/long 5)]
    [(assoc {:f :kill  :value (nth nodes n)} :type :invoke)
     (gen/sleep 2)
     (assoc {:f :start :value (nth nodes n)} :type :invoke)
     (gen/sleep 2)
     (assoc {:f :partition :value [:node1 :node2]} :type :invoke)
     (gen/sleep 4)
     (assoc {:f :heal-partition} :type :invoke)
     (gen/sleep 2)
     (assoc {:f :kill  :value (nth nodes m)} :type :invoke)
     (gen/sleep 2)
     (assoc {:f :start :value (nth nodes m)} :type :invoke)
     (gen/sleep 2)]))

;; ── Suite definitions ─────────────────────────────────────────────────────────

(defn base-test [name concurrency generator nemesis-gen]
  {:name        name
   :nodes       nodes
   :concurrency concurrency
   :ssh         {:dummy? true}
   :remote      (sshj/remote)
   :os          os/noop
   :db          db/noop
   :client      client/base
   :nemesis     nemesis-gen
   :generator   generator
   :checker     (checker)})

(def register
  "Baseline: 1 key, concurrency 1, no nemesis.  Bar: WGL write-linearizability."
  (base-test "register" 1
             (independent/concurrent-generator 1 [1] fgen)
             nem/noop))

(def register-multi
  "5 keys, conc 10, occasional node kill."
  (base-test "register-multi" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-kill-leader)))
             nemy/base))

(def kill-leader
  "5 keys, conc 10, repeated random-node kills."
  (base-test "kill-leader" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-kill-leader)))
             nemy/base))

(def partition-halves
  "5 keys, conc 10, 2 v 3 partition then heal, twice."
  (base-test "partition-halves" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-partition-halves)))
             nemy/base))

(def partition-random
  "5 keys, conc 10, single-node isolation then heal, twice."
  (base-test "partition-random" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-partition-random)))
             nemy/base))

(def mixed
  "5 keys, conc 10, interleaved kills + partitions."
  (base-test "mixed" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-mixed)))
             nemy/base))

(def all
  {:register           register
   :register-multi     register-multi
   :kill-leader        kill-leader
   :partition-halves   partition-halves
   :partition-random   partition-random
   :mixed              mixed})
