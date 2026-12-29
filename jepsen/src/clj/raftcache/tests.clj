(ns raftcache.tests
  "Twenty-four Jepsen test suites for RaftCache (design/JEPSEN.md §5).

  Suites (in recommended run order):
    register           – 1 key, conc 1, no nemesis (baseline linearizability)
    register-multi     – 5 keys, conc 10, occasional kill
    kill-leader        – 5 keys, conc 10, repeated random-node kills
    double-kill        – 5 keys, conc 10, two nodes killed concurrently (quorum edge)
    churn              – 5 keys, conc 10, rapid kill/start flapping
    partition-halves   – 5 keys, conc 10, 2 v 3 partition then heal, repeat
    partition-random   – 5 keys, conc 10, single-node isolation then heal, repeat
    slow-node          – 5 keys, conc 10, egress netem delay (200–400 ms) on a
                          random node then heal, twice (slow-leader shape, kernel
                          level; WGL + in-window :ok-availability bar)
    slow-node-long     – 5 keys, conc 10, 100 ops/key under twelve slow/heal
                          cycles (~96 s of delay) — the long analysis run
    slow-node-jitter   – 5 keys, conc 10, delay+jitter (900±500 ms, 5% loss)
                          on a random node, heal, twice — failover-forcing
    slow-node-bidir.   – 5 keys, conc 10, both-direction jitter via ifb,
                          heal, twice
    slow-pair          – constant egress delay on pairs of nodes at once
    slow-trio          – constant egress delay on trios at once (fast
                          minority only)
    slow-pair-jitter   – egress delay+jitter on pairs at once
    slow-trio-bidir.   – both-direction jitter on trios at once (hardest)
    slow-*-long        – 500 ops, twelve cycles of the multi-node shapes
    slow-trio-bidir-h15 – four trio sets at 15 s holds (snapshot probe)
    mixed              – 5 keys, conc 10, interleaved kills + partitions
    snapshot-install   – 5 keys, conc 10, 200 ops/key: target held down until
                         the leader compacts past it, then restarted so it MUST
                         adopt a snapshot (state + idempotency tokens) before
                         serving again
    soak               – 5 keys, conc 10, 20 ops/key, long interleaved
                         kills + partitions (long-duration soak; also the
                         primary source of sustained throughput/latency data)
    marathon           – 5 keys, conc 10, 400 ops/key (2000 total): the long
                          consistency + stress gauntlet — every node is a
                          fault victim at least once, three distinct nodes
                          held down 15 s each (each forces a compaction +
                          snapshot install on restart), interleaved with
                          double-kills at the thinnest quorum, 2v3 +
                          single-node partitions, and churn bursts; ~2½–3 min
                          of fault injection under sustained traffic

   Endurance (time-driven, ~2+ hours, standalone — NOT in the `all` battery):
     endurance          – ~20 ops/s staggered reads+writes on all 5 keys for a
                           2 h 45 m time-limit (duration is time-driven, not
                           op-count-driven), under 80 rotations of
                           [kill -> 75 s hold -> start] interleaved with
                           double-kills at the thinnest quorum, 2v3 partitions,
                           churn bursts, and single-node isolations. Each 75 s
                           hold commits 512+ entries on the surviving quorum,
                           forcing the leader to compact, so every restart is a
                           forced snapshot install (the idempotency-token path
                           through snapshots exercised ~80x).
     endurance-smoke    – the EXACT endurance code path, short: 3 nemesis
                           rotations (75 s holds + double-kill / 2v3 partition
                           / churn) under a ~6.5 min time-limit. Proves clean
                           termination, snapshot install, and the checker
                           before committing to the full run.
     endurance-storm    – the top of the stress ladder (the planned
                           higher-stress campaign): 200 keys at a 240 ops/s
                           target, 45 rotations of [kill -> 60 s hold -> start]
                           under the NEW nemesis-storm :compound-kill phase
                           (a partitioned node killed while its partition
                           partner holds a divergent minority tail), 75 min
                           wall. Run standalone.
     storm-smoke        – the EXACT endurance-storm code path, short: 3
                           nemesis rotations under a 400 s time-limit
                           (~7 min wall); proves the compound phase, clean
                           termination, and the checker before the full run.

  Bar (checker):
    WGL linearizability over the Register model. Both writes AND the return
    values of reads are validated: WGL rejects a read whose value no linearization
    could produce (verified: a stale-after-write or never-written value is flagged
    :valid? false). Liveness is enforced by the driver contract, not the checker:
    ops retry to :ok and no :fail data op may ever reach the history.

  Informational (NOT a bar):
    `raftcache.perf` composes alongside the consistency checker and records
    throughput (ops/sec) and latency quantiles per op type in :results.perf.
    It always returns :valid? true, so it can never flip the gate."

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
          [raftcache.nemesis       :as nemy]
          [raftcache.perf          :as perf]))

;; Shared constants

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

(defn- consistency-checker []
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

(defn checker []
  "Compose the consistency bar with the informational perf stats.

   `checker/compose` runs each sub-checker (its own `check-safe`) and reports
   `:valid?` only if ALL are valid. `perf/info-perf` is always valid by
   construction, so the gate is exactly the WGL verdict; the perf numbers are
   recorded under `:results.perf` for the report (no SLA, informational).

    Public (unlike the other `defn-`s here) because `raftcache.negctl`
    feeds synthetic histories through this exact object to prove the bar
    adjudicates rather than no-ops."
  (checker/compose
    {:linearizability (consistency-checker)
     :perf            (perf/info-perf)}))

;; Slow-window availability (slow-node only): WGL proves safety under delay,
;; but a stalled cluster only produces :info completions and is still
;; linearizable — liveness under slowness needs its own bar (the Jepsen
;; analogue of S7's resolved-delta bar). A data op counts as in-window when
;; its :invoke lands between a :slow and the next :heal-delay invoke; the
;; suite requires at least 10 in-window ops and at least half of them :ok.
(defn- latency-ms-stats [xs]
  "Quantiles (ms) of a completion-latency sample; history :time is ns."
  (if (empty? xs)
    {:count 0}
    (let [sorted (sort xs)
          n (count sorted)
          pick (fn [p] (/ (nth sorted (min (dec n) (int (Math/floor (* p n))))) 1e6))]
      {:count n :p50 (pick 0.5) :p95 (pick 0.95) :max (/ (last sorted) 1e6)})))

(defn- slow-window-ok-counts [history]
  (loop [ops history
         windows []          ;; [start end] pairs; end nil = still open
         open-start nil
         pending {}          ;; process -> [invoke time, in-window?]
         total 0 ok 0
         in-latencies [] out-latencies []]
    (if-let [op (first ops)]
      (let [in-window? (fn [t]
                         (boolean (or (and open-start (<= open-start t))
                                      (some (fn [[s e]]
                                              (and (<= s t) (or (nil? e) (<= t e))))
                                            windows))))]
        (cond
          (and (= :nemesis (:process op)) (= :invoke (:type op))
               (#{:slow :slow-jitter :slow-bidirectional
                  :slow-set :slow-jitter-set :slow-bidirectional-set} (:f op)))
          ;; Keep the earliest start when a set's second/third node is
          ;; slowed while a window is already open.
          (recur (rest ops) windows (or open-start (:time op)) pending total ok
                 in-latencies out-latencies)

          (and (= :nemesis (:process op)) (= :invoke (:type op)) (= :heal-delay (:f op)))
          (recur (rest ops)
                 (if open-start (conj windows [open-start (:time op)]) windows)
                 nil pending total ok in-latencies out-latencies)

          (= :invoke (:type op))
          (recur (rest ops) windows open-start
                 (assoc pending (:process op) [(:time op) (in-window? (:time op))])
                 total ok in-latencies out-latencies)

          :else ;; completion (:ok / :info / :fail) of a pending invoke
          (let [[t in?] (get pending (:process op))]
            (recur (rest ops) windows open-start (dissoc pending (:process op))
                   (if in? (inc total) total)
                   (if (and in? (= :ok (:type op))) (inc ok) ok)
                   (if (and t in?) (conj in-latencies (- (:time op) t)) in-latencies)
                   (if (and t (not in?)) (conj out-latencies (- (:time op) t)) out-latencies)))))
      [(if open-start (conj windows [open-start nil]) windows) total ok
       in-latencies out-latencies])))

(def slow-availability-checker
  (reify checker/Checker
    (check [_ _test history _opts]
      (let [[_ total ok in-lat out-lat] (slow-window-ok-counts history)
            stats {:in-window-latency-ms  (latency-ms-stats in-lat)
                   :out-of-window-latency-ms (latency-ms-stats out-lat)}]
        (cond
          (< total 10)
          (merge {:valid? false
                  :reason (str "only " total " data ops invoked inside slow windows (need >= 10)")}
                 stats)
          (>= (/ ok total) 0.5)
          (merge {:valid? true :slow-ok-fraction (/ ok total)} stats)
          :else
          (merge {:valid? false
                  :reason (str "only " ok "/" total " data ops :ok inside slow windows")}
                 stats))))))

;; Per-key generators (emit RAW values, not tuples)

(defn- fgen [_]
  "Returns a finite generator producing 10 random read/write ops for the key."
  (vec (for [_ (range 10)]
         (gen/limit 1
                    (gen/mix [(fn [] {:type :invoke :f :write :value (rand/long 1000)})
                              (fn [] {:type :invoke :f :read})])))))

;; Nemesis branches (plain Clojure lists of op maps + gen/sleep)

;; One kill → sleep → start → sleep cycle on a node. Each suite composes the
;; number of cycles it wants, so `register-multi` (occasional) and
;; `kill-leader` (repeated failover) are genuinely different workloads.
(defn- kill-start-cycle [node]
  [(assoc {:f :kill  :value node} :type :invoke)
   (gen/sleep 3)
   (assoc {:f :start :value node} :type :invoke)
   (gen/sleep 3)])

(defn- nemesis-kill-occasional []
  "A single random-node kill/start cycle: enough failover to exercise one
   leader election under concurrent traffic without dominating the run."
  (kill-start-cycle (nth nodes (rand/long 5))))

(defn- nemesis-kill-leader []
  "Repeated random-node kills: three kill/start cycles, each on a freshly
   random node, so several leader elections fire back-to-back under load —
   the kill-leader suite's failover gauntlet (vs register-multi's single
   occasional kill)."
  (vec (apply concat
               (map kill-start-cycle
                    (repeatedly 3 #(nth nodes (rand/long 5)))))))

(defn- nemesis-double-kill []
  "Quorum-edge failover: kill TWO distinct random nodes back-to-back, then
   bring both back. Three of five remain — still a majority, but the thinnest
   possible one — and two leadership transitions can race while the client is
   mid-op. Harsher than kill-leader's sequential single-node kills: the client
   must redirect to a new leader with two peers down at once, and any stale
   read served from a demoted node is now likelier to survive long enough to
   be observed."
  (let [pairs (repeatedly 2 (fn [] (take 2 (shuffle nodes))))]
    (vec (apply concat
          (for [[a b] pairs]
            [(assoc {:f :kill  :value a} :type :invoke)
             (assoc {:f :kill  :value b} :type :invoke)
             (gen/sleep 4)
             (assoc {:f :start :value a} :type :invoke)
             (assoc {:f :start :value b} :type :invoke)
             (gen/sleep 4)])))))

(defn- nemesis-churn []
  "Rapid flapping: six quick kill/start cycles on random nodes with only
   1-2 s of breathing room, so the cluster is almost permanently in the middle
   of a leadership change. This drives the client's retry/redirect path and
   the leader's read path (the read-index quorum-confirmation round, the
   default; the read-entry commit path when a node opts out) harder than the
   3-6 s spacing of the other suites: ops must survive faster election churn
   than Raft's own timeouts."
  (vec (apply concat
        (repeatedly 6 (fn []
                        (let [n (nth nodes (rand/long 5))]
                          [(assoc {:f :kill  :value n} :type :invoke)
                           (gen/sleep 1)
                           (assoc {:f :start :value n} :type :invoke)
                           (gen/sleep 2)]))))))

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

(defn- nemesis-slow-node []
  "Egress netem delay on a random node, then heal — twice, at different
  delays. When the victim is the leader, heartbeats land late and the
  healthy majority may elect among themselves; when it is a follower it
  lags and must catch up on heal. The victim is random because the
  harness has no leader discovery — the slow-leader shape is hit
  statistically, as with kill-leader."
  (let [pick (fn [] [(nth nodes (rand/long 5)) (nth [200 300 400] (rand/long 3))])]
    [(assoc {:f :slow :value (pick)} :type :invoke)
     (gen/sleep 5)
     (assoc {:f :heal-delay} :type :invoke)
     (gen/sleep 3)
     (assoc {:f :slow :value (pick)} :type :invoke)
     (gen/sleep 5)
     (assoc {:f :heal-delay} :type :invoke)
     (gen/sleep 3)]))

(defn- nemesis-slow-jitter []
  "Egress delay+jitter (900±500 ms, 5% loss) on each node once, in a
   shuffled rotation, then heal — five 5 s holds. Jitter makes heartbeat
   gaps exceed the 600–900 ms election timeout, so leadership should
   actually turn over while the leader is slowed (unlike constant :slow,
   which preserves cadence). Rotation, not random picks, guarantees the
   leader is hit exactly once per run."
  (vec (apply concat
             (for [n (shuffle nodes)]
               [(assoc {:f :slow-jitter :value [n 900 500]} :type :invoke)
                (gen/sleep 5)
                (assoc {:f :heal-delay} :type :invoke)
                (gen/sleep 3)]))))

(defn- nemesis-slow-bidirectional []
  "Both-direction jitter (900±500 ms, 5% loss, egress + ifb ingress) on
   each node once, in a shuffled rotation, then heal — five 5 s holds.
   Slows ACK/vote receipt as well as heartbeats, so a slowed leader's
   commit view stalls too. Rotation guarantees the leader is hit."
  (vec (apply concat
             (for [n (shuffle nodes)]
               [(assoc {:f :slow-bidirectional :value n} :type :invoke)
                (gen/sleep 5)
                (assoc {:f :heal-delay} :type :invoke)
                (gen/sleep 3)]))))

;; Multi-node slow shapes: each cycle slows a whole SET at once, holds
;; 5 s, then :heal-delay clears all of them. Sets come from a shuffled
;; rotation stepped by 1, so every node appears in several sets.

(defn- slow-set-cycle [f value hold-sec]
  [(assoc {:f f :value value} :type :invoke)
   (gen/sleep hold-sec)
   (assoc {:f :heal-delay} :type :invoke)
   (gen/sleep 3)])

(defn- slow-sets [size count]
  "Overlapping sets of `size` nodes, stepping by 1 over a shuffled
   rotation, `count` of them."
  (take count (partition size 1 (cycle (shuffle nodes)))))

(defn- slow-set-generator [f value-fn size count hold-sec]
  (vec (apply concat
             (for [s (slow-sets size count)]
               (slow-set-cycle f (value-fn (vec s)) hold-sec)))))

(defn- nemesis-slow-pair []
  "Egress constant delay (200–400 ms) on PAIRS of nodes at once, four
   overlapping pairs from a shuffled rotation. A fast majority (3 of 5)
   always remains, so commits should never stall."
  (slow-set-generator :slow-set
                      (fn [s] {:nodes s :delay-ms (nth [200 300 400] (rand/long 3))})
                      2 4 5))

(defn- nemesis-slow-trio []
  "Egress constant delay (200–400 ms) on TRIOS of nodes at once, four
   overlapping trios. Only a fast minority (2 of 5) remains — no fast
   quorum — so the slowed majority must carry commits at latency."
  (slow-set-generator :slow-set
                      (fn [s] {:nodes s :delay-ms (nth [200 300 400] (rand/long 3))})
                      3 4 5))

(defn- nemesis-slow-pair-jitter []
  "Egress delay+jitter (900±500 ms, 5% loss) on PAIRS at once, four
   overlapping pairs. A fast majority remains, so elections among the
   fast nodes should carry the cluster."
  (slow-set-generator :slow-jitter-set
                      (fn [s] {:nodes s :base-ms 900 :jitter-ms 500})
                      2 4 5))

(defn- nemesis-slow-trio-bidirectional []
  "Both-direction jitter (900±500 ms, 5% loss, egress + ifb ingress) on
   TRIOS at once, four overlapping trios. Only two fast nodes remain —
   the hardest shape: no fast quorum, ACK/vote receipt degraded on the
   majority, election timeouts firing everywhere."
  (slow-set-generator :slow-bidirectional-set
                      (fn [s] {:nodes s})
                      3 4 5))

;; Long variants: 12 cycles (96 s of fault injection) on the 500-op
;; fgen-slow-long profile, for real validation rather than smoke.
(defn- nemesis-slow-pair-long []
  (slow-set-generator :slow-set
                      (fn [s] {:nodes s :delay-ms (nth [200 300 400] (rand/long 3))})
                      2 12 5))

(defn- nemesis-slow-trio-long []
  (slow-set-generator :slow-set
                      (fn [s] {:nodes s :delay-ms (nth [200 300 400] (rand/long 3))})
                      3 12 5))

(defn- nemesis-slow-pair-jitter-long []
  (slow-set-generator :slow-jitter-set
                      (fn [s] {:nodes s :base-ms 900 :jitter-ms 500})
                      2 12 5))

(defn- nemesis-slow-trio-bidirectional-long []
  (slow-set-generator :slow-bidirectional-set
                      (fn [s] {:nodes s})
                      3 12 5))

(defn- nemesis-slow-trio-bidirectional-hold15 []
  "Four trios at 15 s holds (60 s of fault injection): does a slowed
   follower fall behind far enough to need a snapshot on heal, or does
   TCP delivery keep nextIndex current? Checked in node logs."
  (slow-set-generator :slow-bidirectional-set
                      (fn [s] {:nodes s})
                      3 4 15))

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

;; Suite definitions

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
  "5 keys, conc 10, one occasional random-node kill."
  (base-test "register-multi" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-kill-occasional)))
             nemy/base))

(def kill-leader
  "5 keys, conc 10, repeated random-node kill/start — three cycles, each a
   different random node (failover gauntlet; distinct from register-multi's
   single occasional kill)."
  (base-test "kill-leader" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-kill-leader)))
             nemy/base))

(def double-kill
  "5 keys, conc 10, two distinct nodes killed concurrently — the thinnest
   possible quorum (3 of 5) must carry the run; two failovers can race."
  (base-test "double-kill" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-double-kill)))
             nemy/base))

(def churn
  "5 keys, conc 10, six rapid kill/start flaps with 1-2 s spacing —
   leadership changes faster than Raft's election timeout; the client's
   retry/redirect path is the workload."
  (base-test "churn" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-churn)))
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

(defn- slow-checker []
  "WGL + slow-window availability + perf, for the slow suites only."
  (checker/compose
    {:linearizability   (consistency-checker)
     :slow-availability slow-availability-checker
     :perf              (perf/info-perf)}))

(def slow-node
  "5 keys, conc 10, egress netem delay (200–400 ms) on a random node then
   heal, twice. Safety: WGL. Liveness under delay: slow-availability
   (>= 10 in-window data ops, >= half :ok) — WGL alone would pass a
   stalled cluster, whose ops only complete as :info."
  (assoc (base-test "slow-node" 10
                    (gen/any
                      (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
                      (gen/nemesis (nemesis-slow-node)))
                    nemy/base)
         :checker (slow-checker)))

(defn- fgen-slow-long [_]
  "100 random read/write ops per key — enough data ops for the slow
   windows of `slow-node-long` to carry a meaningful :ok fraction."
  (vec (for [_ (range 100)]
         (gen/limit 1
                    (gen/mix [(fn [] {:type :invoke :f :write :value (rand/long 1000)})
                              (fn [] {:type :invoke :f :read})])))))

(defn- nemesis-slow-node-long []
  "Twelve slow/heal cycles over a shuffled node rotation (every node a
   victim ~2-3 times, delay 200/300/400 ms), 5 s holds — ~96 s of fault
   injection so the long run exercises leadership turnover and catch-up
   under sustained slowness, not one window."
  (let [rotation (take 12 (cycle (shuffle nodes)))]
    (vec (apply concat
               (for [n rotation]
                 [(assoc {:f :slow :value [n (nth [200 300 400] (rand/long 3))]}
                          :type :invoke)
                  (gen/sleep 5)
                  (assoc {:f :heal-delay} :type :invoke)
                  (gen/sleep 3)])))))

(def slow-node-long
  "5 keys, conc 10, 100 ops/key (500 total) under twelve slow/heal
   cycles — the long slow-node run for issue analysis: repeated
   leadership turnover and follower catch-up under sustained delay,
   gated by WGL + slow-availability like `slow-node`."
  (assoc (base-test "slow-node-long" 10
                    (gen/any
                      (independent/concurrent-generator 2 [1 2 3 4 5] fgen-slow-long)
                      (gen/nemesis (nemesis-slow-node-long)))
                    nemy/base)
         :checker (slow-checker)))

(def slow-node-jitter
  "5 keys, conc 10, egress delay+jitter (900±500 ms, 5% loss) on each
   node once (shuffled rotation), heal between — the failover-forcing
   shape: jitter breaks heartbeat cadence so elections fire while the
   victim is slowed. Same WGL + slow-availability bars as `slow-node`."
  (assoc (base-test "slow-node-jitter" 10
                    (gen/any
                      (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
                      (gen/nemesis (nemesis-slow-jitter)))
                    nemy/base)
         :checker (slow-checker)))

(def slow-node-bidirectional
  "5 keys, conc 10, both-direction delay+jitter (900±500 ms, 5% loss,
   egress + ifb ingress) on each node once (shuffled rotation), heal
   between — the slowest shape: ACK/vote receipt is degraded too.
   Same bars."
  (assoc (base-test "slow-node-bidirectional" 10
                    (gen/any
                      (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
                      (gen/nemesis (nemesis-slow-bidirectional)))
                    nemy/base)
         :checker (slow-checker)))

(def slow-pair
  "5 keys, conc 10, constant egress delay on pairs of nodes at once
   (four overlapping pairs, 200–400 ms) — a fast majority always
   remains. Same WGL + slow-availability bars."
  (assoc (base-test "slow-pair" 10
                    (gen/any
                      (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
                      (gen/nemesis (nemesis-slow-pair)))
                    nemy/base)
         :checker (slow-checker)))

(def slow-trio
  "5 keys, conc 10, constant egress delay on trios of nodes at once
   (four overlapping trios, 200–400 ms) — only a fast minority remains,
   so the slowed majority must carry commits at latency."
  (assoc (base-test "slow-trio" 10
                    (gen/any
                      (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
                      (gen/nemesis (nemesis-slow-trio)))
                    nemy/base)
         :checker (slow-checker)))

(def slow-pair-jitter
  "5 keys, conc 10, egress delay+jitter (900±500 ms, 5% loss) on pairs
   at once (four overlapping pairs) — fast majority, failover-forcing."
  (assoc (base-test "slow-pair-jitter" 10
                    (gen/any
                      (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
                      (gen/nemesis (nemesis-slow-pair-jitter)))
                    nemy/base)
         :checker (slow-checker)))

(def slow-trio-bidirectional
  "5 keys, conc 10, both-direction jitter (900±500 ms, 5% loss, egress
   + ifb ingress) on trios at once (four overlapping trios) — only two
   fast nodes, the hardest slow shape. Same bars."
  (assoc (base-test "slow-trio-bidirectional" 10
                    (gen/any
                      (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
                      (gen/nemesis (nemesis-slow-trio-bidirectional)))
                    nemy/base)
         :checker (slow-checker)))

;; Time-driven long slow suites: an INFINITE staggered client at a fixed
;; rate (20 ops/s, the endurance-proven pacing) cut off by gen/time-limit,

(defn- fgen-rate [_]
  "One random read or write per call — the rate-driven client's per-op
   generator (same shape as fgen-endurance, defined later in the file)."
  (gen/limit 1
             (gen/mix [(fn [] {:type :invoke :f :write :value (rand/long 1000)})
                       (fn [] {:type :invoke :f :read})])))
;; with a finite, self-pacing nemesis that ends fully healed well before
;; the deadline (same termination contract as endurance-test). The
;; op-count long suites drained their 500 ops in seconds when the
;; cluster was fast, leaving most slow windows barely sampled — a
;; rate-driven client keeps ops flowing through every window (~3,600
;; ops over 180 s).
(defn- slow-time-driven-test [name budget-sec cycles hold-sec rate nemesis-fn]
  (assoc (base-test name 10
                    (gen/time-limit budget-sec
                                    (gen/any
                                      (gen/stagger (/ 1.0 rate)
                                                   (independent/concurrent-generator 2
                                                                                     (cycle [1 2 3 4 5])
                                                                                     fgen-rate))
                                      (gen/nemesis (nemesis-fn cycles hold-sec))))
                    nemy/base)
         :checker (slow-checker)))

(defn- nemesis-slow-pair-rate [cycles hold-sec]
  (slow-set-generator :slow-set
                      (fn [s] {:nodes s :delay-ms (nth [200 300 400] (rand/long 3))})
                      2 cycles hold-sec))

(defn- nemesis-slow-trio-rate [cycles hold-sec]
  (slow-set-generator :slow-set
                      (fn [s] {:nodes s :delay-ms (nth [200 300 400] (rand/long 3))})
                      3 cycles hold-sec))

(defn- nemesis-slow-pair-jitter-rate [cycles hold-sec]
  (slow-set-generator :slow-jitter-set
                      (fn [s] {:nodes s :base-ms 900 :jitter-ms 500})
                      2 cycles hold-sec))

(defn- nemesis-slow-trio-bidirectional-rate [cycles hold-sec]
  (slow-set-generator :slow-bidirectional-set
                      (fn [s] {:nodes s})
                      3 cycles hold-sec))

(def slow-pair-long
  "Time-driven: ~20 ops/s for 180 s (~3,600 ops) under twelve pair sets
   (constant egress delay, 5 s holds) — long validation of `slow-pair`
   with ops spread through every window."
  (slow-time-driven-test "slow-pair-long" 180 12 5 20 nemesis-slow-pair-rate))

(def slow-trio-long
  "Time-driven: ~20 ops/s for 180 s under twelve trio sets (constant
   egress delay, fast minority only) — long validation of `slow-trio`."
  (slow-time-driven-test "slow-trio-long" 180 12 5 20 nemesis-slow-trio-rate))

(def slow-pair-jitter-long
  "Time-driven: ~20 ops/s for 180 s under twelve pair sets (egress
   delay+jitter) — long validation of `slow-pair-jitter`."
  (slow-time-driven-test "slow-pair-jitter-long" 180 12 5 20 nemesis-slow-pair-jitter-rate))

(def slow-trio-bidirectional-long
  "Time-driven: ~20 ops/s for 180 s under twelve trio sets
   (both-direction jitter) — long validation of `slow-trio-bidirectional`."
  (slow-time-driven-test "slow-trio-bidirectional-long" 180 12 5 20
                         nemesis-slow-trio-bidirectional-rate))

(def slow-trio-bidirectional-hold15
  "Time-driven: ~20 ops/s for 180 s under four trio sets at 15 s holds
   (both-direction jitter) — probes whether a slowed follower falls far
   enough behind to need a snapshot on heal (checked in node logs)."
  (slow-time-driven-test "slow-trio-bidirectional-hold15" 180 4 15 20
                         nemesis-slow-trio-bidirectional-rate))

(def mixed
  "5 keys, conc 10, interleaved kills + partitions."
  (base-test "mixed" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen)
               (gen/nemesis (nemesis-mixed)))
             nemy/base))

(defn- fgen-soak [_]
  "Soak per-key generator: 20 random read/write ops (double the standard fgen)
   so the run sustains enough data ops over a longer window for the perf
   stats to be meaningful."
  (vec (for [_ (range 20)]
         (gen/limit 1
                    (gen/mix [(fn [] {:type :invoke :f :write :value (rand/long 1000)})
                              (fn [] {:type :invoke :f :read})])))))

(defn- nemesis-soak []
  "Long, repeating nemesis branch: 8 kill/start cycles (two different victims)
   interleaved with two partition/heal cycles, spaced with 3-6s sleeps —
   ~82s of fault injection so the run stays active for several minutes while
   the 100 data ops (5 keys × 20) retry through the fault windows."
  (let [n (rand/long 5)
        m (rand/long 5)]
    (concat
     (for [i (range 4)]
       [(assoc {:f :kill :value (nth nodes n)} :type :invoke)
        (gen/sleep 4)
        (assoc {:f :start :value (nth nodes n)} :type :invoke)
        (gen/sleep 4)])
     [(assoc {:f :partition :value [:node1 :node2]} :type :invoke)
      (gen/sleep 6)
      (assoc {:f :heal-partition} :type :invoke)
      (gen/sleep 3)]
     (for [i (range 4)]
       [(assoc {:f :kill :value (nth nodes m)} :type :invoke)
        (gen/sleep 4)
        (assoc {:f :start :value (nth nodes m)} :type :invoke)
        (gen/sleep 4)])
     [(assoc {:f :partition :value [(nth nodes n)]} :type :invoke)
      (gen/sleep 6)
      (assoc {:f :heal-partition} :type :invoke)
      (gen/sleep 3)])))

(def soak
  "5 keys, conc 10, 20 ops/key, long interleaved kills + partitions.
   Long-duration soak; perf stats are its primary product (no SLA)."
  (base-test "soak" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen-soak)
               (gen/nemesis (nemesis-soak)))
             nemy/base))

(defn- fgen-snapshot [_]
  "Snapshot-install per-key generator: 200 random read/write ops for the key
   (5 keys × 200 = 1000 data ops total) — roughly double the leader's 512-entry
   compaction threshold, so that ≥512 ops are committed while the target is
   down with margin to spare, and the leader's start point provably advances
   past the target's last replicated index before it rejoins."
  (vec (for [_ (range 200)]
         (gen/limit 1
                    (gen/mix [(fn [] {:type :invoke :f :write :value (rand/long 1000)})
                              (fn [] {:type :invoke :f :read})])))))

(defn- nemesis-snapshot-install []
  "Deterministic snapshot-install path: kill ONE node and hold it down for
   15 s — long enough for the other four (a quorum, with the dead node
   excluded from the commit-witness gate) to commit 512+ ops and force the
   leader to compact its log to the snapshot boundary while the target's
   index lags behind the new start point. Then bring the target back: its
   log is volatile (in-memory durability contract), so it restarts with an
   EMPTY log and the leader is obligated to send it an InstallSnapshot
   carrying the state machine AND the idempotency-token set. The trailing
   15 s keeps traffic flowing through the reinstalled node — retried writes
   that reach it must be suppressed by the adopted token set, and its reads
   must reflect the adopted state. This is the only suite that exercises
   the install path end-to-end (evidence: the three INFO lines in the node
   logs — leader \"compacting log to the snapshot boundary\", leader
   \"transferring N bytes of snapshot\", follower \"Installed snapshot\")."
  (let [target (nth nodes (rand/long 5))]
    [(assoc {:f :kill  :value target} :type :invoke)
     (gen/sleep 15)
     (assoc {:f :start :value target} :type :invoke)
     (gen/sleep 15)]))

(def snapshot-install
  "5 keys, conc 10, 200 ops/key (1000 total): the target is killed at t≈0
   and held down while 512+ ops commit, forcing the leader to compact past
   its index; on restart it MUST adopt a snapshot (state + idempotency
   tokens) before it can serve. Exercises the token-through-snapshot path
   end-to-end."
  (base-test "snapshot-install" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen-snapshot)
               (gen/nemesis (nemesis-snapshot-install)))
             nemy/base))

(defn- fgen-marathon [_]
  "Marathon per-key generator: 400 random read/write ops per key
  (5 keys × 400 = 2000 data ops total — 4× the snapshot-install suite and
  20× the standard fgen) so the run sustains real traffic across several
  minutes of fault injection."
  (vec (for [_ (range 400)]
         (gen/limit 1
                    (gen/mix [(fn [] {:type :invoke :f :write :value (rand/long 1000)})
                              (fn [] {:type :invoke :f :read})])))))

(defn- nemesis-marathon []
  "The long gauntlet: ~2½–3 minutes of fault injection in ten phases.
  A shuffled ordering of the five nodes guarantees EVERY node is a fault
  victim at least once across the run, and THREE distinct nodes (a, d, c)
  each get a long 15 s hold — long enough for the other four to commit 512+
  ops and force the leader to compact, so each such victim in turn restarts
  with an EMPTY volatile log and MUST adopt a snapshot (state +
  idempotency-token set) before serving.
  Interleaved with: double-kills at the thinnest possible quorum (3 of 5),
  2v3 and single-node partitions, and churn bursts where leadership changes
  faster than Raft's election timeout. Never exceeds two concurrent kills —
  the campaign's proven-safe nemesis ceiling."
  (let [order (shuffle nodes)
        a (nth order 0) b (nth order 1) c (nth order 2)
        d (nth order 3) e (nth order 4)]
    (concat
     ;; Phase 1 — long hold on a: forces compaction + snapshot install on a.
     [{:type :invoke :f :kill  :value a} (gen/sleep 15)
      {:type :invoke :f :start :value a} (gen/sleep 5)]
     ;; Phase 2 — double-kill b+c: thinnest quorum (3 of 5) must carry the run.
     [{:type :invoke :f :kill  :value b} {:type :invoke :f :kill  :value c} (gen/sleep 8)
      {:type :invoke :f :start :value b} {:type :invoke :f :start :value c} (gen/sleep 5)]
     ;; Phase 3 — 2v3 partition: the 2-node minority cannot commit; clients retry/redirect.
     [{:type :invoke :f :partition :value [:node1 :node2]} (gen/sleep 10)
      {:type :invoke :f :heal-partition} (gen/sleep 5)]
     ;; Phase 4 — long hold on d: second forced snapshot install.
     [{:type :invoke :f :kill  :value d} (gen/sleep 15)
      {:type :invoke :f :start :value d} (gen/sleep 5)]
     ;; Phase 5 — churn burst: three rapid flaps, leadership churn under load.
     (vec (apply concat
           (repeatedly 3 (fn []
                           (let [n (nth nodes (rand/long 5))]
                             [{:type :invoke :f :kill  :value n} (gen/sleep 1)
                              {:type :invoke :f :start :value n} (gen/sleep 2)])))))
     ;; Phase 6 — double-kill e+a again: quorum edge while the cluster is still settling.
     [{:type :invoke :f :kill  :value e} {:type :invoke :f :kill  :value a} (gen/sleep 8)
      {:type :invoke :f :start :value e} {:type :invoke :f :start :value a} (gen/sleep 5)]
     ;; Phase 7 — single-node isolation of b.
     [{:type :invoke :f :partition :value [b]} (gen/sleep 10)
      {:type :invoke :f :heal-partition} (gen/sleep 5)]
     ;; Phase 8 — long hold on c: third forced snapshot install.
     [{:type :invoke :f :kill  :value c} (gen/sleep 15)
      {:type :invoke :f :start :value c} (gen/sleep 5)]
     ;; Phase 9 — churn burst: two more rapid flaps on random nodes.
     (vec (apply concat
           (repeatedly 2 (fn []
                           (let [n (nth nodes (rand/long 5))]
                             [{:type :invoke :f :kill  :value n} (gen/sleep 1)
                              {:type :invoke :f :start :value n} (gen/sleep 2)])))))
     ;; Phase 10 — closing double-kill of the last two un-killed-here nodes (d, e):
     ;; quorum edge again, then the run settles with all five up.
     [{:type :invoke :f :kill  :value d} {:type :invoke :f :kill  :value e} (gen/sleep 8)
      {:type :invoke :f :start :value d} {:type :invoke :f :start :value e} (gen/sleep 5)])))

(def marathon
  "5 keys, conc 10, 400 ops/key (2000 total): the long consistency + stress
   gauntlet. Every node is a fault victim at least once; three distinct
   nodes are held down 15 s each — every such hold forces a compaction +
   snapshot install on that node on restart, so the token-through-snapshot
   path is exercised up to 3× in a single run — interleaved with double-kills
   at the thinnest quorum, 2v3 + single-node partitions, and churn bursts.
   ~2½–3 min of fault injection under sustained traffic."
  (base-test "marathon" 10
             (gen/any
               (independent/concurrent-generator 2 [1 2 3 4 5] fgen-marathon)
               (gen/nemesis (nemesis-marathon)))
             nemy/base))

;; Endurance (time-driven, 2+ hours)
;;
;; Marathon is op-count driven: the client has a fixed number of ops and the
;; nemesis a fixed number of phases, so the run is a few minutes long. To soak
;; for hours we flip the driver from "how many ops" to "how long": the client
;; emits ops FOREVER (an infinite key sequence) at a fixed staggered rate, and
;; the whole thing is cut off by `gen/time-limit`. The nemesis is still a
;; FINITE, SELF-PACING sequence — the interpreter ends the run the moment the
;; generator returns nil, so if the nemesis outlived the deadline it would be
;; truncated mid-phase and the cluster left broken. Instead the nemesis
;; finishes fully healed first, then the client keeps writing until the
;; deadline, then the run drains and the checker runs. Duration is therefore
;; exactly the time-limit (± a few seconds of drain), not the nemesis length.

(defn- fgen-endurance [_]
  "Endurance per-key generator: exactly one random read or write. The key
   sequence is INFINITE (`(cycle [1 2 3 4 5])`), so each thread group walks
   the keys forever; the client never exhausts and the run's length is set by
   `gen/time-limit`, not by an op budget."
  (gen/limit 1
             (gen/mix [(fn [] {:type :invoke :f :write :value (rand/long 1000)})
                       (fn [] {:type :invoke :f :read})])))

(defn- nemesis-endurance [cycles hold-sec]
  "The hours-long gauntlet: `cycles` repetitions of
     kill a rotating victim -> hold it down `hold-sec` -> start it
   interleaved with a rotating light phase (double-kill at the thinnest
   quorum, 2v3 partition, churn burst, single-node isolation).

   The `hold-sec` hold is the heart of it: at the suite's sustained rate
   the surviving quorum commits well past the leader's
   COMPACTION_TRIGGER_ENTRIES threshold (512 entries) while the victim is
   down; on restart the victim comes back with an EMPTY volatile log and MUST adopt a
   snapshot (state + idempotency-token set) before it can serve. The
   token-through-snapshot path is therefore exercised `cycles` times in one
   run.

   This sequence is FINITE and SELF-PACING (sleeps do the pacing) and ends
   with every node started and every partition healed. Its total self-paced
   time is well under the run's `gen/time-limit` deadline (see the margin
   note in `endurance`), so it always completes cleanly rather than being
   truncated."
  (let [pair-rot  (partition 2 (cycle nodes))          ; [n1 n2] [n3 n4] [n5 n1] ...
        phase-rot (cycle [:double-kill :partition-2v3 :churn :isolate])]
    (apply concat
     (map (fn [phase [a b]]
           (concat
            ;; Rotate a distinct victim each cycle: kill, hold it down long
            ;; enough to force compaction, then bring it back.
            [{:type :invoke :f :kill  :value a} (gen/sleep hold-sec)
             {:type :invoke :f :start :value a} (gen/sleep 3)]
            ;; Rotating light phase, all within the proven-safe ceiling of two
            ;; concurrent kills (in practice at most one is down at a time here
            ;; except the double-kill phase, which matches marathon).
            (case phase
              :double-kill [{:type :invoke :f :kill  :value b} (gen/sleep 20)
                            {:type :invoke :f :start :value b} (gen/sleep 5)]
              :partition-2v3 [{:type :invoke :f :partition :value [a b]} (gen/sleep 12)
                              {:type :invoke :f :heal-partition} (gen/sleep 5)]
              :churn (vec (apply concat
                         (repeatedly 3 (fn []
                                         (let [n (nth nodes (rand/long 5))]
                                           [{:type :invoke :f :kill  :value n} (gen/sleep 1)
                                            {:type :invoke :f :start :value n} (gen/sleep 2)])))))
              :isolate [{:type :invoke :f :partition :value [a]} (gen/sleep 10)
                        {:type :invoke :f :heal-partition} (gen/sleep 5)])))
         (take cycles phase-rot)
         (take cycles pair-rot)))))

(defn- nemesis-storm [cycles hold-sec]
  "The higher-stress gauntlet: the same self-pacing structure as
   `nemesis-endurance` (kill a rotating victim -> hold `hold-sec` -> start),
   but the light-phase rotation gains a FIFTH phase, `:compound-kill` -- a
   shape no earlier suite has exercised:

     partition [a b]  ->  hold 3 s  ->  KILL b (a PARTITIONED node)
     ->  hold 10 s  ->  start b  ->  heal  ->  settle

   While b is down, a -- still isolated on the 2-node minority side -- keeps
   running and may accumulate an UNCOMMITTED divergent log tail (the minority
   cannot commit, but it can append). b loses its volatile log entirely and
   on rejoin MUST adopt a snapshot from the majority -- while a's divergent
   tail is still live and about to be discarded by log matching. So the two
   convergence paths the campaign has fixed so far (snapshot adopt with
   idempotency effects, and divergent-tail replication) are exercised on the
   SAME pair of nodes in the SAME window.

   Liveness is preserved by construction: the 3-node majority side stays up
   and quorate for the entire phase (b is on the MINORITY side), so the
   proven-safe ceiling -- never below three live, committing nodes -- holds.
   The phase also never exceeds one concurrent kill (the campaign ceiling),
   and ends fully healed like every other phase."
  (let [pair-rot  (partition 2 (cycle nodes))
        phase-rot (cycle [:double-kill :partition-2v3 :compound-kill :churn :isolate])]
    (apply concat
     (map (fn [phase [a b]]
            (concat
             ;; Rotate a distinct victim each cycle: kill, hold it down long
             ;; enough to force compaction, then bring it back.
             [{:type :invoke :f :kill  :value a} (gen/sleep hold-sec)
              {:type :invoke :f :start :value a} (gen/sleep 3)]
             (case phase
               :double-kill [{:type :invoke :f :kill  :value b} (gen/sleep 20)
                             {:type :invoke :f :start :value b} (gen/sleep 5)]
               :partition-2v3 [{:type :invoke :f :partition :value [a b]} (gen/sleep 12)
                               {:type :invoke :f :heal-partition} (gen/sleep 5)]
               :compound-kill [{:type :invoke :f :partition :value [a b]} (gen/sleep 3)
                               {:type :invoke :f :kill  :value b} (gen/sleep 10)
                               {:type :invoke :f :start :value b} (gen/sleep 3)
                               {:type :invoke :f :heal-partition} (gen/sleep 5)]
               :churn (vec (apply concat
                          (repeatedly 3 (fn []
                                          (let [n (nth nodes (rand/long 5))]
                                            [{:type :invoke :f :kill  :value n} (gen/sleep 1)
                                             {:type :invoke :f :start :value n} (gen/sleep 2)])))))
               :isolate [{:type :invoke :f :partition :value [a]} (gen/sleep 10)
                         {:type :invoke :f :heal-partition} (gen/sleep 5)])))
          (take cycles phase-rot)
          (take cycles pair-rot)))))

(defn- endurance-test [name budget-sec cycles hold-sec rate-ops-per-s keys & [nemesis-fn]]
  "Assemble a time-driven endurance suite: an infinite staggered client
   over `keys` (duration set by `gen/time-limit budget-sec`) combined with
   the finite, self-pacing nemesis (`nemesis-endurance` by default, or
   `nemesis-fn` -- a `[cycles hold-sec]` function -- for the storm variant).
   See the section note above
   for the termination contract."
  (base-test name 10
             (gen/time-limit budget-sec
                             (gen/any
                               (gen/stagger (/ 1.0 rate-ops-per-s)
                                            (independent/concurrent-generator 2
                                                                            (cycle keys)
                                                                            fgen-endurance))
                               (gen/nemesis ((or nemesis-fn nemesis-endurance) cycles hold-sec))))
             nemy/base))

(def endurance
  "2 h 45 m of sustained chaos: ~20 ops/sec of staggered reads and writes
   across all five keys (INFINITE client — the run is time-driven, not
   op-count-driven) under `nemesis-endurance`: 80 rotations of
   [kill a victim -> hold 75 s -> start] interleaved with double-kills at the
   thinnest quorum, 2v3 partitions, churn bursts, and single-node isolations.
   Each 75 s hold commits 512+ entries on the surviving quorum, forcing the
   leader to compact, so all 80 restarts are forced snapshot installs — the
   idempotency-token path through snapshots exercised 80 times in one run.
   ~198k data ops total.

   Termination: the nemesis self-paces to roughly 80 x 96 s ~= 128 min
   (75 s hold + ~16 s of light-phase sleeps + ~5 s of measured docker work per
   cycle), well under the 9900 s (165 min) time-limit, so it always finishes
   fully healed; the client then writes until the deadline and the run drains.
   ~37 min of margin against the measured per-cycle cost. Run standalone."
  (endurance-test "endurance" 9900 80 75 20 [1 2 3 4 5]))

(def endurance-smoke
  "The EXACT endurance code path, short: 3 nemesis rotations (75 s holds +
   double-kill / 2v3 partition / churn) under a 400 s time-limit (~6.5 min
   wall). Nemesis self-paces to ~4.8 min, leaving ~1.8 min of margin. Used to
   prove clean termination, snapshot install, and the checker before
   committing to the 2 h 45 m full run. Run standalone."
  (endurance-test "endurance-smoke" 400 3 75 20 [1 2 3 4 5]))

(def endurance-hot
  "The endurance gauntlet at HIGH LOAD: 120 ops/sec (6x `endurance`'s rate,
   ~29% of the ~407 ops/sec the marathon suite sustains) of staggered reads
   and writes across FIFTY keys (10x the register breadth, every key still
   WGL-validated) under the same `nemesis-endurance` chaos -- 70 rotations
   of [kill a victim -> hold 75 s -> start] with double-kills at the
   thinnest quorum, 2v3 partitions, churn bursts, single-node isolations.
   2 h 30 m wall. ~1.08M data ops, ~540k idempotent writes.

   Sized against the node heap ceiling, not the CPU: every write's UUID
   token stays in the node's unbounded `appliedWriteTokens` set
   (StateMachineBridge) and rides in every snapshot; the live set costs
   ~130 B/token and a snapshot install transiently holds the set twice
   (adopt = clear + addAll over the payload's set). Peak heap ~=
   baseline (~110 MB) + 540k x ~270 B ~= 256 MB, ~20% under the 320 MB
   -Xmx cap, so an OOM-kill cannot masquerade as a consistency RED. Each
   75 s hold commits ~4.5k writes -- ~9x the leader's 512-entry compaction
   trigger -- so every victim restart is a multi-MB token-set snapshot
   install; the idempotency-through-snapshot path is exercised far harder
   than in `endurance`.

   Termination: the nemesis self-paces to roughly 70 x 96 s ~= 112 min,
   well under the 9000 s (150 min) time-limit, so it always finishes fully
   healed; the client then writes until the deadline and the run drains.
   ~38 min of margin -- the same ratio `endurance` proved with 80 cycles.
   Run standalone."
  (endurance-test "endurance-hot" 9000 70 75 120 (vec (range 1 51))))

(def endurance-extreme
  "The highest-load soak in the campaign: the WGL surface doubled to a HUNDRED
   keys (2x `endurance-hot`, every key still validated) at a 180 ops/s target
   (1.5x `endurance-hot`) under `nemesis-endurance` chaos -- 50 rotations of
   [kill a victim -> hold 75 s -> start] with the same double-kill / 2v3
   partition / churn / isolate phases. 1 h 30 m wall, ~970k data ops,
   ~486k idempotent writes.

   Why these numbers (not just 'bigger hot'):
   - The register SURFACE is the stress axis that scales here: 100 keys means
     2x the WGL-analyzed registers, 2x the bridge state riding in every
     snapshot, and 2x the chance a victim's install lands on a divergent tail --
     the exact wedge the 2026-12-14 INSTALL-RESPONSE TERM POISONING fix removes.
   - The RATE target is pacing, not a guarantee: 120 ops/s was MEASURED at
     ~55-66 ops/s on this host, so the ceiling is cluster-side under chaos;
     180 keeps the client out of the bottleneck while doubling the in-flight
     pressure on retry/redirect.
   - The WRITE COUNT stays inside `endurance-hot`'s proven token budget
     (~486k < ~540k), so the unbounded `appliedWriteTokens` set (and the
     transient double-hold during a snapshot install) stays well under the
     320 MB per-node heap ceiling -- an OOM kill cannot masquerade as a
     consistency RED. Every 75 s hold still commits ~512+ entries past the
     compaction trigger, so every one of the 50 restarts is a forced
     snapshot install.

   Termination: the nemesis self-paces to roughly 50 x 96 s ~= 80 min, under
   the 5400 s (90 min) time-limit -- ~10 min of margin; the client then writes
   until the deadline and the run drains. Run standalone."
  (endurance-test "endurance-extreme" 5400 50 75 180 (vec (range 1 101))))

(def endurance-storm
  "The top of the stress ladder (the planned higher-stress campaign per the
   2026-12-14 ENDURANCE-EXTREME postmortem section 7 and the G8 spec's
   out-of-scope note: 'raising the register surface / rate beyond
   endurance-extreme comes after G8 is GREEN'): broader surface than
   endurance-extreme (TWO HUNDRED keys, 2x), a higher rate target (240 ops/s,
   1.33x), and the NEW `nemesis-storm` chaos with its :compound-kill phase
   (a partitioned node killed while its partition partner holds a divergent
   minority tail) -- a shape no earlier suite has exercised. 45 rotations of
   [kill a victim -> hold 60 s -> start] under a 75 min time-limit.

   Sizing against the proven ceilings:
   - Write budget: even at a full 240 ops/s for the whole 75 min the run
     would sustain 240 x 4500 / 2 ~= 540k writes -- exactly
     endurance-hot's PROVEN token budget (peak heap ~256 MB, ~20% under the
     320 MB per-node -Xmx ceiling). At the host's MEASURED ceiling under
     chaos (~130-180 ops/s) the expected count (~300-400k) stays well inside
     it, so an OOM kill cannot masquerade as a consistency RED.
   - Every 60 s hold commits 3k+ entries at the measured rate -- 6x the
     leader's 512-entry compaction trigger -- so all 45 restarts are forced
     snapshot installs; the token-through-snapshot path is exercised 45
     times in one run.
   - Liveness: nemesis-storm never drops below three live, committing nodes
     and never exceeds one concurrent kill -- the campaign's proven-safe
     nemesis ceiling.

   Termination: the nemesis self-paces to roughly 45 x 88 s ~= 66 min,
   under the 4500 s (75 min) time-limit -- ~9 min of margin; the client then
   writes until the deadline and the run drains. Run standalone."
  (endurance-test "endurance-storm" 4500 45 60 240 (vec (range 1 201)) nemesis-storm))

(def storm-smoke
  "The EXACT endurance-storm code path, short: 3 nemesis rotations (60 s
   holds + double-kill / 2v3 partition / the NEW :compound-kill phase) under
   a 400 s time-limit (~7 min wall). Nemesis self-paces to ~4.5 min, leaving
   ~2.5 min of margin. Used to prove clean termination, the compound phase,
   and the checker before committing to the full 75 min run. Run standalone."
  (endurance-test "storm-smoke" 400 3 60 240 (vec (range 1 201)) nemesis-storm))

;; 2-kill (non-majority) boundary for defect #7
;;
;; Defect #7 (stale-read-after-committed-write) fires only when THREE nodes are
;; simultaneously in the low-state (just-restarted, not-yet-caught-up) window
;; and one of them is a behind candidate: the candidate rubber-stamped by two
;; low-state voters reaches a 3/5 majority while the up-to-date holders refuse
;; (ENDURANCE-STORM-POSTMORTEM §10.3). The RED run's low-state set was
;; node2+node3+node5 (three restarts overlapping within ~14 s) — NOT a majority
;; kill (zero nodes were down at the election moment).
;;
;; The shape that is PROVABLY SAFE is the one this suite pins: at most TWO
;; nodes low-state at any instant. With two down (a non-majority), every commit
;; needs the three up nodes' acks, so all three hold the frontier and refuse any
;; behind candidate; a behind candidate can then collect at most itself + one
;; low voter = 2 < 3 votes and can never win. Expected GREEN; a RED would mean
;; the 2-kill safety proof has a hole and must be escalated.
(defn- nemesis-two-kill [cycles hold-sec]
  "The NON-MAJORITY 2-kill boundary shape (defect #7): every cycle kills the
   two victim nodes (node4, node5) SIMULTANEOUSLY -- two concurrent kills, a
   strict non-majority -- holds them down `hold-sec` (the 3-node quorum commits
   past the compaction trigger, so both restarts are forced snapshot installs),
   then brings both back and gives them a catch-up window that CLOSES their
   low-state window before the next cycle opens one.

   The invariant this enforces is the whole point: only node4/node5 ever
   restart and the quorum (node1/node2/node3) stays up and up-to-date for the
   entire run, so at NO instant are more than two nodes low-state. That bounds
   a behind candidate's votes to itself + one low voter = 2 < 3, so it can
   never win and never serve a stale read.

   Liveness: the 3-node quorum stays up and committing the whole run (never
   below three live, committing nodes) and never exceeds two concurrent kills --
   the campaign's proven-safe nemesis ceiling."
  (let [victims (subvec nodes 3 5)]   ;; [:node4 :node5]
    (apply concat
     (map (fn [_]
            (concat
             [{:type :invoke :f :kill  :value (nth victims 0)}
              {:type :invoke :f :kill  :value (nth victims 1)}
              (gen/sleep hold-sec)
              {:type :invoke :f :start :value (nth victims 0)}
              {:type :invoke :f :start :value (nth victims 1)}
              (gen/sleep 15)]))       ;; catch-up window: close the low-state
          (range cycles)))))          ;; window before the next cycle opens one

(def two-kill-storm
  "The NON-MAJORITY 2-kill boundary test (see ENDURANCE-STORM-POSTMORTEM
   §10.3/§10.4): two concurrent kills (a non-majority) with the 3-node quorum
   staying up the whole run, so at NO instant are more than two nodes
   low-state. PROVABLY SAFE within one connected Raft group (a behind
   candidate collects at most 2 < 3 votes).

   EXPECTED GREEN -- but RED'd (2026-12-16, defect #8, STALE-LEADER VIA SPLIT
   QUORUM-WIPE): the proof's single-connected-group premise was violated by
   the documented no-auto-reconnect gap (NETWORKING.md 6.1) acting on a
   leaked marathon-era partition -- node1/node2 stayed split from the
   committing leader for the whole run, the 2-kill wiped the other copies of
   the ACKed FLUSHALL (F2, deferred), and the stale pair + fresh pair elected
   a pre-commit leader that served a pre-FLUSHALL value (key 5 read 352 @
   t=71.068s, ~70 s after the client's ACKed FLUSHALL). Distinct trigger from
   defect #7 (same anomaly class: stale read). Retained as the empirical
   boundary test for the F2 / auto-reconnect fixes.

   12 rotations of [kill node4+node5 -> hold 60 s -> start both -> 15 s
   catch-up] under a 30-min time-limit, 120 ops/s across 50 keys (a solid,
   proven-safe register surface so any latent violation would be caught).
   Nemesis self-paces to ~16 min, leaving ~14 min of margin. Run standalone."
  (endurance-test "two-kill-storm" 1800 12 60 120 (vec (range 1 51)) nemesis-two-kill))

(def long-suites
  "Time-driven endurance suites. Run standalone (each is minutes to hours);
   deliberately EXCLUDED from the `all` battery (adding ~7 h 34 m per pass)."
  {:endurance         endurance
   :endurance-smoke   endurance-smoke
   :endurance-hot     endurance-hot
   :endurance-extreme endurance-extreme
   :endurance-storm   endurance-storm
   :storm-smoke       storm-smoke
   :two-kill-storm    two-kill-storm})

(def all
  {:register           register
   :register-multi     register-multi
   :kill-leader        kill-leader
   :double-kill        double-kill
   :churn              churn
   :partition-halves   partition-halves
   :partition-random   partition-random
   :slow-node          slow-node
   :slow-node-long     slow-node-long
   :slow-node-jitter   slow-node-jitter
   :slow-node-bidirectional slow-node-bidirectional
   :slow-pair             slow-pair
   :slow-trio             slow-trio
   :slow-pair-jitter      slow-pair-jitter
   :slow-trio-bidirectional slow-trio-bidirectional
   :slow-pair-long         slow-pair-long
   :slow-trio-long         slow-trio-long
   :slow-pair-jitter-long  slow-pair-jitter-long
   :slow-trio-bidirectional-long slow-trio-bidirectional-long
   :slow-trio-bidirectional-hold15 slow-trio-bidirectional-hold15
   :mixed              mixed
   :snapshot-install   snapshot-install
   :soak               soak
   :marathon           marathon})
