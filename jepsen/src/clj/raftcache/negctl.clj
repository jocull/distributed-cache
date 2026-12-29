(ns raftcache.negctl
  "Negative control: proof that the consistency gate is NOT a no-op
  (design/JEPSEN.md definition of done: \"product mutations that
  reintroduce a stale read are caught\").

  Instead of re-implementing the bar, hand-built single-key histories are
  fed through the exact `raftcache.tests/checker` object all seven suites
  use — the `independent`-wrapped WGL/Register linearizability checker
  composed with the informational perf checker:

    negctl-stale   write 100 -> write 200 -> read returns 100 (stale).
                   Timestamps are strictly increasing, so the read's
                   :invoke happens strictly AFTER write-200's :ok; in
                   every linearization consistent with the observed
                   times, 200 is the value visible at the read. The read
                   returns 100, so no linearization exists and the bar
                   MUST return :valid? false.

    negctl-valid   the identical shape with a legitimate read of 200.
                   A legal linearization exists; the bar MUST return
                   :valid? true.

  Plus the `slow-node` availability checker controls (no cluster):
    slow-stalled   12 data ops invoked inside a :slow window, all completing
                   :info — the stalled-cluster shape WGL would pass. The
                   availability bar MUST return :valid? false.
    slow-live      the same shape, all :ok — MUST return :valid? true.

  All passing together proves the gates actually adjudicate histories:
  it rejects the stale-read counterexample (and the negative control
  requires a hard :valid? false — a degraded :valid? :unknown, which
  `check-safe` produces when a checker throws, does NOT count) while
  accepting a valid run. That rules out a bar that passes everything,
  fails everything, or silently degrades.

  No cluster is required. Run via the runner:

    java -Xmx1g -cp \"<classpath>:jepsen/src/clj\" clojure.main \\
         -m raftcache.runner negctl

  Exit code: 0 iff stale-read -> :valid? false AND valid-run -> :valid? true.

  Artifacts land under jepsen/jepsen-data/negctl-{stale,valid}/<time>/
  (gitignored), alongside the suite histories."
  (:require [clojure.pprint     :as pp]
            [jepsen.checker     :as checker]
            [jepsen.history     :as h]
            [jepsen.independent :as independent]
            [raftcache.tests    :as tests]))

;; One synthetic key; ops carry it as an `independent` tuple, exactly as the
;; suite's `independent/concurrent-generator` emits them.
(def negkey 1)

(defn- op [time type f value]
  {:type    type
   :process 0
   :f       f
   :value   (independent/tuple negkey value)
   :time    time})

;; Nanosecond timestamps, strictly increasing by 100 ns steps. Absolute value
;; is irrelevant to WGL (only relative order is); 100 ns gaps are far larger
;; than any clock-resolution concern and far smaller than real network
;; latencies, so the ordering is the only signal present.
(defn- t [n] (+ 1700000000000000000 (* n 100)))

(defn stale-read-history
  "write 100; write 200 (fully completed); then a read returning the stale
   100. The read's invoke at t4 is after write-200's ok at t3, so there is no
   concurrency window: every admissible linearization places the read after
   both writes and must expose 200. It exposes 100 — non-linearizable."
  []
  (->> [(op (t 0) :invoke :write 100)
        (op (t 1) :ok     :write 100)
        (op (t 2) :invoke :write 200)
        (op (t 3) :ok     :write 200)
        (op (t 4) :invoke :read  nil)
        (op (t 5) :ok     :read  100)]
       h/history))

(defn valid-history
  "Identical shape, but the read correctly returns 200. The linearization
   write-100 -> write-200 -> read exists and matches the observed times, so
  the history is linearizable."
  []
  (->> [(op (t 0) :invoke :write 100)
        (op (t 1) :ok     :write 100)
        (op (t 2) :invoke :write 200)
        (op (t 3) :ok     :write 200)
        (op (t 4) :invoke :read  nil)
        (op (t 5) :ok     :read  200)]
       h/history))

(defn- slow-op [time type f proc]
  {:type type :process proc :f f :value nil :time time})

(defn- slow-window-history [completion shape]
  "A slow window of `shape` (:slow / :slow-jitter / :slow-bidirectional)
   containing 12 data invokes, each completing as `completion`
   (:info = stalled cluster, :ok = live cluster). Single data process,
   ops sequential — the shape the availability checker's pending-map
   expects. Exercises every window-opening shape, not just :slow."
  (let [body (vec (for [i (range 12)]
                    [(slow-op (+ 1 (* i 2)) :invoke :write 0)
                     (slow-op (+ 2 (* i 2)) completion :write 0)]))]
    (->> (into [(slow-op 0 :invoke shape :nemesis)]
               (into (vec (flatten body)) [(slow-op 25 :invoke :heal-delay :nemesis)]))
         h/history)))

(defn- slow-multi-history []
  "Two :slow invokes (a pair set) then one :heal-delay, with 12 :ok data
   invokes in between — the multi-node window shape. The window must open
   on the FIRST invoke and stay open to the heal."
  (->> (into [(slow-op 0 :invoke :slow :nemesis)
              (slow-op 1 :invoke :slow :nemesis)]
             (into (vec (flatten
                         (for [i (range 12)]
                           [(slow-op (+ 2 (* i 2)) :invoke :write 0)
                            (slow-op (+ 3 (* i 2)) :ok :write 0)])))
                   [(slow-op 27 :invoke :heal-delay :nemesis)]))
       h/history))

(defn- check-availability [name history]
  (let [result (checker/check-safe tests/slow-availability-checker
                                   {:name name} history {})]
    (println (str "=== " name " ==="))
    (pp/pprint result)
    (flush)
    result))

(defn- check [name history]
  "Run the suites' composed checker over `history` under the test name
   `name`, printing the full result. `checker/check-safe` degrades a
   checker exception to :valid? :unknown rather than throwing — which is
   exactly the failure mode the negative control must not confuse with a
   hard rejection (see `run`)."
  (let [test   {:name name
                :start-time (java.time.OffsetDateTime/now)}
        result (checker/check-safe (tests/checker) test history {})]
    (println (str "=== " name " ==="))
    (pp/pprint result)
    (flush)
    result))

(defn run
  "Run both controls against the suites' real checker. Returns true iff the
   stale read is hard-rejected (top-level and :linearizability :valid?
   false, key flagged in :failures) and the valid run is accepted
   (:valid? true)."
  []
  (let [stale-res     (check "negctl-stale" (stale-read-history))
        valid-res     (check "negctl-valid" (valid-history))
        stalled-res   (check-availability "negctl-slow-stalled" (slow-window-history :info :slow-jitter))
        live-res      (check-availability "negctl-slow-live" (slow-window-history :ok :slow-bidirectional))
        multi-res     (check-availability "negctl-slow-multi" (slow-multi-history))
        stale-hard?   (false? (:valid? stale-res))
        stale-wgl?    (false? (get-in stale-res [:linearizability :valid?]))
        stale-flagged? (seq (get-in stale-res [:linearizability :failures]))
        valid-passed? (true?  (:valid? valid-res))
        stalled-rejected? (false? (:valid? stalled-res))
        live-passed?      (true?  (:valid? live-res))
        multi-passed? (true? (:valid? multi-res))
        pass?         (and stale-hard? stale-wgl? stale-flagged? valid-passed?
                           stalled-rejected? live-passed? multi-passed?)]
    (println (str "=== NEGATIVE CONTROL: " (if pass? "PASS" "FAIL") " ==="))
    (println (str "  stale read -> :valid? " (pr-str (:valid? stale-res))
                  " (expected false; :unknown would mean the bar degraded)"
                  "; WGL flagged key " negkey ": " (and stale-wgl? stale-flagged?)))
    (println (str "  valid run  -> :valid? " (pr-str (:valid? valid-res))
                  " (expected true)"))
    (println (str "  slow-stalled -> :valid? " (pr-str (:valid? stalled-res))
                  " (expected false)"))
    (println (str "  slow-live    -> :valid? " (pr-str (:valid? live-res))
                  " (expected true)"))
    (println (str "  slow-multi   -> :valid? " (pr-str (:valid? multi-res))
                  " (expected true)"))
    (flush)
    pass?))
