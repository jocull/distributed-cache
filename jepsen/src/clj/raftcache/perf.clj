(ns raftcache.perf
  "Informational throughput / latency statistics for a Jepsen history.

  This is NOT part of the consistency bar: the checker always returns
  `:valid? true` and carries its numbers under `:perf`. It is composed
  alongside the WGL linearizability checker (see `raftcache.tests/checker`)
  purely so the run's throughput and latency are recorded in `results.edn`.
  No SLA is applied; the numbers are for observation only.

  Why a home-grown checker instead of `jepsen.checker/perf`:
    Jepsen's own perf checkers render gnuplot SVGs by shelling out to the
    `gnuplot` binary; if that binary is missing, the checker throws and
    `check-safe` degrades the whole run to `:valid? :unknown` -- which would
    pollute the consistency gate with an infrastructure failure. Computing
    the stats directly keeps the perf half hermetically safe: it never
    throws and can never flip the verdict."
  (:require [jepsen.checker :as checker]
            [jepsen.history :as h]
            [jepsen.util    :as util])
  (:import (jepsen.history Op)))

(defn- quantiles
  "Takes a collection of numeric latencies and returns descriptive stats
   (count/min/max/mean/percentiles). All values stay in the input's unit."
  [points]
  (if (empty? points)
    {:count 0}
    (let [s (sort points)
          n (count s)
          q (fn [frac] (nth s (min (dec n) (long (Math/floor (* n frac))))))]
      {:count n
       :min   (first s)
       :max   (last s)
       :mean  (/ (reduce + s) (double n))
       :p50   (q 0.50)
       :p75   (q 0.75)
       :p90   (q 0.90)
       :p99   (q 0.99)
       :p999  (q 0.999)})))

(defn- type-counts
  "Takes a seq of ops and returns {:ok n :info n :fail n}."
  [ops]
  (let [c (frequencies (map :type ops))]
    {:ok   (get c :ok 0)
     :info (get c :info 0)
     :fail (get c :fail 0)}))

(defn stats
  "Computes informational stats for a history.

   Returns a map:
     :valid?                always true (informational, not a bar)
     :perf
       :duration-s              wall-clock span of the run (max :time - min :time)
       :data-completions        {:total n :by-f {f {:ok :info :fail}}}
       :throughput-ops-per-s    data completions per second over the duration
       :latency-ms              per-:f latency quantiles for :ok ops (in ms)
       :nemesis-ops             completed nemesis ops (kill/start/partition/heal)
       :windows                 completed data ops in 10 equal time windows
                                (a coarse 'throughput over time' picture)
   Never throws; degrades to zeros/empty maps on degenerate histories."
  [history]
  (try
    (let [all          (vec history)
          with-lat     (->> all
                            (h/history)
                            (util/history->latencies)
                            (vec))
          completed    (vec (filter #(#{:ok :info :fail} (:type %)) with-lat))
          data         (vec (remove #(= :nemesis (:process %)) with-lat))
          t0           (when (seq data) (apply min (map :time data)))
          t1           (when (seq data) (apply max (map :time data)))
          dur-s        (if (and t0 t1 (pos? (- t1 t0))) (/ (double (- t1 t0)) 1e9) 0.0)
          data-done    (vec (remove #(= :nemesis (:process %)) completed))
          ;; :latency/:completion are attached to the INVOKES by
          ;; history->latencies, so take it from there; only count invokes
          ;; whose completion is :ok.
          ok-invokes   (vec (filter (fn [o] (and (h/invoke? o)
                                                 (h/ok? (:completion o))
                                                 (:latency o)))
                                    with-lat))
          latency      (into (sorted-map)
                             (map (fn [[f ops]]
                                    [f (->> ops
                                            (map :latency)
                                            (map (fn [ns] (/ (double ns) 1e6)))
                                            (quantiles))])
                                  (group-by :f ok-invokes)))
          windows      10
          window-of    (fn [^long t]
                         (if (zero? dur-s)
                           0
                           (min (dec windows)
                                (long (Math/floor
                                        (* windows (/ (double (- t t0))
                                                       (double (- t1 t0)))))))))
          window-counts (let [freq (frequencies (map (fn [^Op op] (window-of (.time op))) data-done))]
                          (vec (map (fn [i] (get freq i 0)) (range windows))))
          nemesis-ops  (count (filter #(= :nemesis (:process %)) completed))
          by-f         (into (sorted-map)
                             (map (fn [[f ops]] [f (type-counts ops)])
                                  (group-by :f data-done)))]
      {:valid? true
       :perf   {:duration-s           dur-s
                :data-completions     {:total (count data-done) :by-f by-f}
                :throughput-ops-per-s (if (pos? dur-s)
                                        (/ (double (count data-done)) dur-s)
                                        0.0)
                :latency-ms           latency
                :nemesis-ops         nemesis-ops
                :windows             window-counts}})
    (catch Throwable e
      {:valid? true
       :perf   {:error (str (.getMessage e))}})))

(defrecord InfoPerf []
  checker/Checker
  (check [this test history opts]
    (stats history)))

(defn info-perf
  "A `Checker` that records informational throughput/latency stats and always
   reports `:valid? true`, so composing it with the consistency checker adds
   observability without touching the bar."
  []
  (InfoPerf.))
