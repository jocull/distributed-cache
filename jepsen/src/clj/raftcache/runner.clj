(ns raftcache.runner
  "CLI entry-point for running a single RaftCache Jepsen suite.

  Usage:
    java -Xmx1g -cp \"<classpath>:jepsen/src/clj\" clojure.main \\
         -m raftcache.runner <suite-name>

  Suite names: register | register-multi | kill-leader | double-kill |
               churn | partition-halves | partition-random | mixed |
               snapshot-install | soak | marathon | endurance | endurance-smoke |
               endurance-hot | endurance-extreme | endurance-storm | storm-smoke |
               two-kill-storm | all

   negctl  the negative control: proves the consistency gate is not a
           no-op by feeding a stale-read counterexample (must be
           :valid? false) and a valid history (must be :valid? true)
           through the suites' real checker. No cluster required.

   recheck [suite-name] [start-time]
           re-run ONLY the check phase against a stored run's history
           (no cluster, no test re-run) and rewrite its results.edn.
           Defaults to the interrupted endurance-hot run. See
           raftcache.recheck.

   Exit code: 0 if the suite(s) validated (:valid? true) -- or the
   negative control passed -- or the recheck validated -- 1 otherwise, 2
   on a usage error.

  The JVM is exited explicitly at the end. jepsen's independent checker fans
  its per-key analysis out onto Clojure agents, and the agent pool thread is
  non-daemon -- without an explicit System/exit the process would linger
  forever even though the result is already written to disk."
  (:require [jepsen.core          :as jc]
             [jepsen.store        :as store]
             [clojure.pprint      :as pp]
             [clojure.string      :as str]
             [raftcache.negctl    :as negctl]
             [raftcache.recheck   :as recheck]
             [raftcache.tests     :as tests]))

;; :start-time is intentionally NOT set here: jepsen.core/prepare-test fills
;; it with a java.time.OffsetDateTime (the one type both store/path's
;; :iso-offset-date-time formatter and jepsen's fressian handlers accept).
(defn- run-suite! [suite]
  (jc/run! suite))

;; jepsen.core/run! returns the full *test map*; the checker's verdict is
;; nested under its :results key as {:valid? <bool> ...}. This extracts it.
(defn- suite-valid? [test]
  (true? (:valid? (:results test))))

;; Run one suite (a jepsen test map): print the banner and the full result,
;; and return the result map so the caller can inspect its validity.
(defn- run-one! [suite]
  (println (str "=== Running " (:name suite) " ==="))
  (let [result (run-suite! suite)]
    (pp/pprint result)
    (flush)
    result))

(defn -main [& args]
  ;; Jepsen's store writes under its base-dir; point it at the gitignored
  ;; data directory for every invocation (suite or negative control).
  (alter-var-root (var store/base-dir) (fn [_] "jepsen/jepsen-data"))
  (let [name (or (first args)
                 (do (println "Usage: raftcache.runner <suite-name> [negctl] [recheck <suite> <time>]")
                     (println "Available: register | register-multi | kill-leader | double-kill |"
                              "churn | partition-halves | partition-random | slow-node | slow-node-long | slow-node-jitter | slow-node-bidirectional | slow-pair | slow-trio | slow-pair-jitter | slow-trio-bidirectional | slow-pair-long | slow-trio-long | slow-pair-jitter-long | slow-trio-bidirectional-long | slow-trio-bidirectional-hold15 | mixed | snapshot-install | soak | marathon |"
                               "endurance | endurance-smoke | endurance-hot | endurance-extreme | endurance-storm |"
                               " storm-smoke | two-kill-storm | large-values | large-endurance | all | negctl | recheck")
                     (flush)
                     (System/exit 2)))
        name (if (= name "all") :all (keyword name))]
    (cond
      (= name :negctl)
      (System/exit (if (negctl/run) 0 1))

      (= name :recheck)
      (System/exit (if (recheck/run (rest args)) 0 1))

      (= name :all)
      (let [results      (doall (map (fn [k] (run-one! (tests/all k))) (keys tests/all)))
            any-invalid? (some (comp false? suite-valid?) results)]
        (println (str "=== ALL SUITES COMPLETE: " (if any-invalid? "RED" "GREEN") " ==="))
        (flush)
        (System/exit (if any-invalid? 1 0)))

      :else
      (if-let [suite (or (tests/all name) (tests/long-suites name))]
        (let [result (run-one! suite)]
          (System/exit (if (suite-valid? result) 0 1)))
        (do
          (println (str "Unknown suite: " name))
          (println (str "Available: " (str/join " " (keys tests/all)) " | "
                        (str/join " " (keys tests/long-suites)) " | negctl | recheck"))
          (flush)
          (System/exit 2))))))
