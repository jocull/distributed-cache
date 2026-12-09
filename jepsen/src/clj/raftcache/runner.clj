(ns raftcache.runner
  "CLI entry-point for running a single RaftCache Jepsen suite.

  Usage:
    java -Xmx1g -cp \"<classpath>:jepsen/src/clj\" clojure.main \\
         -m raftcache.runner <suite-name>

  Suite names: register | register-multi | kill-leader |
               partition-halves | partition-random | mixed | soak | all

  Exit code: 0 if the suite(s) validated (:valid? true), 1 otherwise,
  2 on a usage error.

  The JVM is exited explicitly at the end. jepsen's independent checker fans
  its per-key analysis out onto Clojure agents, and the agent pool thread is
  non-daemon -- without an explicit System/exit the process would linger
  forever even though the result is already written to disk."
  (:require [jepsen.core          :as jc]
             [jepsen.store        :as store]
             [clojure.pprint      :as pp]
             [clojure.string      :as str]
             [raftcache.tests     :as tests]))

;; :start-time is intentionally NOT set here: jepsen.core/prepare-test fills
;; it with a java.time.OffsetDateTime (the one type both store/path's
;; :iso-offset-date-time formatter and jepsen's fressian handlers accept).
(defn- run-suite! [suite]
  (alter-var-root (var store/base-dir) (fn [_] "jepsen/jepsen-data"))
  (jc/run! suite))

;; jepsen.core/run! returns the full *test map*; the checker's verdict is
;; nested under its :results key as {:valid? <bool> ...}. This extracts it.
(defn- suite-valid? [test]
  (true? (:valid? (:results test))))

;; Run one named suite: print the banner and the full result, and return the
;; result map so the caller can inspect its validity.
(defn- run-one! [name]
  (println (str "=== Running " name " ==="))
  (let [result (run-suite! (tests/all name))]
    (pp/pprint result)
    (flush)
    result))

(defn -main [& args]
  (let [name (or (first args)
                 (do (println "Usage: raftcache.runner <suite-name>")
                     (println "Available: register | register-multi | kill-leader |"
                              "partition-halves | partition-random | mixed | soak | all")
                     (flush)
                     (System/exit 2)))
        name (if (= name "all") :all (keyword name))]
    (if (= name :all)
      (let [results      (doall (map run-one! (keys tests/all)))
            any-invalid? (some (comp false? suite-valid?) results)]
        (println (str "=== ALL SUITES COMPLETE: " (if any-invalid? "RED" "GREEN") " ==="))
        (flush)
        (System/exit (if any-invalid? 1 0)))
      (if-let [suite (tests/all name)]
        (let [result (run-one! name)]
          (System/exit (if (suite-valid? result) 0 1)))
        (do
          (println (str "Unknown suite: " name))
          (println (str "Available: " (str/join " " (keys tests/all))))
          (flush)
          (System/exit 2))))))
