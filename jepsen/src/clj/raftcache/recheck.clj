(ns raftcache.recheck
  "Offline completion of a Jepsen run's CHECK phase only.

  A `jepsen.core/run!` run that dies mid-check (e.g. the host OOM-kills the
  JVM after the full history is already persisted to test.jepsen) leaves the
  history on disk but no top-level results.edn. Re-running the whole test is
  hours of cluster time we don't need: the verdict is a pure function of the
  stored history. This re-runs ONLY the checker phase -- no cluster, no test
  re-run -- reproducing exactly what `jepsen.core/analyze!` -> `save-2!` ->
  `write-results!` would do:

    1. `store/load` the stored test. It reads test.jepsen (Fressian), whose
       `independent` tuple codec returns each data op's `:value` as a
       clojure.lang.MapEntry -- so `history-keys`/`subhistories` partition by
       key correctly. (Reading history.edn back through `edn` would give
       vectors, which FAIL `independent/tuple?`, collapse the key set to the
       empty set, and silently report :valid? true with ZERO keys checked.
       That false-green is guarded against below.)
    2. `checker/check-safe` the suites' composed checker (WGL + perf) over
       `(:history test)`. The independent checker recomputes EVERY key and
       (re)writes independent/<k>/results.edn + history.edn for all of them.
    3. `store/write-results!` the top-level results.edn.

  The verdict is the WGL/linearizability result; `perf/info-perf` is always
  :valid? true (informational, hermetically safe -- see raftcache.perf).
  GREEN therefore requires, all three:
    - top-level :valid? is true (NOT :unknown, which check-safe produces when
      a checker throws -- that is a degraded bar, not a pass);
    - the WGL sub-checker is :valid? true;
    - the number of keys checked under :linearizability/:results equals the
      number of distinct keys actually present in the history (and > 0) --
      which is exactly what defeats the empty-key-set false green.

  No cluster is required. Run via the runner:
    java -Xmx2g -cp \"<classpath>:jepsen/src/clj\" clojure.main \\
         -m raftcache.runner recheck [suite-name] [start-time]
  or standalone (same entry, sets the store base-dir itself):
    java -Xmx2g -cp \"<classpath>:jepsen/src/clj\" clojure.main \\
         -m raftcache.recheck [suite-name] [start-time]

  Defaults: suite-name = endurance-hot, start-time =
  2026-12-13T01:31:17.641163794-05:00 (the interrupted store). The start-time
  must resolve to the store directory name (it is what `store/path` formats
  into the path), so pass the run's actual start instant.

  Exit code: 0 iff the check validates AND every expected key was checked."
  (:require [clojure.pprint     :as pp]
            [jepsen.checker     :as checker]
            [jepsen.store       :as store]
            [jepsen.independent :as independent]
            [raftcache.tests    :as tests]))

(def default-suite     "endurance-hot")
(def default-start-time "2026-12-13T01:31:17.641163794-05:00")

(defn recheck!
  "Load the stored run `suite-name` @ `start-time`, re-run ONLY its checker
   phase over the stored history, and (re)write the per-key + top-level
   results.edn. Returns true iff the verdict is a genuine GREEN (see ns
   docstring)."
  [suite-name start-time-str]
  (alter-var-root (var store/base-dir) (fn [_] "jepsen/jepsen-data"))
  (let [st       (java.time.OffsetDateTime/parse start-time-str)
        ;; :name must be a STRING (the store dir name); store/path builds its
        ;; path with (io/file base-dir (:name test) ...), which can't coerce a
        ;; keyword. The stored test's :name is a String too (matches base-test).
        loaded   (store/load {:name (str suite-name) :start-time st})
        ;; Pin :start-time to the instant that resolves to the store dir
        ;; (the loaded test's own value should match, but pin it so the
        ;; per-key writes land in the right place), and re-attach the checker
        ;; (stripped as non-serializable when it was written to disk).
        test     (assoc loaded :start-time st :checker (tests/checker))
        expected (count (independent/history-keys (:history loaded)))
        result   (checker/check-safe (tests/checker) test (:history loaded) {})
        nkeys    (count (get-in result [:linearizability :results]))
        top      (:valid? result)
        lvalid   (get-in result [:linearizability :valid?])]
    (pp/pprint result)
    (store/write-results! (assoc test :results result))
    (println (str "=== RECHECK " suite-name " ==="))
    (println (str "  top-level      :valid? = " (pr-str top)))
    (println (str "  WGL            :valid? = " (pr-str lvalid)))
    (println (str "  keys checked            = " nkeys " (distinct keys in history = " expected ")"))
    (println (str "  failures               = " (pr-str (get-in result [:linearizability :failures]))))
    (flush)
    (and (true? top) (true? lvalid) (pos? expected) (= nkeys expected))))

(defn run
  "Recheck a stored run's history and print the verdict. Returns true iff the
   verdict is a genuine GREEN. Args (optional): suite-name, start-time."
  [& args]
  (recheck! (or (first args) default-suite)
            (or (second args) default-start-time)))

(defn -main [& args]
  (let [ok (apply run args)]
    (System/exit (if ok 0 1))))
