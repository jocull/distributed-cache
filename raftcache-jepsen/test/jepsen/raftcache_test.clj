(ns jepsen.raftcache-test
  "The checkers on small, hand-written histories: each must pass what's right and fail what's
  wrong, without a cluster. Run by test.sh (and by run.sh before every Jepsen run)."
  (:require [clojure.java.io :as io]
            [clojure.test :refer [deftest is testing use-fixtures]]
            [jepsen.checker :as checker]
            [jepsen.history :as h]
            [jepsen.independent :as independent]
            [jepsen.raftcache :as rc]
            [jepsen.store :as store]))

;; Checkers write files for failing keys under store/<name>/<start-time>/; this test's own
;; directory is removed afterwards.
(def test-map {:name "raftcache-unit-test" :start-time "20000101T000000.000Z"})

(defn delete-tree! [^java.io.File f]
  (when (.isDirectory f)
    (run! delete-tree! (.listFiles f)))
  (io/delete-file f true))

(use-fixtures :each (fn [t]
                      (try (t)
                           (finally (delete-tree! (io/file store/base-dir (:name test-map)))))))

(defn history
  "A history of these ops, with times one millisecond apart."
  [ops]
  (h/history (map-indexed (fn [i op] (assoc op :time (* i 1000000))) ops)))

(defn check [chk ops]
  (checker/check chk test-map (history ops) {}))

;; region hammer-checker

(defn burst
  "A completed hammer burst."
  [process stats]
  [{:process process :type :invoke :f :hammer :value nil}
   {:process process :type :ok :f :hammer
    :value (merge {:reads 0 :puts 0 :cas 0 :deletes 0 :failed 0 :retired 0 :failures {}
                   :mismatches []}
                  stats)}])

(deftest hammer-sums-clean-bursts
  (let [r (check (rc/hammer-checker 2)
                 (concat (burst 0 {:reads 10 :puts 5 :cas 3 :deletes 2 :failed 1
                                   :failures {"UNAVAILABLE/NO_LEADER" 1}})
                         (burst 1 {:reads 4 :puts 1 :failed 3 :retired 2
                                   :failures {"UNAVAILABLE/NO_LEADER" 2 "DEADLINE_EXCEEDED" 1}})))]
    (is (true? (:valid? r)))
    (is (= 2 (:bursts r)))
    (is (= 25 (:requests r)))
    (is (= 0 (:mismatch-count r)))
    (is (= 4 (:failed r)))
    (is (= 2 (:retired r)))
    (is (= {"UNAVAILABLE/NO_LEADER" 3 "DEADLINE_EXCEEDED" 1} (:failures r)))))

(deftest hammer-fails-on-any-mismatch
  (let [mismatch {:key "h1.7.0" :op :read :expected {:version 3} :got {:version 2}}
        r (check (rc/hammer-checker 2)
                 (concat (burst 0 {:reads 10})
                         (burst 1 {:reads 3 :puts 2 :mismatches [mismatch]})))]
    (is (false? (:valid? r)))
    (is (= 1 (:mismatch-count r)))
    (is (= [mismatch] (:mismatches r)))))

(deftest hammer-fails-when-nothing-was-sent
  (testing "hammer clients that never completed a request are a broken run, not a pass"
    (is (false? (:valid? (check (rc/hammer-checker 2) (burst 0 {:failed 50})))))
    (is (false? (:valid? (check (rc/hammer-checker 2) [])))))
  (testing "without hammer clients there is nothing to check"
    (is (true? (:valid? (check (rc/hammer-checker 0) []))))))

(deftest hammer-counts-only-completed-bursts
  (let [r (check (rc/hammer-checker 1)
                 (concat (burst 0 {:reads 7})
                         [{:process 1 :type :invoke :f :hammer :value nil}
                          {:process 1 :type :info :f :hammer :value nil}]))]
    (is (true? (:valid? r)))
    (is (= 1 (:bursts r)))
    (is (= 7 (:requests r)))))

;; endregion

;; region independent-in-batches

(defn reg-op
  "An invocation and its ok completion on register key k."
  [process k f invoked completed]
  [{:process process :type :invoke :f f :value (independent/tuple k invoked)}
   {:process process :type :ok :f f :value (independent/tuple k completed)}])

(defn good-key
  "Writes v to k, then reads it back."
  [k v]
  (concat (reg-op 0 k :write v v)
          (reg-op 1 k :read nil v)
          (reg-op 0 k :cas [v (inc v)] [v (inc v)])
          (reg-op 1 k :read nil (inc v))
          (reg-op 0 k :delete nil nil)
          (reg-op 1 k :read nil rc/absent)))

(defn stale-key
  "Writes v and then v+1 to k, then reads v: not linearizable."
  [k v]
  (concat (reg-op 0 k :write v v)
          (reg-op 0 k :write (inc v) (inc v))
          (reg-op 1 k :read nil v)))

(def linear (checker/linearizable {:model (rc/->Register rc/absent) :algorithm :linear}))

(deftest batches-pass-linearizable-keys
  (let [r (check (rc/independent-in-batches 2 linear) (mapcat #(good-key % 1) (range 5)))]
    (is (true? (:valid? r)))
    (is (= 5 (:keys r)))
    (is (= 0 (:failure-count r)))))

(deftest batches-find-failures-in-every-batch
  (testing "keys 0 and 1 are the first batch, 2 and 3 the second, 4 the third"
    (let [r (check (rc/independent-in-batches 2 linear)
                   (concat (good-key 0 1) (good-key 1 1) (good-key 2 1)
                           (stale-key 3 1) (stale-key 4 1)))]
      (is (false? (:valid? r)))
      (is (= 5 (:keys r)))
      (is (= 2 (:failure-count r)))
      (is (= #{3 4} (set (keys (:failures r)))))
      (testing "and writes the failing keys' results and histories"
        (is (.exists (store/path test-map ["independent" "3" "results.edn"])))
        (is (.exists (store/path test-map ["independent" "4" "history.edn"]))))
      (testing "but nothing for keys that passed"
        (is (not (.exists (store/path test-map ["independent" "0"]))))))))

(deftest batches-check-ops-interleaved-across-keys
  (testing "a key's ops need not be contiguous: two groups of clients run keys side by side"
    (let [a (vec (stale-key 0 1))
          b (mapv #(update % :process + 2) (good-key 1 5))
          r (check (rc/independent-in-batches 1 linear) (interleave a (take (count a) b)))]
      (is (false? (:valid? r)))
      (is (= #{0} (set (keys (:failures r))))))))

(deftest batches-with-no-keys-pass
  (let [r (check (rc/independent-in-batches 2 linear) [])]
    (is (true? (:valid? r)))
    (is (= 0 (:keys r)))))

;; endregion

;; region in-turn

(defn fixed [result]
  (reify checker/Checker
    (check [_ _ _ _] result)))

(deftest in-turn-keeps-every-result
  (let [r (check (rc/in-turn [[:a (fixed {:valid? true :n 1})] [:b (fixed {:valid? true :n 2})]]) [])]
    (is (true? (:valid? r)))
    (is (= {:valid? true :n 1} (:a r)))
    (is (= {:valid? true :n 2} (:b r)))))

(deftest in-turn-fails-if-any-checker-fails
  (is (false? (:valid? (check (rc/in-turn [[:a (fixed {:valid? true})] [:b (fixed {:valid? false})]]) [])))))

(deftest in-turn-is-unknown-if-a-checker-throws
  (let [boom (reify checker/Checker
               (check [_ _ _ _] (throw (ex-info "boom" {}))))
        r (check (rc/in-turn [[:a (fixed {:valid? true})] [:b boom]]) [])]
    (is (= :unknown (:valid? r)))
    (is (= :unknown (:valid? (:b r))))
    (is (true? (:valid? (:a r))))))

;; endregion
