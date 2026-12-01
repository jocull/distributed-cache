(ns jepsen.raftcache
  "Jepsen test for raftcache (docs/PLAN.md H10): linearizable compare-and-set registers, one per
  key, checked with Knossos, while the nemesis partitions the network, kills and restarts nodes
  (each restart is a new incarnation that must replace the old), pauses processes, makes nodes
  leave and rejoin the cluster, and jumps nodes' wall clocks by hours (libfaketime).

  Faults come one at a time and are healed before the next, so a majority is always alive:
  raftcache keeps its state in memory, and losing a majority at once loses data by design
  (docs/PLAN.md D1)."
  (:require [clojure.string :as str]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [client :as client]
                    [control :as c]
                    [db :as db]
                    [generator :as gen]
                    [independent :as independent]
                    [nemesis :as nemesis]
                    [net :as net]
                    [tests :as tests]
                    [util :as util]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.os :as os]
            [knossos.model :as model])
  (:import (com.github.jocull.raftcache.proto.client.v1 CacheGrpc ErrorDetail ErrorDetail$Code GetRequest
                                                        PutRequest RegisterSessionRequest TopologyRequest
                                                        WriteSession)
           (com.google.protobuf ByteString)
           (io.grpc ManagedChannel ManagedChannelBuilder Metadata$Key StatusRuntimeException)
           (io.grpc.protobuf ProtoUtils)
           (java.util.concurrent TimeUnit)))

;; region The database

(def jar "/opt/raftcache/raftcache-server.jar")
(def logfile "/var/log/raftcache.log")
(def metrics-file "/var/log/raftcache-metrics.txt")
(def status-file "/var/log/raftcache-status.txt")
(def faketime-file "/tmp/raftcache-faketime")
;; Matches the server's command line but not the shell that runs pgrep or pkill with it.
(def process-pattern "[r]aftcache-server.jar server")

(defn faketime-lib
  "Where libfaketime's multi-threaded variant lives on this node (the path depends on the
  architecture). The single-threaded one also intercepts the timed waits the JVM's schedulers
  use and wrecks Raft's timing: a 5-node cluster went from 1 election in 25 idle seconds to 12."
  []
  (c/exec :sh :-c "dpkg -L libfaketime | grep 'libfaketimeMT.so.1$' | head -1"))

(defn running? []
  (try (c/exec :pgrep :-f process-pattern) true
       (catch Exception _ false)))

(defn signal! [sig]
  (try (c/su (c/exec :pkill sig :-f process-pattern))
       (catch Exception _ nil)))

(defn start!
  "Starts a raftcache process: a new incarnation that joins through the seeds (n1 may
  bootstrap, but only if no seed belongs to a cluster already). Its wall clock reads the offset
  in faketime-file; its monotonic clock is left alone, like an NTP step."
  [test node]
  (c/su
    (when-not (running?)
      (c/exec :sh :-c (str "test -f " faketime-file " || echo +0 > " faketime-file))
      (let [env {"RAFTCACHE_NODE_NAME"         (name node)
                 "RAFTCACHE_CLUSTER_ID"        "jepsen"
                 "RAFTCACHE_CLUSTER_SEEDS"     (str/join "," (map #(str (name %) ":7001") (:nodes test)))
                 "RAFTCACHE_CLUSTER_BOOTSTRAP" (str (= node (first (:nodes test))))
                 "RAFTCACHE_TLS_DISABLED"      "true"
                 "RAFTCACHE_LEAVE_TIMEOUT_MS"  "20000"
                 "RAFTCACHE_TESTING_MUTATIONS" (or (:mutation test) "")
                 "RAFTCACHE_COMPACTION_EVERY"  (str (:compact-every test))
                 "LD_PRELOAD"                  (faketime-lib)
                 "FAKETIME_TIMESTAMP_FILE"     faketime-file
                 "FAKETIME_CACHE_DURATION"     "1"
                 "FAKETIME_DONT_FAKE_MONOTONIC" "1"}
            env-str (str/join " " (map (fn [[k v]] (str k "=" v)) env))]
        (c/exec :sh :-c (str "cd /tmp && setsid env " env-str
                             " /opt/java/openjdk/bin/java --sun-misc-unsafe-memory-access=allow -Xmx512m"
                             " -jar " jar " server >> " logfile " 2>&1 < /dev/null &"))))
    [:started node]))

(defn kill! [node]
  (signal! :-9)
  [:killed node])

(defn leave!
  "SIGTERM: the node hands over leadership, asks to be removed, waits for the removal to
  commit, then exits."
  [node]
  (signal! :-TERM)
  (loop [i 0]
    (when (and (running?) (< i 120))
      (Thread/sleep 500)
      (recur (inc i))))
  (when (running?) (kill! node))
  [:left node])

(defn member?
  "Whether the local node says it is a voting member."
  []
  (try (str/includes? (c/exec :/opt/java/openjdk/bin/java :--sun-misc-unsafe-memory-access=allow :-jar jar
                              :status :--plaintext :--node "localhost:7001")
                      "state: \"MEMBER\"")
       (catch Exception _ false)))

(defn db []
  (reify
    db/DB
    (setup! [_ test node]
      (c/su (c/exec :rm :-f logfile faketime-file))
      (start! test node)
      (loop [i 0]
        (when-not (member?)
          (when (> i 120) (throw (ex-info (str node " never became a member") {})))
          (Thread/sleep 1000)
          (recur (inc i))))
      (info node "is a member"))
    (teardown! [_ test node]
      (kill! node)
      (c/su (c/exec :rm :-f faketime-file)))

    db/LogFiles
    (log-files [_ test node]
      ;; The node's metrics and status at the end (transport drops and rejections, elections,
      ;; compactions), next to its log. Best effort: the node may be down.
      (c/exec :sh :-c (str "curl -s -m 5 localhost:7002/metrics > " metrics-file " || true"))
      (c/exec :sh :-c (str "/opt/java/openjdk/bin/java --sun-misc-unsafe-memory-access=allow -jar " jar
                           " status --plaintext --node localhost:7001 > " status-file " 2>&1 || true"))
      [logfile metrics-file status-file])))

;; endregion

;; region The client

(def error-key
  (Metadata$Key/of "raftcache-error-bin" (ProtoUtils/metadataMarshaller (ErrorDetail/getDefaultInstance))))

(defn error-detail [^StatusRuntimeException e]
  (some-> (.getTrailers e) (.get error-key)))

(def definitely-not-applied
  "Error codes after which a write certainly did not apply (docs/PROTOCOL.md): it was refused
  before being proposed, or its log entry lost to another leader's."
  #{ErrorDetail$Code/NOT_LEADER ErrorDetail$Code/NO_LEADER ErrorDetail$Code/OVERLOADED
    ErrorDetail$Code/INVALID_REQUEST})

(defn never-sent?
  "True if the call failed because no connection could be made (the node is down, or its port
  closed): then the request never left this client, and a write certainly did not apply. A
  connection that breaks after sending is a different, ambiguous failure."
  [^StatusRuntimeException e]
  (loop [t (.getCause e)]
    (cond (nil? t) false
          (instance? java.net.ConnectException t) true
          :else (recur (.getCause t)))))

(defn channel ^ManagedChannel [client addr]
  (or (get @(:channels client) addr)
      (let [ch (-> (ManagedChannelBuilder/forTarget addr) (.usePlaintext) (.build))]
        (swap! (:channels client) assoc addr ch)
        ch)))

(defn call
  "Calls (f stub) at this client's node, following one or two NOT_LEADER redirects."
  [client f]
  (loop [addr (str (name (:node client)) ":7001")
         hops 0]
    (let [stub (-> (CacheGrpc/newBlockingStub (channel client addr)) (.withDeadlineAfter 2000 TimeUnit/MILLISECONDS))
          r (try {:ok (f stub)} (catch StatusRuntimeException e {:error e}))]
      (if-let [e (:error r)]
        (let [d (error-detail e)]
          (if (and d (= ErrorDetail$Code/NOT_LEADER (.getCode d)) (not (str/blank? (.getLeaderAddress d))) (< hops 2))
            (recur (.getLeaderAddress d) (inc hops))
            (throw e)))
        (:ok r)))))

(defn get-key [client key]
  (call client #(.get % (-> (GetRequest/newBuilder) (.setKey key) (.build)))))

(defn session!
  "A write session, registered on first use: retried writes would apply at most once."
  [client]
  (when (zero? @(:session client))
    (reset! (:session client)
            (.getSessionId (call client #(.registerSession % (RegisterSessionRequest/getDefaultInstance))))))
  @(:session client))

(defn put! [client key value if-version]
  (let [session (session! client)
        seq     (swap! (:seq client) inc)
        req     (cond-> (-> (PutRequest/newBuilder)
                            (.setSession (-> (WriteSession/newBuilder) (.setSessionId session) (.setSequence seq)))
                            (.setKey key)
                            (.setValue (ByteString/copyFromUtf8 (str value))))
                  if-version (.setIfVersion if-version))]
    (call client #(.put % (.build req)))))

(defn value-of [get-response]
  (when (.getFound get-response) (parse-long (.toStringUtf8 (.getValue get-response)))))

(defrecord Client [node channels session seq]
  client/Client
  (open! [this test node]
    (assoc this :node node :channels (atom {}) :session (atom 0) :seq (atom 0)))

  (setup! [this test])

  (invoke! [this test op]
    (let [[k v] (:value op)
          key (str "k" k)]
      (try
        (case (:f op)
          :read (assoc op :type :ok :value (independent/tuple k (value-of (get-key this key))))

          :write (let [r (put! this key v nil)]
                   (if (.hasWritten r)
                     (assoc op :type :ok)
                     (assoc op :type :info :error (str r))))

          ;; Compare-and-set on values, from a linearizable read and a put conditional on the
          ;; version read: it succeeds only if the key wasn't written in between, and so still
          ;; held the value read.
          :cas (let [[old new] v
                     current (get-key this key)]
                 (if (and (.getFound current) (= old (value-of current)))
                   (let [r (put! this key new (.getVersion current))]
                     (cond (.hasWritten r) (assoc op :type :ok)
                           (.hasConditionFailed r) (assoc op :type :fail :error :changed-since-read)
                           :else (assoc op :type :info :error (str r))))
                   (assoc op :type :fail :error :value-mismatch))))
        (catch StatusRuntimeException e
          (let [code (.getCode (.getStatus e))
                d (some-> (error-detail e) (.getCode))
                error (str code (when d (str "/" d)))]
            (cond (= :read (:f op)) (assoc op :type :fail :error error)
                  (contains? definitely-not-applied d) (assoc op :type :fail :error error)
                  (never-sent? e) (assoc op :type :fail :error (str error "/not-sent"))
                  :else (assoc op :type :info :error error)))))))

  (teardown! [this test])

  (close! [this test]
    (doseq [^ManagedChannel ch (vals @channels)]
      (.shutdownNow ch))))

;; endregion

;; region The nemesis

(defn leader-name
  "The current leader's node name, as some node's Topology reports it, or nil."
  [test]
  (some (fn [node]
          (try
            (let [ch (-> (ManagedChannelBuilder/forTarget (str node ":7001")) (.usePlaintext) (.build))]
              (try
                (let [t (.topology (-> (CacheGrpc/newBlockingStub ch) (.withDeadlineAfter 1000 TimeUnit/MILLISECONDS))
                                   (TopologyRequest/getDefaultInstance))
                      id (.getLeaderId t)]
                  (when-not (str/blank? id) (first (str/split id #"#"))))
                (finally (.shutdownNow ch))))
            (catch Exception _ nil)))
        (shuffle (:nodes test))))

(defn isolate-leader-nemesis
  "Cuts the current leader off from every other node: it can't know at once that it was
  deposed, which is when a leader that answers reads without confirming leadership goes stale."
  []
  (reify nemesis/Nemesis
    (setup! [this test] this)
    (invoke! [this test op]
      (case (:f op)
        :isolate-leader (if-let [leader (leader-name test)]
                          (do (net/drop-all! test (nemesis/complete-grudge [[leader] (remove #{leader} (:nodes test))]))
                              (assoc op :value [:isolated leader]))
                          (assoc op :value :no-leader))
        :heal-leader (do (net/heal! (:net test) test)
                         (assoc op :value :healed))))
    (teardown! [this test])))

(defn clock-nemesis
  "Jumps one node's wall clock by an hour to a day, either way, and back."
  []
  (reify nemesis/Nemesis
    (setup! [this test] this)
    (invoke! [this test op]
      (case (:f op)
        :bump-clock (let [node (rand-nth (:nodes test))
                          secs (* (rand-nth [-1 1]) (+ 3600 (rand-int 86400)))]
                      (c/on-nodes test [node] (fn [_ _] (c/su (c/exec :echo (format "%+d" secs) :> faketime-file))))
                      (assoc op :value {node secs}))
        :reset-clock (do (c/on-nodes test (fn [_ _] (c/su (c/exec :echo "+0" :> faketime-file))))
                         (assoc op :value :reset))))
    (teardown! [this test])))

(defn raftcache-nemesis []
  (nemesis/compose
    {{:start-partition :start, :stop-partition :stop} (nemesis/partition-random-halves)
     {:kill :start, :restart :stop} (nemesis/node-start-stopper rand-nth
                                                               (fn [_ node] (kill! node))
                                                               (fn [test node] (start! test node)))
     {:leave :start, :rejoin :stop} (nemesis/node-start-stopper rand-nth
                                                               (fn [_ node] (leave! node))
                                                               (fn [test node] (start! test node)))
     {:pause :start, :resume :stop} (nemesis/hammer-time "java")
     ;; A leader frozen past an election wakes with client reads queued up behind it.
     {:pause-leader :start, :resume-leader :stop} (nemesis/hammer-time
                                                    (fn [test nodes] (or (leader-name test) (rand-nth nodes)))
                                                    "java")
     #{:isolate-leader :heal-leader} (isolate-leader-nemesis)
     #{:bump-clock :reset-clock} (clock-nemesis)}))

(def faults
  [[:start-partition :stop-partition]
   [:kill :restart]
   [:pause :resume]
   [:isolate-leader :heal-leader]
   [:pause-leader :resume-leader]
   [:leave :rejoin]
   [:bump-clock :reset-clock]])

(defn nemesis-gen
  "One fault at a time, drawn from the faults whose start is in `enabled`: wait, inject, hold
  it, heal it."
  [interval enabled]
  (mapcat (fn [_]
            (let [[start stop] (rand-nth (filter (fn [[start _]] (contains? enabled start)) faults))]
              [(gen/sleep interval) {:type :info :f start} (gen/sleep interval) {:type :info :f stop}]))
          (range)))

(def heal-all
  (map (fn [[_ stop]] {:type :info :f stop}) faults))

;; endregion

;; region The test

(defn r [_ _] {:type :invoke, :f :read, :value nil})
(defn w [_ _] {:type :invoke, :f :write, :value (rand-int 5)})
(defn cas [_ _] {:type :invoke, :f :cas, :value [(rand-int 5) (rand-int 5)]})

(defn raftcache-test [opts]
  (merge tests/noop-test
         opts
         {:name      "raftcache"
          :os        os/noop
          :db        (db)
          :client    (map->Client {})
          :nemesis   (raftcache-nemesis)
          :checker   (checker/compose
                       {:perf        (checker/perf)
                        :exceptions  (checker/unhandled-exceptions)
                        :registers   (independent/checker
                                       (checker/compose
                                         {:linear   (checker/linearizable {:model     (model/cas-register)
                                                                           :algorithm :linear})
                                          :timeline (timeline/html)}))})
          :generator (gen/phases
                       (->> (independent/concurrent-generator
                              (:per-key-concurrency opts)
                              (range)
                              (fn [_] (->> (gen/mix [r w cas])
                                           (gen/stagger (/ (:rate opts)))
                                           (gen/limit (:ops-per-key opts)))))
                            (gen/nemesis (nemesis-gen (:nemesis-interval opts) (:faults opts)))
                            (gen/time-limit (:time-limit opts)))
                       (gen/log "Healing every fault")
                       (gen/nemesis heal-all)
                       (gen/log "Letting the cluster settle")
                       (gen/sleep 20))}))

(def opt-spec
  [[nil "--rate HZ" "Requests per second per client" :default 20 :parse-fn parse-double]
   [nil "--ops-per-key N" "Operations on each key before moving on" :default 100 :parse-fn parse-long]
   [nil "--per-key-concurrency N" "Clients working on one key at a time" :default 5 :parse-fn parse-long]
   [nil "--mutation NAME" (str "Run the servers with a deliberately reintroduced bug (a TestMutation or "
                              "CacheMutation), to check that this test catches it")]
   [nil "--faults LIST" (str "Comma-separated faults to inject (default all): "
                            (str/join ", " (map (comp name first) faults)))
    :default (set (map first faults))
    :parse-fn (fn [s] (set (map keyword (str/split s #","))))
    :validate [(fn [fs] (and (seq fs) (every? (set (map first faults)) fs))) "unknown fault"]]
   [nil "--compact-every N" (str "Snapshot and drop the log every N applied entries (the server's default is "
                                 "10000; a small value runs compaction and snapshot installs under every fault)")
    :default 10000 :parse-fn parse-long :validate [pos? "must be positive"]]
   [nil "--nemesis-interval SECONDS" "Seconds between faults, and how long each lasts" :default 8
    :parse-fn parse-long]])

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn raftcache-test :opt-spec opt-spec})
                   (cli/serve-cmd))
            args))

;; endregion
