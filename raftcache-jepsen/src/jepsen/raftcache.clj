(ns jepsen.raftcache
  "Jepsen test for raftcache (docs/PLAN.md H10). Four checks run over one history:

  - registers: a linearizable register per key (read, write, delete, compare-and-set including
    put-if-absent, conditional delete), checked with Knossos. Absent keys read as -1, so reads of
    deleted or never-written keys are checked too.
  - ttl: keys written once with a short TTL and read until after it. None may vanish earlier
    than its TTL allows (counted from the write's invocation, less a second of slack for a
    deposed leader's stamps), and none may read back a value it wasn't given.
  - lost-writes: a stream of unique keys; after every fault is healed, each acknowledged key is
    read back. One missing is a lost acknowledged write.
  - convergence: at rest, every node at the same applied index must have the same state digest.

  The nemesis runs episodes of up to --max-faults overlapping faults, at most one per kind
  (network cuts, packet faults, pauses, clock jumps, crashes), then heals them all. Crashes
  (kill -9, or leaving) take at most a minority of the nodes down at once: raftcache keeps its
  state in memory, and losing a majority at once loses data by design (docs/PLAN.md D1).
  Partitions and pauses keep memory, so they may cover a majority."
  (:require [clojure.pprint :refer [pprint]]
            [clojure.string :as str]
            [dom-top.core :refer [bounded-pmap]]
            [clojure.tools.logging :refer [info warn]]
            [jepsen [checker :as checker]
                    [cli :as cli]
                    [client :as client]
                    [control :as c]
                    [db :as db]
                    [generator :as gen]
                    [history :as h]
                    [independent :as independent]
                    [nemesis :as nemesis]
                    [net :as net]
                    [store :as store]
                    [tests :as tests]
                    [util :as util]]
            [jepsen.checker.timeline :as timeline]
            [jepsen.os :as os]
            [knossos.model :as model])
  (:import (com.github.jocull.raftcache.proto.admin.v1 AdminGrpc MembersRequest StatusRequest)
           (com.github.jocull.raftcache.proto.client.v1 CacheGrpc DeleteRequest ErrorDetail ErrorDetail$Code
                                                        GetRequest PutRequest RegisterSessionRequest
                                                        TopologyRequest WriteSession)
           (com.google.protobuf ByteString)
           (io.grpc ManagedChannel ManagedChannelBuilder Metadata$Key StatusRuntimeException)
           (io.grpc.protobuf ProtoUtils)
           (java.util HexFormat)
           (java.util.concurrent TimeUnit)
           (knossos.model Model)))

;; region The database

(def jar "/opt/raftcache/raftcache-server.jar")
(def logfile "/var/log/raftcache.log")
(def metrics-file "/var/log/raftcache-metrics.txt")
(def status-file "/var/log/raftcache-status.txt")
(def faketime-file "/tmp/raftcache-faketime")
;; Matches the server's command line but not the shell that runs pgrep or pkill with it.
(def process-pattern "[r]aftcache-server.jar server")

(def faketime-lib
  "libfaketime's multi-threaded variant, rebuilt without its pthread wrappers (see
  docker/node/Dockerfile: the packaged one makes the JVM's timed waits spin). The
  single-threaded variant also intercepts the JVM's timed waits and wrecks Raft's timing."
  "/usr/local/lib/faketime/libfaketimeMT.so.1")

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
                 ;; glibc's per-thread arenas otherwise grow each node's resident memory by
                 ;; hundreds of MB under load, and seven nodes share one Docker VM.
                 "MALLOC_ARENA_MAX"            "2"
                 "LD_PRELOAD"                  faketime-lib
                 "FAKETIME_TIMESTAMP_FILE"     faketime-file
                 "FAKETIME_CACHE_DURATION"     "1"
                 "FAKETIME_DONT_FAKE_MONOTONIC" "1"}
            env-str (str/join " " (map (fn [[k v]] (str k "=" v)) env))]
        (c/exec :sh :-c (str "cd /tmp && setsid env " env-str
                             " /opt/java/openjdk/bin/java --sun-misc-unsafe-memory-access=allow -Xmx" (:node-heap test)
                             " -jar " jar " server >> " logfile " 2>&1 < /dev/null &"))))
    [:started node]))

(defn kill! [node]
  (signal! :-9)
  [:killed node])

(defn leave!
  "SIGTERM: the node hands over leadership, asks to be removed, waits for the removal to
  commit, then exits (after the leave timeout at the latest, if it can't reach a leader)."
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

(defn cpu-ticks
  "CPU time the server process has used, in clock ticks (100 a second)."
  []
  (let [pid (str/trim (c/exec :pgrep :-f process-pattern))
        fields (str/split (c/exec :cat (str "/proc/" pid "/stat")) #" ")]
    (+ (parse-long (nth fields 13)) (parse-long (nth fields 14)))))

(defn check-idle!
  "Fails setup if the server burns CPU with nothing to do: a broken preload (libfaketime's
  pthread wrappers once made it spin six cores) loads the machine and skews every timing."
  [node]
  (let [before (cpu-ticks)
        _ (Thread/sleep 5000)
        used (- (cpu-ticks) before)]
    (info node "used" used "CPU ticks in 5 s at rest")
    (when (> used 250)
      (throw (ex-info (str node " used " used " CPU ticks in 5 s at rest (over half a core)") {})))))

(defn save-final-state!
  "Saves the local node's metrics and status (transport drops and rejections, elections,
  compactions) next to its log."
  []
  (c/exec :sh :-c (str "curl -s -m 5 localhost:7002/metrics > " metrics-file " || true"))
  (c/exec :sh :-c (str "/opt/java/openjdk/bin/java --sun-misc-unsafe-memory-access=allow -jar " jar
                       " status --plaintext --node localhost:7001 > " status-file " 2>&1 || true")))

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
      (info node "is a member")
      (check-idle! node))
    (teardown! [_ test node]
      (kill! node)
      (c/su (c/exec :rm :-f faketime-file)))

    db/LogFiles
    (log-files [_ test node]
      ;; Normally saved by the last phase, which stops the servers; this covers a run that
      ;; ended early with them still up.
      (when (running?) (save-final-state!))
      [logfile metrics-file status-file])))

;; endregion

;; region Talking to nodes

(def error-key
  (Metadata$Key/of "raftcache-error-bin" (ProtoUtils/metadataMarshaller (ErrorDetail/getDefaultInstance))))

(defn error-detail [^StatusRuntimeException e]
  (some-> (.getTrailers e) (.get error-key)))

(defn with-channel
  "Calls (f channel) on a fresh plaintext channel to node's client port."
  [node f]
  (let [ch (-> (ManagedChannelBuilder/forTarget (str (name node) ":7001")) (.usePlaintext) (.build))]
    (try (f ch)
         (finally (.shutdownNow ch)))))

(defn node-status
  "A node's admin Status, with its state digest, as a map; {:error ...} if it didn't answer."
  [node]
  (try
    (with-channel node
      (fn [ch]
        (let [s (.status (-> (AdminGrpc/newBlockingStub ch) (.withDeadlineAfter 5000 TimeUnit/MILLISECONDS))
                         (-> (StatusRequest/newBuilder) (.setIncludeStateDigest true) (.build)))]
          {:node    node
           :id      (.getNodeId s)
           :state   (.getState s)
           :applied (.getAppliedIndex s)
           :digest  (.formatHex (HexFormat/of) (.toByteArray (.getStateDigest s)))})))
    (catch Exception e {:node node :error (.getMessage e)})))

(defn leader-name
  "The current leader's node name, as some node's Topology reports it, or nil."
  [test]
  (some (fn [node]
          (try
            (with-channel node
              (fn [ch]
                (let [t (.topology (-> (CacheGrpc/newBlockingStub ch) (.withDeadlineAfter 1000 TimeUnit/MILLISECONDS))
                                   (TopologyRequest/getDefaultInstance))
                      id (.getLeaderId t)]
                  (when-not (str/blank? id) (first (str/split id #"#"))))))
            (catch Exception _ nil)))
        (shuffle (:nodes test))))

(defn one-incarnation-each?
  "Whether some node reports a leader and exactly one member per node name, every node in it:
  every restarted node has replaced its old incarnation."
  [test]
  (some (fn [node]
          (try
            (with-channel node
              (fn [ch]
                (let [m (.members (-> (AdminGrpc/newBlockingStub ch) (.withDeadlineAfter 2000 TimeUnit/MILLISECONDS))
                                  (MembersRequest/getDefaultInstance))
                      ids (map #(.getId %) (.getMembersList m))
                      names (map #(first (str/split % #"#")) ids)]
                  (and (not (str/blank? (.getLeaderId m)))
                       (= (count ids) (count (set names)))
                       (= (set names) (set (map name (:nodes test))))))))
            (catch Exception _ false)))
        (:nodes test)))

(defn await!
  "Polls (pred) every half second for up to secs seconds; returns whether it held."
  [secs pred]
  (loop [i 0]
    (cond (pred) true
          (>= i (* 2 secs)) false
          :else (do (Thread/sleep 500) (recur (inc i))))))

;; endregion

;; region The client

(def absent
  "What a read of a key with no value returns, in the history and the model."
  -1)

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

(defn value-of
  "The number a Get returned, or `absent`."
  [get-response]
  (if (.getFound get-response)
    (parse-long (.toStringUtf8 (.getValue get-response)))
    absent))

(defn session!
  "A write session, registered on first use (and again after one expires): retried writes
  would apply at most once."
  [client]
  (when (zero? @(:session client))
    (reset! (:session client)
            (.getSessionId (call client #(.registerSession % (RegisterSessionRequest/getDefaultInstance)))))
    (reset! (:seq client) 0))
  @(:session client))

(defn write-session [client]
  (let [session (session! client)]
    (-> (WriteSession/newBuilder) (.setSessionId session) (.setSequence (swap! (:seq client) inc)))))

(defn expired!
  "Drops the client's session if the response says the cluster expired it; returns r."
  [client r]
  (when (.hasSessionExpired r)
    (reset! (:session client) 0))
  r)

(defn put!
  "Puts value at key; with :if-version, only if the key's version is that (0: only if absent);
  with :ttl-ms, the entry expires that long after the leader accepts it."
  [client key value {:keys [if-version ttl-ms]}]
  (let [req (cond-> (-> (PutRequest/newBuilder)
                        (.setSession (write-session client))
                        (.setKey key)
                        (.setValue (if (instance? ByteString value) value (ByteString/copyFromUtf8 (str value)))))
              if-version (.setIfVersion if-version)
              ttl-ms (.setTtlMs ttl-ms))]
    (expired! client (call client #(.put % (.build req))))))

(defn delete!
  "Deletes key; with if-version, only if the key's version is that."
  [client key if-version]
  (let [req (cond-> (-> (DeleteRequest/newBuilder)
                        (.setSession (write-session client))
                        (.setKey key))
              if-version (.setIfVersion if-version))]
    (expired! client (call client #(.delete % (.build req))))))

(defn written
  "Completes a write op from a PutResponse."
  [op r]
  (cond (.hasWritten r) (assoc op :type :ok)
        (.hasConditionFailed r) (assoc op :type :fail :error :changed-since-read)
        :else (assoc op :type :info :error (str/trim (str r)))))

(defn deleted
  "Completes a delete op from a DeleteResponse."
  [op r]
  (cond (.hasDeleted r) (assoc op :type :ok)
        (.hasConditionFailed r) (assoc op :type :fail :error :changed-since-read)
        :else (assoc op :type :info :error (str/trim (str r)))))

(defn with-retries
  "Calls (f), retrying failed calls for up to a minute."
  [f]
  (loop [i 0]
    (let [r (try {:ok (f)} (catch StatusRuntimeException e (if (< i 120) ::retry (throw e))))]
      (if (= ::retry r)
        (do (Thread/sleep 500) (recur (inc i)))
        (:ok r)))))

;; Numbers for the lost-writes workload's keys. Jepsen calls generator functions speculatively,
;; so many numbers are drawn and never used: the client records the ones it actually tried.
(def added (atom -1))
(def tried (atom #{}))

(defn read-all
  "Reads back every key the lost-writes workload tried to add, in parallel chunks: the numbers
  present, and any that held some other value."
  [client]
  (let [one (fn [acc i]
              (let [v (value-of (with-retries #(get-key client (str "s" i))))]
                (cond (= v absent) acc
                      (= v i) (update acc :present conj i)
                      :else (update acc :wrong conj [i v]))))
        chunks (partition-all 1000 (sort @tried))
        parts (doall (pmap (fn [chunk] (reduce one {:present [] :wrong []} chunk))
                           chunks))]
    {:present (into (sorted-set) (mapcat :present parts))
     :wrong   (vec (mapcat :wrong parts))}))

(defn converge
  "Waits for every node to be a member at the same applied index, then compares their state
  digests. Clock ticks keep advancing the index, so it takes the nodes' statuses together until
  they line up."
  [test]
  (loop [i 0]
    (let [ss (doall (pmap node-status (:nodes test)))
          applied (set (map :applied ss))]
      (cond (and (every? #(= "MEMBER" (:state %)) ss) (= 1 (count applied)))
            {:identical? (apply = (map :digest ss)), :applied (first applied), :nodes ss}

            (>= i 240) {:identical? :unknown, :nodes ss}

            :else (do (Thread/sleep 250) (recur (inc i)))))))

;; The hammer workload: load far beyond what Knossos could check, each client on keys only it
;; touches, so it knows what every key must hold and checks each answer on the spot. A history
;; op is one burst of many requests, and records only counts and any mismatches.

(def hammer-slots
  "Keys each hammer client cycles through."
  200)

(def hammer-ttl-ms
  "Every hammer write expires after this, so keys a client gives up on don't pile up."
  600000)

(def hammer-ids (atom 0))

(defn hammer-key [id slot generation]
  (str "h" id "." slot "." generation))

(defn hammer-value
  "Random bytes, 1 to max-bytes of them: a corrupted value can't match by chance."
  [max-bytes]
  (let [b (byte-array (inc (rand-int max-bytes)))]
    (.nextBytes (java.util.concurrent.ThreadLocalRandom/current) b)
    (ByteString/copyFrom b)))

(defn hammer-burst
  "Sends requests back to back for burst-ms: reads, puts, compare-and-set puts on the version
  last written, and deletes conditional on it, each on one of this client's keys. Every answer
  must match what this client last wrote there: the same bytes at the same version, or absent.
  A write whose outcome is unknown retires its key (a new generation takes the slot), since it
  may still apply later; so does a key old enough that its TTL may be running out."
  [client {:keys [burst-ms max-bytes]}]
  (let [st (:hammer client)
        id (:id @st)
        until (+ (System/nanoTime) (* burst-ms 1000000))
        stats (atom {:reads 0 :puts 0 :cas 0 :deletes 0 :failed 0 :retired 0 :mismatches []})
        bump! (fn [k] (swap! stats update k inc))
        mismatch! (fn [m] (swap! stats update :mismatches #(if (< (count %) 20) (conj % m) %)))]
    (loop []
      (when (< (System/nanoTime) until)
        (let [slot (rand-int hammer-slots)
              s (get-in @st [:slots slot] {:gen 0 :value nil :version 0})
              k (hammer-key id slot (:gen s))
              now (System/nanoTime)
              save! (fn [s'] (swap! st assoc-in [:slots slot] (merge s s')))
              retire! (fn [] (bump! :retired) (save! {:gen (inc (:gen s)) :value nil :version 0 :at nil}))
              written! (fn [v r] (save! {:value v :version (.getVersion (.getWritten r)) :at now}))
              p (rand)]
          (if (and (:at s) (> (- now (:at s)) (* 1000000 (- hammer-ttl-ms 30000))))
            (retire!)
            (try
              (cond
                (< p 0.4)
                (let [r (get-key client k)
                      got (when (.getFound r) (.getValue r))
                      got-version (if got (.getVersion r) 0)]
                  (bump! :reads)
                  (when-not (and (= got (:value s)) (= got-version (:version s)))
                    (mismatch! {:op :read :key k
                                :expected-version (:version s) :got-version got-version
                                :expected-bytes (some-> ^ByteString (:value s) .size)
                                :got-bytes (some-> ^ByteString got .size)
                                :same-bytes? (= got (:value s))})))

                (< p 0.7)
                (let [v (hammer-value max-bytes)
                      r (put! client k v {:ttl-ms hammer-ttl-ms})]
                  (bump! :puts)
                  (if (.hasWritten r) (written! v r) (retire!)))

                (< p 0.9)
                (let [v (hammer-value max-bytes)
                      r (put! client k v {:ttl-ms hammer-ttl-ms :if-version (:version s)})]
                  (bump! :cas)
                  (cond (.hasWritten r) (written! v r)
                        (.hasConditionFailed r)
                        (do (mismatch! {:op :cas :key k :expected-version (:version s)
                                        :current-version (.getCurrentVersion (.getConditionFailed r))})
                            (retire!))
                        :else (retire!)))

                :else
                (let [r (delete! client k (when (:value s) (:version s)))]
                  (bump! :deletes)
                  (cond (.hasDeleted r)
                        (do (when (not= (.getExisted (.getDeleted r)) (some? (:value s)))
                              (mismatch! {:op :delete :key k :expected-version (:version s)
                                          :existed (.getExisted (.getDeleted r))}))
                            (save! {:value nil :version 0 :at nil}))
                        (.hasConditionFailed r)
                        (do (mismatch! {:op :delete :key k :expected-version (:version s)
                                        :current-version (.getCurrentVersion (.getConditionFailed r))})
                            (retire!))
                        :else (retire!))))
              (catch StatusRuntimeException e
                (bump! :failed)
                (swap! stats update-in [:failures (str (.getCode (.getStatus e))
                                                       (some->> (error-detail e) (.getCode) (str "/")))]
                       (fnil inc 0))
                ;; A node that's down refuses at once: don't spin on it.
                (Thread/sleep 20)
                ;; A failed read changes nothing. A write that may have applied retires the key.
                (when (and (>= p 0.4)
                           (not (contains? definitely-not-applied (some-> (error-detail e) (.getCode))))
                           (not (never-sent? e)))
                  (retire!))))))
        (recur)))
    @stats))

(defrecord Client [node channels session seq]
  client/Client
  (open! [this test node]
    (assoc this :node node :channels (atom {}) :session (atom 0) :seq (atom 0)
                :hammer (atom {:id (swap! hammer-ids inc) :slots {}})))

  (setup! [this test])

  (invoke! [this test op]
    (let [[k v] (when (map-entry? (:value op)) (:value op))]
      (try
        (case (:f op)
          ;; The register workload, on keys k0, k1, ...
          :read (assoc op :type :ok :value (independent/tuple k (value-of (get-key this (str "k" k)))))

          :write (written op (put! this (str "k" k) v {}))

          :delete (deleted op (delete! this (str "k" k) nil))

          ;; Compare-and-set on values, from a linearizable read and a put conditional on the
          ;; version read: it succeeds only if the key wasn't written in between, and so still
          ;; held the value read. Expecting `absent` puts only if the key is absent (version 0).
          :cas (let [[old new] v
                     current (get-key this (str "k" k))]
                 (if (= old (value-of current))
                   (written op (put! this (str "k" k) new {:if-version (if (.getFound current) (.getVersion current) 0)}))
                   (assoc op :type :fail :error :value-mismatch)))

          ;; Deletes the key if it holds v: a delete conditional on the version read.
          :cas-delete (let [current (get-key this (str "k" k))]
                        (if (and (.getFound current) (= v (value-of current)))
                          (deleted op (delete! this (str "k" k) (.getVersion current)))
                          (assoc op :type :fail :error :value-mismatch)))

          ;; The TTL workload: key tK holds K for ttl-ms.
          :ttl-write (written op (put! this (str "t" k) k {:ttl-ms v}))

          :ttl-read (assoc op :type :ok :value (independent/tuple k (value-of (get-key this (str "t" k)))))

          ;; The lost-writes workload: key sN holds N, forever.
          :add (do (swap! tried conj (:value op))
                   (written op (put! this (str "s" (:value op)) (:value op) {})))

          :read-all (assoc op :type :ok :value (read-all this))

          :converge (assoc op :type :ok :value (converge test))

          :hammer (assoc op :type :ok :value (hammer-burst this {:burst-ms  (:hammer-burst-ms test)
                                                                 :max-bytes (:hammer-max-bytes test)})))
        (catch StatusRuntimeException e
          (let [code (.getCode (.getStatus e))
                d (some-> (error-detail e) (.getCode))
                error (str code (when d (str "/" d)))]
            (cond (#{:read :ttl-read :read-all :converge} (:f op)) (assoc op :type :fail :error error)
                  (contains? definitely-not-applied d) (assoc op :type :fail :error error)
                  (never-sent? e) (assoc op :type :fail :error (str error "/not-sent"))
                  :else (assoc op :type :info :error error)))))))

  (teardown! [this test])

  (close! [this test]
    (doseq [^ManagedChannel ch (vals @channels)]
      (.shutdownNow ch))))

;; endregion

;; region The nemesis

(def faults
  "Each fault by the name --faults uses, and the slot it takes: at most one fault per slot at a
  time, so one heal undoes the slot."
  {:start-partition :net    ; random halves
   :ring            :net    ; every node sees a majority, but no two see the same one
   :bridge          :net    ; two halves, and one node that sees both
   :isolate-leader  :net    ; the leader cut off both ways
   :leader-deaf     :net    ; the leader drops what the others send it
   :leader-mute     :net    ; the others drop what the leader sends
   :packet          :packet ; delay, loss, duplication, reordering, corruption, a slow link
   :pause           :pause  ; SIGSTOP one node
   :pause-leader    :pause  ; ... the leader, which wakes with reads queued behind it
   :pause-majority  :pause  ; ... a majority: no progress until they wake
   :bump-clock      :clock  ; some nodes' wall clocks jump an hour to a day, either way
   :kill            :crash  ; kill -9 up to a minority; restarts are new incarnations
   :leave           :crash}) ; SIGTERM up to a minority: they leave, then rejoin

(def heals
  "Each slot's heal, in the order an episode ends: the network first, so restarted nodes can
  join."
  [[:net :heal-network] [:packet :stop-packet] [:pause :resume] [:clock :reset-clock] [:crash :restart]])

(defn minority [test]
  (quot (dec (count (:nodes test))) 2))

(def packet-behaviors
  "tc-netem settings for the packet fault; each start takes a random non-empty subset."
  {:delay     {:time :30ms :jitter :20ms :correlation :25% :distribution :normal}
   :loss      {:percent :10% :correlation :25%}
   :duplicate {:percent :10% :correlation :25%}
   :reorder   {:percent :20% :correlation :50%}
   :corrupt   {:percent :5% :correlation :25%}
   :rate      {:rate :1mbit}})

(defn grudge
  "Who drops whose packets ({node #{senders}}) for a network fault, or nil if it needs a leader
  and there is none."
  [test f]
  (let [nodes (:nodes test)
        others (fn [l] (set (remove #{l} nodes)))]
    (case f
      :start-partition (nemesis/complete-grudge (nemesis/bisect (shuffle nodes)))
      :ring (nemesis/majorities-ring nodes)
      :bridge (nemesis/bridge (shuffle nodes))
      :isolate-leader (when-let [l (leader-name test)] (nemesis/complete-grudge [[l] (others l)]))
      :leader-deaf (when-let [l (leader-name test)] {l (others l)})
      :leader-mute (when-let [l (leader-name test)] (into {} (map (fn [n] [n #{l}]) (others l)))))))

(defn on!
  "Runs (f node) on each of nodes, in parallel."
  [test nodes f]
  (when (seq nodes)
    (c/on-nodes test nodes (fn [_ node] (f node)))))

(defn raftcache-nemesis
  "Starts and heals the faults above. Crashed and paused nodes are tracked so a crash never
  takes down more than a minority, and nothing is both paused and crashed."
  []
  (let [down (atom #{})
        paused (atom #{})]
    (reify nemesis/Nemesis
      (setup! [this test]
        (net/heal! (:net test) test)
        (net/shape! (:net test) test nil nil)
        this)

      (invoke! [this test op]
        (let [nodes (:nodes test)
              f (:f op)]
          (assoc op :value
            (case f
              (:start-partition :ring :bridge :isolate-leader :leader-deaf :leader-mute)
              (if-let [g (grudge test f)]
                (do (net/drop-all! test g) g)
                :no-leader)

              :heal-network (do (net/heal! (:net test) test) :healed)

              :packet (let [targets (take (inc (rand-int (max 1 (minority test)))) (shuffle nodes))
                            behaviors (into {} (take (inc (rand-int (count packet-behaviors))) (shuffle (seq packet-behaviors))))]
                        (net/shape! (:net test) test targets behaviors)
                        {:targets targets :behaviors (keys behaviors)})

              :stop-packet (do (net/shape! (:net test) test nil nil) :stopped)

              (:pause :pause-leader :pause-majority)
              (let [up (remove @down nodes)
                    targets (case f
                              :pause [(rand-nth up)]
                              :pause-leader [(or (some (set up) [(leader-name test)]) (rand-nth up))]
                              :pause-majority (take (inc (minority test)) (shuffle up)))]
                (on! test targets (fn [_] (signal! :-STOP)))
                (swap! paused into targets)
                targets)

              :resume (let [targets @paused]
                        (on! test targets (fn [_] (signal! :-CONT)))
                        (reset! paused #{})
                        targets)

              :bump-clock (let [targets (take (inc (rand-int (count nodes))) (shuffle nodes))]
                            (into {} (on! test targets
                                          (fn [_]
                                            (let [secs (* (rand-nth [-1 1]) (+ 3600 (rand-int 86400)))]
                                              (c/su (c/exec :echo (format "%+d" secs) :> faketime-file))
                                              secs)))))

              ;; The end of the test: Jepsen writes the whole history before tearing the
              ;; nodes down, and seven running servers can leave too little memory for that.
              :stop-all (do (on! test nodes (fn [node] (c/su (save-final-state!) (kill! node))))
                            :stopped)

              :reset-clock (do (on! test nodes (fn [_] (c/su (c/exec :echo "+0" :> faketime-file))))
                               :reset)

              (:kill :leave)
              (let [room (- (minority test) (count @down))
                    up (remove (into @down @paused) nodes)
                    targets (take (inc (rand-int (max 1 room))) (shuffle up))]
                (if (and (pos? room) (seq targets))
                  (do (on! test targets (if (= :kill f) kill! leave!))
                      (swap! down into targets)
                      targets)
                  :none-to-spare))

              ;; Restart the crashed nodes, then wait for each to be a member and for every old
              ;; incarnation to be replaced, so the next crash starts from a whole cluster.
              :restart (let [targets @down]
                         (on! test targets (fn [node] (start! test node)))
                         (let [joined (await! 120 #(every? (fn [n] (= "MEMBER" (:state (node-status n)))) targets))
                               settled (await! 60 #(one-incarnation-each? test))]
                           (reset! down #{})
                           (when-not (and joined settled)
                             (warn "after restarting" targets "joined:" joined "settled:" settled))
                           {:restarted targets :joined joined :settled settled}))))))

      (teardown! [this test]
        (net/heal! (:net test) test)
        (net/shape! (:net test) test nil nil)))))

(defn episode
  "Up to max-faults faults of different slots, started a random few seconds apart, held for
  interval seconds, healed, then interval seconds of quiet."
  [{:keys [faults-enabled max-faults interval]}]
  (let [by-slot (group-by faults faults-enabled)
        slots (take (inc (rand-int max-faults)) (shuffle (keys by-slot)))]
    (concat (mapcat (fn [slot] [{:type :info :f (rand-nth (by-slot slot))}
                                (gen/sleep (rand-int (inc (quot interval 2))))])
                    slots)
            [(gen/sleep interval)]
            (for [[slot heal] heals :when (some #{slot} slots)] {:type :info :f heal})
            [(gen/sleep interval)])))

(defn nemesis-gen [opts]
  (mapcat (fn [_] (episode opts)) (range)))

(def heal-all
  (map (fn [[_ heal]] {:type :info :f heal}) heals))

;; endregion

;; region The checkers

(defrecord Register [value]
  Model
  (step [r op]
    (let [v (:value op)]
      (case (:f op)
        :read (if (or (nil? v) (= value v)) r (model/inconsistent (str "can't read " v " from " value)))
        :write (Register. v)
        :delete (Register. absent)
        :cas (let [[old new] v]
               (if (= old value) (Register. new) (model/inconsistent (str "can't cas " old "->" new " on " value))))
        :cas-delete (if (= v value) (Register. absent) (model/inconsistent (str "can't delete " v " from " value)))))))

(defn only
  "Checks just the ops with these :fs."
  [fs chk]
  (reify checker/Checker
    (check [_ test history opts]
      (checker/check chk test (h/filter-f fs history) opts))))

(defn in-turn
  "Like checker/compose, but runs the checkers one at a time. A long history is millions of
  ops, and checking it with every checker at once runs the control node out of memory."
  [checkers]
  (reify checker/Checker
    (check [_ test history opts]
      (let [results (into {} (for [[k chk] checkers]
                               (do (info "Checking" k)
                                   [k (checker/check-safe chk test history opts)])))]
        (assoc results :valid? (checker/merge-valid (map :valid? (vals results))))))))

(defn independent-in-batches
  "Like independent/checker, but splits the history batch-size keys at a time, and keeps (and
  writes under independent/) only the failing keys' results. An 8-hour run has about 56,000
  register keys: splitting them all at once runs the control node out of memory, and writing two
  files for each one is slow. One pass over the stored history takes seconds."
  [batch-size chk]
  (reify checker/Checker
    (check [_ test history opts]
      (let [ks (sort (into #{} (comp (map :value) (filter some?) (map key)) history))
            check-key (fn [[k h]]
                        (let [subdir (concat (:subdirectory opts) ["independent" k])
                              r (checker/check-safe chk test h {:subdirectory subdir :history-key k})]
                          (when-not (true? (:valid? r))
                            (store/with-out-file test [subdir "results.edn"] (pprint r))
                            (store/with-out-file test [subdir "history.edn"] (util/print-history prn h)))
                          [k r]))
            failures (reduce
                       (fn [failures batch]
                         (info "Checking register keys" (first batch) "to" (last batch) "of" (count ks))
                         (let [in? (set batch)
                               shs (independent/subhistories
                                     batch (h/filter (fn [op] (some-> (:value op) key in?)) history))]
                           (into failures (remove (comp true? :valid? second))
                                 (bounded-pmap check-key shs))))
                       (sorted-map)
                       (partition-all batch-size ks))]
        {:valid?        (checker/merge-valid (cons true (map :valid? (vals failures))))
         :keys          (count ks)
         :failure-count (count failures)
         :failures      (into (sorted-map) (take 10 failures))}))))

;; Above this, the latency graphs and the registers' HTML timelines are left out: they hold the
;; whole history in memory and add nothing to whether the run passed.
(def graphs-limit-s 3600)

(defn pairs
  "Each completed op with its invocation, from a history of client ops."
  [history]
  (loop [ops (seq history), pending {}, out []]
    (if-let [op (first ops)]
      (if (= :invoke (:type op))
        (recur (next ops) (assoc pending (:process op) op) out)
        (recur (next ops) (dissoc pending (:process op)) (conj out [(pending (:process op)) op])))
      out)))

(defn ttl-checker
  "No key may read as absent after its write was acknowledged and before its TTL ran out
  (counted from the write's invocation, less slack-ms: replicated time never runs ahead of real
  time by more than a deposed leader's stamps). A key never holds a value it wasn't given. Keys
  still present well after their TTL are counted, not failed: time without a leader doesn't
  count, so an outage legitimately extends TTLs."
  [ttl-ms slack-ms]
  (reify checker/Checker
    (check [_ test history opts]
      (let [ps (pairs history)
            ms #(long (/ % 1e6))
            writes (into {} (for [[inv done] ps :when (and (= :ttl-write (:f done)) (= :ok (:type done)))]
                              [(key (:value done)) {:invoked (:time inv) :acked (:time done)}]))
            reads (for [[inv done] ps :when (and (= :ttl-read (:f done)) (= :ok (:type done)))]
                    {:key (key (:value done)) :value (val (:value done)) :invoked (:time inv) :done (:time done)})
            early (filter (fn [{k :key :keys [value invoked done]}]
                            (when-let [w (writes k)]
                              (and (= absent value)
                                   (> invoked (:acked w))
                                   (< done (+ (:invoked w) (* 1e6 (- ttl-ms slack-ms)))))))
                          reads)
            wrong (filter (fn [{k :key v :value}] (not (#{absent k} v))) reads)
            late (filter (fn [{k :key :keys [value invoked]}]
                           (when-let [w (writes k)]
                             (and (not= absent value) (> invoked (+ (:invoked w) (* 1e6 (+ ttl-ms 2000)))))))
                         reads)
            show (fn [rs] (vec (for [{k :key :keys [value invoked done]} (take 10 rs)
                                     :let [w (writes k)]]
                                 {:key k :value value
                                  :ms-after-write-invoked (some-> w :invoked (#(ms (- done %))))})))]
        {:valid?        (and (empty? early) (empty? wrong) (seq writes) (seq reads) true)
         :acked-writes  (count writes)
         :reads         (count reads)
         :early-count   (count early)
         :early         (show early)
         :wrong         (show wrong)
         :late-count    (count late)}))))

(defn lost-writes-checker
  "Every acknowledged add must be present in the final read-all, holding its own number, and
  nothing that wasn't added may be."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [adds (h/filter-f :add history)
            attempted (set (map :value (h/invokes adds)))
            acked (set (map :value (h/oks adds)))
            final (first (map :value (h/oks (h/filter-f :read-all history))))]
        (if-not final
          {:valid? :unknown :error "the final read-all never succeeded"}
          (let [present (:present final)
                lost (sort (remove present acked))
                unexpected (sort (remove attempted present))]
            {:valid?       (and (empty? lost) (empty? unexpected) (empty? (:wrong final)) (seq acked) true)
             :attempted    (count attempted)
             :acknowledged (count acked)
             :present      (count present)
             :recovered    (count (remove acked present))
             :lost-count   (count lost)
             :lost         (vec (take 50 lost))
             :unexpected   (vec (take 50 unexpected))
             :wrong        (vec (take 50 (:wrong final)))}))))))

(defn crash-checker
  "No client or nemesis op may crash: a crash is a bug in this test, and it hides what the op
  would have checked."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (let [crashed (filter :exception history)]
        {:valid? (empty? crashed)
         :count  (count crashed)
         :by-f   (frequencies (map :f crashed))
         :first  (some-> (first crashed) (select-keys [:process :f :value :error]))}))))

;; Sums the hammer bursts. Any mismatch fails: a read that didn't return the client's own last
;; write (bytes and version), or a conditional write or delete refused at the version it last
;; wrote.
(defn hammer-checker
  [threads]
  (reify checker/Checker
    (check [_ test history opts]
      (let [bursts (map :value (h/oks (h/filter-f :hammer history)))
            totals (reduce (fn [acc b] (merge-with (fn [x y] (if (map? x) (merge-with + x y) (+ x y)))
                                                   acc (dissoc b :mismatches)))
                           {:reads 0 :puts 0 :cas 0 :deletes 0 :failed 0 :retired 0 :failures {}}
                           bursts)
            mismatches (mapcat :mismatches bursts)
            requests (+ (:reads totals) (:puts totals) (:cas totals) (:deletes totals))]
        (merge totals
               {:valid?           (if (zero? threads) true (and (empty? mismatches) (pos? requests)))
                :bursts           (count bursts)
                :requests         requests
                :mismatch-count   (count mismatches)
                :mismatches       (vec (take 50 mismatches))})))))

(defn convergence-checker
  "At rest, the replicas' state digests at one applied index are identical."
  []
  (reify checker/Checker
    (check [_ test history opts]
      (if-let [r (first (map :value (h/oks (h/filter-f :converge history))))]
        {:valid? (:identical? r)
         :applied (:applied r)
         :nodes (mapv #(select-keys % [:id :state :applied :digest :error]) (:nodes r))}
        {:valid? :unknown :error "the convergence check never ran"}))))

;; endregion

;; region The test

(defn r [_ _] {:type :invoke, :f :read, :value nil})
(defn w [_ _] {:type :invoke, :f :write, :value (rand-int 5)})
(defn d [_ _] {:type :invoke, :f :delete, :value nil})
(defn cas [_ _] {:type :invoke, :f :cas, :value [(rand-nth (range absent 5)) (rand-int 5)]})
(defn cas-d [_ _] {:type :invoke, :f :cas-delete, :value (rand-int 5)})

(def ttl-threads 3)
(def lost-writes-threads 2)

(defn workloads
  "The client generator: --hammer-threads on hammer bursts, ttl-threads on the TTL workload,
  lost-writes-threads adding keys, and the rest on registers."
  [opts]
  (let [ttl-ms (:ttl-ms opts)
        hammer (when (pos? (:hammer-threads opts))
                 [(:hammer-threads opts) (repeat {:type :invoke :f :hammer})])
        ttl (independent/concurrent-generator
              1 (range)
              (fn [_] [{:type :invoke :f :ttl-write :value ttl-ms}
                       (->> (repeat {:type :invoke :f :ttl-read})
                            (gen/stagger 0.2)
                            (gen/time-limit (/ (+ ttl-ms 3000) 1000.0)))]))
        adds (->> (fn [_ _] {:type :invoke :f :add :value (swap! added inc)})
                  (gen/stagger (/ (:add-rate opts))))
        registers (independent/concurrent-generator
                    (:per-key-concurrency opts) (range)
                    (fn [_] (->> (gen/mix [r r w w d cas cas cas-d])
                                 (gen/stagger (/ (:rate opts)))
                                 (gen/limit (:ops-per-key opts)))))]
    (apply gen/reserve (concat hammer [ttl-threads ttl lost-writes-threads adds registers]))))

(defn raftcache-test [opts]
  (reset! added -1)
  (reset! tried #{})
  (merge tests/noop-test
         opts
         {:name        "raftcache"
          :os          os/noop
          :db          (db)
          :client      (map->Client {})
          :nemesis     (raftcache-nemesis)
          ;; Two groups of register clients, plus the other workloads' threads.
          :concurrency (+ (* 2 (:per-key-concurrency opts)) ttl-threads lost-writes-threads
                          (:hammer-threads opts))
          :checker     (let [graphs? (<= (:time-limit opts) graphs-limit-s)
                             linear (checker/linearizable {:model (->Register absent) :algorithm :linear})]
                         (in-turn
                           (concat
                             (when graphs? [[:perf (checker/perf)]])
                             [[:exceptions  (checker/unhandled-exceptions)]
                              [:crashes     (crash-checker)]
                              [:registers   (only #{:read :write :delete :cas :cas-delete}
                                                  (independent-in-batches 2000
                                                    (if graphs?
                                                      (checker/compose {:linear linear :timeline (timeline/html)})
                                                      (checker/compose {:linear linear}))))]
                              [:ttl         (only #{:ttl-write :ttl-read} (ttl-checker (:ttl-ms opts) 1000))]
                              [:lost-writes (lost-writes-checker)]
                              [:hammer      (hammer-checker (:hammer-threads opts))]
                              [:convergence (convergence-checker)]])))
          :generator   (gen/phases
                         (->> (workloads opts)
                              (gen/nemesis (nemesis-gen {:faults-enabled (:faults opts)
                                                         :max-faults     (:max-faults opts)
                                                         :interval       (:nemesis-interval opts)}))
                              (gen/time-limit (:time-limit opts)))
                         (gen/log "Healing every fault")
                         (gen/nemesis heal-all)
                         (gen/log "Letting the cluster settle")
                         (gen/sleep 20)
                         (gen/log "Reading back every added key")
                         (gen/clients {:type :invoke :f :read-all})
                         (gen/log "Comparing the replicas")
                         (gen/clients {:type :invoke :f :converge})
                         (gen/log "Stopping the servers, leaving their memory to the analysis")
                         (gen/nemesis {:type :info :f :stop-all}))}))

(def opt-spec
  [[nil "--rate HZ" (str "Register requests per second on each key, across its clients. Races between a "
                         "compare-and-set's read and its put need contention: at 20, a run with "
                         "IGNORE_VERSION_CHECK could pass")
    :default 100 :parse-fn parse-double]
   [nil "--add-rate HZ" "Keys per second the lost-writes workload adds" :default 20 :parse-fn parse-double]
   [nil "--hammer-threads N" (str "Clients sending unrecorded bursts of requests to keys of their own, each "
                                  "answer checked on the spot: load beyond what Knossos can check")
    :default 0 :parse-fn parse-long :validate [#(>= % 0) "must not be negative"]]
   [nil "--hammer-burst-ms MS" "How long each hammer burst runs (one history op)" :default 1000
    :parse-fn parse-long :validate [pos? "must be positive"]]
   [nil "--hammer-max-bytes N" "Largest hammer value; sizes are random from 1 byte up" :default 4096
    :parse-fn parse-long :validate [pos? "must be positive"]]
   [nil "--node-heap SIZE" "Each server's -Xmx" :default "512m"
    :validate [#(re-matches #"[0-9]+[mg]" %) "like 512m or 1g"]]
   [nil "--ops-per-key N" "Operations on each register key before moving on" :default 100 :parse-fn parse-long]
   [nil "--per-key-concurrency N" "Clients working on one register key at a time" :default 5 :parse-fn parse-long]
   [nil "--mutation NAME" (str "Run the servers with a deliberately reintroduced bug (a TestMutation or "
                              "CacheMutation), to check that this test catches it")
    :validate [#(re-matches #"[A-Z_]+" %) "must be a mutation's NAME"]]
   [nil "--faults LIST" (str "Comma-separated faults to inject (default all): "
                            (str/join ", " (map name (sort (keys faults)))))
    :default (set (keys faults))
    :parse-fn (fn [s] (set (map keyword (str/split s #","))))
    :validate [(fn [fs] (and (seq fs) (every? faults fs))) "unknown fault"]]
   [nil "--max-faults N" "Faults (of different kinds) overlapping at once" :default 3
    :parse-fn parse-long :validate [pos? "must be positive"]]
   [nil "--ttl-ms MS" "TTL of the TTL workload's keys" :default 4000
    :parse-fn parse-long :validate [#(>= % 2000) "must be at least 2000"]]
   [nil "--compact-every N" (str "Snapshot and drop the log every N applied entries (the server's default is "
                                 "10000; a small value runs compaction and snapshot installs under every fault)")
    :default 10000 :parse-fn parse-long :validate [pos? "must be positive"]]
   [nil "--nemesis-interval SECONDS" "How long faults are held, and the quiet between episodes" :default 8
    :parse-fn parse-long]])

(defn -main [& args]
  (cli/run! (merge (cli/single-test-cmd {:test-fn raftcache-test :opt-spec opt-spec})
                   (cli/serve-cmd))
            args))

;; endregion
