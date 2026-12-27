(ns raftcache.client
  "Jepsen client driver for RaftCache.

   Contract (design/JEPSEN.md §3):
     * `open!` NEVER throws; returns a fresh connection record per call.
     * `invoke!` returns only `:ok` results, or throws (worker converts to `:info`).
     * `close!` swallows all exceptions.
     * `setup!` flushes the cache (FLUSHALL, retry-on-backoff) so every key
       starts nil — the initial state the Register model assumes — then
       returns this.  `teardown!` returns this.

   The :fail hard constraint:
     `ClientWorker.open` returns {:type :fail ...} if open! throws.  open! here
     is (Client. (atom nil)) which cannot throw, so :fail is unreachable.
     invoke! retries with jittered backoff up to 30 s, then throws; the worker
     catch Throwable converts the throw to a legal :info op.

   Retry loop uses a `while` (no `recur`) because `recur` inside a `catch`
   clause is not tail-legal inside a `deftype` Java method."
  (:require [raftcache.codec :as codec]
            [jepsen.client  :as jc]))

;; Internal helpers

(defn- bootstrap-nodes
  "Build the java.util.List<NodeAddress> bootstrap list for 127.0.0.1:9101–9105."
  []
  (let [lst (java.util.ArrayList.)]
    (doseq [port [9101 9102 9103 9104 9105]]
      (.add lst (com.github.jocull.raftcache.lib.topology.NodeAddress. (str "127.0.0.1:" port))))
    lst))

(defn- transport-security
  "Transport security for the cluster under test, from the environment so the
   same harness drives a plaintext or a TLS+password cluster
   (docker-compose.jepsen.tls.yml): RAFT_TLS=true turns TLS on (self-signed
   certs are accepted by construction); RAFT_PASSWORD is the static password
   the nodes require in the handshake. Unset means the plaintext default."
  []
  (com.github.jocull.raftcache.lib.raft.middleware.TransportSecurity.
    (= "true" (System/getenv "RAFT_TLS"))
    (System/getenv "RAFT_PASSWORD")
    nil
    nil))

(defn- ensure-remote!
  "Lazily construct and cache a RemoteCacheClient in this connection's atom.
   Race-safe: if two threads both see nil, both construct; the loser closes its
   client and returns the winner's.  May throw — that is legal here because
   invoke! is the only caller, and the worker converts throws to :info."
  [this]
  (let [a (.-remote-atom this)
        r (deref a)]
    (if (nil? r)
      (let [client (com.github.jocull.raftcache.lib.cache.RemoteCacheClient.
                     (bootstrap-nodes)
                     com.github.jocull.raftcache.lib.cache.RemoteCacheClient/DEFAULT_REQUEST_TIMEOUT
                     (transport-security))
            winner (swap! a (fn [cur] (if (nil? cur) client cur)))]
        (when (not (identical? winner client))
          (try (.close client) (catch Exception _)))
        winner)
      r)))

(defn- do-op!
  "Execute a single attempt of `op` against `remote`. Returns an `:ok` op.
   May throw — the caller (invoke!) catches and retries."
  [remote op]
  (let [f  (:f op)
        tv (:value op)
        k  (key tv)
        v  (val tv)]
    (cond
      (= :write f)
      (do
        ;; IDEMPOTENCY (BUG-2, 2026-12-10): pass the op's token (generated once per
        ;; logical write by invoke!, see below) so a lost-ack retry of the SAME write
        ;; is suppressed by the state machine instead of re-applying at a later log
        ;; position. A nil token (do-op! called without one) keeps legacy behavior.
        (.join (.put remote (str k) (codec/put-data v) (:idempotency-token op)))
        (assoc op :type :ok :value (clojure.lang.MapEntry. k v)))

      (= :read f)
      (let [opt (.join (.get remote (str k)))]
        (if (.isEmpty opt)
          (assoc op :type :ok :value (clojure.lang.MapEntry. k nil))
          (assoc op :type :ok :value (clojure.lang.MapEntry. k (codec/get-value (.get opt))))))

      :else
      (throw (RuntimeException. (str "RaftCache: unknown f: " f))))))

(defn- flush-with-retry!
  "Flush the cache (FLUSHALL) with jittered backoff until it commits, or the
   deadline passes (then throw).  A completed flush implies the clear is
   majority-committed AND leader-applied (apply-then-ack), so the cache is
   empty on return.  Mirrors the invoke! retry discipline.  May throw — this is
   a setup-phase call (not part of the history), so throwing fails the test
   rather than silently proceeding with stale state."
  [remote]
  (let [deadline (+ (System/currentTimeMillis) 30000)
        done   (atom nil)
        fatal  (atom nil)]
    (while (and (nil? @done) (nil? @fatal) (<= (System/currentTimeMillis) deadline))
      (try
        (do
          (.join (.flush remote))
          (reset! done true))
        (catch InterruptedException ie
          (throw ie))
        (catch Exception e
          (if (<= (System/currentTimeMillis) deadline)
            (Thread/sleep (long (+ 20 (rand 80))))
            (reset! fatal e)))))
    (when (not (nil? @fatal))
      (throw (RuntimeException. "RaftCache: setup! flush exhausted retries" @fatal)))))

;; Client record

(deftype Client [remote-atom]
  jc/Client
  (setup! [this test]
    ;; Establish a clean, known initial state before the test.
    ;;
    ;; The Register model assumes every key starts at nil, but RaftCache
    ;; persists committed in-memory state across runs (the 5 containers stay
    ;; up between suites).  Without this, a run whose first op is a `read`
    ;; observes the previous run's final value → `nil≠<stale>` → RED.  FLUSHALL
    ;; is a Raft-committed, idempotent log entry, so calling it per-node past
    ;; the barrier (all 5 concurrent, no ops interleaving) linearizes into an
    ;; empty final state: the cache is genuinely clean before the generator
    ;; runs.  This is the standard Jepsen setup hook and does NOT weaken the
    ;; test — it only establishes the initial state the checker assumes.
    (flush-with-retry! (ensure-remote! this))
    this)
  (teardown! [this test] this)
  (open! [_ test node]
    ;; Must NEVER throw.  (Client. (atom nil)) cannot throw.
    (Client. (atom nil)))
  (invoke! [this test op]
    ;; IDEMPOTENCY (BUG-2, 2026-12-10): attach ONE idempotency token per logical
    ;; write, generated HERE — outside the retry loop below — so every attempt of
    ;; this op (same key+value) re-sends the SAME token. The state machine
    ;; suppresses a put whose token it has already applied, even if an intervening
    ;; write to the same key changed the state: this is what makes a lost-ack
    ;; retry converge instead of reverting the key past newer writes (the 2026-12-10
    ;; double-kill RED, key 3: write 244 retried after 743 re-served 244).
    ;;
    ;; This is a CORRECTNESS fix in the client harness, not a test weakening:
    ;; without it a write that the leader accepted but whose ack was lost is
    ;; applied TWICE as two distinct log entries, which no distributed cache may
    ;; do for one logical write. Reads carry no token: a read mutates no state —
    ;; the default read-index path resolves it by a quorum-confirmation round +
    ;; the leader's committed state (no log entry at all), and the opt-out
    ;; reads-via-Raft path's read entry mutates nothing either.
    (let [op       (if (= :write (:f op))
                     (assoc op :idempotency-token (str (java.util.UUID/randomUUID)))
                     op)
          deadline (+ (System/currentTimeMillis) 30000)
          done     (atom nil)
          fatal    (atom nil)]
      (while (and (nil? @done) (nil? @fatal) (<= (System/currentTimeMillis) deadline))
        (try
          (let [remote (ensure-remote! this)]
            (reset! done (do-op! remote op)))
          (catch InterruptedException ie
            (throw ie))
          (catch Exception e
            (if (<= (System/currentTimeMillis) deadline)
              (Thread/sleep (long (+ 20 (rand 80))))
              (reset! fatal e)))))
      (when (not (nil? @fatal))
        (throw (RuntimeException. (str "RaftCache: op exhausted retries: " (pr-str op)) @fatal)))
      @done))
  (close! [this test]
    (when-let [r (deref (.-remote-atom this))]
      (try (.close r) (catch Exception _)))))

;; The canonical client instance placed in :client of every suite map.
(def base (Client. (atom nil)))
