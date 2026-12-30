(ns raftcache.codec
  "Binary codec for RaftCache key-value data.

   Legacy mode (default): values are stored as 8-byte big-endian longs in a
   Java HashMap under the key \"v\".  This matches the shape of
   `KeyDataOutput.getData()`, which returns `Map<String, byte[]>`.

   Large-payload mode (`RAFT_JEPSEN_PAYLOAD_BYTES` > 8, read once at
   namespace load): the payload is padded to that many bytes. The first
   eight bytes still carry the long; the remainder is a filler pattern
   derived deterministically from the long, and `decode` verifies it — a
   corrupted, truncated, or wrong-length payload decodes to nil rather
   than silently passing as the right value. The Register model therefore
   still adjudicates the long, while every op moves 128 KB–1 MB through
   the real Raft/tiering path.")

;; NOTE: no primitive (`^long`) hints on defn signatures — the Clojure jar
;; compiler emits an `IFn$LO.invokePrim` dispatch for `^long`-hinted defns
;; that throws AbstractMethodError on both JDK 17 and 25.  Parameter hints
;; on non-primitive types are safe and kept.
(def payload-size
  "Payload length in bytes: 8 (legacy) or the `RAFT_JEPSEN_PAYLOAD_BYTES`
   value. Fixed at load; the harness process owns the cluster run."
  (let [v (System/getenv "RAFT_JEPSEN_PAYLOAD_BYTES")]
    (if (and v (not (clojure.string/blank? v)))
      (Long/parseLong v)
      8)))

(defn- filler-byte [v i]
  (let [m (mod (+ v (* 31 (long i))) 256)]
    (byte (if (>= m 128) (- m 256) m))))

(defn encode
  "Encode a numeric value as an 8-byte big-endian long, padded with the
   deterministic filler pattern to `payload-size` when in large-payload
   mode."
  [v]
  (if (<= payload-size 8)
    (-> (java.nio.ByteBuffer/allocate 8)
        (.putLong v)
        .array)
    (let [b (byte-array payload-size)]
      (System/arraycopy (.array (-> (java.nio.ByteBuffer/allocate 8)
                                    (.putLong v))) 0 b 0 8)
      (dotimes [i (- payload-size 8)]
        (aset b (+ 8 i) (filler-byte v i)))
      b)))

(defn decode
  "Decode an 8-byte big-endian long.  Returns nil for nil or zero-length
   input; in large-payload mode also for a wrong-length payload or a
   filler mismatch."
  [^bytes b]
  (if (or (nil? b) (zero? (alength b)))
    nil
    (let [v (-> (java.nio.ByteBuffer/wrap b 0 8)
                .getLong)]
      (if (<= payload-size 8)
        v
        (if (and (= payload-size (alength b))
                 (every? (fn [i] (= (aget b (+ 8 i)) (filler-byte v i)))
                         (range (- payload-size 8))))
          v
          nil)))))

(defn put-data
  "Build the `Map<String, byte[]>` payload for a put operation."
  [v]
  (let [m (java.util.HashMap.)]
    (.put m "v" (encode v))
    m))

(defn get-value
  "Extract the long value from a `KeyDataOutput`."
  [^com.github.jocull.raftcache.lib.communication.KeyDataOutput ko]
  (if (nil? ko)
    nil
    (decode (.get (.getData ko) "v"))))
