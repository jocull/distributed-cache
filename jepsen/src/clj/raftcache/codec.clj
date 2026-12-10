(ns raftcache.codec
  "Binary codec for RaftCache key-value data.

  Values are stored as 8-byte big-endian longs in a Java HashMap
  under the key \"v\".  This matches the shape of `KeyDataOutput.getData()`,
  which returns `Map<String, byte[]>`.")

;; NOTE: no primitive (`^long`) hints on defn signatures — the Clojure jar
;; compiler emits an `IFn$LO.invokePrim` dispatch for `^long`-hinted defns
;; that throws AbstractMethodError on both JDK 17 and 25.  Parameter hints
;; on non-primitive types are safe and kept.
(defn encode
  "Encode a numeric value as an 8-byte big-endian long."
  [v]
  (-> (java.nio.ByteBuffer/allocate 8)
      (.putLong v)
      .array))

(defn decode
  "Decode an 8-byte big-endian long.  Returns nil for nil or zero-length input."
  [^bytes b]
  (if (or (nil? b) (zero? (alength b)))
    nil
    (-> (java.nio.ByteBuffer/wrap b 0 8)
        .getLong)))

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
