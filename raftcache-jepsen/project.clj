(defproject jepsen.raftcache "0.1.0-SNAPSHOT"
  :description "Jepsen test for raftcache: linearizable compare-and-set registers under partitions,
                kill -9 with restart, pauses, membership changes and clock jumps."
  :dependencies [[org.clojure/clojure "1.12.0"]
                 [jepsen "0.3.7"]
                 ;; The client: gRPC stubs generated from raftcache's schemas (the Java client
                 ;; is Phase 6). raftcache-proto's compiled classes are mounted at the path below.
                 [io.grpc/grpc-netty-shaded "1.68.1"]
                 [io.grpc/grpc-protobuf "1.68.1"]
                 [io.grpc/grpc-stub "1.68.1"]
                 [com.google.protobuf/protobuf-java "3.25.5"]]
  :resource-paths ["/raftcache/proto-classes"]
  :main jepsen.raftcache
  :jvm-opts [~(str "-Xmx" (or (System/getenv "JEPSEN_HEAP") "4g")) "-Djava.awt.headless=true"])
