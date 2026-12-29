(ns raftcache.nemesis
  "Host-side nemesis for the 5-node RaftCache Docker cluster.

  Supported effects (dispatched on `:f` of the op):
    :kill             – docker kill  <container>
    :start            – docker start <container>
    :partition        – bidirectional iptables DROP isolating `:value` (collection of nodes)
    :heal-partition   – iptables -F OUTPUT on all 5 containers
    :slow             – egress `tc netem` delay on `:value` ([node delay-ms], victim only)
    :slow-jitter      – egress `tc netem` delay + jitter + 5% loss on `:value`
                        ([node base-ms jitter-ms], victim only)
    :slow-bidirectional – egress + ingress (ifb) netem delay+jitter on `:value` (node)
    :slow-set         – egress constant delay on a SET of nodes (`{:nodes … :delay-ms …}`)
    :slow-jitter-set  – egress delay+jitter+loss on a SET of nodes
                        (`{:nodes … :base-ms … :jitter-ms …}`)
    :slow-bidirectional-set – egress + ingress jitter on a SET of nodes (`{:nodes …}`)
    :heal-delay       – delete netem qdiscs / tear down ifb on all 5 containers

  All effects are applied from the host via `docker` CLI and `sudo nsenter`
  (only the net namespace is entered, so the host's `tc`/`iptables` binaries
  run inside each container's netns — no NET_ADMIN needed in the containers).
  `setup!` and `teardown!` heal the full cluster to leave a clean state."
    (:require [clojure.java.shell :as sh]
             [clojure.string  :as str]
             [jepsen.nemesis  :as nem]))

(def all-nodes [:node1 :node2 :node3 :node4 :node5])

;; The runner is launched from the repo root (see jepsen/README.md), so the
;; working directory is the invocation directory, not a machine-specific path.
(def ^:private workdir (System/getProperty "user.dir"))

;; Container helpers

(defn- container [node]
  (str "distributed-cache-" (name node) "-1"))

(defn- docker-quiet! [node args]
  (apply sh/sh (concat ["docker"] (vec args) [(container node)] [:dir workdir])))

(defn- running? [node]
  (let [{:keys [out exit]} (docker-quiet! node ["inspect" "--format" "{{.State.Running}}"])
        out (str/trim out)]
    (= out "true")))

(defn- docker! [node args]
  (let [{out :out err :err exit :exit} (docker-quiet! node args)]
    (when (not= exit 0)
      (throw (RuntimeException. (str "docker " (str/join " " (vec args))
                                    " failed: " err " " out))))))

(defn- container-pid [node]
  (let [{out :out err :err}
        (sh/sh "docker" "inspect" "--format" "{{.State.Pid}}"
               (container node) :dir workdir)
        pid (str/trim out)]
    (if (or (empty? pid) (= pid "0"))
      (throw (RuntimeException. (str "Container not running: " (container node)
                                     " err=" err)))
      pid)))

(defn- container-ip [node]
  (let [{out :out err :err}
        ; Containers sit on a user-defined network, so the IP lives under
        ; NetworkSettings.Networks.<name>.IPAddress (not the top-level
        ; IPAddress). We enumerate the networks and emit whichever has an IP;
        ; our setup has exactly one per container.
        (sh/sh "docker" "inspect"
               "--format" "{{range $n,$c := .NetworkSettings.Networks}}{{if $c.IPAddress}}{{$c.IPAddress}}{{end}}{{end}}"
               (container node) :dir workdir)
        ip (str/trim out)]
    (if (not (re-matches #"\d+\.\d+\.\d+\.\d+" ip))
      (throw (RuntimeException. (str "No IP for " (container node) " err=" err)))
      ip)))

;; iptables helpers (via nsenter)

(defn- iptables! [node args]
  (let [pid (container-pid node)
        {:keys [out err exit]}
        (apply sh/sh (concat ["sudo" "nsenter" "--net" "-t" pid "iptables"]
                             (vec args)))]
    (when (not= exit 0)
      (throw (RuntimeException. (str "iptables on " node " failed: " err " " out))))))

(defn- iptables-flush [node]
  (iptables! node ["-F" "OUTPUT"]))

(defn- iptables-drop [src-node dst-ip]
  (iptables! src-node ["-A" "OUTPUT" "-d" dst-ip "-j" "DROP"]))

;; tc helpers (via nsenter, same pattern as iptables!)

(defn- tc! [node args]
  (let [pid (container-pid node)
        {:keys [out err exit]}
        (apply sh/sh (concat ["sudo" "nsenter" "--net" "-t" pid "tc"]
                             (vec args)))]
    (when (not= exit 0)
      (throw (RuntimeException. (str "tc on " node " failed: " err " " out))))))

(defn- delay! [node delay-ms]
  "Egress netem delay on `node`'s eth0 (`replace` = idempotent). Verified to
  have landed — a silently-unapplied delay would make the slow suite vacuous
  (the partition IP bug, JEPSEN.md §4)."
  (tc! node ["qdisc" "replace" "dev" "eth0" "root" "netem"
             "delay" (str delay-ms "ms")])
  (let [pid (container-pid node)
        {:keys [out exit]}
        (sh/sh "sudo" "nsenter" "--net" "-t" pid "tc" "qdisc" "show" "dev" "eth0")]
    (when (or (not= exit 0) (not (str/includes? out "netem")))
      (throw (RuntimeException. (str "netem delay did not land on " node ": " out))))))

(defn- ip-try! [node args]
  "Best-effort `ip` inside `node`'s netns (ifb bring-up/teardown tolerates
   already-present / already-absent devices)."
  (try
    (let [pid (container-pid node)
          {:keys [err exit]}
          (apply sh/sh (concat ["sudo" "nsenter" "--net" "-t" pid "ip"]
                               (vec args)))]
      (when (not= exit 0)
        (throw (RuntimeException. (str "ip on " node " failed: " err)))))
    (catch Exception _)))

(defn- clear-delay! [node]
  (try (tc! node ["qdisc" "del" "dev" "eth0" "root"]) (catch Exception _))
  ;; Tear down the ingress/ifb shape if present (no-ops when absent).
  (try (tc! node ["qdisc" "del" "dev" "ifb0" "root"]) (catch Exception _))
  (try (tc! node ["filter" "del" "dev" "eth0" "parent" "ffff:"]) (catch Exception _))
  (try (tc! node ["qdisc" "del" "dev" "eth0" "ingress"]) (catch Exception _))
  (ip-try! node ["link" "del" "ifb0"]))

(defn heal-delays! []
  (doseq [n all-nodes]
    (clear-delay! n)))

;; Public effect functions

(defn kill [node]
  "docker kill `node` — a no-op if it is already stopped."
  (when (running? node)
    (docker! node ["kill"])))

(defn start [node]
  "docker start `node` — a no-op if it is already running."
  (when (not (running? node))
    (docker! node ["start"])))

(defn partition! [p]
  "Bidirectionally isolate collection `p` of nodes from its complement."
  (let [complement (vec (remove (set p) all-nodes))]
    (doseq [a p
            c complement]
      (iptables-drop a (container-ip c)))
    (doseq [b complement
            a p]
      (iptables-drop b (container-ip a)))))

(defn heal-partition []
  (doseq [n all-nodes]
    (try (iptables-flush n) (catch Exception _))))

(defn slow! [[node delay-ms]]
  "Egress-only constant delay: the victim's own sends (heartbeats,
  AppendEntries, replies) are delayed; peers' traffic *to* it is not.
  Cadence is preserved, so no election timeout (600–900 ms) ever fires —
  this shape proves safety + availability under latency, not failover.
  Use :slow-jitter / :slow-bidirectional for failover-forcing shapes."
  (delay! node delay-ms))

(defn- jitter! [node base-ms jitter-ms]
  "Egress netem delay with uniform jitter (±jitter-ms) and 5% loss. Jitter
   makes receiver gaps vary by up to 2×jitter around the 50 ms heartbeat
   cadence, so gaps can exceed the 600–900 ms election timeout and force
   pre-votes/elections; loss extends some gaps further."
  (tc! node ["qdisc" "replace" "dev" "eth0" "root" "netem"
             "delay" (str base-ms "ms") (str jitter-ms "ms") "loss" "5%"])
  (let [pid (container-pid node)
        {:keys [out exit]}
        (sh/sh "sudo" "nsenter" "--net" "-t" pid "tc" "qdisc" "show" "dev" "eth0")]
    (when (or (not= exit 0) (not (str/includes? out "netem")))
      (throw (RuntimeException. (str "netem jitter did not land on " node ": " out))))))

(defn slow-jitter! [[node base-ms jitter-ms]]
  (jitter! node base-ms jitter-ms))

(defn slow-bidirectional! [node]
  "Both directions at once: egress jitter on eth0 plus ingress jitter via
   an ifb device redirecting eth0's input. Slows the victim's sends AND
   its receipt of ACKs/votes — the shape that stalls a leader's commit
   view as well as its heartbeat cadence. Fixed 900/500 ms profile."
  (jitter! node 900 500)
  (try (sh/sh "sudo" "modprobe" "ifb") (catch Exception _))
  (ip-try! node ["link" "add" "name" "ifb0" "type" "ifb"])
  (ip-try! node ["link" "set" "ifb0" "up"])
  (tc! node ["qdisc" "add" "dev" "eth0" "ingress"])
  (tc! node ["filter" "add" "dev" "eth0" "parent" "ffff:" "protocol" "ip"
             "u32" "match" "u8" "0x0" "0x0" "flowid" ":1"
             "action" "mirred" "egress" "redirect" "dev" "ifb0"])
  (tc! node ["qdisc" "replace" "dev" "ifb0" "root" "netem"
             "delay" "900ms" "500ms" "loss" "5%"])
  (let [pid (container-pid node)
        {:keys [out exit]}
        (sh/sh "sudo" "nsenter" "--net" "-t" pid "tc" "qdisc" "show" "dev" "ifb0")]
    (when (or (not= exit 0) (not (str/includes? out "netem")))
      (throw (RuntimeException. (str "ifb netem did not land on " node ": " out))))))

;; Multi-node slow shapes: one invoke slows a whole set (applied
;; back-to-back, one node at a time, until the next :heal-delay). With 5
;; nodes, a set of 2 leaves a fast majority; a set of 3 leaves only a
;; fast minority — the quorum-boundary shape single-node slow cannot reach.

(defn slow-set! [{:keys [nodes delay-ms]}]
  (doseq [n nodes] (delay! n delay-ms)))

(defn slow-jitter-set! [{:keys [nodes base-ms jitter-ms]}]
  (doseq [n nodes] (jitter! n base-ms jitter-ms)))

(defn slow-bidirectional-set! [{:keys [nodes]}]
  (doseq [n nodes] (slow-bidirectional! n)))

;; Nemesis record

(deftype Nemesis [nodes]
  nem/Nemesis
  (setup! [this test]
    (heal-partition)
    (heal-delays!)
    this)
  (invoke! [this test op]
    (case (:f op)
      :kill           (kill (:value op))
      :start          (start (:value op))
      :partition      (partition! (:value op))
      :heal-partition (heal-partition)
      :slow           (slow! (:value op))
      :slow-jitter    (slow-jitter! (:value op))
      :slow-bidirectional (slow-bidirectional! (:value op))
      :slow-set           (slow-set! (:value op))
      :slow-jitter-set    (slow-jitter-set! (:value op))
      :slow-bidirectional-set (slow-bidirectional-set! (:value op))
      :heal-delay     (heal-delays!)
      (throw (RuntimeException. (str "Unknown nemesis f: " (:f op)))))
    (assoc op :type :info))
  (teardown! [this test]
    (heal-partition)
    (heal-delays!)
    nil))

(defn make [nodes]
  (Nemesis. nodes))

(def base (make all-nodes))
