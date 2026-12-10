(ns raftcache.nemesis
  "Host-side nemesis for the 5-node RaftCache Docker cluster.

  Supported effects (dispatched on `:f` of the op):
    :kill             – docker kill  <container>
    :start            – docker start <container>
    :partition        – bidirectional iptables DROP isolating `:value` (collection of nodes)
    :heal-partition   – iptables -F OUTPUT on all 5 containers

  All effects are applied from the host via `docker` CLI and `sudo nsenter`.
  `setup!` and `teardown!` heal the full cluster to leave a clean state."
    (:require [clojure.java.shell :as sh]
             [clojure.string  :as str]
             [jepsen.nemesis  :as nem]))

(def all-nodes [:node1 :node2 :node3 :node4 :node5])

(def ^:private workdir "/home/jocull/projects/distributed-cache")

;; ── Container helpers ─────────────────────────────────────────────────────────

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

;; ── iptables helpers (via nsenter) ───────────────────────────────────────────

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

;; ── Public effect functions ──────────────────────────────────────────────────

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

;; ── Nemesis record ────────────────────────────────────────────────────────────

(deftype Nemesis [nodes]
  nem/Nemesis
  (setup! [this test]
    (heal-partition)
    this)
  (invoke! [this test op]
    (case (:f op)
      :kill           (kill (:value op))
      :start          (start (:value op))
      :partition      (partition! (:value op))
      :heal-partition (heal-partition)
      (throw (RuntimeException. (str "Unknown nemesis f: " (:f op)))))
    (assoc op :type :info))
  (teardown! [this test]
    (heal-partition)
    nil))

(defn make [nodes]
  (Nemesis. nodes))

(def base (make all-nodes))
