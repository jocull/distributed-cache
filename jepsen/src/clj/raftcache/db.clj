(ns raftcache.db
  "No-op DB for the RaftCache Jepsen harness.

  RaftCache is an in-memory, Raft-replicated store that is already running
  as a 5-node Docker cluster before the test starts.  Jepsen's DB protocol
  still requires a DB record; this one does nothing on setup or teardown."
  (:require [jepsen.db :as db]))

(deftype Noop []
  jepsen.db/DB
  (setup! [this test node] this)
  (teardown! [this test node] this))

(def noop (Noop.))
