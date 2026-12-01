# Getting started

From a fresh clone to a three-node raftcache cluster running in Docker, with `raftcache-cli` connected to it from your machine. About five minutes, most of it the first build.

## What you need

- **JDK 17 or newer** and **Maven 3.8+**, to build the server and the CLI.
- **Docker** with Compose v2 (`docker compose`).
- **openssl**, to make the development certificates (macOS and most Linux distributions have it).

Run every command below from the repository root.

## 1. Make the development certificates (once)

```sh
docker/dev-ca.sh
```

The cluster always runs with TLS: nodes check each other's certificates, clients check the nodes', and admin commands need a client certificate. This script creates a throwaway certificate authority and everything the dev cluster needs, in `docker/certs/` (gitignored, so each clone makes its own):

| File | What it is | Used by |
|---|---|---|
| `ca.pem`, `ca-key.pem` | The development CA (valid 10 years) | Everything trusts `ca.pem`; the key signs the rest |
| `n1.pem` ... `n4.pem` and `-key.pem` | One certificate per node, valid for its name, `localhost` and `127.0.0.1` | The nodes |
| `admin.pem`, `admin-key.pem` | A client certificate | `raftcache-cli` for admin commands (`status`, `members`, `check`, ...) |

**Are the defaults fine?** For a cluster on your own machine, yes: you never need to touch them. They are for development only, because the CA's private key sits next to the certificates and anyone with it can mint a certificate the cluster trusts. A real deployment issues certificates from its own CA ([OPERATIONS.md](OPERATIONS.md#configuration)).

Running the script again re-issues the node and admin certificates from the same CA, which is harmless. To start over completely, `rm -r docker/certs`, run it again, and recreate the cluster (step 3 with `--force-recreate`), since the running nodes would still hold certificates from the old CA.

## 2. Build

```sh
mvn -q package -DskipTests -pl raftcache-server,raftcache-client -am    # the server jar and raftcache-cli.jar
docker build -f docker/Dockerfile -t raftcache:dev raftcache-server/target
```

Rebuild both after changing server code; the CLI needs only the first line.

## 3. Start the cluster

```sh
docker compose -f docker/compose.yaml up -d
```

Three nodes start: `n1` bootstraps the cluster, `n2` and `n3` join it. They listen inside Docker as `n1:7001`, `n2:7001` and `n3:7001`, and Docker publishes them on your machine as `localhost:17001`, `27001` and `37001` (metrics and health checks on `17002`, `27002`, `37002`).

## 4. Connect with the CLI

```sh
set -a; . docker/cli.env; set +a
bin/raftcache-cli check --wait 60s        # waits until the cluster has formed
bin/raftcache-cli
```

`docker/cli.env` sets five environment variables the CLI reads, so you don't have to pass them as options:

| Variable | Value | Why |
|---|---|---|
| `RAFTCACHE_SEEDS` | `localhost:17001,localhost:27001,localhost:37001` | Where to find the cluster |
| `RAFTCACHE_ADDRESS_MAP` | `n1:7001=localhost:17001,...` | The nodes tell clients their Docker names (`n2:7001`), which your machine can't resolve; this sends those to the published ports |
| `RAFTCACHE_TLS_CA` | `docker/certs/ca.pem` | Trust the dev CA |
| `RAFTCACHE_TLS_CERT`, `RAFTCACHE_TLS_KEY` | `docker/certs/admin.pem`, `admin-key.pem` | The client certificate for admin commands |

The certificate paths are relative, so run the CLI from the repository root (or set them to absolute paths). Without the file, the same connection as options is:

```sh
bin/raftcache-cli -s localhost:17001 \
  --address-map n1:7001=localhost:17001,n2:7001=localhost:27001,n3:7001=localhost:37001 \
  --ca docker/certs/ca.pem --cert docker/certs/admin.pem --key docker/certs/admin-key.pem
```

You get a prompt showing the cluster and its current leader:

```
Connected to cluster dev: leader n1 (term 1), 3 voters
dev/n1> put greeting hello
written, version 13
dev/n1> get greeting
"hello"  (version 13)
dev/n1> status
NODE  ROLE      STATE   TERM  COMMIT  APPLIED  SNAPSHOT  KEYS  BYTES  BEHIND
n1    LEADER    MEMBER  1     14      14       0         1     77 B   0
n2    FOLLOWER  MEMBER  1     14      14       0         1     77 B   0
n3    FOLLOWER  MEMBER  1     14      14       0         1     77 B   0
dev/n1> help
dev/n1> quit
```

## 5. Things to try

```sh
bin/raftcache-cli put user:1 alice --ttl 10m           # one command, then exit
v=$(bin/raftcache-cli get user:1)                      # in a script: just the value
bin/raftcache-cli -r -1 -i 1 status                    # watch the cluster every second (Ctrl-C to stop)
```

Watch the client ride through a failure. In one terminal:

```sh
bin/raftcache-cli loop                                 # writes and reads a counter, one line per operation
```

In another, kill the leader's process (Docker restarts it, and it rejoins as a new member):

```sh
docker compose -f docker/compose.yaml exec n1 pkill -9 java
```

`loop` pauses for about a second while the others elect a new leader, carries on, and when you stop it with Ctrl-C its summary confirms nothing it wrote was lost. More: add a node with `docker compose -f docker/compose.yaml --profile extra up -d n4`, move leadership with `bin/raftcache-cli transfer-leadership n2`, see everything with `bin/raftcache-cli --help`.

## 6. Stop

```sh
docker compose -f docker/compose.yaml --profile extra down -v
```

State is in memory only, so this removes everything. Step 3 starts a fresh, empty cluster.

## When something goes wrong

| You see | Why | Fix |
|---|---|---|
| `(error) TLS needs the cluster's CA: --ca FILE ...` | The CLI has no settings | Source `docker/cli.env` (step 4) in this shell |
| `(error) can't use the TLS files: ...` | The certificate paths don't resolve | Run from the repository root, or run `docker/dev-ca.sh` if `docker/certs/` is missing |
| `(error) unavailable: ... no seed or member answered a topology query` | The cluster isn't running, or not on these ports | `docker compose -f docker/compose.yaml ps`; start it (step 3) |
| `(error) unavailable: ... (Unable to resolve host n1)` | No address map: the CLI found the cluster but can't reach the leader by its Docker name | Source `docker/cli.env`, or pass `--address-map` |
| `(error) invalid request: ... UNAUTHENTICATED` (exit 5) | An admin command without the client certificate | Set `RAFTCACHE_TLS_CERT` and `RAFTCACHE_TLS_KEY` (in `docker/cli.env`) |
| `raftcache-cli isn't built` | No `raftcache-cli.jar` yet | Step 2's `mvn` line |
| `docker compose up` fails: port already allocated | Something else uses 17001-37002 | Stop it, or change the `ports:` in `docker/compose.yaml` and the map in `docker/cli.env` |

## Next

- [CLI.md](CLI.md): every command and option of `raftcache-cli`.
- [OPERATIONS.md](OPERATIONS.md): configuration, membership changes, monitoring, and using the Java client from your own code.
- [RUNBOOKS.md](RUNBOOKS.md): what to do when the cluster misbehaves.
- [TESTING.md](TESTING.md): the tests, the chaos game day, the soak and Jepsen.
