#!/bin/sh
# Runs the Jepsen test in Docker (docs/PLAN.md D8): builds the server, starts five (or seven) DB
# nodes and a control node, runs the test, and leaves the results in docker/store (open
# docker/store/latest/ or run `lein run serve` in the control container).
#
#   raftcache-jepsen/run.sh [--db-nodes 5|7] [jepsen test options, e.g. --time-limit 300 or --mutation STALE_READS]
#   mvn -Pjepsen verify [-Djepsen.args="--time-limit 300"]
#
# Exits 0 if the history was valid, non-zero otherwise. On a network that intercepts TLS, set
# EXTRA_CA_CERT to the interceptor's CA certificate (PEM) so the control node can fetch Jepsen.
set -e
cd "$(dirname "$0")"
db_nodes=5
if [ "$1" = "--db-nodes" ]; then
  db_nodes=$2
  shift 2
fi
case $db_nodes in
  5) nodes=n1,n2,n3,n4,n5; profile= ;;
  7) nodes=n1,n2,n3,n4,n5,n6,n7; profile="--profile seven" ;;
  *) echo "--db-nodes must be 5 or 7" >&2; exit 2 ;;
esac
here=$(pwd)
if [ -z "$SKIP_BUILD" ]; then
  (cd .. && mvn -q -B -ntp package -DskipTests -pl raftcache-server -am)
fi
mkdir -p docker/secret docker/store
if [ ! -f docker/secret/id_rsa ]; then
  ssh-keygen -q -t rsa -b 4096 -m PEM -N "" -C jepsen-control -f docker/secret/id_rsa
fi
cp docker/secret/id_rsa.pub docker/secret/authorized_keys
rm -f docker/extra-ca/*.pem
if [ -n "$EXTRA_CA_CERT" ]; then
  cp "$EXTRA_CA_CERT" docker/extra-ca/extra.pem
fi
compose() { docker compose -f "$here/docker/compose.yaml" -p raftcache-jepsen $profile "$@"; }
compose up -d --build --quiet-pull
trap 'compose down -t 1 >/dev/null 2>&1' EXIT
# The checkers' unit tests first: a broken checker would make the run's verdict meaningless.
compose exec -T control lein test
status=0
compose exec -T control lein run test --nodes $nodes --username root \
  --ssh-private-key /secret/id_rsa --time-limit 180 "$@" || status=$?
echo "Jepsen results: $here/docker/store/latest (exit $status)"
exit $status
