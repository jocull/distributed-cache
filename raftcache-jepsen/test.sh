#!/bin/sh
# Runs the Jepsen checkers' unit tests (test/) in the control container, with no DB nodes: each
# checker on small hand-written histories. run.sh runs them before every Jepsen run.
#
#   raftcache-jepsen/test.sh
#
# Needs raftcache-proto built (its classes are on the classpath). On a network that intercepts
# TLS, set EXTRA_CA_CERT as for run.sh.
set -e
cd "$(dirname "$0")"
mkdir -p docker/secret docker/store docker/extra-ca
rm -f docker/extra-ca/*.pem
if [ -n "$EXTRA_CA_CERT" ]; then
  cp "$EXTRA_CA_CERT" docker/extra-ca/extra.pem
fi
compose() { docker compose -f docker/compose.yaml -p raftcache-jepsen-unit "$@"; }
compose build --quiet control
status=0
compose run --rm --no-deps -T control lein test || status=$?
compose down -t 1 >/dev/null 2>&1
exit $status
