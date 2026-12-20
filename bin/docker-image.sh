#!/usr/bin/env bash
#
# bin/docker-image.sh — build the raftcache Docker image from a local Maven
# build. Three steps:
#
#   1. mvn -B package -DskipTests            compile all four modules -> target/classes
#   2. mvn -B dependency:copy-dependencies   runtime jars -> each module's target/lib
#   3. docker build -t raftcache .              assemble the image (JRE 17 base)
#
# After it finishes:  docker compose up -d

set -euo pipefail
cd "$(dirname "$0")/.."

command -v java   >/dev/null 2>&1 || { echo "FAIL: java not found on PATH"   >&2; exit 1; }
command -v mvn    >/dev/null 2>&1 || { echo "FAIL: mvn not found on PATH"    >&2; exit 1; }
command -v docker >/dev/null 2>&1 || { echo "FAIL: docker not found on PATH" >&2; exit 1; }

echo "== 1/3 mvn -B package -DskipTests"
mvn -B package -DskipTests

echo "== 2/3 mvn -B dependency:copy-dependencies (runtime scope)"
mvn -B dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/lib \
  -pl raftcache-core,raftcache-client,raftcache-server,raftcache-cli

echo "== 3/3 docker build -t raftcache ."
docker build -t raftcache .

echo "OK: image 'raftcache' is ready — next: docker compose up -d"
