#!/usr/bin/env bash
#
# bin/redis-cli.sh — the redis-cli-shaped CLI (design/REDIS-CLI.md): the command
# names and response grammar people know from redis-cli, over the wire verbs this
# cache actually carries.
#
#   one-shot (scripting):
#     bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103 SET k v
#     bin/redis-cli.sh --servers … GET k            # exit 0 hit / 3 absent / 1 failed / 2 config
#
#   interactive (REPL):
#     bin/redis-cli.sh --servers 127.0.0.1:9101,127.0.0.1:9102,127.0.0.1:9103
#     < 127.0.0.1:9101> PING
#     < 127.0.0.1:9101> SET greet hello
#     < 127.0.0.1:9101> QUIT
#
# Thin wrapper around RedisCliMain: build (only if needed), resolve the classpath
# the way bin/demo3nodes.sh does (dependency:build-classpath, six-jar fallback),
# then exec the CLI with all arguments. Exit codes are the CLI's own.

set -euo pipefail
cd "$(dirname "$0")/.."

command -v java >/dev/null 2>&1 || { echo "FAIL: java not found on PATH" >&2; exit 1; }
command -v mvn  >/dev/null 2>&1 || { echo "FAIL: mvn not found on PATH"  >&2; exit 1; }

# Build once; reuse target/classes on later invocations (the REPL would pay for
# a rebuild on every start otherwise).
if [ ! -d raftcache-cli/target/classes/com/github ]; then
  mvn -o -B compile >/dev/null 2>&1 || mvn -B compile
fi

DEPS=""
if mvn -o -B -q dependency:build-classpath -Dmdep.outputFile=target/cp.txt \
     -pl raftcache-core,raftcache-client,raftcache-cli >/dev/null 2>&1 \
   && [ -s raftcache-core/target/cp.txt ] \
   && [ -s raftcache-client/target/cp.txt ] \
   && [ -s raftcache-cli/target/cp.txt ]; then
  for m in raftcache-core raftcache-client raftcache-cli; do
    DEPS="${DEPS:+$DEPS:}$(cat "$m/target/cp.txt")"
  done
else
  # the complete src/main runtime closure, hardcoded (same fallback as demo3nodes.sh)
  echo "note: dependency:build-classpath unavailable — using the six-jar closure" >&2
  DEPS="$HOME/.m2/repository/ch/qos/logback/logback-classic/1.2.3/logback-classic-1.2.3.jar"
  DEPS="$DEPS:$HOME/.m2/repository/ch/qos/logback/logback-core/1.2.3/logback-core-1.2.3.jar"
  DEPS="$DEPS:$HOME/.m2/repository/org/slf4j/slf4j-api/1.7.30/slf4j-api-1.7.30.jar"
  DEPS="$DEPS:$HOME/.m2/repository/org/apache/commons/commons-lang3/3.12.0/commons-lang3-3.12.0.jar"
  DEPS="$DEPS:$HOME/.m2/repository/com/google/protobuf/protobuf-java/4.35.0/protobuf-java-4.35.0.jar"
  DEPS="$DEPS:$HOME/.m2/repository/commons-codec/commons-codec/1.15/commons-codec-1.15.jar"
fi

exec java -cp "raftcache-cli/target/classes:raftcache-client/target/classes:raftcache-core/target/classes:$DEPS" \
  com.github.jocull.raftcache.RedisCliMain "$@"
