# The raftcache tools image: the load generator, the cluster probe and the soak metrics sampler
# (raftcache-bench), for chaos and soak runs inside the cluster's Docker network (docker/chaos),
# and raftcache-cli, the reference client (docs/CLI.md).
#
#   mvn -q package -DskipTests -pl raftcache-bench -am
#   docker build -f docker/tools.Dockerfile -t raftcache-tools:dev raftcache-bench/target
FROM eclipse-temurin:25-jre

COPY lib/ /app/lib/
COPY raftcache-bench-*.jar /app/
RUN <<SCRIPT
for tool in load:LoadGenerator probe:ClusterProbe soak-metrics:SoakMetrics; do
  cat > /usr/local/bin/${tool%%:*} <<EOS
#!/bin/sh
exec java --sun-misc-unsafe-memory-access=allow \${JAVA_OPTS} -cp '/app/*:/app/lib/*' com.github.jocull.raftcache.bench.${tool#*:} "\$@"
EOS
  chmod 755 /usr/local/bin/${tool%%:*}
done
cat > /usr/local/bin/raftcache-cli <<'EOS'
#!/bin/sh
if [ -t 0 ]; then RAFTCACHE_CLI_TTY_IN=1; else RAFTCACHE_CLI_TTY_IN=0; fi
if [ -t 1 ]; then RAFTCACHE_CLI_TTY_OUT=1; else RAFTCACHE_CLI_TTY_OUT=0; fi
export RAFTCACHE_CLI_TTY_IN RAFTCACHE_CLI_TTY_OUT
exec java --sun-misc-unsafe-memory-access=allow ${JAVA_OPTS} -cp '/app/*:/app/lib/*' com.github.jocull.raftcache.client.cli.RaftCacheCli "$@"
EOS
chmod 755 /usr/local/bin/raftcache-cli
SCRIPT
WORKDIR /out
ENTRYPOINT []
CMD ["sleep", "infinity"]
