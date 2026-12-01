# The raftcache tools image: the load generator, the cluster probe and the soak metrics sampler
# (raftcache-bench), for chaos and soak runs inside the cluster's Docker network (docker/chaos).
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
SCRIPT
WORKDIR /out
ENTRYPOINT []
CMD ["sleep", "infinity"]
