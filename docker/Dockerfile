# The raftcache image: any member of any cluster, configured by RAFTCACHE_* environment
# variables or a mounted YAML file (raftcache server --config FILE).
#
# Build from the packaged server (the build context is raftcache-server/target):
#   mvn -q package -DskipTests -pl raftcache-server -am
#   docker build -f docker/Dockerfile -t raftcache:dev raftcache-server/target
FROM eclipse-temurin:25-jre

RUN useradd --system --uid 10001 --home-dir /app raftcache
COPY --chown=raftcache lib/ /app/lib/
COPY --chown=raftcache raftcache-server.jar /app/raftcache-server.jar
RUN <<SCRIPT
cat > /usr/local/bin/raftcache <<'EOS'
#!/bin/sh
# The server (raftcache server) and the admin CLI (raftcache status, members, leave, ...).
exec java --sun-misc-unsafe-memory-access=allow ${JAVA_OPTS} -jar /app/raftcache-server.jar "$@"
EOS
chmod 755 /usr/local/bin/raftcache
SCRIPT

USER raftcache
WORKDIR /app
ENV JAVA_OPTS="-XX:+ExitOnOutOfMemoryError -XX:MaxRAMPercentage=75"
# peers, clients and admins, metrics and health checks
EXPOSE 7000 7001 7002
# Ready: a voting member that knows a leader (no curl in the image; bash can speak HTTP/1.0).
HEALTHCHECK --interval=5s --timeout=3s --start-period=10s --retries=3 CMD bash -c \
  'exec 3<>/dev/tcp/127.0.0.1/${RAFTCACHE_LISTEN_HTTP_PORT:-7002} && printf "GET /health/ready HTTP/1.0\r\n\r\n" >&3 && head -1 <&3 | grep -q " 200 "'
ENTRYPOINT ["raftcache"]
CMD ["server"]
