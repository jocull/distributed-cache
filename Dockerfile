# raftcache — one image, two roles:
#   * a cache node    (MAIN_CLASS=com.github.jocull.raftcache.NodeMain, the default)
#   * the redis-cli-shaped CLI (MAIN_CLASS=com.github.jocull.raftcache.RedisCliMain)
#
# The image is assembled from a LOCAL offline Maven build — no Maven, no network,
# no plugin downloads inside the image. Build the project first (or just run
# bin/docker-image.sh, which does all of it):
#
#   mvn -o -B package -DskipTests
#   mvn -o -B dependency:copy-dependencies -DincludeScope=runtime -DoutputDirectory=target/lib \
#       -pl raftcache-core,raftcache-client,raftcache-server,raftcache-cli
#   docker build -t raftcache .

FROM eclipse-temurin:17-jre

WORKDIR /app

# Compiled classes of all four modules (raftcache-core also carries logback.xml).
COPY raftcache-core/target/classes     /app/classes/
COPY raftcache-client/target/classes   /app/classes/
COPY raftcache-server/target/classes   /app/classes/
COPY raftcache-cli/target/classes      /app/classes/

# Runtime dependency jars (the six-jar closure: logback, slf4j, commons-lang3,
# protobuf-java, commons-codec), copied per module into its target/lib.
COPY raftcache-core/target/lib     /app/lib/
COPY raftcache-client/target/lib   /app/lib/
COPY raftcache-server/target/lib   /app/lib/
COPY raftcache-cli/target/lib      /app/lib/

# The modules resolve slightly different slf4j-api versions (1.7.25 / 1.7.30);
# keep the newest per artifact so the closure matches the documented six-jar set
# (slf4j-api 1.7.30 — see bin/demo3nodes.sh, bin/redis-cli.sh).
RUN for base in $(ls /app/lib | sed 's/-[0-9][^-]*\.jar$//' | sort -u); do \
      ls -1 "/app/lib/$base"-*.jar 2>/dev/null | sort -V | head -n -1 | xargs -r rm -f; \
  done

# Drop the intra-project SNAPSHOT jars: their classes are already in /app/classes
# (copied first, so they win on the classpath). Keeping them doubles the code and
# re-declares logback.xml — the "Resource [logback.xml] occurs multiple times" WARN.
RUN find /app/lib -name 'raftcache-*-SNAPSHOT.jar' -delete

COPY docker-entrypoint.sh /app/entrypoint.sh
RUN chmod +x /app/entrypoint.sh

# Node by default; the compose `cli` service overrides MAIN_CLASS.
ENV MAIN_CLASS=com.github.jocull.raftcache.NodeMain

ENTRYPOINT ["/app/entrypoint.sh"]
