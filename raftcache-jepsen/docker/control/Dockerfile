# The Jepsen control node: Leiningen, Jepsen and its dependencies (fetched at build time).
FROM clojure:temurin-21-lein-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openssh-client gnuplot-nox graphviz git \
    && rm -rf /var/lib/apt/lists/*
# Extra CA certificates (PEM), for networks that intercept TLS: run.sh copies EXTRA_CA_CERT here.
COPY docker/extra-ca/ /tmp/extra-ca/
RUN for f in /tmp/extra-ca/*.pem; do \
      [ -f "$f" ] || continue; \
      keytool -importcert -noprompt -cacerts -storepass changeit -alias "extra-$(basename "$f")" -file "$f"; \
    done
WORKDIR /jepsen
COPY project.clj /jepsen/project.clj
RUN mkdir -p /raftcache/proto-classes && lein deps
