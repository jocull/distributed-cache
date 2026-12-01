# A Jepsen DB node: Debian with sshd, iptables (partitions), tc (packet faults), libfaketime
# (clock jumps) and a Temurin 25 JRE. The raftcache server itself is mounted at /opt/raftcache.
FROM eclipse-temurin:25-jre AS jre

# libfaketime, rebuilt from Debian's source without its pthread wrappers (FAKE_PTHREAD). On arm64
# the packaged library's pthread_cond_timedwait wrapper makes every timed wait return at once, so
# an idle JVM spun about six cores and a five-node cluster loaded the machine far more than the
# test meant to. The nodes don't fake monotonic time, which is what the JVM's timed waits use, so
# those wrappers have nothing to do here. Wall-clock reads (what the clock fault needs) are still
# faked.
FROM debian:bookworm AS faketime
RUN sed -i 's/^Types: deb$/Types: deb deb-src/' /etc/apt/sources.list.d/debian.sources \
    && apt-get update && apt-get install -y --no-install-recommends build-essential dpkg-dev ca-certificates \
    && cd /usr/src && apt-get source libfaketime \
    && cd /usr/src/faketime-*/src \
    && sed -i 's/ -DFAKE_PTHREAD / /' Makefile \
    && make libfaketimeMT.so.1 FAKETIME_COMPILE_CFLAGS="-DMULTI_ARCH" \
    && install -D -m 0644 libfaketimeMT.so.1 /out/libfaketimeMT.so.1

FROM debian:bookworm
RUN apt-get update && apt-get install -y --no-install-recommends \
      openssh-server iptables iproute2 procps psmisc sudo ca-certificates \
      netcat-openbsd curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
COPY --from=faketime /out/libfaketimeMT.so.1 /usr/local/lib/faketime/libfaketimeMT.so.1
ENV PATH=/opt/java/openjdk/bin:$PATH
RUN mkdir -p /run/sshd /root/.ssh && chmod 700 /root/.ssh \
    && sed -i 's/#PermitRootLogin.*/PermitRootLogin prohibit-password/' /etc/ssh/sshd_config \
    && echo 'PATH=/opt/java/openjdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin' >> /etc/environment
COPY entrypoint.sh /entrypoint.sh
RUN chmod 755 /entrypoint.sh
EXPOSE 22
CMD ["/entrypoint.sh"]
