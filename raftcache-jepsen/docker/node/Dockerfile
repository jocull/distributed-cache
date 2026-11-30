# A Jepsen DB node: Debian with sshd, iptables (partitions), libfaketime (clock jumps) and a
# Temurin 25 JRE. The raftcache server itself is mounted at /opt/raftcache.
FROM eclipse-temurin:25-jre AS jre
FROM debian:bookworm
RUN apt-get update && apt-get install -y --no-install-recommends \
      openssh-server iptables iproute2 procps psmisc sudo libfaketime faketime ca-certificates \
      netcat-openbsd curl \
    && rm -rf /var/lib/apt/lists/*
COPY --from=jre /opt/java/openjdk /opt/java/openjdk
ENV PATH=/opt/java/openjdk/bin:$PATH
RUN mkdir -p /run/sshd /root/.ssh && chmod 700 /root/.ssh \
    && sed -i 's/#PermitRootLogin.*/PermitRootLogin prohibit-password/' /etc/ssh/sshd_config \
    && echo 'PATH=/opt/java/openjdk/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin' >> /etc/environment
COPY entrypoint.sh /entrypoint.sh
RUN chmod 755 /entrypoint.sh
EXPOSE 22
CMD ["/entrypoint.sh"]
