#!/bin/sh
# Trust the control node's key, then run sshd in the foreground.
set -e
cp /secret/authorized_keys /root/.ssh/authorized_keys
chmod 600 /root/.ssh/authorized_keys
exec /usr/sbin/sshd -D -e
