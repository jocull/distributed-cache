#!/bin/sh
# One image, two roles: MAIN_CLASS picks NodeMain (a cache node) or RedisCliMain
# (the CLI). Everything after the script name is passed through unchanged, so
# the same entrypoint serves both `node ... --port ...` and `cli ... PING`.
set -eu
exec java -cp "/app/classes:/app/lib/*" "$MAIN_CLASS" "$@"
