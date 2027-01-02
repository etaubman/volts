#!/bin/sh
# Run as the image's non-root user with each class's dedicated /state.
set -eu
test "$(id -u)" = 65532
test "$(cat /sys/fs/cgroup/memory.max)" = "$2"
read -r quota period < /sys/fs/cgroup/cpu.max
test "$quota" = "$period"
test "$(ulimit -c)" = 0
for marker in /state/.class-*; do
    if test -e "$marker"; then
        test "$marker" = "/state/.class-$1"
    fi
done
touch "/state/.class-$1"
echo "$1 limits and checkpoint volume verified"
