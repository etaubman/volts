#!/bin/sh
# Run from the campaign directory in local Linux Docker.
set -eu
: "${CONNECT_REVISION:?runner SHA required}"
: "${LAB_CPUS:?set to the Linux VM logical CPU count before pinning}"
screen=${1:?new screen name required}
case "$screen" in *[!a-zA-Z0-9_-]*) exit 2;; esac
test ! -e "$screen"
trace=$screen.load
set -C
: > "$trace"
sample() {
    read -r one five rest < /proc/loadavg
    printf '%s %s %s %s\n' "$(date +%s)" "$1" "$one" "$five" >> "$trace"
    awk -v a="$one" -v b="$five" -v n="$LAB_CPUS" 'BEGIN {exit !(n > 0 && a <= n/2 && b <= n/2)}'
}
# Wait up to one hour for both load averages to fall below the ceiling.
tries=0
until sample wait; do
    tries=$((tries+1))
    if [ "$tries" -ge 240 ]; then echo "unqualified: host busy" >&2; exit 1; fi
    sleep 15
done
sample start
./regression "$screen" &
pid=$!
busy=0
while kill -0 "$pid" 2>/dev/null; do
    sleep 5
    sample run || busy=1
done
wait "$pid"
if [ "$busy" -ne 0 ]; then echo "unqualified: contention during screen" >&2; exit 1; fi
./check-reference . "$CONNECT_REVISION" "$screen"
