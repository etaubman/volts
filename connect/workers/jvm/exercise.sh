#!/usr/bin/env bash
# Invoke inside a dedicated isolated 512 MiB Java 17 Docker lab.
set -euo pipefail
test "$(cat /sys/fs/cgroup/memory.max)" = 536870912
test -x /worker/worker-lab
cp="/tmp/kit/classes:$(cat /tmp/kit/cp)"
tmp=$(mktemp -d /tmp/volts-jvm.XXXXXX)
server=
client=
stop_child() {
  if [[ -n "$1" ]]; then
    kill -KILL "$1" 2>/dev/null || true
    wait "$1" 2>/dev/null || true
  fi
}
trap 'stop_child "$client"; stop_child "$server"' EXIT
wait_for() {
  for n in {1..200}; do
    if [[ -e "$1" ]]; then return 0; fi
    sleep 0.05
  done
  echo "missing fixture boundary $1" >&2
  return 1
}
start() {
  socket="$dir/$1.sock"
  /worker/worker-lab "$dir" "$1.sock" &
  server=$!
  wait_for "$socket"
}
for phase in worker-before supervisor-before worker-after supervisor-after worker-checkpoint supervisor-checkpoint stdout; do
  dir="$tmp/$phase"
  mkdir -m 700 "$dir"
  base=(java -Xmx96m -XX:MaxDirectMemorySize=32m -cp "$cp" "-Dlab.output=$dir/effects")
  start first
  fixture=(dev.volts.worker.Worker "$socket" lab-worker orders.v1 fixture)
  if [[ "$phase" = *before ]]; then
    "${base[@]}" -Dlab.waitBeforeCredit=true "${fixture[@]}" &
  elif [[ "$phase" = *checkpoint ]]; then
    "${base[@]}" -Dlab.holdCheckpoint=16 "${fixture[@]}" &
  elif [[ "$phase" = stdout ]]; then
    mkfifo "$dir/out"
    exec 9<>"$dir/out"
    "${base[@]}" -Dlab.hold=id-3 -Dlab.throttle=true "${fixture[@]}" >&9 &
  else
    "${base[@]}" -Dlab.hold=id-3 "${fixture[@]}" &
  fi
  client=$!
  wait_for "$dir/effects/hold"
  if [[ "$phase" = *checkpoint ]]; then
    test "$(cat "$dir/effects/checkpoint")" = 15
    test "$(cat "$dir/effects/id-16")" = order-16
  fi
  if [[ "$phase" = stdout ]]; then
    sleep 1
    kill -0 "$client"
    test ! -f "$dir/effects/id-4"
  fi
  if [[ "$phase" = supervisor* ]]; then
    stop_child "$server"
    server=
    stop_child "$client"
    client=
    start second
  else
    stop_child "$client"
    client=
  fi
  "${base[@]}" -Dworker.minor=0 dev.volts.worker.Worker "$socket" lab-worker orders.v1 fixture
  stop_child "$server"
  server=
  test "$(cat "$dir/effects/checkpoint")" = 16
  test "$(find "$dir/effects" -name 'id-*' | wc -l)" = 16
  for i in {1..16}; do
    test "$(cat "$dir/effects/id-$i")" = "order-$i"
  done
  test "$(/worker/worker-lab "$dir")" = "all 16 confirmed"
  echo "verified $phase"
done
