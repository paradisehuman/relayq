#!/usr/bin/env bash
# Kills one of three nodes with SIGKILL in the middle of a run and checks that
# every job still finishes. Needs Go, curl and an empty Postgres database:
#
#   RELAYQ_TEST_DATABASE_URL=postgres://... scripts/crash-test.sh
set -euo pipefail
cd "$(dirname "$0")/.."

: "${RELAYQ_TEST_DATABASE_URL:?set it to an empty database}"
export RELAYQ_DATABASE_URL=$RELAYQ_TEST_DATABASE_URL
jobs=${JOBS:-300}
port=${PORT:-18090}
api=http://127.0.0.1:$port

work=$(mktemp -d)
pids=()
cleanup() {
  kill "${pids[@]}" 2>/dev/null || true
  wait 2>/dev/null || true
  rm -rf "$work"
}
trap cleanup EXIT

go build -o "$work/relayq" ./cmd/relayq
for n in 0 1 2; do
  "$work/relayq" -node "node-$n" -addr "127.0.0.1:$((port + n))" -concurrency 10 -lease 3s 2>"$work/node-$n.log" &
  pids+=($!)
done
for _ in $(seq 50); do curl -fs "$api/readyz" >/dev/null 2>&1 && break; sleep 0.1; done

stat() { curl -fs "$api/v1/stats" | tr ',{}' '\n' | sed -n "s/\"$1\"://p"; }
if [ "$(curl -fs "$api/v1/jobs?limit=1")" != '{"jobs":[]}' ]; then
  echo "the database already holds jobs, refusing to continue" >&2
  exit 1
fi

seq "$jobs" | xargs -P 8 -I{} curl -fs -o /dev/null -H 'Content-Type: application/json' \
  -d '{"type":"sleep","payload":{"ms":300}}' "$api/v1/jobs"
sleep 1
echo "killing node-2 with SIGKILL; $(stat succeeded) of $jobs jobs done, $(stat running) running"
kill -9 "${pids[2]}"

for _ in $(seq 60); do
  [ "$(stat succeeded)" = "$jobs" ] && break
  sleep 0.5
done
succeeded=$(stat succeeded)
recovered=$(cat "$work"/node-*.log | sed -n 's/.*recovered jobs.*retried=\([0-9]*\).*/\1/p' | paste -sd+ - | bc)
echo "succeeded: $succeeded of $jobs; recovered from the dead node: ${recovered:-0}"
[ "$succeeded" = "$jobs" ]
