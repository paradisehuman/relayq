#!/usr/bin/env bash
# Runs the benchmarks several times and prints the median of each figure. Whole
# rounds are repeated, rather than each benchmark in turn, so that background
# load on the machine hits all variants alike.
#
#   RELAYQ_TEST_DATABASE_URL=postgres://... scripts/bench.sh
set -euo pipefail
cd "$(dirname "$0")/.."

: "${RELAYQ_TEST_DATABASE_URL:?set it to a Postgres database for the benchmarks to use}"
rounds=${ROUNDS:-5}
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

bin=${BENCH_BIN:-$work/bench.test}
[ -n "${BENCH_BIN:-}" ] || go test -c -o "$bin" ./internal/bench

run() { "$bin" -test.run '^$' -test.bench "$1" -test.benchtime "$2" | grep '^Benchmark' >>"$work/results"; }
for _ in $(seq "$rounds"); do
  run 'EnqueueHTTP' 10000x
  run 'Drain/memory' 100000x
  run 'Drain/postgres' 3000x
  run 'Experiment(Claim|Notify|Complete)' 5000x
done
if [ -z "${QUICK:-}" ]; then
  for _ in 1 2 3; do run 'ExperimentHistory' 300x; done
  run 'Pickup' 100x
fi

# Each line is: name, iterations, then pairs of value and unit.
awk '{ sub(/-[0-9]+$/, "", $1); for (i = 3; i < NF; i += 2) print $1, $(i + 1), $i }' "$work/results" |
  sort -k1,1 -k2,2 -k3,3g |
  awk '
    function flush() { if (n) printf "%-52s %12s %-14s (%s to %s, n=%d)\n", name, v[int((n + 1) / 2)], unit, v[1], v[n], n }
    $1 != name || $2 != unit { flush(); n = 0; name = $1; unit = $2 }
    { v[++n] = $3 }
    END { flush() }'
