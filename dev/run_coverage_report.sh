#!/bin/bash
# Local Go coverage totals: unit tests + (optional) e2e, merged.
#
#   dev/run_coverage_report.sh [e2e_dir]
#
# e2e_dir is the output of `tests/e2e/coverage.sh collect <e2e_dir>` (default _coverage_/e2e).
# Without it only unit coverage is reported. Outputs go to _coverage_/ (override with COVER_DIR).
set -euo pipefail

CUR_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" >/dev/null 2>&1 && pwd)"
cd "${CUR_DIR}/.."

COVER_DIR="$(pwd)/${COVER_DIR:-_coverage_}"
E2E_DIR="${1:-${COVER_DIR}/e2e}"

rm -rf "${COVER_DIR}/unit" "${COVER_DIR}/merged"
mkdir -p "${COVER_DIR}/unit" "${COVER_DIR}/merged"

go test -vet=off -race -count=1 -cover -covermode=atomic \
  -coverpkg=./pkg/...,./cmd/... ./pkg/... ./cmd/... \
  -args -test.gocoverdir="${COVER_DIR}/unit"
go tool covdata textfmt -i="${COVER_DIR}/unit" -o="${COVER_DIR}/unit.out"

# Last line of `go tool cover -func` is "total: (statements) NN.N%".
total() { go tool cover -func="$1" | awk '/^total:/ {print $3}'; }

echo
echo "unit tests: $(total "${COVER_DIR}/unit.out")"

if [[ -d "${E2E_DIR}/covdata" ]]; then
  echo "e2e tests:  $(total "${E2E_DIR}/e2e.out")"
  go tool covdata merge -i="${COVER_DIR}/unit,${E2E_DIR}/covdata" -o="${COVER_DIR}/merged"
  go tool covdata textfmt -i="${COVER_DIR}/merged" -o="${COVER_DIR}/total.out"
  echo "combined:   $(total "${COVER_DIR}/total.out")"
else
  echo "e2e tests:  n/a (no ${E2E_DIR}/covdata, run tests/e2e/coverage.sh collect ${E2E_DIR})"
fi
