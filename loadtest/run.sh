#!/bin/bash
# Run all K6 load test scenarios and emit HTML reports.
# Usage: make loadtest
#        PRODUCER_URL=http://localhost:8080 CONSUMER_URL=http://localhost:8081 bash loadtest/run.sh

set -e

PRODUCER_URL="${PRODUCER_URL:-http://localhost:8080}"
CONSUMER_URL="${CONSUMER_URL:-http://localhost:8081}"
REPORT_DIR="loadtest/reports"

mkdir -p "$REPORT_DIR"

run_scenario() {
  local name="$1"
  local script="$2"
  echo ""
  echo "=========================================="
  echo "  Running: $name"
  echo "=========================================="
  k6 run \
    --out "json=${REPORT_DIR}/${name}.json" \
    -e "PRODUCER_URL=${PRODUCER_URL}" \
    -e "CONSUMER_URL=${CONSUMER_URL}" \
    "$script" \
    || { echo "[WARN] $name finished with non-zero exit (check thresholds)"; }
}

run_scenario "throughput" "loadtest/throughput.js"
run_scenario "burst"      "loadtest/burst.js"
run_scenario "sustained"  "loadtest/sustained.js"
run_scenario "ordering"   "loadtest/ordering.js"

echo ""
echo "All scenarios complete. Raw JSON results in ${REPORT_DIR}/"
