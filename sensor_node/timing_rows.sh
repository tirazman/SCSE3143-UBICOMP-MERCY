#!/bin/sh
# Print the sensor_node rows for docs/timing_table.md from a CSV summary.
# First time only (repo root):  chmod +x sensor_node/run_traced.sh sensor_node/run_compare.sh sensor_node/timing_rows.sh
# Usage: ./sensor_node/timing_rows.sh logs/sensor_node/resolution_<time>.csv   (from the repo root)
# Producer Ci excludes the demo sleep and lock wait (prod_wcet_ns in the SUMMARY).
CSV=$1
[ -f "$CSV" ] || { echo "Usage: $0 <csv file>"; exit 1; }
S=$(grep '^# SUMMARY' "$CSV")
get() { echo "$S" | tr ' ' '\n' | grep "^$1=" | cut -d= -f2; }
us() { awk -v n="$1" 'BEGIN{printf "%.1f", n/1000}'; }

CONS=$(get wcet_ns); PROD=$(get prod_wcet_ns); RESP=$(get max_response_ns)
echo "| Task | Ti (ms) | Ci = WCET (us) | Di (ms) | Max response (us) |"
echo "|------|---------|----------------|---------|-------------------|"
echo "| sensor_node producer | 10 | $(us $PROD) | 10 | - |"
echo "| sensor_node consumer | 10 | $(us $CONS) | 10 | $(us $RESP) |"
echo "(WCET = largest Ci measured in this run; take the value from the resolution run)"
echo "(producer Ci excludes the demo sleep and lock wait)"