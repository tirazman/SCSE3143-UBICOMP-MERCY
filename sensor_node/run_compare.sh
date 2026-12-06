#!/bin/sh
# Build and run baseline, then resolution, then print them side by side.
# First time only (repo root):  chmod +x sensor_node/run_traced.sh sensor_node/run_compare.sh sensor_node/timing_rows.sh
# Usage: ./sensor_node/run_compare.sh          (run from the repo root, as root)
set -e
mkdir -p logs/sensor_node
for MODE in baseline resolution; do
    make -C sensor_node MODE=$MODE
    echo "=== running $MODE (30 s) ==="
    sensor_node/build/$MODE/sensor_node > logs/sensor_node/$MODE.txt
done

val() { grep '^# SUMMARY' "logs/sensor_node/$1.txt" | tr ' ' '\n' | grep "^$2=" | cut -d= -f2; }
ms() { awk -v n="$1" 'BEGIN{printf "%.2f", n/1e6}'; }
row() { printf "%-26s %14s %14s\n" "$1" "$2" "$3"; }

echo
row "Metric" "baseline" "resolution"
row "--------------------------" "--------------" "--------------"
row "max jitter (ms)"       "$(ms $(val baseline jitter_max_ns))"   "$(ms $(val resolution jitter_max_ns))"
row "WCET consumer (ms)"     "$(ms $(val baseline wcet_ns))"         "$(ms $(val resolution wcet_ns))"
row "max response (ms)"      "$(ms $(val baseline max_response_ns))" "$(ms $(val resolution max_response_ns))"
row "deadline misses"        "$(val baseline deadline_misses)"       "$(val resolution deadline_misses)"
row "corrupted samples"      "$(val baseline corrupted)"             "$(val resolution corrupted)"
row "falls detected"         "$(val baseline falls)"                 "$(val resolution falls)"
