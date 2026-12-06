#!/bin/sh
# Record a System Profiler trace (.kev) of one sensor_node run.
# First time only (repo root):  chmod +x sensor_node/run_traced.sh sensor_node/run_compare.sh sensor_node/timing_rows.sh
# Usage: ./sensor_node/run_traced.sh baseline|resolution      (run from the repo root, as root)
MODE=${1:-resolution}
BIN=sensor_node/build/$MODE/sensor_node
OUT=logs/sensor_node/$MODE.kev

[ -x "$BIN" ] || { echo "Build first: make -C sensor_node MODE=$MODE"; exit 1; }
mkdir -p logs/sensor_node

# tracelogger writes kernel events to the file; -d0 = run until we stop it
tracelogger -f "$OUT" -d0 &
LOGGER=$!
sleep 1                      # let the logger start
"$BIN"
slay -s SIGTERM tracelogger  # stop the logger (fallback: kill $LOGGER)
wait $LOGGER 2>/dev/null
echo "Trace saved: $OUT  (open it in Momentics / System Profiler)"
echo "To commit it: git add -f $OUT"