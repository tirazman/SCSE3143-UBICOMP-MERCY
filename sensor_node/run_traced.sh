#!/bin/sh
# Record a System Profiler trace (.kev) of one sensor_node run.
# Usage (as root, on the QNX VM):  ./run_traced.sh baseline|resolution
# Start ./security_broker (fresh) in another terminal BEFORE running this.
MODE=${1:-resolution}
SECS=${2:-70}          # trace length in seconds (the run takes about 52 s on the VM)
OUT=logs/sensor_node/$MODE.kev

# Use the repo layout if it exists, otherwise the copied file name (sensor_baseline / sensor_resolution)
BIN=sensor_node/build/$MODE/sensor_node
[ -x "$BIN" ] || BIN=./sensor_$MODE
[ -x "$BIN" ] || { echo "Cannot find the sensor binary for mode $MODE"; exit 1; }

mkdir -p logs/sensor_node
rm -f "$OUT"

# Time-based capture: tracelogger stops by itself after SECS seconds (no -d option)
tracelogger -f "$OUT" -s "$SECS" &
LOGGER=$!
sleep 2                      # let the logger start
"$BIN"
wait $LOGGER 2>/dev/null     # wait until the trace is finished and written

if [ -s "$OUT" ]; then
    echo "Trace saved: $OUT  ($(ls -l "$OUT" | awk '{print $5}') bytes)"
else
    echo "ERROR: $OUT is empty or missing. tracelogger did not record."
fi