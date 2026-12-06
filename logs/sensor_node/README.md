# sensor_node logs
Files: baseline_<runid>.csv and resolution_<runid>.csv (one row per sample)

| Column | Meaning |
|---|---|
| sample_no | Sample number |
| release_ns | Nominal release time = start + n x 10 ms |
| wake_ns | When the producer really woke up |
| wake_delay_ns | wake_ns minus release_ns (timer lateness) |
| period_ns | Time since the previous wake-up |
| jitter_ns | period_ns minus 10 ms |
| exec_time_ns | Consumer processing time (ClockCycles). No lock wait, no sending |
| prod_exec_ns | Producer Ci: simulate() and the ring buffer write. Excludes the demo sleep and lock wait |
| loc_wait_ns | Time the consumer waited for the GPS location lock (inversion shows here) |
| response_ns | release_ns to end of processing, including waiting |
| deadline_miss | 1 if response_ns is over 10 ms |
| accel_x, accel_y, accel_z | Acceleration in g |
| gyro_x, gyro_y, gyro_z | Gyroscope in deg/s |
| gyro_mag | Gyroscope magnitude (worked out) |
| context | STANDING, FREE_FALL, IMPACT or LYING |
| fault_injected | IMU fault put in: 0 none, 1 spike, 2 dropout, 3 stuck |
| fault_detected | IMU fault the filter found (same codes) |
| gps_new | 1 on the sample that carries a GPS fix (1 Hz) |
| gps_fix | 0 = "no fix" |
| gps_lat, gps_lon | Last accepted location (held when a fix is rejected) |
| gps_fault_injected | 0 none, 1 no fix, 2 jump (only on GPS rows) |
| gps_fault_detected | Same codes, what the filter found |
| gps_stale | 1 if no good fix for over 1.5 s |
| fall_flag | 1 when a fall is confirmed |
| pulse_sent | yes, no, or fallback (actuator not running) |
| broker_status | none, ok, rejected, no_broker or error |
| buffer_corruption_detected | 1 if the sample was half written |
| prod_total_exec_ns | Old producer time: start to end, including the demo sleep and lock wait (for comparison) |

The last lines start with # : SUMMARY (timing), FAULTS (injected vs detected,
false rejections, detection latency in samples) and maybe a WARNING.
Compare faults with `naive_filter_false_rejections`: that is what a filter
without context would wrongly reject.

## Use in the report
1. Jitter graph: sample_no against jitter_ns.
2. Response graph: sample_no against response_ns, with a line at 10,000,000.
3. Inversion graph: sample_no against loc_wait_ns (baseline vs resolution).
4. Table: `sensor_node/run_compare.sh` prints it for you.

## System Profiler traces (.kev)
Record: `sensor_node/run_traced.sh baseline` and `sensor_node/run_traced.sh resolution`
Files: logs/sensor_node/baseline.kev and resolution.kev.
.kev files are ignored by .gitignore, so add them by force:

    git add -f logs/sensor_node/baseline.kev logs/sensor_node/resolution.kev

Look for the user markers: sample_start, sample_end, loc_lock_wait, loc_lock_got, fall_detected.