# sensor_node logs
Files: baseline_<runid>.csv and resolution_<runid>.csv

| Column | Meaning |
|---|---|
| sample_no | Sample number |
| timestamp_ns | Time the sample was taken (CLOCK_MONOTONIC) |
| period_ns | Time since the previous sample |
| jitter_ns | period_ns minus 10 ms |
| exec_time_ns | Processing time of detection (ClockCycles). Excludes lock waiting and sending. Can include preemption by the producer |
| accel_x, accel_y, accel_z | Acceleration in g |
| gyro_mag | Gyroscope magnitude in deg/s |
| fault_injected | 0 none, 1 spike, 2 dropout, 3 stuck |
| fall_flag | 1 when a fall is confirmed |
| pulse_sent | yes, no, or fallback (actuator not running) |
| buffer_corruption_detected | 1 if the sample was half written |
| response_ns | Sample time to end of processing, including waiting |
| deadline_miss | 1 if response_ns is over 10 ms |

The last line starts with # and is the summary.

## Use in the report
1. Jitter graph: plot sample_no against jitter_ns.
2. Response graph: plot sample_no against response_ns, with a line at 10,000,000.
3. Table: baseline vs resolution for max jitter, WCET, max response,
   deadline misses, corrupted samples and falls.
