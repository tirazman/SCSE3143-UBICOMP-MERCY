# Timing parameters
"measure" = fill in from your own QNX run. Do not guess.

| Module | Task | Ti (ms) | Ci (us) | Di (ms) | Pi |
|---|---|---|---|---|---|
| sensor_node | producer | 10 | measure (see below) | 10 | 26 |
| sensor_node | consumer / fall detection | 10 | measure (see below) | 10 | 25 |
| sensor_node | stress (test load) | 500 | 30000 (set) | 500 | 20 |
| sensor_node | gps_logger | 500 | 4000 (set) | 500 | 10 |
| actuator_ctrl | actuator | event-driven (10 ms min inter-arrival) | 19.19 (measured max) | 10 | 30 |
| actuator_ctrl | watchdog | 500 | measure (from QNX run) | 500 | 29 |
| security_broker | ipc_security_broker (Member 3) | event-driven (10 ms min inter-arrival) | <max_proc_ns / 1000> (measured max) | 10 | 27 |
| telemetry | receiver | event-driven | Ci | 2 | 9 |
| telemetry | aggregator | 1000 | Ci | 1000 | 8 |
| telemetry | forwarder | 500 | Ci | 500 | 7 |

Ci = WCET = the largest processing time seen in the run (ClockCycles).
Producer Ci covers simulate() and the ring buffer write, and excludes the demo sleep and lock wait.
Consumer Ci covers the filter and fall check,
and excludes lock waiting and message sending. Also check these numbers against the
sample_start / sample_end markers in the .kev trace.