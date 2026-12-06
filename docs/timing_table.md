# Timing parameters
Values marked "measure" must come from your own QNX runs.

| Module | Task | Ti (ms) | Ci (ms) | Di (ms) | Pi |
|---|---|---|---|---|---|
| sensor_node | producer | 10 | measure (.kev) | 10 | 26 |
| sensor_node | consumer / fall detection | 10 | measure (CSV wcet) | 10 | 25 |
| sensor_node | stress (test load) | 500 | 30 (set) | 500 | 20 |
| sensor_node | gps_logger | about 500 | 4 (set) | 500 | 10 |
| actuator_ctrl | Member 2 | TODO | TODO | TODO | TODO |
| ipc_security_broker | Member 3 | TODO | TODO | TODO | TODO |
| telemetry_genai_client | Member 4 | TODO | TODO | TODO | TODO |
