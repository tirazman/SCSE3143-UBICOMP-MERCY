// sensor_node/actuator_safety.h
// Member 2: Hard Real-Time Actuator & Safety Lead (Process 1 threads)
#pragma once

#include <atomic>
#include <cstdint>
#include <pthread.h>

// Priorities (above Member 1's producer=26 and consumer=25)
constexpr int PRIO_ACTUATOR = 30;
constexpr int PRIO_WATCHDOG = 29;
constexpr int WATCHDOG_MS   = 250;

// Shared state between Member 1 (sensor_node.cpp) and Member 2 (actuator_safety.cpp)
extern pthread_mutex_t    g_loc_mutex;
extern std::atomic<bool>  g_stop;
extern std::atomic<uint32_t> g_heartbeat;

// Metrics logged in # SUMMARY
extern int64_t g_act_wcet_ns;
extern int64_t g_act_max_resp_ns;
extern int     g_act_count;
extern int     g_wd_alerts;

// Helper hooks called by sensor_node.cpp
void actuator_init();
void actuator_trigger(int code, int value, double lat, double lon);
void actuator_shutdown();

// Member 2 thread entry points
void* actuator_ctrl(void* arg);
void* watchdog(void* arg);