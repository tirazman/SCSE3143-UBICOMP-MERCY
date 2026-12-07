// sensor_node/actuator_safety.cpp
// Member 2: Hard Real-Time Actuator & Safety Lead
// Implements actuator_ctrl (SCHED_FIFO 30, pthread_cond_wait, PTHREAD_PRIO_INHERIT, WCET)
// and watchdog (SCHED_FIFO 29, 250 ms heartbeat liveness monitor).

#include "actuator_safety.h"
#include "uc_mercy_ipc.h"

#include <algorithm>
#include <cstdio>
#include <pthread.h>
#include <sched.h>
#include <time.h>
#include <sys/neutrino.h>
#include <sys/syspage.h>
#include <sys/trace.h>

// Condition variable and shared payload protected by g_loc_mutex
static pthread_cond_t g_act_cond = PTHREAD_COND_INITIALIZER;
static bool     g_act_pending    = false;
static int      g_act_code       = 0;
static int      g_act_value      = 0;
static double   g_act_lat        = 0.0;
static double   g_act_lon        = 0.0;
static uint64_t g_act_trigger_ns = 0;

// Public metrics & heartbeat
std::atomic<uint32_t> g_heartbeat{0};
int64_t g_act_wcet_ns     = 0;
int64_t g_act_max_resp_ns = 0;
int     g_act_count       = 0;
int     g_wd_alerts       = 0;

static uint64_t local_now_ns() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000000ull + ts.tv_nsec;
}

static int64_t local_cycles_to_ns(uint64_t cycles) {
    return static_cast<int64_t>(cycles * 1e9 / SYSPAGE_ENTRY(qtime)->cycles_per_sec);
}

static void local_sleep_ns(long ns) {
    timespec ts = {ns / 1000000000L, ns % 1000000000L};
    nanosleep(&ts, nullptr);
}

static void setup_m2_thread(int priority) {
    ThreadCtl(_NTO_TCTL_RUNMASK, reinterpret_cast<void*>(0x1)); // Bind to CPU 0
    sched_param p = {};
    p.sched_priority = priority;
    int rc = pthread_setschedparam(pthread_self(), SCHED_FIFO, &p);
    if (rc != 0) {
        fprintf(stderr, "[Member 2] warning: priority %d not set (error %d)\n", priority, rc);
    }
}

void actuator_init() {
    pthread_cond_init(&g_act_cond, nullptr);
    g_act_pending = false;
    g_act_wcet_ns = 0;
    g_act_max_resp_ns = 0;
    g_act_count = 0;
    g_wd_alerts = 0;
}

void actuator_trigger(int code, int value, double lat, double lon) {
    uint64_t t_trig = local_now_ns();
    pthread_mutex_lock(&g_loc_mutex);
    g_act_code       = code;
    g_act_value      = value;
    g_act_lat        = lat;
    g_act_lon        = lon;
    g_act_trigger_ns = t_trig;
    g_act_pending    = true;
    pthread_cond_signal(&g_act_cond);
    pthread_mutex_unlock(&g_loc_mutex);
}

void actuator_shutdown() {
    pthread_mutex_lock(&g_loc_mutex);
    pthread_cond_broadcast(&g_act_cond);
    pthread_mutex_unlock(&g_loc_mutex);
}

// ===================== ACTUATOR_CTRL THREAD (PRIO 30) =====================
void* actuator_ctrl(void*) {
    setup_m2_thread(PRIO_ACTUATOR);

    while (true) {
        pthread_mutex_lock(&g_loc_mutex);
        while (!g_act_pending && !g_stop) {
            pthread_cond_wait(&g_act_cond, &g_loc_mutex);
        }
        if (g_stop && !g_act_pending) {
            pthread_mutex_unlock(&g_loc_mutex);
            break;
        }

        uint64_t c0 = ClockCycles();
        int64_t resp_ns = static_cast<int64_t>(local_now_ns() - g_act_trigger_ns);
        int code    = g_act_code;
        int value   = g_act_value;
        double lat  = g_act_lat;
        double lon  = g_act_lon;
        g_act_pending = false;

#ifdef _NTO_TRACE_INSERTUSRSTREVENT
        char buf[40];
        snprintf(buf, sizeof buf, "actuator_fire val=%d", value);
        TraceEvent(_NTO_TRACE_INSERTUSRSTREVENT, 6, buf);
#endif

        if (code == ubicomp::PULSE_FALL_DETECTED) {
            printf("[ACTUATOR prio=%d] EMERGENCY SOS! peak=%.2fg loc=(%.4f,%.4f) resp=%lld ns\n",
                   PRIO_ACTUATOR, value / 1000.0, lat, lon,
                   static_cast<long long>(resp_ns));
        } else if (code == ubicomp::PULSE_ANOMALY) {
            printf("[ACTUATOR prio=%d] ANOMALY WARNING sample=%d resp=%lld ns\n",
                   PRIO_ACTUATOR, value, static_cast<long long>(resp_ns));
        } else {
            printf("[ACTUATOR prio=%d] FAULT RECOVERY sample=%d resp=%lld ns\n",
                   PRIO_ACTUATOR, value, static_cast<long long>(resp_ns));
        }

        int64_t exec_ns = local_cycles_to_ns(ClockCycles() - c0);
        g_act_wcet_ns     = std::max(g_act_wcet_ns, exec_ns);
        g_act_max_resp_ns = std::max(g_act_max_resp_ns, resp_ns);
        g_act_count++;

        pthread_mutex_unlock(&g_loc_mutex);
    }
    return nullptr;
}

// ===================== WATCHDOG THREAD (PRIO 29) =====================
void* watchdog(void*) {
    setup_m2_thread(PRIO_WATCHDOG);
    uint32_t last_hb = 0;

    while (!g_stop) {
        local_sleep_ns(WATCHDOG_MS * 1000000L);
        if (g_stop) break;

        uint32_t cur_hb = g_heartbeat.load();
        if (cur_hb == last_hb && cur_hb > 0) {
            g_wd_alerts++;
            printf("[WATCHDOG ALERT prio=%d] Liveness stall at heartbeat=%u!\n",
                   PRIO_WATCHDOG, static_cast<unsigned>(cur_hb));
        }
        last_hb = cur_hb;
    }
    return nullptr;
}