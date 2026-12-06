// sensor_node/sensor_node.cpp
//   Member 1: Edge Sensor & Context-Awareness (producer, consumer, stress, gps_logger)
//   Member 2: Hard Real-Time Actuator & Safety Lead (actuator_ctrl, watchdog)
//
// Threads (QNX: bigger number = higher priority, all SCHED_FIFO)
//   actuator_ctrl 30  hard real-time SOS actuator on fall/pulse  (HIGHEST - Member 2)
//   watchdog      29  monitors sensor/consumer liveness          (SAFETY  - Member 2)
//   main          28  process initialization & join
//   producer      26  samples IMU every 10 ms (periodic timer)
//   consumer      25  reads ring buffer, detects faults and falls
//   stress        20  busy CPU work, uses no lock                (MEDIUM)
//   gps_logger    10  updates location while holding g_mutex     (LOW)
//
// BASELINE (-DBASELINE): ring buffer NOT locked (race condition) and
//   g_mutex has PTHREAD_PRIO_NONE (priority inversion delays actuator_ctrl).
// RESOLUTION (default): ring buffer locked, g_mutex uses PTHREAD_PRIO_INHERIT.

#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <vector>

#include <pthread.h>
#include <sched.h>
#include <semaphore.h>
#include <time.h>
#include <sys/dispatch.h>   // name_open, name_attach
#include <sys/neutrino.h>   // pulses, ThreadCtl, ClockCycles, TimerTimeout
#include <sys/stat.h>
#include <sys/syspage.h>    // cycles_per_sec

#include "uc_mercy_ipc.h"

using namespace std;

// ===================== CONSTANTS =====================
const int    PERIOD_MS   = 10;     // Ti: paper samples at 100 Hz
const int    RUN_SECONDS = 30;     // auto-stop
const int    BUFFER_SIZE = 64;
const double DEADLINE_MS = 10.0;   // Di

// Fall thresholds from Tseng et al. (2025)
const double TRIGGER_G = 0.8;      // SVM below this starts a check
const double IMPACT_G  = 1.4;      // SVM above this = impact

const int WINDOW       = 200;      // samples after trigger (2 s)
const int STILL_FROM   = 151;      // stillness window: samples 151..200
const int POSTURE_FROM = 181;      // posture window:   samples 181..200

const double STILL_ACC_G    = 0.1;
const double STILL_GYRO_DPS = 10.0;
const double POSTURE_DEG    = 60.0;
const double PI             = 3.14159265358979;

// Fault-check values
const double SPIKE_G     = 3.0;
const int    STUCK_COUNT = 20;
const int    AVG_LEN     = 5;

// Thread priorities (Pi) - Member 2 holds highest SCHED_FIFO priorities
const int  PRIO_ACTUATOR = 30, PRIO_WATCHDOG = 29,
           PRIO_MAIN = 28, PRIO_PRODUCER = 26, PRIO_CONSUMER = 25,
           PRIO_STRESS = 20, PRIO_LOGGER = 10;

const int  LOGGER_PERIOD_MS = 500;
const int  LOGGER_HOLD_MS   = 4;
const int  STRESS_MS        = 30;
const int  WIDEN_EVERY      = 10;
const long WIDEN_NS         = 200000;
const int  WATCHDOG_MS      = 250; // Watchdog checks liveness every 250 ms

const int TOTAL_SAMPLES = RUN_SECONDS * 1000 / PERIOD_MS;
const int TIMER_PULSE   = _PULSE_CODE_MINAVAIL + 10;

#ifdef BASELINE
const char* const MODE_NAME = "baseline";
#else
const char* const MODE_NAME = "resolution";
#endif

// ===================== DATA TYPES =====================
enum Fault { NONE = 0, SPIKE = 1, DROPOUT = 2, STUCK = 3 };

struct Sample {
    uint32_t seq_begin;
    uint64_t release_ns;
    int64_t  period_ns;
    float ax, ay, az;
    float gyro;
    int   fault;
    uint32_t seq_end;
};

struct Location { float lat, lon; };

struct Row {
    uint32_t n;
    uint64_t t;
    int64_t  period, jitter, exec, response;
    float ax, ay, az, gyro;
    int fault, fall;
    const char* pulse;
    int corrupt, miss;
};

// ===================== SHARED DATA =====================
Sample g_ring[BUFFER_SIZE];
atomic<unsigned> g_head{0}, g_tail{0};
Location g_location = {1.5593f, 103.6381f};
pthread_mutex_t g_mutex;                      // Shared lock (inherits priority in resolution)
sem_t g_data_sem, g_stress_sem;
atomic<bool> g_stop{false};

// Member 2: Actuator condition variable & Watchdog liveness state
pthread_cond_t g_act_cond = PTHREAD_COND_INITIALIZER;
bool           g_act_pending = false;
int            g_act_code    = 0;
int            g_act_value   = 0;
uint64_t       g_act_trigger_ns = 0;

atomic<uint32_t> g_heartbeat{0};              // Updated by consumer loop
int64_t g_act_wcet_ns = 0;                    // Worst-Case Execution Time of actuator
int64_t g_act_max_resp_ns = 0;                // Worst-case response latency of actuator
int     g_act_count = 0;
int     g_wd_alerts = 0;

void ring_lock() {
#ifndef BASELINE
    pthread_mutex_lock(&g_mutex);
#endif
}
void ring_unlock() {
#ifndef BASELINE
    pthread_mutex_unlock(&g_mutex);
#endif
}

// ===================== HELPERS =====================
uint64_t now_ns() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000000ull + ts.tv_nsec;
}

int64_t cycles_to_ns(uint64_t cycles) {
    return static_cast<int64_t>(cycles * 1e9 / SYSPAGE_ENTRY(qtime)->cycles_per_sec);
}

void sleep_ns(long ns) {
    timespec ts = {ns / 1000000000L, ns % 1000000000L};
    nanosleep(&ts, nullptr);
}

void burn_cpu_ms(int ms) {
    timespec a, b;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &a);
    do {
        clock_gettime(CLOCK_THREAD_CPUTIME_ID, &b);
    } while ((b.tv_sec - a.tv_sec) * 1000.0 + (b.tv_nsec - a.tv_nsec) / 1e6 < ms);
}

void setup_thread(int priority) {
    if (ThreadCtl(_NTO_TCTL_RUNMASK, reinterpret_cast<void*>(0x1)) == -1)
        perror("warning: could not bind to CPU 0");
    sched_param p;
    p.sched_priority = priority;
    int rc = pthread_setschedparam(pthread_self(), SCHED_FIFO, &p);
    if (rc != 0)
        fprintf(stderr, "warning: priority %d not set (error %d)\n", priority, rc);
}

// ===================== SENSOR SIMULATION + FAULT INJECTION =====================
Sample simulate(int n) {
    static mt19937 rng(42);
    static normal_distribution<float> noise(0.0f, 0.02f);
    static Sample last = {};

    int k = (n - 1) % 1000;
    Sample s = {};
    s.ax = noise(rng);
    s.ay = 1.0f + noise(rng);
    s.az = noise(rng);
    s.gyro = 15.0f + 200.0f * fabs(noise(rng));

    if (k >= 300 && k < 330) {
        s.ay = 0.4f + noise(rng);
        s.gyro = 120.0f;
    } else if (k >= 330 && k < 335) {
        s.ax = s.ay = s.az = 1.5f;
        s.gyro = 250.0f;
    } else if (k >= 335 && k < 600) {
        s.ay = noise(rng);
        s.az = 1.0f + noise(rng);
        s.gyro = 2.0f + 20.0f * fabs(noise(rng));
    }

    if (k == 700) {
        s.ax = 6.0f; s.fault = SPIKE;
    } else if (k >= 800 && k < 805) {
        s.ax = s.ay = s.az = s.gyro = 0.0f; s.fault = DROPOUT;
    } else if (k >= 900 && k < 930) {
        s.ax = last.ax; s.ay = last.ay; s.az = last.az; s.fault = STUCK;
    }
    last = s;
    return s;
}

// ===================== FALL DETECTION =====================
double mean_of(const double* v, int from, int to) {
    double sum = 0;
    for (int i = from; i <= to; i++) sum += v[i];
    return sum / (to - from + 1);
}

double sd_of(const double* v, int from, int to) {
    double m = mean_of(v, from, to), sum = 0;
    for (int i = from; i <= to; i++) sum += (v[i] - m) * (v[i] - m);
    return sqrt(sum / (to - from + 1));
}

bool fall_check(double svm, double gyro, double ax, double ay, double az, double& peak) {
    static bool active = false;
    static int i = 0;
    static double best = 0;
    static double acc[WINDOW + 1], gyr[WINDOW + 1], ang[WINDOW + 1];

    if (!active) {
        if (svm < TRIGGER_G) { active = true; i = 0; best = 0; }
        return false;
    }
    i++;
    if (svm > best) best = svm;
    acc[i] = svm;
    gyr[i] = gyro;
    ang[i] = atan2(ay, sqrt(ax * ax + az * az)) * 180.0 / PI;
    if (i < WINDOW) return false;

    active = false;
    peak = best;
    return best > IMPACT_G
        && sd_of(acc, STILL_FROM, WINDOW) < STILL_ACC_G
        && sd_of(gyr, STILL_FROM, WINDOW) < STILL_GYRO_DPS
        && fabs(mean_of(ang, POSTURE_FROM, WINDOW)) < POSTURE_DEG;
}

// ===================== PULSE AND MESSAGE SENDING =====================
// Triggers Member 2's actuator_ctrl thread via condition variable + QNX Pulse
const char* trigger_actuator(int code, int value) {
    uint64_t t_trig = now_ns();

    // Signal Member 2's hard real-time actuator thread (subject to g_mutex priority inheritance)
    pthread_mutex_lock(&g_mutex);
    g_act_code       = code;
    g_act_value      = value;
    g_act_trigger_ns = t_trig;
    g_act_pending    = true;
    pthread_cond_signal(&g_act_cond);
    pthread_mutex_unlock(&g_mutex);

    // Also send native QNX Pulse to ACTUATOR_NAME if external listener attaches
    static int coid = -1;
    if (coid == -1) coid = name_open(ubicomp::ACTUATOR_NAME, 0);
    if (coid != -1 && MsgSendPulse(coid, PRIO_ACTUATOR, code, value) != -1)
        return "yes";
    if (coid != -1) { name_close(coid); coid = -1; }
    return "cond_var";
}

void send_to_broker(ubicomp::AlertType type, uint32_t seq, float peak, Location loc) {
    static int coid = -1;
    if (coid == -1) coid = name_open(ubicomp::BROKER_NAME, 0);
    if (coid == -1) return;

    ubicomp::AlertMsg msg = {};
    msg.type = type;
    msg.seq = seq;
    msg.timestamp_ns = now_ns();
    msg.peak_g = peak;
    msg.lat = loc.lat;
    msg.lon = loc.lon;
    msg.checksum = ubicomp::checksum_of(msg);

    ubicomp::AlertReply reply = {};
    uint64_t limit = 2000000;
    TimerTimeout(CLOCK_MONOTONIC, _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                 nullptr, &limit, nullptr);
    if (MsgSend(coid, &msg, sizeof msg, &reply, sizeof reply) == -1) {
        perror("broker send failed");
        name_close(coid);
        coid = -1;
    }
}

// ===================== MEMBER 2: HARD REAL-TIME ACTUATOR (PRIO 30) =====================
void* actuator_ctrl(void*) {
    setup_thread(PRIO_ACTUATOR); // Highest SCHED_FIFO priority (30)

    while (true) {
        pthread_mutex_lock(&g_mutex);
        while (!g_act_pending && !g_stop) {
            pthread_cond_wait(&g_act_cond, &g_mutex);
        }
        if (g_stop && !g_act_pending) {
            pthread_mutex_unlock(&g_mutex);
            break;
        }

        // Start WCET & response latency measurement
        uint64_t c0 = ClockCycles();
        int64_t resp_ns = static_cast<int64_t>(now_ns() - g_act_trigger_ns);
        int code  = g_act_code;
        int value = g_act_value;
        Location loc = g_location;
        g_act_pending = false;

        // Hard real-time emergency response (simulated buzzer + NB-IoT SOS dispatch)
        if (code == ubicomp::PULSE_FALL_DETECTED) {
            printf("[ACTUATOR prio=%d] EMERGENCY SOS DISPATCHED! peak=%.2fg loc=(%.4f,%.4f) resp=%lld ns\n",
                   PRIO_ACTUATOR, value / 1000.0, loc.lat, loc.lon,
                   static_cast<long long>(resp_ns));
        } else if (code == ubicomp::PULSE_ANOMALY) {
            printf("[ACTUATOR prio=%d] ANOMALY WARNING at sample=%d resp=%lld ns\n",
                   PRIO_ACTUATOR, value, static_cast<long long>(resp_ns));
        } else {
            printf("[ACTUATOR prio=%d] SENSOR FAULT RECOVERY at sample=%d resp=%lld ns\n",
                   PRIO_ACTUATOR, value, static_cast<long long>(resp_ns));
        }

        int64_t exec_ns = cycles_to_ns(ClockCycles() - c0);
        if (exec_ns > g_act_wcet_ns)     g_act_wcet_ns = exec_ns;
        if (resp_ns > g_act_max_resp_ns) g_act_max_resp_ns = resp_ns;
        g_act_count++;

        pthread_mutex_unlock(&g_mutex);
    }
    return nullptr;
}

// ===================== MEMBER 2: SAFETY WATCHDOG (PRIO 29) =====================
void* watchdog(void*) {
    setup_thread(PRIO_WATCHDOG); // Safety monitor priority (29)
    uint32_t last_hb = 0;

    while (!g_stop) {
        sleep_ns(WATCHDOG_MS * 1000000L);
        if (g_stop) break;

        uint32_t cur_hb = g_heartbeat.load();
        if (cur_hb == last_hb && cur_hb > 0) {
            g_wd_alerts++;
            printf("[WATCHDOG ALERT prio=%d] System liveness stall detected at heartbeat=%u!\n",
                   PRIO_WATCHDOG, cur_hb);
        }
        last_hb = cur_hb;
    }
    return nullptr;
}

// ===================== PRODUCER (periodic timer) =====================
void* producer(void*) {
    setup_thread(PRIO_PRODUCER);

    int chid = ChannelCreate(_NTO_CHF_PRIVATE);
    int coid = ConnectAttach(0, 0, chid, _NTO_SIDE_CHANNEL, 0);
    sigevent ev;
    SIGEV_PULSE_INIT(&ev, coid, PRIO_PRODUCER, TIMER_PULSE, 0);
    timer_t timer;
    itimerspec its = {};
    its.it_value.tv_nsec = PERIOD_MS * 1000000L;
    its.it_interval.tv_nsec = PERIOD_MS * 1000000L;

    if (chid == -1 || coid == -1 ||
        timer_create(CLOCK_MONOTONIC, &ev, &timer) == -1 ||
        timer_settime(timer, 0, &its, nullptr) == -1) {
        perror("timer setup failed");
        exit(EXIT_FAILURE);
    }

    uint64_t prev = 0;
    for (int n = 1; n <= TOTAL_SAMPLES; n++) {
        _pulse pulse;
        if (MsgReceivePulse(chid, &pulse, sizeof pulse, nullptr) == -1) break;

        uint64_t t = now_ns();
        Sample s = simulate(n);
        s.release_ns = t;
        s.period_ns = prev ? static_cast<int64_t>(t - prev) : PERIOD_MS * 1000000LL;
        prev = t;

        ring_lock();
        unsigned h = g_head.load();
        Sample& slot = g_ring[h % BUFFER_SIZE];
        g_head.store(h + 1);
        sem_post(&g_data_sem);

        slot.seq_begin = n;
        slot.release_ns = s.release_ns;
        slot.period_ns = s.period_ns;
        slot.ax = s.ax; slot.ay = s.ay; slot.az = s.az;
        if (n % WIDEN_EVERY == 0) sleep_ns(WIDEN_NS);
        slot.gyro = s.gyro;
        slot.fault = s.fault;
        slot.seq_end = n;
        ring_unlock();
    }

    timer_delete(timer);
    ConnectDetach(coid);
    ChannelDestroy(chid);
    g_stop = true;

    // Wake all waiting threads cleanly on shutdown
    sem_post(&g_data_sem);
    sem_post(&g_stress_sem);
    pthread_mutex_lock(&g_mutex);
    pthread_cond_broadcast(&g_act_cond);
    pthread_mutex_unlock(&g_mutex);
    return nullptr;
}

// ===================== CONSUMER (processing) =====================
void* consumer(void* arg) {
    vector<Row>& rows = *static_cast<vector<Row>*>(arg);
    setup_thread(PRIO_CONSUMER);

    double window[AVG_LEN];
    for (int i = 0; i < AVG_LEN; i++) window[i] = 1.0;
    int w = 0, same = 0;
    bool in_fault = false;
    Sample good = {};
    good.ay = 1.0f;
    float prev_ax = 0, prev_ay = 0, prev_az = 0;

    while (true) {
        sem_wait(&g_data_sem);
        if (g_tail.load() == g_head.load()) {
            if (g_stop) break;
            continue;
        }

        // Feed Member 2's safety watchdog heartbeat
        g_heartbeat.fetch_add(1);

        pthread_mutex_lock(&g_mutex);
        Location loc = g_location;
        pthread_mutex_unlock(&g_mutex);

        ring_lock();
        unsigned t = g_tail.load();
        Sample s = g_ring[t % BUFFER_SIZE];
        g_tail.store(t + 1);
        ring_unlock();

        uint64_t c0 = ClockCycles();
        bool corrupt = (s.seq_begin != s.seq_end);

        double raw = sqrt(s.ax * s.ax + s.ay * s.ay + s.az * s.az);
        double avg = 0;
        for (int i = 0; i < AVG_LEN; i++) avg += window[i];
        avg /= AVG_LEN;

        if (s.ax == prev_ax && s.ay == prev_ay && s.az == prev_az) same++; else same = 0;
        prev_ax = s.ax; prev_ay = s.ay; prev_az = s.az;

        bool dropout = (raw == 0.0);
        bool stuck   = (same >= STUCK_COUNT);
        bool spike   = !dropout && fabs(raw - avg) > SPIKE_G;
        bool bad     = dropout || stuck || spike;
        if (!bad) {
            good = s;
            window[w] = raw;
            w = (w + 1) % AVG_LEN;
        }

        double svm = sqrt(good.ax * good.ax + good.ay * good.ay + good.az * good.az);
        double peak = 0;
        bool fall = fall_check(svm, good.gyro, good.ax, good.ay, good.az, peak);

        int64_t exec = cycles_to_ns(ClockCycles() - c0);

        const char* pulse = "no";
        if (fall) {
            pulse = trigger_actuator(ubicomp::PULSE_FALL_DETECTED, static_cast<int>(peak * 1000));
            send_to_broker(ubicomp::AlertType::FallDetected, s.seq_begin,
                           static_cast<float>(peak), loc);
            printf("FALL detected at sample %u (peak %.2f g)\n", s.seq_begin, peak);
        } else if (bad && !in_fault) {
            int code = spike ? ubicomp::PULSE_ANOMALY : ubicomp::PULSE_SENSOR_FAULT;
            ubicomp::AlertType type =
                spike ? ubicomp::AlertType::Anomaly : ubicomp::AlertType::SensorFault;
            pulse = trigger_actuator(code, static_cast<int>(s.seq_begin));
            send_to_broker(type, s.seq_begin, static_cast<float>(raw), loc);
        }
        in_fault = bad;

        int64_t response = static_cast<int64_t>(now_ns() - s.release_ns);
        Row r = {s.seq_begin, s.release_ns, s.period_ns,
                 s.period_ns - PERIOD_MS * 1000000LL, exec, response,
                 s.ax, s.ay, s.az, s.gyro, s.fault, fall ? 1 : 0, pulse,
                 corrupt ? 1 : 0, response > DEADLINE_MS * 1e6 ? 1 : 0};
        rows.push_back(r);
    }
    return nullptr;
}

// ===================== LOW priority: GPS logger =====================
void* gps_logger(void*) {
    setup_thread(PRIO_LOGGER);
    while (!g_stop) {
        sleep_ns(LOGGER_PERIOD_MS * 1000000L);
        pthread_mutex_lock(&g_mutex);
        sem_post(&g_stress_sem);
        g_location.lat += 0.00001f;
        burn_cpu_ms(LOGGER_HOLD_MS);
        pthread_mutex_unlock(&g_mutex);
    }
    return nullptr;
}

// ===================== MEDIUM priority: CPU stress =====================
void* stress(void*) {
    setup_thread(PRIO_STRESS);
    while (true) {
        sem_wait(&g_stress_sem);
        if (g_stop) break;
        burn_cpu_ms(STRESS_MS);
    }
    return nullptr;
}

// ===================== CSV + SUMMARY =====================
void write_log(const vector<Row>& rows) {
    mkdir("logs", 0777);
    mkdir("logs/sensor_node", 0777);
    char path[128];
    snprintf(path, sizeof path, "logs/sensor_node/%s_%ld.csv",
             MODE_NAME, static_cast<long>(time(nullptr)));
    FILE* f = fopen(path, "w");
    if (!f) { perror(path); return; }

    fprintf(f, "sample_no,timestamp_ns,period_ns,jitter_ns,exec_time_ns,"
               "accel_x,accel_y,accel_z,gyro_mag,fault_injected,fall_flag,"
               "pulse_sent,buffer_corruption_detected,response_ns,deadline_miss\n");

    long long jmin = 0, jmax = 0, wcet = 0, rmax = 0;
    double jsum = 0;
    int misses = 0, corrupted = 0, falls = 0;

    for (size_t i = 0; i < rows.size(); i++) {
        const Row& r = rows[i];
        fprintf(f, "%u,%llu,%lld,%lld,%lld,%.3f,%.3f,%.3f,%.1f,%d,%d,%s,%d,%lld,%d\n",
                r.n, static_cast<unsigned long long>(r.t),
                static_cast<long long>(r.period), static_cast<long long>(r.jitter),
                static_cast<long long>(r.exec), r.ax, r.ay, r.az, r.gyro,
                r.fault, r.fall, r.pulse, r.corrupt,
                static_cast<long long>(r.response), r.miss);

        if (i == 0 || r.jitter < jmin) jmin = r.jitter;
        if (i == 0 || r.jitter > jmax) jmax = r.jitter;
        jsum += r.jitter;
        if (r.exec > wcet) wcet = r.exec;
        if (r.response > rmax) rmax = r.response;
        misses += r.miss; corrupted += r.corrupt; falls += r.fall;
    }

    char sum[420];
    snprintf(sum, sizeof sum,
        "# SUMMARY mode=%s samples=%zu jitter_ns(min/avg/max)=%lld/%.0f/%lld "
        "wcet_ns=%lld max_response_ns=%lld deadline_misses=%d corrupted=%d falls=%d "
        "actuator_events=%d actuator_wcet_ns=%lld actuator_max_resp_ns=%lld wd_alerts=%d\n",
        MODE_NAME, rows.size(), jmin, rows.empty() ? 0.0 : jsum / rows.size(), jmax,
        wcet, rmax, misses, corrupted, falls,
        g_act_count, static_cast<long long>(g_act_wcet_ns),
        static_cast<long long>(g_act_max_resp_ns), g_wd_alerts);
    fputs(sum, f);
    fputs(sum, stdout);
    fclose(f);
    printf("log written to %s\n", path);
}

// ===================== MAIN =====================
int main() {
    printf("sensor_node starting in %s mode for %d s (Actuator prio=%d, Watchdog prio=%d)\n",
           MODE_NAME, RUN_SECONDS, PRIO_ACTUATOR, PRIO_WATCHDOG);
    setup_thread(PRIO_MAIN);

    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
#ifdef BASELINE
    pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_NONE);
#else
    pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_INHERIT);
#endif
    pthread_mutex_init(&g_mutex, &attr);
    pthread_mutexattr_destroy(&attr);
    sem_init(&g_data_sem, 0, 0);
    sem_init(&g_stress_sem, 0, 0);

    vector<Row> rows;
    rows.reserve(TOTAL_SAMPLES);

    pthread_t t_actuator, t_watchdog, t_consumer, t_stress, t_logger, t_producer;
    pthread_create(&t_actuator, nullptr, actuator_ctrl, nullptr);
    pthread_create(&t_watchdog, nullptr, watchdog,      nullptr);
    pthread_create(&t_consumer, nullptr, consumer,      &rows);
    pthread_create(&t_stress,   nullptr, stress,        nullptr);
    pthread_create(&t_logger,   nullptr, gps_logger,    nullptr);
    pthread_create(&t_producer, nullptr, producer,      nullptr);

    pthread_join(t_producer, nullptr);
    pthread_join(t_consumer, nullptr);
    pthread_join(t_actuator, nullptr);
    pthread_join(t_watchdog, nullptr);
    pthread_join(t_stress,   nullptr);
    pthread_join(t_logger,   nullptr);

    write_log(rows);
    pthread_cond_destroy(&g_act_cond);
    pthread_mutex_destroy(&g_mutex);
    sem_destroy(&g_data_sem);
    sem_destroy(&g_stress_sem);
    return 0;
}