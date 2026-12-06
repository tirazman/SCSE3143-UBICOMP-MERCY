// sensor_node/sensor_node.cpp  (Member 1: Edge Sensor & Context-Awareness)
//
// Threads (QNX: bigger number = higher priority, all SCHED_FIFO)
//   producer     26  samples IMU every 10 ms (periodic timer), writes ring buffer
//   consumer     25  reads ring buffer, detects faults and falls   (HIGH)
//   stress       20  busy CPU work, uses no lock                   (MEDIUM)
//   gps_logger   10  updates location while holding the lock       (LOW)
//
// Timing parameters: Ti = 10 ms, Di = 10 ms, Ci = measured (exec_time_ns), Pi = priorities above
//
// BASELINE (-DBASELINE): ring buffer NOT locked (race condition) and the
//   mutex has no priority inheritance (priority inversion).
// RESOLUTION (default): ring buffer locked, mutex uses PTHREAD_PRIO_INHERIT.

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
#include <sys/dispatch.h>   // name_open
#include <sys/neutrino.h>   // pulses, ThreadCtl, ClockCycles, TimerTimeout
#include <sys/stat.h>
#include <sys/syspage.h>    // cycles_per_sec

#include "uc_mercy_ipc.h"

using namespace std;

// ===================== CONSTANTS (adjust here) =====================
const int    PERIOD_MS   = 10;     // Ti: paper samples at 100 Hz
const int    RUN_SECONDS = 30;     // auto-stop
const int    BUFFER_SIZE = 64;
const double DEADLINE_MS = 10.0;   // Di

// Fall thresholds from Tseng et al. (2025)

// 1. Free-fall dip, then impact
const double TRIGGER_G = 0.8;      // SVM below this starts a check
const double IMPACT_G  = 1.4;      // SVM above this = impact

// 2. Look at 200 samples after the trigger (2 s). Check for stillness and posture.
const int WINDOW       = 200;      // samples after trigger (2 s)
const int STILL_FROM   = 151;      // stillness window: samples 151..200
const int POSTURE_FROM = 181;      // posture window:   samples 181..200

// 3. Stillness and posture thresholds
const double STILL_ACC_G    = 0.1;   // std dev of acceleration SVM
const double STILL_GYRO_DPS = 10.0;  // std dev of gyro magnitude
const double POSTURE_DEG    = 60.0;  // |mean angle of y-axis|
const double PI             = 3.14159265358979;

// Our own fault-check values (NOT from the paper)
const double SPIKE_G     = 3.0;    // jump above the moving average
const int    STUCK_COUNT = 20;     // identical readings in a row
const int    AVG_LEN     = 5;      // moving average length

// Concurrency demo values (Pi)
const int  PRIO_MAIN = 28, PRIO_PRODUCER = 26, PRIO_CONSUMER = 25,
           PRIO_STRESS = 20, PRIO_LOGGER = 10;
const int  LOGGER_PERIOD_MS = 500;
const int  LOGGER_HOLD_MS   = 4;     // CPU time spent holding the lock
const int  STRESS_MS        = 30;    // CPU time of the medium thread
const int  WIDEN_EVERY      = 10;    // every 10th write is slowed down
const long WIDEN_NS         = 200000;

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
    uint32_t seq_begin;                // written first
    uint64_t release_ns;
    int64_t  period_ns;
    float ax, ay, az;
    float gyro;
    int   fault;
    uint32_t seq_end;                  // written last (differs = torn sample)
};
// seq_begin != seq_end indicates a race condition (corrupted sample).

struct Location { float lat, lon; };   // GPS coordinates

struct Row {                           // one CSV line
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
Location g_location = {1.5593f, 103.6381f};   // simulated GPS
pthread_mutex_t g_mutex;                      // the shared lock
sem_t g_data_sem, g_stress_sem;               // signal / wait
atomic<bool> g_stop{false};

// Ring buffer lock: does nothing in baseline (that is the race)
void ring_lock() {
#ifndef BASELINE
    pthread_mutex_lock(&g_mutex);              // [RACE: FIX]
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

// kernel cycle counter -> nanoseconds (used to measure Ci)
int64_t cycles_to_ns(uint64_t cycles) {
    return static_cast<int64_t>(cycles * 1e9 / SYSPAGE_ENTRY(qtime)->cycles_per_sec);
}

void sleep_ns(long ns) {
    timespec ts = {ns / 1000000000L, ns % 1000000000L};
    nanosleep(&ts, nullptr);
}

// Busy work measured in this thread's CPU time (preempted time not counted)
void burn_cpu_ms(int ms) {
    timespec a, b;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &a);
    do {
        clock_gettime(CLOCK_THREAD_CPUTIME_ID, &b);
    } while ((b.tv_sec - a.tv_sec) * 1000.0 + (b.tv_nsec - a.tv_nsec) / 1e6 < ms);
}

// SCHED_FIFO priority + bind to CPU 0 (inversion needs a single CPU)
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
// 10 s cycle: fall at 3 s, spike at 7 s, dropout at 8 s (all zeros), stuck at 9 s (same value repeated)
Sample simulate(int n) {
    static mt19937 rng(42);                            // same data in both modes
    static normal_distribution<float> noise(0.0f, 0.02f);
    static Sample last = {};

    int k = (n - 1) % 1000;
    Sample s = {};
    s.ax = noise(rng);
    s.ay = 1.0f + noise(rng);                          // upright: gravity on y
    s.az = noise(rng);
    s.gyro = 15.0f + 200.0f * fabs(noise(rng));

    if (k >= 300 && k < 330) {                         // free fall
        s.ay = 0.4f + noise(rng);
        s.gyro = 120.0f;
    } else if (k >= 330 && k < 335) {                  // impact
        s.ax = s.ay = s.az = 1.5f;
        s.gyro = 250.0f;
    } else if (k >= 335 && k < 600) {                  // lying still
        s.ay = noise(rng);
        s.az = 1.0f + noise(rng);
        s.gyro = 2.0f + 20.0f * fabs(noise(rng));
    }

    // ---- fault injection ----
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

// ===================== FALL DETECTION (paper's 6 states) =====================
// v[from..to] uses 1-based sample numbers, like the paper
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

// Call once per good sample. Returns true when a fall is confirmed.
bool fall_check(double svm, double gyro, double ax, double ay, double az, double& peak) {
    static bool active = false;
    static int i = 0;
    static double best = 0;
    static double acc[WINDOW + 1], gyr[WINDOW + 1], ang[WINDOW + 1];

    if (!active) {                                     // state 1: trigger
        if (svm < TRIGGER_G) { active = true; i = 0; best = 0; }
        return false;
    }
    i++;
    if (svm > best) best = svm;                        // state 2: impact
    acc[i] = svm;
    gyr[i] = gyro;
    ang[i] = atan2(ay, sqrt(ax * ax + az * az)) * 180.0 / PI;
    if (i < WINDOW) return false;

    active = false;                                    // states 3, 4, 5
    peak = best;
    return best > IMPACT_G
        && sd_of(acc, STILL_FROM, WINDOW) < STILL_ACC_G
        && sd_of(gyr, STILL_FROM, WINDOW) < STILL_GYRO_DPS
        && fabs(mean_of(ang, POSTURE_FROM, WINDOW)) < POSTURE_DEG;
}

// ===================== PULSE AND MESSAGE SENDING =====================
// Returns "yes" or "fallback". Never crashes if a server is not running.
const char* send_pulse(int code, int value) {
    static int coid = -1;
    if (coid == -1) coid = name_open(ubicomp::ACTUATOR_NAME, 0);
    if (coid != -1 && MsgSendPulse(coid, PRIO_CONSUMER, code, value) != -1)
        return "yes";
    if (coid != -1) { name_close(coid); coid = -1; }   // server went away
    printf("pulse would be sent (code %d, value %d)\n", code, value);
    return "fallback";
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
    uint64_t limit = 2000000;                          // never block over 2 ms
    TimerTimeout(CLOCK_MONOTONIC, _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                 nullptr, &limit, nullptr);
    if (MsgSend(coid, &msg, sizeof msg, &reply, sizeof reply) == -1) {
        perror("broker send failed");
        name_close(coid);
        coid = -1;
    }
}

// ===================== PRODUCER (periodic timer) =====================
void* producer(void*) {
    setup_thread(PRIO_PRODUCER);

    // ---- timer setup: POSIX timer on CLOCK_MONOTONIC that sends a pulse ----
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

        // ---- timestamp ----
        uint64_t t = now_ns();
        Sample s = simulate(n);
        s.release_ns = t;
        s.period_ns = prev ? static_cast<int64_t>(t - prev) : PERIOD_MS * 1000000LL;
        prev = t;

        ring_lock();                           // [RACE: FIX] (does nothing in baseline)
        unsigned h = g_head.load();
        Sample& slot = g_ring[h % BUFFER_SIZE];
        g_head.store(h + 1);                   // [RACE: CAUSE] visible before filled
        sem_post(&g_data_sem);                 // signal the consumer

        slot.seq_begin = n;                    // first half
        slot.release_ns = s.release_ns;
        slot.period_ns = s.period_ns;
        slot.ax = s.ax; slot.ay = s.ay; slot.az = s.az;
        // [RACE: CAUSE] deliberately widen the window so the race is visible
        if (n % WIDEN_EVERY == 0) sleep_ns(WIDEN_NS);
        slot.gyro = s.gyro;                    // second half
        slot.fault = s.fault;
        slot.seq_end = n;
        ring_unlock();
    }

    timer_delete(timer);
    ConnectDetach(coid);
    ChannelDestroy(chid);
    g_stop = true;
    sem_post(&g_data_sem);
    sem_post(&g_stress_sem);
    return nullptr;
}

// ===================== CONSUMER (processing, HIGH priority) =====================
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
        sem_wait(&g_data_sem);                 // wait for data
        if (g_tail.load() == g_head.load()) {
            if (g_stop) break;
            continue;
        }

        // [INVERSION] HIGH thread needs the lock the LOW thread may hold
        pthread_mutex_lock(&g_mutex);
        Location loc = g_location;
        pthread_mutex_unlock(&g_mutex);

        ring_lock();                           // [RACE: FIX] (does nothing in baseline)
        unsigned t = g_tail.load();
        Sample s = g_ring[t % BUFFER_SIZE];    // [RACE: CAUSE] may be half written, seq_begin != seq_end
        g_tail.store(t + 1);
        ring_unlock();

        uint64_t c0 = ClockCycles();           // start of Ci measurement
        bool corrupt = (s.seq_begin != s.seq_end);

        // ---- fault and anomaly checks ----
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

        // ---- fall detection (a bad sample is replaced by the last good one) ----
        double svm = sqrt(good.ax * good.ax + good.ay * good.ay + good.az * good.az);
        double peak = 0;
        bool fall = fall_check(svm, good.gyro, good.ax, good.ay, good.az, peak);

        int64_t exec = cycles_to_ns(ClockCycles() - c0);   // Ci

        // ---- pulse sending ----
        const char* pulse = "no";
        if (fall) {
            pulse = send_pulse(ubicomp::PULSE_FALL_DETECTED, static_cast<int>(peak * 1000));
            send_to_broker(ubicomp::AlertType::FallDetected, s.seq_begin,
                           static_cast<float>(peak), loc);
            printf("FALL detected at sample %u (peak %.2f g)\n", s.seq_begin, peak);
        } else if (bad && !in_fault) {         // report each fault once
            int code = spike ? ubicomp::PULSE_ANOMALY : ubicomp::PULSE_SENSOR_FAULT;
            ubicomp::AlertType type =
                spike ? ubicomp::AlertType::Anomaly : ubicomp::AlertType::SensorFault;
            pulse = send_pulse(code, static_cast<int>(s.seq_begin));
            send_to_broker(type, s.seq_begin, static_cast<float>(raw), loc);
        }
        in_fault = bad;

        // ---- timestamp logging (kept in memory, written to file at the end) ----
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
        pthread_mutex_lock(&g_mutex);   // [INVERSION: CAUSE] holds lock too long
        sem_post(&g_stress_sem);        // forces the medium thread to run now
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
        burn_cpu_ms(STRESS_MS);         // [INVERSION: CAUSE] preempts LOW thread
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
        if (r.exec > wcet) wcet = r.exec;            // WCET = largest Ci seen
        if (r.response > rmax) rmax = r.response;
        misses += r.miss; corrupted += r.corrupt; falls += r.fall;
    }

    char sum[320];
    snprintf(sum, sizeof sum,
        "# SUMMARY mode=%s samples=%zu jitter_ns(min/avg/max)=%lld/%.0f/%lld "
        "wcet_ns=%lld max_response_ns=%lld deadline_misses=%d corrupted=%d falls=%d\n",
        MODE_NAME, rows.size(), jmin, rows.empty() ? 0.0 : jsum / rows.size(), jmax,
        wcet, rmax, misses, corrupted, falls);
    fputs(sum, f);
    fputs(sum, stdout);
    fclose(f);
    printf("log written to %s\n", path);
}

// ===================== MAIN =====================
int main() {
    printf("sensor_node starting in %s mode for %d s\n", MODE_NAME, RUN_SECONDS);
    setup_thread(PRIO_MAIN);

    pthread_mutexattr_t attr;
    pthread_mutexattr_init(&attr);
#ifdef BASELINE
    // [INVERSION: CAUSE] QNX inherits priority by default, so switch it OFF
    pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_NONE);
#else
    // [INVERSION: FIX] lock holder borrows the priority of the waiting thread
    pthread_mutexattr_setprotocol(&attr, PTHREAD_PRIO_INHERIT);
#endif
    pthread_mutex_init(&g_mutex, &attr);
    pthread_mutexattr_destroy(&attr);
    sem_init(&g_data_sem, 0, 0);
    sem_init(&g_stress_sem, 0, 0);

    vector<Row> rows;
    rows.reserve(TOTAL_SAMPLES);          // no memory allocation while running

    pthread_t t_consumer, t_stress, t_logger, t_producer;
    pthread_create(&t_consumer, nullptr, consumer, &rows);
    pthread_create(&t_stress,   nullptr, stress,   nullptr);
    pthread_create(&t_logger,   nullptr, gps_logger, nullptr);
    pthread_create(&t_producer, nullptr, producer, nullptr);

    pthread_join(t_producer, nullptr);
    pthread_join(t_consumer, nullptr);
    pthread_join(t_stress,   nullptr);
    pthread_join(t_logger,   nullptr);

    write_log(rows);
    pthread_mutex_destroy(&g_mutex);
    sem_destroy(&g_data_sem);
    sem_destroy(&g_stress_sem);
    return 0;
}