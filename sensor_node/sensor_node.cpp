// sensor_node/sensor_node.cpp  (Member 1: Edge Sensor & Context-Awareness)
//
// Threads (QNX: bigger number = higher priority, all SCHED_FIFO)
//   producer     26  100 Hz timer: simulates IMU (+1 Hz GPS), writes the ring buffer
//   consumer     25  reads ring buffer, context-aware filter, fall detection, alerts (HIGH)
//   stress       20  busy CPU work, uses no lock                                     (MEDIUM)
//   gps_logger   10  reads the shared GPS location while holding g_loc_mutex         (LOW)
//
// Two separate hazards, each with its own lock:
//   g_ring_mutex -> ring buffer  -> RACE CONDITION     (fix: take the lock)
//   g_loc_mutex  -> GPS location -> PRIORITY INVERSION (fix: PTHREAD_PRIO_INHERIT)
//
// BASELINE (-DBASELINE): ring buffer NOT locked, g_loc_mutex = PTHREAD_PRIO_NONE.
// RESOLUTION (default) : ring buffer locked, both mutexes = PTHREAD_PRIO_INHERIT.
//
// C with RTOS calls = the "sequential language + RTOS" approach to concurrency.

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdarg>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <vector>

#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <semaphore.h>
#include <time.h>
#include <sys/dispatch.h>   // name_open
#include <sys/neutrino.h>   // pulses, ThreadCtl, ClockCycles, TimerTimeout
#include <sys/stat.h>
#include <sys/syspage.h>    // cycles_per_sec
#include <sys/trace.h>      // TraceEvent: user markers for the System Profiler

#include "uc_mercy_ipc.h"

using namespace std;

// ===================== CONSTANTS (adjust here) =====================
const int     PERIOD_MS   = 10;                    // Ti: paper samples at 100 Hz
const int64_t PERIOD_NS   = PERIOD_MS * 1000000LL;
const int     RUN_SECONDS = 30;                    // auto-stop
const int     BUFFER_SIZE = 64;
const double  DEADLINE_MS = 10.0;                  // Di
const int64_t DEADLINE_NS = static_cast<int64_t>(DEADLINE_MS * 1e6);
// true : release time = start + n*Ti, so response_ns includes any wake-up delay
// false: release time = the moment the producer woke (use this if the summary
//        warns that the VM timer runs slower than 10 ms)
const bool    USE_NOMINAL_RELEASE = true;

// Fall thresholds from Tseng et al. (2025)
const double TRIGGER_G      = 0.8;      // SVM below this starts a check (state 1)
const double IMPACT_G       = 1.4;      // SVM above this = impact (state 2)
const int    WINDOW         = 200;      // samples after trigger (2 s)
const int    STILL_FROM     = 151;      // stillness window: samples 151..200
const int    POSTURE_FROM   = 181;      // posture window:   samples 181..200
const double STILL_ACC_G    = 0.1;      // std dev of acceleration SVM
const double STILL_GYRO_DPS = 10.0;     // std dev of gyro magnitude
const double POSTURE_DEG    = 60.0;     // |mean angle of y-axis|
const double PI             = 3.14159265358979;

// Our own filter values (NOT from the paper)
const double SPIKE_G           = 3.0;   // jump above the moving average
const int    STUCK_COUNT       = 20;    // identical readings in a row
const int    AVG_LEN           = 5;     // moving average length
const int    FREE_FALL_TIMEOUT = 100;   // a dip with no impact for 1 s is not a fall
const int    IMPACT_SAMPLES    = 20;    // how long the IMPACT state lasts (0.2 s)
const int    UPRIGHT_COUNT     = 5;     // samples upright before LYING ends

// GPS (simulated, 1 Hz)
const int     GPS_EVERY         = 100;            // one fix every 100 samples = 1 Hz
const double  GPS_NOISE_M       = 3.0;            // noise std dev in metres
const double  GPS_MAX_SPEED_MPS = 20.0;           // faster than this = implausible jump
const int64_t GPS_STALE_NS      = 1500000000LL;   // no good fix for 1.5 s = stale
const double  BASE_LAT = 1.5593, BASE_LON = 103.6381;   // simulated user (UTM Skudai)
const double  METERS_PER_DEG = 111320.0;

// Concurrency demo values (Pi)
const int  PRIO_MAIN = 28, PRIO_PRODUCER = 26, PRIO_CONSUMER = 25,
           PRIO_STRESS = 20, PRIO_LOGGER = 10;
const int  LOGGER_PERIOD_MS = 500;
const int  LOGGER_HOLD_MS   = 4;        // CPU time spent holding the lock
const int  STRESS_MS        = 30;       // CPU time of the medium thread
const int  WIDEN_EVERY      = 10;       // every 10th write is slowed down (race)
const long WIDEN_NS         = 200000;
// Where the producer writes the GPS fields of a slot (gps_new, gps_valid, glat, glon):
// false = AFTER the WIDEN sleep. In BASELINE this demonstrates data loss from the
//         race: every GPS fix (n % 100 == 0, also a multiple of WIDEN_EVERY) is
//         written late, so a consumer that reads during the sleep misses the fix.
// true  = BEFORE the sleep, so GPS fixes survive even when the sample is torn.
const bool GPS_IN_FIRST_HALF = false;

const int      TOTAL_SAMPLES = RUN_SECONDS * 1000 / PERIOD_MS;
const int      TIMER_PULSE   = _PULSE_CODE_MINAVAIL + 10;
const uint64_t RETRY_NS      = 1000000000ull;   // retry name_open at most once per second

#ifdef BASELINE
const char* const MODE_NAME = "baseline";
#else
const char* const MODE_NAME = "resolution";
#endif

// ===================== DATA TYPES =====================
enum Fault    { NONE = 0, SPIKE = 1, DROPOUT = 2, STUCK = 3 };   // IMU faults
enum GpsFault { GPS_OK = 0, GPS_NOFIX = 1, GPS_JUMP = 2 };       // GPS faults
enum Ctx      { STANDING = 0, FREE_FALL = 1, IMPACT = 2, LYING = 3 };   // context
const char* const CTX_NAME[4] = {"STANDING", "FREE_FALL", "IMPACT", "LYING"};
enum Broker   { BR_NONE = 0, BR_OK = 1, BR_REJECTED = 2, BR_NO_BROKER = 3, BR_ERROR = 4 };
const char* const BROKER_TXT[5] = {"none", "ok", "rejected", "no_broker", "error"};

struct Sample {
    uint32_t seq_begin;                // written first
    uint64_t release_ns;               // nominal release time
    uint64_t wake_ns;                  // when the producer really woke up
    int64_t  period_ns;                // wake-to-wake time
    float    ax, ay, az;               // accelerometer (g)
    float    gx, gy, gz;               // gyroscope (deg/s)
    int      gps_new;                  // 1 = a GPS fix arrives with this sample
    int      gps_valid;                // 0 = "no fix"
    double   glat, glon;               // the GPS fix
    uint32_t seq_end;                  // written last (differs = torn sample)
};
// seq_begin != seq_end indicates a race condition (corrupted sample).

struct SharedLoc {                     // last ACCEPTED location, shared with gps_logger
    double   lat, lon;
    uint64_t good_ns;                  // time of the last accepted fix
    uint32_t fixes;
};

struct Row {                           // one CSV line
    uint32_t n;
    uint64_t release, wake;
    int64_t  period, jitter, exec, loc_wait, response;
    float    ax, ay, az, gmag;
    int      ctx, fault_det, gps_fault_det, gps_stale;
    int      fall, broker, corrupt, miss;
    int      naive_fr;                 // context-free filter would reject a GOOD sample
    const char* pulse;
};

// ===================== SHARED DATA =====================
Sample g_ring[BUFFER_SIZE];
atomic<unsigned> g_head{0}, g_tail{0};
SharedLoc g_loc = {BASE_LAT, BASE_LON, 0, 0};
pthread_mutex_t g_ring_mutex;           // protects the ring buffer  (race condition)
pthread_mutex_t g_loc_mutex;            // protects g_loc            (priority inversion)
sem_t g_data_sem, g_stress_sem;         // signal / wait
atomic<bool> g_stop{false};
uint64_t g_start_ns = 0;
int64_t  g_prod_ci[TOTAL_SAMPLES];      // producer Ci: the work only (no demo sleep, no lock wait)
int64_t  g_prod_total[TOTAL_SAMPLES];   // producer start to end, incl. sleep and lock wait
volatile uint32_t g_logger_seen = 0;    // gps_logger "writes" this to its history

// Ring buffer lock: does nothing in baseline (that is the race)
void ring_lock() {
#ifndef BASELINE
    pthread_mutex_lock(&g_ring_mutex);     // [RACE: FIX]
#endif
}
void ring_unlock() {
#ifndef BASELINE
    pthread_mutex_unlock(&g_ring_mutex);
#endif
}

// ===================== EVENT LOG (no printf while running) =====================
// The VM console is slow, so lines are saved in memory and printed after the run.
struct LogLine { char text[96]; };
const int LOG_MAX = 256;
LogLine g_log[LOG_MAX];
atomic<int> g_log_n{0};

__attribute__((format(printf, 1, 2)))
void log_event(const char* fmt, ...) {
    int i = g_log_n.fetch_add(1);
    if (i >= LOG_MAX) return;              // buffer full: line is dropped
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(g_log[i].text, sizeof g_log[i].text, fmt, ap);
    va_end(ap);
}

void print_event_log() {
    int n = g_log_n.load();
    printf("--- event log (%d lines) ---\n", min(n, LOG_MAX));
    for (int i = 0; i < min(n, LOG_MAX); i++) printf("%s\n", g_log[i].text);
    if (n > LOG_MAX) printf("(%d more lines dropped)\n", n - LOG_MAX);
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
    sched_param p = {};
    p.sched_priority = priority;
    int rc = pthread_setschedparam(pthread_self(), SCHED_FIFO, &p);
    if (rc != 0)
        fprintf(stderr, "warning: priority %d not set (error %d)\n", priority, rc);
}

// length of a 3-axis vector (the paper's signal vector magnitude, SVM)
double mag(double x, double y, double z) { return sqrt(x * x + y * y + z * z); }

// angle between the y-axis and the horizon (paper equation 8): standing ~90, lying ~0
double tilt_deg(double ax, double ay, double az) {
    return atan2(ay, sqrt(ax * ax + az * az)) * 180.0 / PI;
}

// ---- System Profiler markers: they show up as user events in the .kev trace ----
const int EV_SAMPLE_START = 1, EV_SAMPLE_END = 2, EV_LOCK_WAIT = 3,
          EV_LOCK_GOT = 4, EV_FALL = 5;

void trace_mark(int code, const char* what, uint32_t n) {
#ifdef _NTO_TRACE_INSERTUSRSTREVENT
    char buf[40];
    snprintf(buf, sizeof buf, "%s n=%u", what, static_cast<unsigned>(n));
    TraceEvent(_NTO_TRACE_INSERTUSRSTREVENT, code, buf);
#else
    (void)code; (void)what; (void)n;
#endif
}

// ===================== SENSOR SIMULATION + FAULT INJECTION =====================
// 10 s cycle (1000 samples):
//   3.0 s fall (free fall, impact, then lying still; 4.5-5.2 s perfectly still)
//   7.0 s IMU spike, 8.0 s IMU dropout, 9.0 s IMU stuck
//   GPS: no fix at seconds 4-6, implausible jump at second 8
// The fault tags below are the GROUND TRUTH for the CSV. They depend only on the
// sample number, so a torn (half-written) ring slot cannot damage them.
int imu_fault_tag(int n) {
    int k = (n - 1) % 1000;
    if (k == 700) return SPIKE;
    if (k >= 800 && k < 805) return DROPOUT;
    if (k >= 900 && k < 930) return STUCK;
    return NONE;
}

int gps_fault_tag(int n) {
    if (n % GPS_EVERY != 0) return GPS_OK;             // no fix at this sample
    int sec = (n / GPS_EVERY) % 10;                    // second inside the 10 s cycle
    if (sec >= 4 && sec <= 6) return GPS_NOFIX;
    if (sec == 8) return GPS_JUMP;
    return GPS_OK;
}

Sample simulate(int n) {
    static mt19937 rng(42);                            // same data in both modes
    static normal_distribution<float> noise(0.0f, 0.02f);
    static normal_distribution<double> gps_noise(0.0, GPS_NOISE_M / METERS_PER_DEG);
    static Sample last = {};

    int k = (n - 1) % 1000;
    Sample s = {};
    s.ax = noise(rng);
    s.ay = 1.0f + noise(rng);                          // upright: gravity on y
    s.az = noise(rng);
    s.gx = 250.0f * noise(rng);                        // body sway, about 5 deg/s
    s.gy = 250.0f * noise(rng);
    s.gz = 250.0f * noise(rng);

    if (k >= 300 && k < 330) {                         // free fall
        s.ay = 0.4f + noise(rng);
        s.gx = 90.0f; s.gy = 70.0f; s.gz = 50.0f;
    } else if (k >= 330 && k < 335) {                  // impact (about 4.5 g)
        s.ax = s.ay = s.az = 2.6f;
        s.gx = 150.0f; s.gy = 150.0f; s.gz = 130.0f;
    } else if (k >= 335 && k < 600) {                  // lying still, y axis flat
        if (k >= 450 && k < 520) {                     // below sensor resolution:
            s.ax = 0.0f; s.ay = 0.0f; s.az = 1.0f;     // the SAME values repeat
            s.gx = s.gy = s.gz = 0.0f;                 // (legit, not a stuck fault)
        } else {
            s.ay = noise(rng);
            s.az = 1.0f + noise(rng);
            s.gx = 25.0f * noise(rng);
            s.gy = 25.0f * noise(rng);
            s.gz = 25.0f * noise(rng);
        }
    }

    // ---- IMU fault injection ----
    int ft = imu_fault_tag(n);
    if (ft == SPIKE) {
        s.ax = 6.0f;
    } else if (ft == DROPOUT) {
        s.ax = s.ay = s.az = s.gx = s.gy = s.gz = 0.0f;
    } else if (ft == STUCK) {
        s.ax = last.ax; s.ay = last.ay; s.az = last.az;
        s.gx = last.gx; s.gy = last.gy; s.gz = last.gz;
    }
    last = s;

    // ---- GPS: a fix every GPS_EVERY samples ----
    if (n % GPS_EVERY == 0) {
        int gt = gps_fault_tag(n);
        s.gps_new = 1;
        s.gps_valid = 1;
        s.glat = BASE_LAT + gps_noise(rng);
        s.glon = BASE_LON + gps_noise(rng);
        if (gt == GPS_NOFIX) {                         // GPS fault: no fix
            s.gps_valid = 0; s.glat = 0; s.glon = 0;
        } else if (gt == GPS_JUMP) {                   // GPS fault: jump of about 1 km
            s.glat += 0.01;
        }
    }
    return s;
}

// ===================== CONTEXT TRACKER =====================
// STANDING = normal activity, FREE_FALL = dip below 0.8 g, IMPACT = spike above 1.4 g,
// LYING = flat and still after an impact. Used by the filters in the consumer.
struct ContextTracker {
    Ctx state = STANDING;
    int count = 0;
    Ctx update(double svm, double gmag, double psi_deg) {
        switch (state) {
        case STANDING:
            if (svm < TRIGGER_G) { state = FREE_FALL; count = 0; }
            break;
        case FREE_FALL:
            if (svm > IMPACT_G) { state = IMPACT; count = 0; }
            else if (++count > FREE_FALL_TIMEOUT) state = STANDING;   // no impact
            break;
        case IMPACT:
            if (++count >= IMPACT_SAMPLES) {
                bool flat_and_still = fabs(psi_deg) < POSTURE_DEG && gmag < STILL_GYRO_DPS;
                state = flat_and_still ? LYING : STANDING;
                count = 0;
            }
            break;
        case LYING:
            if (fabs(psi_deg) >= POSTURE_DEG) {            // upright again
                if (++count >= UPRIGHT_COUNT) { state = STANDING; count = 0; }
            } else {
                count = 0;
            }
            break;
        }
        return state;
    }
};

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
// svm = accel magnitude, gyro = gyro magnitude, psi = y-axis angle (degrees)
bool fall_check(double svm, double gyro, double psi, double& peak) {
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
    ang[i] = psi;
    if (i < WINDOW) return false;

    active = false;                                    // states 3, 4, 5
    peak = best;
    return best > IMPACT_G
        && sd_of(acc, STILL_FROM, WINDOW) < STILL_ACC_G
        && sd_of(gyr, STILL_FROM, WINDOW) < STILL_GYRO_DPS
        && fabs(mean_of(ang, POSTURE_FROM, WINDOW)) < POSTURE_DEG;
}

// ===================== GPS FILTER =====================
// Called with g_loc_mutex held, so keep it short.
// Returns GPS_OK when the fix is accepted and stored; otherwise the last good fix is kept.
int gps_check(const Sample& s, SharedLoc& loc) {
    if (!s.gps_valid) return GPS_NOFIX;                // hold the last good fix
    double dt = static_cast<int64_t>(s.release_ns - loc.good_ns) / 1e9;
    if (dt < 0.1) dt = 0.1;
    double dy = (s.glat - loc.lat) * METERS_PER_DEG;
    double dx = (s.glon - loc.lon) * METERS_PER_DEG * cos(loc.lat * PI / 180.0);
    if (sqrt(dx * dx + dy * dy) / dt > GPS_MAX_SPEED_MPS) return GPS_JUMP;
    loc.lat = s.glat;
    loc.lon = s.glon;
    loc.good_ns = s.release_ns;
    loc.fixes++;
    return GPS_OK;
}

// ===================== PULSE AND MESSAGE SENDING =====================
struct Link { int coid; uint64_t last_try; const char* name; };
Link g_actuator = {-1, 0, ubicomp::ACTUATOR_NAME};
Link g_broker   = {-1, 0, ubicomp::BROKER_NAME};

// name_open is slow when the server is missing, so retry at most once per second
int link_get(Link& l) {
    if (l.coid != -1) return l.coid;
    uint64_t t = now_ns();
    if (l.last_try != 0 && t - l.last_try < RETRY_NS) return -1;
    l.last_try = t;
    l.coid = name_open(l.name, 0);
    return l.coid;
}

// Returns "yes" or "fallback". Never crashes if the actuator is not running.
const char* send_pulse(int code, int value) {
    int coid = link_get(g_actuator);
    if (coid != -1) {
        if (MsgSendPulse(coid, PRIO_CONSUMER, code, value) != -1) return "yes";
        name_close(coid);                               // server went away
        g_actuator.coid = -1;
    }
    log_event("pulse would be sent (code %d, value %d)", code, value);
    return "fallback";
}

// Sends an alert message to the security broker and checks its reply.
int send_alert(ubicomp::AlertType type, uint32_t seq, float peak,
               double lat, double lon, uint16_t flags) {
    int coid = link_get(g_broker);
    if (coid == -1) return BR_NO_BROKER;

    ubicomp::AlertMsg msg = {};
    msg.type = type;
    msg.reserved = flags;                               // bit0 = stale GPS
    msg.seq = seq;
    msg.timestamp_ns = now_ns();
    msg.peak_g = peak;
    msg.lat = static_cast<float>(lat);
    msg.lon = static_cast<float>(lon);
    msg.checksum = ubicomp::checksum_of(msg);

    ubicomp::AlertReply reply = {};
    reply.status = -1;                                  // no reply = treated as rejected
    uint64_t limit = 2000000;                           // never block over 2 ms
    TimerTimeout(CLOCK_MONOTONIC, _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                 nullptr, &limit, nullptr);
    if (MsgSend(coid, &msg, sizeof msg, &reply, sizeof reply) == -1) {
        log_event("broker send failed for sample %u (errno %d)",
                  static_cast<unsigned>(seq), errno);
        name_close(coid);
        g_broker.coid = -1;
        return BR_ERROR;
    }
    if (reply.status != 0) {
        log_event("broker REJECTED alert for sample %u (status %d)",
                  static_cast<unsigned>(seq), static_cast<int>(reply.status));
        return BR_REJECTED;
    }
    return BR_OK;
}

// ===================== PRODUCER (periodic timer) =====================
void* producer(void*) {
    setup_thread(PRIO_PRODUCER);

    // ---- timer setup: POSIX timer on CLOCK_MONOTONIC that sends a pulse ----
    int chid = ChannelCreate(_NTO_CHF_PRIVATE);
    int coid = ConnectAttach(0, 0, chid, _NTO_SIDE_CHANNEL, 0);
    sigevent ev = {};
    SIGEV_PULSE_INIT(&ev, coid, PRIO_PRODUCER, TIMER_PULSE, 0);
    timer_t timer;
    itimerspec its = {};
    its.it_value.tv_nsec = PERIOD_MS * 1000000L;
    its.it_interval.tv_nsec = PERIOD_MS * 1000000L;

    if (chid == -1 || coid == -1 ||
        timer_create(CLOCK_MONOTONIC, &ev, &timer) == -1) {
        perror("timer setup failed");
        exit(EXIT_FAILURE);
    }
    g_start_ns = now_ns();                             // nominal release = start + n*Ti
    if (timer_settime(timer, 0, &its, nullptr) == -1) {
        perror("timer start failed");
        exit(EXIT_FAILURE);
    }

    uint64_t prev = 0;
    for (int n = 1; n <= TOTAL_SAMPLES; n++) {
        _pulse pulse;
        if (MsgReceivePulse(chid, &pulse, sizeof pulse, nullptr) == -1) break;

        // ---- timestamp ----
        uint64_t wake = now_ns();
        uint64_t c0 = ClockCycles();                   // start of producer total time
        uint64_t work = 0;                             // producer Ci in cycles (work only)
        uint64_t seg = c0;                             // start of the current work segment
        trace_mark(EV_SAMPLE_START, "sample_start", n);
        Sample s = simulate(n);
        uint64_t nominal = g_start_ns + static_cast<uint64_t>(n) * PERIOD_NS;
        s.release_ns = USE_NOMINAL_RELEASE ? nominal : wake;
        s.wake_ns = wake;
        s.period_ns = prev ? static_cast<int64_t>(wake - prev) : PERIOD_NS;
        prev = wake;
        work += ClockCycles() - seg;           // segment 1: simulate() + sample header

        ring_lock();                           // [RACE: FIX] (does nothing in baseline)
        seg = ClockCycles();                   // lock wait is NOT counted in Ci
        unsigned h = g_head.load();
        Sample& slot = g_ring[h % BUFFER_SIZE];
        g_head.store(h + 1);                   // [RACE: CAUSE] visible before filled
        sem_post(&g_data_sem);                 // signal the consumer

        slot.seq_begin = n;                    // first half
        slot.release_ns = s.release_ns;
        slot.wake_ns = s.wake_ns;
        slot.period_ns = s.period_ns;
        slot.ax = s.ax; slot.ay = s.ay; slot.az = s.az;
        if (GPS_IN_FIRST_HALF) {               // GPS fix written before the sleep: survives
            slot.gps_new = s.gps_new;
            slot.gps_valid = s.gps_valid;
            slot.glat = s.glat; slot.glon = s.glon;
        }
        // [RACE: CAUSE] deliberately widen the window so the race is visible
        if (n % WIDEN_EVERY == 0) {
            work += ClockCycles() - seg;       // segment 2: first-half slot writes
            sleep_ns(WIDEN_NS);                // demo sleep is NOT counted in Ci
            seg = ClockCycles();
        }
        slot.gx = s.gx; slot.gy = s.gy; slot.gz = s.gz;   // second half
        if (!GPS_IN_FIRST_HALF) {              // GPS fix written after the sleep (baseline loss)
            slot.gps_new = s.gps_new;
            slot.gps_valid = s.gps_valid;
            slot.glat = s.glat; slot.glon = s.glon;
        }
        slot.seq_end = n;
        ring_unlock();
        uint64_t end = ClockCycles();
        work += end - seg;                     // last segment: second-half writes + unlock
        g_prod_ci[n - 1] = cycles_to_ns(work);          // clean Ci
        g_prod_total[n - 1] = cycles_to_ns(end - c0);   // old value: incl. sleep + lock wait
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
bool same_imu(const Sample& a, const Sample& b) {
    return a.ax == b.ax && a.ay == b.ay && a.az == b.az &&
           a.gx == b.gx && a.gy == b.gy && a.gz == b.gz;
}

void* consumer(void* arg) {
    vector<Row>& rows = *static_cast<vector<Row>*>(arg);
    setup_thread(PRIO_CONSUMER);

    double window[AVG_LEN], nwindow[AVG_LEN];   // moving averages (context / naive)
    for (int i = 0; i < AVG_LEN; i++) window[i] = nwindow[i] = 1.0;
    int w = 0, nw = 0, same = 0;
    bool in_fault = false, gps_in_fault = false;
    Sample good = {};                           // last good IMU sample
    good.ay = 1.0f;
    Sample prev = {};
    ContextTracker context;
    Ctx ctx = STANDING;

    while (true) {
        sem_wait(&g_data_sem);                 // wait for data
        if (g_tail.load() == g_head.load()) {
            if (g_stop) break;
            continue;
        }

        // ---- 1. read the ring buffer ----
        ring_lock();                           // [RACE: FIX] (does nothing in baseline)
        unsigned t = g_tail.load();
        Sample s = g_ring[t % BUFFER_SIZE];    // [RACE: CAUSE] may be half written
        g_tail.store(t + 1);
        ring_unlock();
        bool corrupt = (s.seq_begin != s.seq_end);

        // ---- 2. shared GPS location (short critical section) ----
        // [INVERSION] HIGH thread needs the lock the LOW thread may hold
        trace_mark(EV_LOCK_WAIT, "loc_lock_wait", s.seq_begin);
        uint64_t w0 = now_ns();
        pthread_mutex_lock(&g_loc_mutex);
        uint64_t w1 = now_ns();
        int gps_det = GPS_OK;
        if (s.gps_new) gps_det = gps_check(s, g_loc);
        SharedLoc loc = g_loc;                 // snapshot used for alerts
        pthread_mutex_unlock(&g_loc_mutex);
        trace_mark(EV_LOCK_GOT, "loc_lock_got", s.seq_begin);
        bool stale = static_cast<int64_t>(s.release_ns - loc.good_ns) > GPS_STALE_NS;

        // ---- 3. context-aware IMU filter ----
        uint64_t c0 = ClockCycles();           // start of Ci measurement
        double raw  = mag(s.ax, s.ay, s.az);
        double gmag = mag(s.gx, s.gy, s.gz);
        double avg = 0, navg = 0;
        for (int i = 0; i < AVG_LEN; i++) { avg += window[i]; navg += nwindow[i]; }
        avg /= AVG_LEN;
        navg /= AVG_LEN;

        same = same_imu(s, prev) ? same + 1 : 0;
        prev = s;

        bool dropout = (raw == 0 && gmag == 0);                 // all six channels zero
        // A person LYING still can give the same values many times: that is not a fault
        bool legit_still = (ctx == LYING && gmag < STILL_GYRO_DPS);
        bool stuck = (same >= STUCK_COUNT) && !legit_still;
        // A real fall impact is high-g: never call it a spike in FREE_FALL / IMPACT
        bool protect = (ctx == FREE_FALL || ctx == IMPACT);
        bool spike = !dropout && !protect && fabs(raw - avg) > SPIKE_G;
        bool bad = dropout || stuck || spike;
        int det = dropout ? DROPOUT : (stuck ? STUCK : (spike ? SPIKE : NONE));

        // Context-free comparison filter (only used to count false rejections)
        bool naive_bad = (same >= STUCK_COUNT) || (!dropout && fabs(raw - navg) > SPIKE_G);
        if (!naive_bad && !dropout) { nwindow[nw] = raw; nw = (nw + 1) % AVG_LEN; }

        if (!bad) {
            good = s;
            window[w] = raw;
            w = (w + 1) % AVG_LEN;
        }

        // ---- 4. context + fall detection (a bad sample is replaced by the last good one) ----
        double svm  = mag(good.ax, good.ay, good.az);
        double gyro = mag(good.gx, good.gy, good.gz);
        double psi  = tilt_deg(good.ax, good.ay, good.az);
        Ctx newctx = context.update(svm, gyro, psi);
        if (newctx != ctx) {                   // new context: restart the moving average
            for (int i = 0; i < AVG_LEN; i++) window[i] = svm;
            ctx = newctx;
        }
        double peak = 0;
        bool fall = fall_check(svm, gyro, psi, peak);

        int64_t exec = cycles_to_ns(ClockCycles() - c0);   // Ci

        // ---- 5. decide what to report (fall > IMU fault > GPS fault), then send ----
        bool report = false;
        int code = 0, value = 0;                           // pulse code and value
        float alert_peak = 0;
        ubicomp::AlertType type = ubicomp::AlertType::SensorFault;
        if (fall) {
            report = true;
            code = ubicomp::PULSE_FALL_DETECTED;
            value = static_cast<int>(peak * 1000);
            type = ubicomp::AlertType::FallDetected;
            alert_peak = static_cast<float>(peak);
            trace_mark(EV_FALL, "fall_detected", s.seq_begin);
            log_event("FALL detected at sample %u (peak %.2f g)%s",
                      static_cast<unsigned>(s.seq_begin), peak,
                      stale ? " [GPS location is stale]" : "");
        } else if (bad && !in_fault) {                     // report each fault once
            report = true;
            code = spike ? ubicomp::PULSE_ANOMALY : ubicomp::PULSE_SENSOR_FAULT;
            value = static_cast<int>(s.seq_begin);
            type = spike ? ubicomp::AlertType::Anomaly : ubicomp::AlertType::SensorFault;
            alert_peak = static_cast<float>(raw);
            log_event("IMU fault %d (1=spike 2=dropout 3=stuck) at sample %u", det,
                      static_cast<unsigned>(s.seq_begin));
        } else if (s.gps_new && gps_det != GPS_OK && !gps_in_fault) {
            report = true;
            bool nofix = (gps_det == GPS_NOFIX);
            code = nofix ? ubicomp::PULSE_SENSOR_FAULT : ubicomp::PULSE_ANOMALY;
            value = static_cast<int>(s.seq_begin);
            type = nofix ? ubicomp::AlertType::SensorFault : ubicomp::AlertType::Anomaly;
            log_event("GPS fault %d (1=no fix 2=jump) at sample %u", gps_det,
                      static_cast<unsigned>(s.seq_begin));
        }

        const char* pulse = "no";
        int broker = BR_NONE;
        if (report) {
            uint16_t flags = stale ? ubicomp::ALERT_FLAG_STALE_GPS : 0;
            pulse = send_pulse(code, value);
            broker = send_alert(type, s.seq_begin, alert_peak, loc.lat, loc.lon, flags);
        }
        in_fault = bad;
        if (s.gps_new) gps_in_fault = (gps_det != GPS_OK);

        // ---- 6. timestamp logging (kept in memory, written to file at the end) ----
        trace_mark(EV_SAMPLE_END, "sample_end", s.seq_begin);
        int64_t response = static_cast<int64_t>(now_ns() - s.release_ns);
        Row r = {};
        r.n = s.seq_begin;
        r.release = s.release_ns;
        r.wake = s.wake_ns;
        r.period = s.period_ns;
        r.jitter = s.period_ns - PERIOD_NS;
        r.exec = exec;
        r.loc_wait = static_cast<int64_t>(w1 - w0);
        r.response = response;
        r.ax = s.ax; r.ay = s.ay; r.az = s.az;
        r.gmag = static_cast<float>(gmag);
        r.ctx = ctx;
        r.fault_det = det;
        r.gps_fault_det = s.gps_new ? gps_det : 0;
        r.gps_stale = stale ? 1 : 0;
        r.fall = fall ? 1 : 0;
        r.broker = broker;
        r.corrupt = corrupt ? 1 : 0;
        r.miss = response > DEADLINE_NS ? 1 : 0;
        r.naive_fr = (naive_bad && imu_fault_tag(static_cast<int>(r.n)) == NONE) ? 1 : 0;
        r.pulse = pulse;
        rows.push_back(r);
    }
    return nullptr;
}

// ===================== LOW priority: GPS logger =====================
void* gps_logger(void*) {
    setup_thread(PRIO_LOGGER);
    while (!g_stop) {
        sleep_ns(LOGGER_PERIOD_MS * 1000000L);
        pthread_mutex_lock(&g_loc_mutex);   // [INVERSION: CAUSE] holds lock too long
        sem_post(&g_stress_sem);            // forces the medium thread to run now
        g_logger_seen = g_loc.fixes;        // "write the location history" (slow)
        burn_cpu_ms(LOGGER_HOLD_MS);
        pthread_mutex_unlock(&g_loc_mutex);
    }
    return nullptr;
}

// ===================== MEDIUM priority: CPU stress =====================
void* stress(void*) {
    setup_thread(PRIO_STRESS);
    while (true) {
        sem_wait(&g_stress_sem);
        if (g_stop) break;
        burn_cpu_ms(STRESS_MS);             // [INVERSION: CAUSE] preempts LOW thread
    }
    return nullptr;
}

// ===================== FAULT STATISTICS =====================
struct FaultStat { int episodes = 0, detected = 0, missed = 0, false_rej = 0; };

// inj[i] = fault injected at i (0 = none), det[i] = fault detected at i (0 = none)
FaultStat analyse(const vector<int>& inj, const vector<int>& det) {
    FaultStat f;
    bool hit = false;                            // current episode already detected?
    int prev = 0;
    for (size_t i = 0; i < inj.size(); i++) {
        if (inj[i] != prev) {                    // an episode ends and/or a new one starts
            if (prev != 0 && !hit) f.missed++;
            if (inj[i] != 0) { f.episodes++; hit = false; }
        }
        if (inj[i] != 0) {
            if (det[i] != 0 && !hit) { hit = true; f.detected++; }
        } else if (det[i] != 0) {
            f.false_rej++;                       // rejected a genuine sample
        }
        prev = inj[i];
    }
    if (prev != 0 && !hit) f.missed++;
    return f;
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

    fprintf(f, "sample_no,release_ns,wake_delay_ns,period_ns,jitter_ns,exec_time_ns,"
               "prod_exec_ns,loc_wait_ns,response_ns,deadline_miss,accel_x,accel_y,"
               "accel_z,gyro_mag,context,fault_injected,fault_detected,"
               "gps_fault_injected,gps_fault_detected,gps_stale,fall_flag,pulse_sent,"
               "broker_status,buffer_corruption_detected,prod_total_exec_ns\n");

    long long jmin = 0, jmax = 0, wcet = 0, pwcet = 0, rmax = 0, lwmax = 0;
    double jsum = 0;
    int misses = 0, corrupted = 0, falls = 0, naive_fr = 0;
    int br[5] = {0, 0, 0, 0, 0};                 // how many alerts had each broker status
    vector<int> imu_inj, imu_det, gps_inj, gps_det;

    for (size_t i = 0; i < rows.size(); i++) {
        const Row& r = rows[i];
        int n = static_cast<int>(r.n);
        int64_t pci = (n >= 1 && n <= TOTAL_SAMPLES) ? g_prod_ci[n - 1] : 0;
        int64_t ptot = (n >= 1 && n <= TOTAL_SAMPLES) ? g_prod_total[n - 1] : 0;
        fprintf(f, "%u,%llu,%lld,%lld,%lld,%lld,%lld,%lld,%lld,%d,%.3f,%.3f,%.3f,%.1f,"
                   "%s,%d,%d,%d,%d,%d,%d,%s,%s,%d,%lld\n",
                static_cast<unsigned>(r.n),
                static_cast<unsigned long long>(r.release),
                static_cast<long long>(r.wake - r.release),
                static_cast<long long>(r.period), static_cast<long long>(r.jitter),
                static_cast<long long>(r.exec), static_cast<long long>(pci),
                static_cast<long long>(r.loc_wait), static_cast<long long>(r.response),
                r.miss, r.ax, r.ay, r.az, r.gmag, CTX_NAME[r.ctx],
                imu_fault_tag(n), r.fault_det, gps_fault_tag(n), r.gps_fault_det,
                r.gps_stale, r.fall, r.pulse, BROKER_TXT[r.broker], r.corrupt,
                static_cast<long long>(ptot));

        long long j = r.jitter;
        if (i == 0 || j < jmin) jmin = j;
        if (i == 0 || j > jmax) jmax = j;
        jsum += j;
        wcet = max(wcet, static_cast<long long>(r.exec));       // WCET = largest Ci seen
        pwcet = max(pwcet, static_cast<long long>(pci));
        rmax = max(rmax, static_cast<long long>(r.response));
        lwmax = max(lwmax, static_cast<long long>(r.loc_wait));
        misses += r.miss; corrupted += r.corrupt; falls += r.fall;
        naive_fr += r.naive_fr;
        br[r.broker]++;

        imu_inj.push_back(imu_fault_tag(n));
        imu_det.push_back(r.fault_det);
        if (n % GPS_EVERY == 0) {                                // one entry per GPS fix
            gps_inj.push_back(gps_fault_tag(n));
            gps_det.push_back(r.gps_fault_det);
        }
    }

    // timer check: is the real sample rate close to Ti?
    double mean_period = 0, elapsed = 0;
    if (rows.size() > 1) {
        elapsed = static_cast<double>(rows.back().wake - rows.front().wake);
        mean_period = elapsed / (rows.size() - 1);
        elapsed /= 1e9;
    }

    FaultStat im = analyse(imu_inj, imu_det);
    FaultStat gp = analyse(gps_inj, gps_det);

    char sum[768], flt[400];
    snprintf(sum, sizeof sum,
        "# SUMMARY mode=%s samples=%zu elapsed_s=%.2f mean_period_ns=%.0f "
        "jitter_min_ns=%lld jitter_avg_ns=%.0f jitter_max_ns=%lld wcet_ns=%lld "
        "prod_wcet_ns=%lld max_response_ns=%lld max_loc_wait_ns=%lld "
        "deadline_misses=%d corrupted=%d falls=%d alerts_sent=%d alerts_rejected=%d "
        "send_errors=%d no_broker=%d gps_fixes_accepted=%u\n",
        MODE_NAME, rows.size(), elapsed, mean_period, jmin,
        rows.empty() ? 0.0 : jsum / rows.size(), jmax, wcet, pwcet, rmax, lwmax,
        misses, corrupted, falls, br[BR_OK], br[BR_REJECTED], br[BR_ERROR],
        br[BR_NO_BROKER], static_cast<unsigned>(g_loc.fixes));
    snprintf(flt, sizeof flt,
        "# FAULTS imu_episodes=%d imu_detected=%d imu_missed=%d imu_false_rejections=%d "
        "gps_episodes=%d gps_detected=%d gps_missed=%d gps_false_rejections=%d "
        "naive_filter_false_rejections=%d\n",
        im.episodes, im.detected, im.missed, im.false_rej,
        gp.episodes, gp.detected, gp.missed, gp.false_rej, naive_fr);

    fputs(sum, f);
    fputs(flt, f);
    fputs(sum, stdout);
    fputs(flt, stdout);
    if (rows.size() > 1 && fabs(mean_period - PERIOD_NS) > 0.05 * PERIOD_NS) {
        const char* warn = "# WARNING the timer does not run at 10 ms (VM clock?): "
                           "compare baseline and resolution with each other, or set "
                           "USE_NOMINAL_RELEASE to false\n";
        fputs(warn, f);
        fputs(warn, stdout);
    }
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
    pthread_mutex_init(&g_loc_mutex, &attr);
    pthread_mutex_init(&g_ring_mutex, &attr);   // only used in RESOLUTION
    pthread_mutexattr_destroy(&attr);
    sem_init(&g_data_sem, 0, 0);
    sem_init(&g_stress_sem, 0, 0);

    g_loc.good_ns = now_ns();             // start position counts as a fresh fix
    link_get(g_actuator);                 // connect now, not in the time-critical code
    link_get(g_broker);

    vector<Row> rows;
    rows.reserve(TOTAL_SAMPLES);          // no memory allocation while running

    pthread_t t_consumer, t_stress, t_logger, t_producer;
    if (pthread_create(&t_consumer, nullptr, consumer, &rows) != 0 ||
        pthread_create(&t_stress,   nullptr, stress,   nullptr) != 0 ||
        pthread_create(&t_logger,   nullptr, gps_logger, nullptr) != 0 ||
        pthread_create(&t_producer, nullptr, producer, nullptr) != 0) {
        fprintf(stderr, "could not create threads\n");
        return EXIT_FAILURE;
    }

    pthread_join(t_producer, nullptr);
    pthread_join(t_consumer, nullptr);
    pthread_join(t_stress,   nullptr);
    pthread_join(t_logger,   nullptr);

    print_event_log();
    write_log(rows);
    pthread_mutex_destroy(&g_loc_mutex);
    pthread_mutex_destroy(&g_ring_mutex);
    sem_destroy(&g_data_sem);
    sem_destroy(&g_stress_sem);
    return 0;
}