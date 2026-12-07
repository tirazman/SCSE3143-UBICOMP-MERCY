// telemetry_client/telemetry_client.cpp  (Member 4: Analytics, GenAI Offloader & Fault Injection)
//
// Receives AlertMsg from the broker (name "ucTelemetry"), aggregates statistics, and forwards
// JSON over UDP to the host dashboard / GenAI script (10.0.2.2:5005 by default).
//
// Threads (QNX: bigger number = higher priority, all SCHED_FIFO, all bound to CPU 0)
//   receiver     9   MsgReceive loop: check checksum, hand off, MsgReply (must reply < 2 ms)
//   hog          8   FAULT INJECTION: CPU burner (only with --cpu-hog)
//   aggregator   6   every 1000 ms: drain ring buffer, update statistics
//   forwarder    5   every  500 ms: build JSON summary, send UDP
//   test_sender 25   SELFTEST ONLY (--selftest): pretends to be the broker
//
// Timing parameters: see docs/timing_table.md (Ci is measured, see the CSV summary).
//
// BASELINE (-DBASELINE): the receiver does the slow work (--work-ms) and the UDP send itself
//   BEFORE replying (IPC blocking), and the mutex has NO priority inheritance (priority inversion).
// RESOLUTION (default): the receiver only copies into a ring buffer and replies at once; the
//   aggregator thread does the slow work; mutex uses PTHREAD_PRIO_INHERIT.
//
// Command line (everything is optional):
//   --seconds N      run time (default 30)
//   --work-ms N      simulated analytics cost per message, CPU ms (default 0)
//   --hold-ms N      forwarder holds the shared lock this long, CPU ms (default 0)
//   --cpu-hog N      hog burns N ms each time the forwarder takes the lock (default 0 = off)
//   --drop-udp       do not send UDP (tests the error path)
//   --host A.B.C.D   UDP destination (default 10.0.2.2)
//   --port N         UDP port (default 5005)
//   --selftest N     built-in fake broker sends one alert every N ms (no real broker needed)
//
// Priority inversion demo: --hold-ms 4 --cpu-hog 30 --selftest 50
// IPC blocking demo:       --work-ms 5 --selftest 50

#include <atomic>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <vector>

#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <semaphore.h>
#include <time.h>
#include <unistd.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/dispatch.h>   // name_attach, name_open
#include <sys/iomsg.h>      // _IO_CONNECT
#include <sys/neutrino.h>   // MsgReceive, ThreadCtl, ClockCycles, TimerTimeout
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syspage.h>    // cycles_per_sec

#include "uc_mercy_ipc.h"

// No 'using namespace std;' here: it can make names ambiguous with the QNX socket/network headers.
using std::atomic;
using std::vector;
using std::mt19937;
using std::uniform_real_distribution;

// ===================== CONSTANTS (adjust here) =====================
const int    AGG_PERIOD_MS    = 1000;   // aggregator Ti
const int    FWD_PERIOD_MS    = 500;    // forwarder Ti
const double RECV_DEADLINE_MS = 2.0;    // Di: broker (Member 1/3) gives up after 2 ms
const int    RING_SIZE        = 64;
const size_t MAX_ROWS         = 20000;  // CSV rows kept in memory

const int PRIO_MAIN = 3, PRIO_FWD = 5, PRIO_AGG = 6, PRIO_HOG = 8,
          PRIO_RECEIVER = 9, PRIO_SENDER = 25;

const int STOP_PULSE = _PULSE_CODE_MINAVAIL + 20;   // main -> receiver: shut down

#ifdef BASELINE
const char* const MODE_NAME = "baseline";
#else
const char* const MODE_NAME = "resolution";
#endif

// ===================== OPTIONS =====================
int  g_run_seconds = 30, g_work_ms = 0, g_hold_ms = 0, g_hog_ms = 0, g_sender_ms = 0, g_port = 5005;
bool g_drop_udp = false;
char g_host[64] = "10.0.2.2";

// ===================== DATA TYPES =====================
struct Item { ubicomp::AlertMsg msg; uint64_t recv_ns; };

struct Stats {
    uint32_t total, falls, anomalies, faults;
    double   peak_sum;                 // over falls only
    float    peak_min, peak_max;
    bool     have_last;
    ubicomp::AlertMsg last;
};

struct Row {                           // one CSV line per received message
    uint32_t n, seq;
    unsigned type;
    uint64_t recv_ns;
    int64_t  age, exec, lock_wait, response;
    float    peak;
    int      stale, ok, miss;
};

// ===================== SHARED DATA =====================
Item     g_ring[RING_SIZE];
unsigned g_head = 0, g_tail = 0;       // protected by g_mutex
Stats    g_stats = {};                 // protected by g_mutex
pthread_mutex_t g_mutex;               // the shared lock
sem_t    g_hog_sem;
atomic<bool> g_stop{false}, g_ready{false};
int      g_sock = -1;
sockaddr_in g_dest;

atomic<long long> g_wcet_agg{0}, g_wcet_fwd{0}, g_tx_max_rtt{0};
atomic<int> g_bad_checksum{0}, g_ring_full{0}, g_udp_sent{0}, g_udp_fail{0},
            g_reply_fail{0}, g_rows_dropped{0}, g_tx_sent{0}, g_tx_timeouts{0};

// ===================== HELPERS =====================
uint64_t now_ns() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return ts.tv_sec * 1000000000ull + ts.tv_nsec;
}

int64_t cycles_to_ns(uint64_t cycles) {
    return static_cast<int64_t>(cycles * 1e9 / SYSPAGE_ENTRY(qtime)->cycles_per_sec);
}

void sleep_until_ns(uint64_t t) {      // absolute sleep, so periods do not drift
    timespec ts = {static_cast<time_t>(t / 1000000000ull), static_cast<long>(t % 1000000000ull)};
    clock_nanosleep(CLOCK_MONOTONIC, TIMER_ABSTIME, &ts, nullptr);
}

void sleep_ms(int ms) {
    timespec ts = {ms / 1000, (ms % 1000) * 1000000L};
    nanosleep(&ts, nullptr);
}

// Busy work measured in this thread's CPU time (preempted time not counted)
void burn_cpu_ms(int ms) {
    if (ms <= 0) return;
    timespec a, b;
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &a);
    do {
        clock_gettime(CLOCK_THREAD_CPUTIME_ID, &b);
    } while ((b.tv_sec - a.tv_sec) * 1000.0 + (b.tv_nsec - a.tv_nsec) / 1e6 < ms);
}

// SCHED_FIFO priority + bind to CPU 0 (priority inversion needs a single CPU)
void setup_thread(int priority) {
    if (ThreadCtl(_NTO_TCTL_RUNMASK, reinterpret_cast<void*>(0x1)) == -1)
        perror("warning: could not bind to CPU 0");
    sched_param p;
    p.sched_priority = priority;
    int rc = pthread_setschedparam(pthread_self(), SCHED_FIFO, &p);
    if (rc != 0)
        fprintf(stderr, "warning: priority %d not set (error %d)\n", priority, rc);
}

void update_max(atomic<long long>& a, long long v) {
    long long c = a.load();
    while (v > c && !a.compare_exchange_weak(c, v)) {}
}

// Lock the shared mutex and return how long we waited for it (ns)
int64_t lock_timed() {
    uint64_t c0 = ClockCycles();
    pthread_mutex_lock(&g_mutex);
    return cycles_to_ns(ClockCycles() - c0);
}

const char* type_name(ubicomp::AlertType t) {
    switch (t) {
        case ubicomp::AlertType::FallDetected: return "fall";
        case ubicomp::AlertType::Anomaly:      return "anomaly";
        case ubicomp::AlertType::SensorFault:  return "sensor_fault";
    }
    return "unknown";
}

// ===================== UDP / JSON BRIDGE =====================
void send_json(const char* s) {
    if (g_drop_udp || g_sock < 0) { g_udp_fail++; return; }
    if (sendto(g_sock, s, strlen(s), 0, reinterpret_cast<sockaddr*>(&g_dest), sizeof g_dest) == -1)
        g_udp_fail++;
    else
        g_udp_sent++;
}

void build_json(char* buf, size_t n, const Stats& s) {
    double avg = s.falls ? s.peak_sum / s.falls : 0.0;
    const ubicomp::AlertMsg& l = s.last;
    snprintf(buf, n,
        "{\"src\":\"telemetry_client\",\"mode\":\"%s\",\"t_ns\":%llu,"
        "\"total\":%u,\"falls\":%u,\"anomalies\":%u,\"sensor_faults\":%u,"
        "\"fall_peak_g\":{\"avg\":%.2f,\"min\":%.2f,\"max\":%.2f},"
        "\"last\":{\"type\":\"%s\",\"seq\":%u,\"lat\":%.5f,\"lon\":%.5f,\"stale_gps\":%d},"
        "\"bad_checksum\":%d}",
        MODE_NAME, static_cast<unsigned long long>(now_ns()),
        s.total, s.falls, s.anomalies, s.faults,
        avg, s.falls ? s.peak_min : 0.0f, s.falls ? s.peak_max : 0.0f,
        s.have_last ? type_name(l.type) : "none",
        s.have_last ? l.seq : 0u, s.have_last ? l.lat : 0.0f, s.have_last ? l.lon : 0.0f,
        (s.have_last && (l.reserved & ubicomp::ALERT_FLAG_STALE_GPS)) ? 1 : 0,
        g_bad_checksum.load());
}

// ===================== AGGREGATION =====================
// Does the "slow analytics" work for one alert and updates the statistics.
// Returns how long we waited for the lock (ns). send_event = BASELINE inline UDP send.
int64_t aggregate_one(const ubicomp::AlertMsg& m, bool send_event) {
    burn_cpu_ms(g_work_ms);                    // [IPC BLOCKING: CAUSE in baseline] simulated analytics cost

    int64_t waited = lock_timed();
    Stats& s = g_stats;
    s.total++;
    switch (m.type) {
        case ubicomp::AlertType::FallDetected:
            if (s.falls == 0 || m.peak_g < s.peak_min) s.peak_min = m.peak_g;
            if (s.falls == 0 || m.peak_g > s.peak_max) s.peak_max = m.peak_g;
            s.peak_sum += m.peak_g;
            s.falls++;
            break;
        case ubicomp::AlertType::Anomaly:     s.anomalies++; break;
        case ubicomp::AlertType::SensorFault: s.faults++;    break;
    }
    s.last = m;
    s.have_last = true;
    Stats snap = s;
    pthread_mutex_unlock(&g_mutex);

    if (send_event) {                          // [IPC BLOCKING: CAUSE] UDP send before MsgReply
        char buf[512];
        build_json(buf, sizeof buf, snap);
        send_json(buf);
    }
    return waited;
}

// Receiver side of the hand-off (RESOLUTION): copy into ring buffer, nothing slow.
int64_t push_ring(const Item& it, bool& full) {
    int64_t waited = lock_timed();
    if (g_head - g_tail >= static_cast<unsigned>(RING_SIZE)) {
        full = true;
    } else {
        g_ring[g_head % RING_SIZE] = it;
        g_head++;
    }
    pthread_mutex_unlock(&g_mutex);
    return waited;
}

// ===================== RECEIVER (event driven, replies fast) =====================
void* receiver(void* arg) {
    vector<Row>& rows = *static_cast<vector<Row>*>(arg);
    setup_thread(PRIO_RECEIVER);

    name_attach_t* att = name_attach(nullptr, ubicomp::TELEMETRY_NAME, 0);
    if (!att) { perror("name_attach failed"); exit(EXIT_FAILURE); }
    g_ready = true;

    union {
        uint16_t     type;
        _pulse       pulse;
        ubicomp::AlertMsg alert;
        char         raw[256];             // room for QNX connect messages
    } buf;

    uint32_t count = 0;
    while (true) {
        _msg_info info;
        int rcvid = MsgReceive(att->chp->chid, &buf, sizeof buf, &info);
        uint64_t t_recv = now_ns();
        uint64_t c0 = ClockCycles();       // start of Ci measurement

        if (rcvid == -1) {
            if (errno == EINTR) continue;
            perror("MsgReceive failed");
            break;
        }
        if (rcvid == 0) {                  // pulse
            if (buf.pulse.code == STOP_PULSE) break;
            if (buf.pulse.code == _PULSE_CODE_DISCONNECT) ConnectDetach(buf.pulse.scoid);
            continue;
        }
        if (buf.type == _IO_CONNECT) {     // client opened the name
            MsgReply(rcvid, EOK, nullptr, 0);
            continue;
        }
        uint16_t t = buf.type;
        bool known = t == static_cast<uint16_t>(ubicomp::AlertType::FallDetected) ||
                     t == static_cast<uint16_t>(ubicomp::AlertType::Anomaly) ||
                     t == static_cast<uint16_t>(ubicomp::AlertType::SensorFault);
        if (!known || info.msglen < static_cast<int>(sizeof(ubicomp::AlertMsg))) {
            MsgError(rcvid, EBADMSG);
            continue;
        }

        ubicomp::AlertMsg m = buf.alert;        // copy out of the receive buffer
        bool ok = (ubicomp::checksum_of(m) == m.checksum);
        int64_t lock_wait = 0;
        if (!ok) {
            g_bad_checksum++;
        } else {
#ifdef BASELINE
            lock_wait = aggregate_one(m, true);   // [IPC BLOCKING: CAUSE] slow work before reply
#else
            Item it = {m, t_recv};                // [IPC BLOCKING: FIX] only hand off
            bool full = false;
            lock_wait = push_ring(it, full);
            if (full) g_ring_full++;
#endif
        }

        ubicomp::AlertReply reply = {ok ? 0 : -1};
        int64_t exec = cycles_to_ns(ClockCycles() - c0) - lock_wait;   // Ci (without lock waiting)
        if (exec < 0) exec = 0;
        if (MsgReply(rcvid, EOK, &reply, sizeof reply) == -1) g_reply_fail++;   // client may have timed out
        int64_t response = static_cast<int64_t>(now_ns() - t_recv);

        count++;
        if (rows.size() < rows.capacity()) {
            Row r = {count, m.seq, static_cast<unsigned>(t), t_recv,
                     static_cast<int64_t>(t_recv) - static_cast<int64_t>(m.timestamp_ns),
                     exec, lock_wait, response, m.peak_g,
                     (m.reserved & ubicomp::ALERT_FLAG_STALE_GPS) ? 1 : 0, ok ? 1 : 0,
                     response > RECV_DEADLINE_MS * 1e6 ? 1 : 0};
            rows.push_back(r);
        } else {
            g_rows_dropped++;
        }
    }
    name_detach(att, 0);
    return nullptr;
}

// ===================== AGGREGATOR (periodic, RESOLUTION worker) =====================
int drain_and_aggregate() {
    Item local[RING_SIZE];
    int n = 0;
    pthread_mutex_lock(&g_mutex);
    while (g_tail != g_head && n < RING_SIZE) local[n++] = g_ring[g_tail++ % RING_SIZE];
    pthread_mutex_unlock(&g_mutex);
    for (int i = 0; i < n; i++) aggregate_one(local[i].msg, false);
    return n;
}

void* aggregator(void*) {
    setup_thread(PRIO_AGG);
    uint64_t next = now_ns() + AGG_PERIOD_MS * 1000000ull;
    while (!g_stop) {
        sleep_until_ns(next);
        next += AGG_PERIOD_MS * 1000000ull;
        uint64_t c0 = ClockCycles();
        drain_and_aggregate();
        update_max(g_wcet_agg, cycles_to_ns(ClockCycles() - c0));
    }
    drain_and_aggregate();                 // pick up the last messages
    return nullptr;
}

// ===================== FORWARDER (periodic, UDP to host) =====================
void* forwarder(void*) {
    setup_thread(PRIO_FWD);
    uint64_t next = now_ns() + FWD_PERIOD_MS * 1000000ull;
    while (!g_stop) {
        sleep_until_ns(next);
        next += FWD_PERIOD_MS * 1000000ull;
        uint64_t c0 = ClockCycles();

        pthread_mutex_lock(&g_mutex);
        Stats snap = g_stats;
        if (g_hog_ms > 0) sem_post(&g_hog_sem);   // [INVERSION: CAUSE] wakes the medium thread
        burn_cpu_ms(g_hold_ms);                   // [INVERSION: CAUSE] holds the lock too long
        pthread_mutex_unlock(&g_mutex);

        char buf[512];
        build_json(buf, sizeof buf, snap);
        send_json(buf);
        update_max(g_wcet_fwd, cycles_to_ns(ClockCycles() - c0));
    }
    return nullptr;
}

// ===================== FAULT INJECTION: CPU HOG =====================
void* hog(void*) {
    setup_thread(PRIO_HOG);                // above forwarder (5), below receiver (9)
    while (true) {
        sem_wait(&g_hog_sem);
        if (g_stop) break;
        burn_cpu_ms(g_hog_ms);             // [INVERSION: CAUSE] preempts the lock holder
    }
    return nullptr;
}

// ===================== SELFTEST: fake broker =====================
void* test_sender(void*) {
    setup_thread(PRIO_SENDER);
    int coid = -1;
    for (int tries = 0; tries < 50 && coid == -1; tries++) {
        coid = name_open(ubicomp::TELEMETRY_NAME, 0);
        if (coid == -1) sleep_ms(100);
    }
    if (coid == -1) { perror("test_sender: name_open failed"); return nullptr; }

    mt19937 rng(7);
    uniform_real_distribution<float> peak(1.5f, 3.5f);
    uint32_t seq = 0;
    uint64_t next = now_ns() + 20 * 1000000ull;    // 20 ms offset from the forwarder (so they collide)

    while (!g_stop) {
        sleep_until_ns(next);
        next += g_sender_ms * 1000000ull;
        seq++;

        ubicomp::AlertMsg m = {};
        m.type = (seq % 10 == 0) ? ubicomp::AlertType::FallDetected
               : (seq % 4 == 0)  ? ubicomp::AlertType::SensorFault
                                 : ubicomp::AlertType::Anomaly;
        m.reserved = (seq % 25 == 0) ? ubicomp::ALERT_FLAG_STALE_GPS : 0;
        m.seq = seq;
        m.timestamp_ns = now_ns();
        m.peak_g = peak(rng);
        m.lat = 1.5593f;
        m.lon = 103.6381f;
        m.checksum = ubicomp::checksum_of(m);
        if (seq % 50 == 0) m.checksum ^= 1u;       // deliberately corrupt: must be rejected

        ubicomp::AlertReply reply = {};
        uint64_t limit = 2000000;                  // same 2 ms limit as Member 1
        uint64_t t0 = now_ns();
        TimerTimeout(CLOCK_MONOTONIC, _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                     nullptr, &limit, nullptr);
        int rc = MsgSend(coid, &m, sizeof m, &reply, sizeof reply);
        long long rtt = static_cast<long long>(now_ns() - t0);
        if (rc == -1) {
            if (errno == ETIMEDOUT) g_tx_timeouts++;
            else if (g_stop) break;
        } else {
            g_tx_sent++;
        }
        update_max(g_tx_max_rtt, rtt);
    }
    name_close(coid);
    return nullptr;
}

// ===================== CSV + SUMMARY =====================
void write_log(const vector<Row>& rows) {
    mkdir("logs", 0777);
    mkdir("logs/telemetry_client", 0777);
    char path[128];
    snprintf(path, sizeof path, "logs/telemetry_client/%s_%ld.csv",
             MODE_NAME, static_cast<long>(time(nullptr)));
    FILE* f = fopen(path, "w");
    if (!f) { perror(path); return; }

    fprintf(f, "msg_no,seq,type,recv_ns,age_ns,checksum_ok,stale_gps,peak_g,"
               "exec_ns,lock_wait_ns,response_ns,deadline_miss\n");

    long long wcet = 0, rmax = 0, lmax = 0;
    double esum = 0;
    int misses = 0;
    for (size_t i = 0; i < rows.size(); i++) {
        const Row& r = rows[i];
        fprintf(f, "%u,%u,0x%04x,%llu,%lld,%d,%d,%.2f,%lld,%lld,%lld,%d\n",
                r.n, r.seq, r.type, static_cast<unsigned long long>(r.recv_ns),
                static_cast<long long>(r.age), r.ok, r.stale, r.peak,
                static_cast<long long>(r.exec), static_cast<long long>(r.lock_wait),
                static_cast<long long>(r.response), r.miss);
        if (r.exec > wcet) wcet = r.exec;           // WCET = largest Ci seen
        if (r.response > rmax) rmax = r.response;
        if (r.lock_wait > lmax) lmax = r.lock_wait;
        esum += r.exec;
        misses += r.miss;
    }

    char sum[900];
    snprintf(sum, sizeof sum,
        "# SUMMARY mode=%s messages=%zu recv_wcet_ns=%lld recv_avg_ns=%.0f "
        "max_response_ns=%lld max_lock_wait_ns=%lld deadline_misses=%d "
        "agg_wcet_ns=%lld fwd_wcet_ns=%lld bad_checksum=%d ring_full=%d "
        "udp_sent=%d udp_fail_or_dropped=%d reply_fail=%d rows_dropped=%d "
        "tx_ok=%d tx_timeouts=%d tx_max_rtt_ns=%lld\n",
        MODE_NAME, rows.size(), wcet, rows.empty() ? 0.0 : esum / rows.size(),
        rmax, lmax, misses, g_wcet_agg.load(), g_wcet_fwd.load(),
        g_bad_checksum.load(), g_ring_full.load(), g_udp_sent.load(), g_udp_fail.load(),
        g_reply_fail.load(), g_rows_dropped.load(),
        g_tx_sent.load(), g_tx_timeouts.load(), g_tx_max_rtt.load());
    fputs(sum, f);
    fputs(sum, stdout);
    fclose(f);
    printf("log written to %s\n", path);
}

// ===================== ARGUMENTS =====================
bool take_int(int argc, char** argv, int& i, const char* name, int& out) {
    if (strcmp(argv[i], name) != 0) return false;
    if (i + 1 >= argc) { fprintf(stderr, "%s needs a value\n", name); exit(EXIT_FAILURE); }
    out = atoi(argv[++i]);
    return true;
}

void parse_args(int argc, char** argv) {
    for (int i = 1; i < argc; i++) {
        if (take_int(argc, argv, i, "--seconds", g_run_seconds)) continue;
        if (take_int(argc, argv, i, "--work-ms", g_work_ms)) continue;
        if (take_int(argc, argv, i, "--hold-ms", g_hold_ms)) continue;
        if (take_int(argc, argv, i, "--cpu-hog", g_hog_ms)) continue;
        if (take_int(argc, argv, i, "--selftest", g_sender_ms)) continue;
        if (take_int(argc, argv, i, "--port", g_port)) continue;
        if (strcmp(argv[i], "--drop-udp") == 0) { g_drop_udp = true; continue; }
        if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) {
            strncpy(g_host, argv[++i], sizeof g_host - 1);
            continue;
        }
        fprintf(stderr, "unknown option: %s (see the comment at the top of the source)\n", argv[i]);
        exit(EXIT_FAILURE);
    }
}

// ===================== MAIN =====================
int main(int argc, char** argv) {
    parse_args(argc, argv);
    printf("telemetry_client starting in %s mode for %d s "
           "(work=%d ms hold=%d ms hog=%d ms selftest=%d ms udp=%s:%d%s)\n",
           MODE_NAME, g_run_seconds, g_work_ms, g_hold_ms, g_hog_ms, g_sender_ms,
           g_host, g_port, g_drop_udp ? " DROPPED" : "");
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
    sem_init(&g_hog_sem, 0, 0);

    g_sock = socket(AF_INET, SOCK_DGRAM, 0);
    if (g_sock == -1) perror("warning: UDP socket failed (UDP disabled)");
    memset(&g_dest, 0, sizeof g_dest);
    g_dest.sin_family = AF_INET;
    g_dest.sin_port = htons(static_cast<uint16_t>(g_port));
    if (inet_pton(AF_INET, g_host, &g_dest.sin_addr) != 1) {
        fprintf(stderr, "bad --host address: %s\n", g_host);
        return EXIT_FAILURE;
    }

    vector<Row> rows;
    rows.reserve(MAX_ROWS);                // no memory allocation while running

    pthread_t t_recv, t_agg, t_fwd, t_hog, t_tx;
    pthread_create(&t_recv, nullptr, receiver, &rows);
    while (!g_ready) sleep_ms(10);         // wait until the name is registered
    pthread_create(&t_agg, nullptr, aggregator, nullptr);
    pthread_create(&t_fwd, nullptr, forwarder, nullptr);
    if (g_hog_ms > 0)    pthread_create(&t_hog, nullptr, hog, nullptr);
    if (g_sender_ms > 0) pthread_create(&t_tx, nullptr, test_sender, nullptr);

    sleep(g_run_seconds);

    g_stop = true;
    int coid = name_open(ubicomp::TELEMETRY_NAME, 0);       // wake the receiver with a stop pulse
    if (coid != -1) {
        MsgSendPulse(coid, SIGEV_PULSE_PRIO_INHERIT, STOP_PULSE, 0);
        name_close(coid);
    }
    sem_post(&g_hog_sem);

    pthread_join(t_recv, nullptr);
    pthread_join(t_agg, nullptr);
    pthread_join(t_fwd, nullptr);
    if (g_hog_ms > 0)    pthread_join(t_hog, nullptr);
    if (g_sender_ms > 0) pthread_join(t_tx, nullptr);

    write_log(rows);
    if (g_sock != -1) close(g_sock);
    pthread_mutex_destroy(&g_mutex);
    sem_destroy(&g_hog_sem);
    return 0;
}