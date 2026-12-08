// telemetry_client/telemetry_client.cpp  (Member 4: Analytics, GenAI Offloader & Fault Injection)
//
// HOW IT TALKS TO THE BROKER (Member 3's protocol, see security_broker/broker_protocol.h)
//   1. name_open("ucBroker") and send RegisterSubscriber with a sigevent (a pulse to OUR channel).
//   2. For every alert the broker accepts, it calls MsgDeliverEvent -> we get a pulse (no data).
//   3. On each pulse we send FetchLatestAlert and get the latest validated AlertMsg + accepted_seq.
//   4. Aggregate statistics and forward JSON over UDP to the host (10.0.2.2:5005 by default).
//
// Threads (QNX: bigger number = higher priority, all SCHED_FIFO, all bound to CPU 0)
//   receiver     9   waits for pulses, fetches the alert, hands it off (Di = 10 ms)
//   hog          8   FAULT INJECTION: CPU burner (only with --cpu-hog)
//   aggregator   6   every 1000 ms: drain ring buffer, update statistics
//   forwarder    5   every  500 ms: build JSON summary, send UDP
//   fake_broker 27   SELFTEST ONLY (--selftest): stands in for Member 3's broker
//
// LOST ALERTS: the pulse carries no data and the broker keeps only the LATEST alert. If we are
//   slow, newer alerts overwrite older ones. accepted_seq jumps by more than 1 between fetches:
//   missed_alerts = sum of (jump - 1).
//
// BASELINE (-DBASELINE): the receiver does the slow work (--work-ms) and the UDP send itself,
//   inside the pulse handler (alerts get lost), and the mutex has NO priority inheritance.
// RESOLUTION (default): the receiver only fetches and copies into a ring buffer; the aggregator
//   thread does the slow work; mutex uses PTHREAD_PRIO_INHERIT.
//
// Command line (everything is optional):
//   --seconds N      run time (default 30)
//   --work-ms N      simulated analytics cost per alert, CPU ms (default 0)
//   --hold-ms N      forwarder holds the shared lock this long, CPU ms (default 0)
//   --cpu-hog N      hog burns N ms each time the forwarder takes the lock (default 0 = off)
//   --drop-udp       do not send UDP (tests the error path)
//   --host A.B.C.D   UDP destination (default 10.0.2.2)
//   --port N         UDP port (default 5005)
//   --selftest N     built-in FAKE broker: starts a burst every N ms. Do NOT use it while the
//                    real broker is running (both want the name "ucBroker").
//   --burst N        alerts per burst, 1 ms apart (default 1; only with --selftest)
//
// Lost-alert demo:         --selftest 1000 --burst 10 --work-ms 5
// Priority inversion demo: --selftest 50 --hold-ms 4 --cpu-hog 30
// Real system:             no --selftest, start the broker FIRST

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
#include <sys/neutrino.h>   // MsgReceivePulse, ThreadCtl, ClockCycles, TimerTimeout
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/syspage.h>    // cycles_per_sec

#include "uc_mercy_ipc.h"
#include "../security_broker/broker_protocol.h"

// No 'using namespace std;' here: it can make names ambiguous with the QNX socket/network headers.
using std::atomic;
using std::vector;
using std::mt19937;
using std::uniform_real_distribution;

// ===================== CONSTANTS (adjust here) =====================
const int    AGG_PERIOD_MS        = 1000;   // aggregator Ti
const int    FWD_PERIOD_MS        = 500;    // forwarder Ti
const double HANDLER_DEADLINE_MS  = 10.0;   // Di: pulse -> alert handed off
const int    FETCH_TIMEOUT_MS     = 20;     // never block longer than this on the broker
const int    RING_SIZE            = 64;
const size_t MAX_ROWS             = 20000;  // CSV rows kept in memory

const int PRIO_MAIN = 3, PRIO_FWD = 5, PRIO_AGG = 6, PRIO_HOG = 8,
          PRIO_RECEIVER = 9, PRIO_FAKE_BROKER = 27;

const uint64_t FB_MIN_GAP_NS = 2000000ull;             // fake broker: at least 2 ms between alerts
const int ALERT_PULSE   = _PULSE_CODE_MINAVAIL + 30;   // broker -> us: new alert accepted
const int STOP_PULSE    = _PULSE_CODE_MINAVAIL + 20;   // main -> receiver: shut down
const int FB_TICK_PULSE = _PULSE_CODE_MINAVAIL + 40;   // fake broker's 1 ms timer

#ifdef BASELINE
const char* const MODE_NAME = "baseline";
#else
const char* const MODE_NAME = "resolution";
#endif

// ===================== OPTIONS =====================
int  g_run_seconds = 30, g_work_ms = 0, g_hold_ms = 0, g_hog_ms = 0,
     g_sender_ms = 0, g_burst = 1, g_port = 5005;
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

struct Row {                           // one CSV line per processed alert
    uint32_t n, seq;
    unsigned type;
    uint64_t recv_ns;
    int64_t  age, fetch, exec, lock_wait, response;
    float    peak;
    uint32_t accepted, missed;
    int      stale, ok, miss;
};

// ===================== SHARED DATA =====================
Item     g_ring[RING_SIZE];
unsigned g_head = 0, g_tail = 0;       // protected by g_mutex
Stats    g_stats = {};                 // protected by g_mutex
pthread_mutex_t g_mutex;               // the shared lock
sem_t    g_hog_sem;
atomic<bool> g_stop{false}, g_fb_ready{false};
int      g_chid = -1, g_self_coid = -1;   // our own channel + a connection to it (for pulses)
int      g_sock = -1;
sockaddr_in g_dest;

atomic<long long> g_wcet_agg{0}, g_wcet_fwd{0};
atomic<int> g_bad_checksum{0}, g_ring_full{0}, g_udp_sent{0}, g_udp_fail{0},
            g_rows_dropped{0}, g_missed{0}, g_duplicates{0}, g_fetch_fail{0},
            g_register_ok{0}, g_fb_alerts{0}, g_alert_pulses{0}, g_fb_deliver_fail{0};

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
        "\"missed_alerts\":%d,\"bad_checksum\":%d}",
        MODE_NAME, static_cast<unsigned long long>(now_ns()),
        s.total, s.falls, s.anomalies, s.faults,
        avg, s.falls ? s.peak_min : 0.0f, s.falls ? s.peak_max : 0.0f,
        s.have_last ? type_name(l.type) : "none",
        s.have_last ? l.seq : 0u, s.have_last ? l.lat : 0.0f, s.have_last ? l.lon : 0.0f,
        (s.have_last && (l.reserved & ubicomp::ALERT_FLAG_STALE_GPS)) ? 1 : 0,
        g_missed.load(), g_bad_checksum.load());
}

// ===================== AGGREGATION =====================
// Does the "slow analytics" work for one alert and updates the statistics.
// Returns how long we waited for the lock (ns). send_event = BASELINE inline UDP send.
int64_t aggregate_one(const ubicomp::AlertMsg& m, bool send_event) {
    burn_cpu_ms(g_work_ms);                    // [LOST ALERTS: CAUSE in baseline] simulated analytics cost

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

    if (send_event) {                          // [LOST ALERTS: CAUSE] UDP send inside the pulse handler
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

// ===================== BROKER CONNECTION =====================
// Finds the broker (retries until it exists) and registers our pulse with it.
// Returns the broker connection id, or -1 if we are shutting down.
int broker_connect_and_register() {
    int coid = -1;
    bool told = false;
    while (!g_stop) {
        coid = name_open(ubicomp::BROKER_NAME, 0);
        if (coid != -1) break;
        if (!told) { printf("waiting for broker '%s' ...\n", ubicomp::BROKER_NAME); told = true; }
        sleep_ms(200);
    }
    if (coid == -1) return -1;

    broker_ext::RegisterSubMsg req = {};
    req.type = broker_ext::ExtMsgType::RegisterSubscriber;
    SIGEV_PULSE_INIT(&req.event, g_self_coid, PRIO_RECEIVER, ALERT_PULSE, 0);
    // QNX 7.0.1+/8.0: a server may only deliver events the client registered as "secure".
    // This turns the sigevent into a handle that the broker can pass to MsgDeliverEvent.
    if (MsgRegisterEvent(&req.event, coid) == -1)
        perror("warning: MsgRegisterEvent failed (sending a plain event)");
    broker_ext::RegisterSubReply rep = {};
    if (MsgSend(coid, &req, sizeof req, &rep, sizeof rep) == -1 || rep.status != 0) {
        fprintf(stderr, "registration with broker failed (status %d)\n", static_cast<int>(rep.status));
        name_close(coid);
        return -1;
    }
    g_register_ok++;
    printf("registered with broker (pulse priority %d)\n", PRIO_RECEIVER);
    return coid;
}

// ===================== RECEIVER (pulse driven) =====================
// This thread registers AND later fetches: the broker keeps this thread's rcvid for events,
// so registration must be done by a thread that stays alive.
void* receiver(void* arg) {
    vector<Row>& rows = *static_cast<vector<Row>*>(arg);
    setup_thread(PRIO_RECEIVER);

    int bcoid = broker_connect_and_register();

    bool have_prev = false;
    uint32_t last_acc = 0, count = 0;

    while (true) {
        _pulse pulse;
        int rcvid = MsgReceivePulse(g_chid, &pulse, sizeof pulse, nullptr);
        uint64_t t_pulse = now_ns();
        uint64_t c0 = ClockCycles();                   // start of Ci measurement

        if (rcvid == -1) {
            if (errno == EINTR) continue;
            perror("MsgReceivePulse failed");
            break;
        }
        if (pulse.code == STOP_PULSE) break;
        if (pulse.code != ALERT_PULSE) continue;
        g_alert_pulses++;

        if (bcoid == -1) {                             // broker went away earlier: reconnect
            bcoid = broker_connect_and_register();
            if (bcoid == -1) continue;
        }

        // ---- fetch the latest validated alert from the broker ----
        broker_ext::FetchAlertMsg fm = {};
        fm.type = broker_ext::ExtMsgType::FetchLatestAlert;
        broker_ext::FetchAlertReply fr = {};
        uint64_t limit = FETCH_TIMEOUT_MS * 1000000ull;
        uint64_t f0 = ClockCycles();
        TimerTimeout(CLOCK_MONOTONIC, _NTO_TIMEOUT_SEND | _NTO_TIMEOUT_REPLY,
                     nullptr, &limit, nullptr);
        int rc = MsgSend(bcoid, &fm, sizeof fm, &fr, sizeof fr);
        int64_t fetch_ns = cycles_to_ns(ClockCycles() - f0);
        if (rc == -1) {
            g_fetch_fail++;
            name_close(bcoid);
            bcoid = -1;
            continue;
        }
        if (fr.status != 0) continue;                  // broker has no alert yet

        // ---- lost / duplicate detection using accepted_seq ----
        uint32_t jump;
        if (!have_prev || fr.accepted_seq < last_acc) jump = 1;   // first fetch, or broker restarted
        else jump = fr.accepted_seq - last_acc;
        have_prev = true;
        last_acc = fr.accepted_seq;
        if (jump == 0) { g_duplicates++; continue; }   // pulse for an alert we already have
        uint32_t missed = jump - 1;
        g_missed += static_cast<int>(missed);

        ubicomp::AlertMsg m = fr.alert;
        uint64_t t_fetched = now_ns();
        bool ok = (ubicomp::checksum_of(m) == m.checksum);   // our own integrity check
        int64_t lock_wait = 0;
        if (!ok) {
            g_bad_checksum++;
        } else {
#ifdef BASELINE
            lock_wait = aggregate_one(m, true);        // [LOST ALERTS: CAUSE] slow work in the handler
#else
            Item it = {m, t_pulse};                    // [LOST ALERTS: FIX] only hand off
            bool full = false;
            lock_wait = push_ring(it, full);
            if (full) g_ring_full++;
#endif
        }

        int64_t exec = cycles_to_ns(ClockCycles() - c0) - lock_wait - fetch_ns;   // Ci
        if (exec < 0) exec = 0;
        int64_t response = static_cast<int64_t>(now_ns() - t_pulse);

        count++;
        if (rows.size() < rows.capacity()) {
            Row r = {count, m.seq, static_cast<unsigned>(m.type), t_pulse,
                     static_cast<int64_t>(t_fetched) - static_cast<int64_t>(m.timestamp_ns),
                     fetch_ns, exec, lock_wait, response, m.peak_g,
                     fr.accepted_seq, missed,
                     (m.reserved & ubicomp::ALERT_FLAG_STALE_GPS) ? 1 : 0, ok ? 1 : 0,
                     response > HANDLER_DEADLINE_MS * 1e6 ? 1 : 0};
            rows.push_back(r);
        } else {
            g_rows_dropped++;
        }
    }
    if (bcoid != -1) name_close(bcoid);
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
    drain_and_aggregate();                 // pick up the last alerts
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

// ===================== SELFTEST: FAKE BROKER =====================
// Speaks the same protocol as security_broker (register, fetch, MsgDeliverEvent) and
// generates alerts in bursts, so you can test and stress this module without Members 1-3.
// Every 50th alert has a corrupted checksum (the real broker rejects those in resolution mode).
void* fake_broker(void*) {
    setup_thread(PRIO_FAKE_BROKER);
    name_attach_t* att = name_attach(nullptr, ubicomp::BROKER_NAME, 0);
    if (!att) { perror("fake broker: name_attach failed (is the real broker running?)"); exit(EXIT_FAILURE); }

    int tcoid = ConnectAttach(0, 0, att->chid, _NTO_SIDE_CHANNEL, 0);
    sigevent ev;
    SIGEV_PULSE_INIT(&ev, tcoid, PRIO_FAKE_BROKER, FB_TICK_PULSE, 0);
    timer_t timer;
    itimerspec its = {};
    its.it_value.tv_nsec = 1000000L;                   // 1 ms ticks
    its.it_interval.tv_nsec = 1000000L;
    if (tcoid == -1 || timer_create(CLOCK_MONOTONIC, &ev, &timer) == -1 ||
        timer_settime(timer, 0, &its, nullptr) == -1) {
        perror("fake broker: timer setup failed");
        exit(EXIT_FAILURE);
    }

    union {
        uint16_t                       type;
        _pulse                         pulse;
        broker_ext::RegisterSubMsg     reg;
        broker_ext::FetchAlertMsg      fetch;
        char                           raw[256];
    } buf;

    bool sub_active = false;
    int  sub_rcvid = 0;
    sigevent sub_ev = {};
    ubicomp::AlertMsg latest = {};
    bool have_latest = false;
    uint32_t accepted = 0, seq = 0;
    uint64_t next_burst_ns = now_ns() + g_sender_ms * 1000000ull;
    int burst_left = 0;
    uint64_t last_emit_ns = 0;
    mt19937 rng(7);
    uniform_real_distribution<float> peak(1.5f, 3.5f);

    g_fb_ready = true;
    while (true) {
        int rcvid = MsgReceive(att->chid, &buf, sizeof buf, nullptr);
        if (rcvid == -1) {
            if (errno == EINTR) continue;
            break;
        }
        if (rcvid == 0) {                              // pulse
            if (buf.pulse.code == FB_TICK_PULSE) {
                if (g_stop) break;
                uint64_t tnow = now_ns();             // time based: VM timer ticks can be slower than 1 ms
                if (burst_left == 0 && tnow >= next_burst_ns) {
                    burst_left = g_burst;
                    next_burst_ns += g_sender_ms * 1000000ull;
                    if (next_burst_ns < tnow) next_burst_ns = tnow + g_sender_ms * 1000000ull;
                }
                if (burst_left > 0 && tnow - last_emit_ns >= FB_MIN_GAP_NS) {
                    last_emit_ns = tnow;     // a late VM timer can fire twice in a row: keep alerts apart
                    burst_left--;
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
                    if (seq % 50 == 0) m.checksum ^= 1u;   // deliberately corrupted
                    latest = m;
                    have_latest = true;
                    accepted++;
                    g_fb_alerts++;
                    if (sub_active && MsgDeliverEvent(sub_rcvid, &sub_ev) == -1) {
                        if (g_fb_deliver_fail++ == 0)
                            fprintf(stderr, "fake broker: MsgDeliverEvent failed: %s (errno %d)\n",
                                    strerror(errno), errno);
                    }
                }
            } else if (buf.pulse.code == _PULSE_CODE_DISCONNECT) {
                ConnectDetach(buf.pulse.scoid);
            }
            continue;
        }
        if (buf.type == _IO_CONNECT) { MsgReply(rcvid, EOK, nullptr, 0); continue; }

        if (buf.type == static_cast<uint16_t>(broker_ext::ExtMsgType::RegisterSubscriber)) {
            sub_rcvid = rcvid;
            sub_ev = buf.reg.event;
            sub_active = true;
            broker_ext::RegisterSubReply rep = {};
            rep.status = 0;
            MsgReply(rcvid, EOK, &rep, sizeof rep);
        } else if (buf.type == static_cast<uint16_t>(broker_ext::ExtMsgType::FetchLatestAlert)) {
            broker_ext::FetchAlertReply rep = {};
            rep.status = have_latest ? 0 : 1;
            rep.accepted_seq = accepted;
            rep.alert = latest;
            MsgReply(rcvid, EOK, &rep, sizeof rep);
        } else {
            MsgError(rcvid, ENOSYS);
        }
    }
    timer_delete(timer);
    ConnectDetach(tcoid);
    name_detach(att, 0);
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

    fprintf(f, "msg_no,seq,type,recv_ns,age_ns,checksum_ok,stale_gps,peak_g,accepted_seq,"
               "missed_before,fetch_ns,exec_ns,lock_wait_ns,response_ns,deadline_miss\n");

    long long wcet = 0, rmax = 0, lmax = 0, fmax = 0;
    double esum = 0;
    int misses = 0;
    for (size_t i = 0; i < rows.size(); i++) {
        const Row& r = rows[i];
        fprintf(f, "%u,%u,0x%04x,%llu,%lld,%d,%d,%.2f,%u,%u,%lld,%lld,%lld,%lld,%d\n",
                r.n, r.seq, r.type, static_cast<unsigned long long>(r.recv_ns),
                static_cast<long long>(r.age), r.ok, r.stale, r.peak,
                r.accepted, r.missed,
                static_cast<long long>(r.fetch), static_cast<long long>(r.exec),
                static_cast<long long>(r.lock_wait), static_cast<long long>(r.response), r.miss);
        if (r.exec > wcet) wcet = r.exec;           // WCET = largest Ci seen
        if (r.response > rmax) rmax = r.response;
        if (r.lock_wait > lmax) lmax = r.lock_wait;
        if (r.fetch > fmax) fmax = r.fetch;
        esum += r.exec;
        misses += r.miss;
    }

    char sum[900];
    snprintf(sum, sizeof sum,
        "# SUMMARY mode=%s processed=%zu missed_alerts=%d duplicate_pulses=%d "
        "recv_wcet_ns=%lld recv_avg_ns=%.0f max_fetch_ns=%lld max_response_ns=%lld "
        "max_lock_wait_ns=%lld deadline_misses=%d agg_wcet_ns=%lld fwd_wcet_ns=%lld "
        "bad_checksum=%d ring_full=%d fetch_fail=%d register_ok=%d "
        "udp_sent=%d udp_fail_or_dropped=%d rows_dropped=%d fake_broker_alerts=%d "
        "alert_pulses=%d fake_deliver_fail=%d\n",
        MODE_NAME, rows.size(), g_missed.load(), g_duplicates.load(),
        wcet, rows.empty() ? 0.0 : esum / rows.size(), fmax, rmax,
        lmax, misses, g_wcet_agg.load(), g_wcet_fwd.load(),
        g_bad_checksum.load(), g_ring_full.load(), g_fetch_fail.load(), g_register_ok.load(),
        g_udp_sent.load(), g_udp_fail.load(), g_rows_dropped.load(), g_fb_alerts.load(),
        g_alert_pulses.load(), g_fb_deliver_fail.load());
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
        if (take_int(argc, argv, i, "--burst", g_burst)) continue;
        if (take_int(argc, argv, i, "--port", g_port)) continue;
        if (strcmp(argv[i], "--drop-udp") == 0) { g_drop_udp = true; continue; }
        if (strcmp(argv[i], "--host") == 0 && i + 1 < argc) {
            strncpy(g_host, argv[++i], sizeof g_host - 1);
            continue;
        }
        fprintf(stderr, "unknown option: %s (see the comment at the top of the source)\n", argv[i]);
        exit(EXIT_FAILURE);
    }
    if (g_burst < 1) g_burst = 1;
}

// ===================== MAIN =====================
int main(int argc, char** argv) {
    parse_args(argc, argv);
    printf("telemetry_client starting in %s mode for %d s "
           "(work=%d ms hold=%d ms hog=%d ms selftest=%d ms burst=%d udp=%s:%d%s)\n",
           MODE_NAME, g_run_seconds, g_work_ms, g_hold_ms, g_hog_ms, g_sender_ms, g_burst,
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

    // Our own channel: the broker's events arrive here as pulses
    g_chid = ChannelCreate(0);
    g_self_coid = (g_chid == -1) ? -1 : ConnectAttach(0, 0, g_chid, _NTO_SIDE_CHANNEL, 0);
    if (g_chid == -1 || g_self_coid == -1) { perror("channel setup failed"); return EXIT_FAILURE; }

    vector<Row> rows;
    rows.reserve(MAX_ROWS);                // no memory allocation while running

    pthread_t t_recv, t_agg, t_fwd, t_hog, t_fb;
    if (g_sender_ms > 0) {
        pthread_create(&t_fb, nullptr, fake_broker, nullptr);
        while (!g_fb_ready) sleep_ms(10);  // the fake broker must exist before we look for it
    }
    pthread_create(&t_recv, nullptr, receiver, &rows);
    pthread_create(&t_agg, nullptr, aggregator, nullptr);
    pthread_create(&t_fwd, nullptr, forwarder, nullptr);
    if (g_hog_ms > 0) pthread_create(&t_hog, nullptr, hog, nullptr);

    sleep(g_run_seconds);

    g_stop = true;
    MsgSendPulse(g_self_coid, PRIO_RECEIVER, STOP_PULSE, 0);   // wake the receiver
    sem_post(&g_hog_sem);

    pthread_join(t_recv, nullptr);
    pthread_join(t_agg, nullptr);
    pthread_join(t_fwd, nullptr);
    if (g_hog_ms > 0)    pthread_join(t_hog, nullptr);
    if (g_sender_ms > 0) pthread_join(t_fb, nullptr);

    write_log(rows);
    if (g_sock != -1) close(g_sock);
    ConnectDetach(g_self_coid);
    ChannelDestroy(g_chid);
    pthread_mutex_destroy(&g_mutex);
    sem_destroy(&g_hog_sem);
    return 0;
}