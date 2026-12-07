// security_broker/security_broker.cpp
// Member 3: QNX IPC & Security Gateway Lead (Process 2)
// Implements:
//   1. QNX Native Synchronous IPC (name_attach, MsgReceive, MsgReply)
//   2. Security Policy & Checksum Validation (FNV-1a, anti-replay, bounds check)
//   3. Asynchronous Event Delivery (MsgDeliverEvent to registered subscribers)
//   4. Client Disconnect Cleanup (_PULSE_CODE_DISCONNECT + ConnectDetach)

#include <algorithm>
#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>

#include <errno.h>
#include <pthread.h>
#include <sched.h>
#include <time.h>
#include <sys/dispatch.h>
#include <sys/iofunc.h>
#include <sys/neutrino.h>
#include <sys/stat.h>
#include <sys/syspage.h>
#include <sys/trace.h>

#include "uc_mercy_ipc.h"
#include "broker_protocol.h"

// ===================== CONFIGURATION =====================
constexpr int PRIO_BROKER       = 27; // Above Member 1 producer(26)/consumer(25), below Member 2 actuator(30)
constexpr int MAX_SUBSCRIBERS   = 8;
constexpr int LOG_MAX           = 256;

#ifdef BASELINE
const char* const MODE_NAME = "baseline";
#else
const char* const MODE_NAME = "resolution";
#endif

// ===================== DATA STRUCTURES =====================
struct Subscriber {
    bool            active;
    int             rcvid;      // Saved rcvid from registration MsgReceive
    int             scoid;      // Server connection ID (matched on _PULSE_CODE_DISCONNECT)
    pid_t           pid;        // Client PID for auditing
    struct sigevent event;      // Client-supplied sigevent for MsgDeliverEvent
};

struct AuditRecord {
    uint64_t rx_ns;
    uint32_t seq;
    uint16_t msg_type;
    uint16_t flags;
    float    peak_g;
    float    lat;
    float    lon;
    int32_t  status;            // 0 = ACCEPTED, -1 = REJECTED
    int64_t  proc_ns;           // Validation + reply processing latency
    char     reason[48];
};

union IncomingMsg {
    uint16_t                    type;
    struct _pulse               pulse;
    ubicomp::AlertMsg           alert;
    broker_ext::RegisterSubMsg  reg_sub;
    broker_ext::FetchAlertMsg   fetch_alert;
};

// ===================== GLOBAL STATE =====================
static std::atomic<bool> g_running{true};
static Subscriber        g_subs[MAX_SUBSCRIBERS] = {};
static std::vector<AuditRecord> g_audit;

static bool              g_has_latest = false;
static ubicomp::AlertMsg g_latest_alert = {};
static uint32_t          g_last_valid_seq = 0;

// Metrics for CSV & Summary
static uint32_t g_rx_total      = 0;
static uint32_t g_accepted      = 0;
static uint32_t g_rejected_csum = 0;
static uint32_t g_rejected_pol  = 0;
static uint32_t g_events_sent   = 0;
static uint32_t g_disconnects   = 0;
static int64_t  g_max_proc_ns   = 0;

// ===================== HELPERS =====================
static uint64_t now_ns() {
    timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL + ts.tv_nsec;
}

static int64_t cycles_to_ns(uint64_t cycles) {
    return static_cast<int64_t>(cycles * 1e9 / SYSPAGE_ENTRY(qtime)->cycles_per_sec);
}

static void setup_thread(int priority) {
    ThreadCtl(_NTO_TCTL_RUNMASK, reinterpret_cast<void*>(0x1)); // Pin to CPU 0
    sched_param p = {};
    p.sched_priority = priority;
    int rc = pthread_setschedparam(pthread_self(), SCHED_FIFO, &p);
    if (rc != 0) {
        fprintf(stderr, "[BROKER] warning: priority %d not set (error %d)\n", priority, rc);
    }
}

static void handle_sigint(int) {
    g_running = false;
}

static const char* alert_type_name(ubicomp::AlertType t) {
    switch (t) {
        case ubicomp::AlertType::FallDetected: return "FALL_DETECTED";
        case ubicomp::AlertType::Anomaly:      return "ANOMALY";
        case ubicomp::AlertType::SensorFault:  return "SENSOR_FAULT";
        default:                               return "UNKNOWN";
    }
}

// ===================== SECURITY POLICY VALIDATION =====================
static bool validate_alert(const ubicomp::AlertMsg& msg, const char*& reject_reason) {
#ifdef BASELINE
    // Baseline mode skips cryptographic/integrity & policy checks for comparison
    (void)msg;
    reject_reason = "ACCEPTED_BASELINE";
    return true;
#else
    // 1. FNV-1a Integrity Checksum Verification
    uint32_t expected_csum = ubicomp::checksum_of(msg);
    if (msg.checksum != expected_csum) {
        g_rejected_csum++;
        reject_reason = "BAD_CHECKSUM";
        return false;
    }

    // 2. Allowed Message Type Whitelist
    if (msg.type != ubicomp::AlertType::FallDetected &&
        msg.type != ubicomp::AlertType::Anomaly &&
        msg.type != ubicomp::AlertType::SensorFault) {
        g_rejected_pol++;
        reject_reason = "INVALID_MSG_TYPE";
        return false;
    }

    // 3. Anti-Replay / Monotonic Sequence Check
    // Allow reset if seq <= 5 (sensor_node restarted), otherwise require strictly increasing seq
    if (msg.seq == 0 || (g_last_valid_seq > 0 && msg.seq <= g_last_valid_seq && msg.seq > 5)) {
        g_rejected_pol++;
        reject_reason = "REPLAY_OR_STALE_SEQ";
        return false;
    }

    // 4. Physical Sensor & Coordinate Sanity Bounds
    if (msg.peak_g < 0.0f || msg.peak_g > 25.0f) {
        g_rejected_pol++;
        reject_reason = "IMPLAUSIBLE_PEAK_G";
        return false;
    }
    if (msg.lat < -90.0f || msg.lat > 90.0f || msg.lon < -180.0f || msg.lon > 180.0f) {
        g_rejected_pol++;
        reject_reason = "INVALID_GPS_BOUNDS";
        return false;
    }

    // 5. Reserved Flags Policy Check (only ALERT_FLAG_STALE_GPS permitted)
    if ((msg.reserved & ~ubicomp::ALERT_FLAG_STALE_GPS) != 0) {
        g_rejected_pol++;
        reject_reason = "UNAUTHORIZED_FLAGS";
        return false;
    }

    reject_reason = (msg.reserved & ubicomp::ALERT_FLAG_STALE_GPS)
                    ? "ACCEPTED_STALE_GPS"
                    : "ACCEPTED";
    return true;
#endif
}

// ===================== ASYNC EVENT DELIVERY (MsgDeliverEvent) =====================
static void notify_subscribers() {
    for (int i = 0; i < MAX_SUBSCRIBERS; ++i) {
        if (!g_subs[i].active) continue;

        int rc = MsgDeliverEvent(g_subs[i].rcvid, &g_subs[i].event);
        if (rc == 0) {
            g_events_sent++;
        } else {
            printf("[BROKER] MsgDeliverEvent failed for sub[%d] pid=%d (errno=%d), removing\n",
                   i, static_cast<int>(g_subs[i].pid), errno);
            g_subs[i].active = false;
        }
    }
}

static int register_subscriber(int rcvid, const _msg_info& info, const struct sigevent& ev) {
    // Update existing slot if same client PID re-registers
    for (int i = 0; i < MAX_SUBSCRIBERS; ++i) {
        if (g_subs[i].active && g_subs[i].pid == info.pid) {
            g_subs[i].rcvid = rcvid;
            g_subs[i].scoid = info.scoid;
            g_subs[i].event = ev;
            return 0;
        }
    }
    // Allocate free slot
    for (int i = 0; i < MAX_SUBSCRIBERS; ++i) {
        if (!g_subs[i].active) {
            g_subs[i].active = true;
            g_subs[i].rcvid  = rcvid;
            g_subs[i].scoid  = info.scoid;
            g_subs[i].pid    = info.pid;
            g_subs[i].event  = ev;
            return 0;
        }
    }
    return -1;
}

static void cleanup_disconnected_client(int scoid) {
    g_disconnects++;
    for (int i = 0; i < MAX_SUBSCRIBERS; ++i) {
        if (g_subs[i].active && g_subs[i].scoid == scoid) {
            printf("[BROKER] Subscriber pid=%d (scoid=%d) disconnected -> cleaned up\n",
                   static_cast<int>(g_subs[i].pid), scoid);
            g_subs[i].active = false;
        }
    }
    // Detach server connection ID as required by QNX resource manager / name_attach lifecycle
    ConnectDetach(scoid);
}

// ===================== CSV AUDIT LOGGING =====================
static void write_audit_log() {
    mkdir("logs", 0777);
    mkdir("logs/security_broker", 0777);
    char path[128];
    snprintf(path, sizeof path, "logs/security_broker/%s_%ld.csv",
             MODE_NAME, static_cast<long>(time(nullptr)));
    FILE* f = fopen(path, "w");
    if (!f) {
        perror(path);
        return;
    }

    fprintf(f, "rx_ns,seq,msg_type,flags,peak_g,lat,lon,status,proc_ns,reason\n");
    for (const auto& r : g_audit) {
        fprintf(f, "%llu,%u,0x%04X,0x%04X,%.3f,%.4f,%.4f,%d,%lld,%s\n",
                static_cast<unsigned long long>(r.rx_ns),
                static_cast<unsigned>(r.seq),
                static_cast<unsigned>(r.msg_type),
                static_cast<unsigned>(r.flags),
                r.peak_g, r.lat, r.lon,
                static_cast<int>(r.status),
                static_cast<long long>(r.proc_ns),
                r.reason);
    }

    char sum[512];
    snprintf(sum, sizeof sum,
             "# SUMMARY mode=%s rx_total=%u accepted=%u rejected_csum=%u "
             "rejected_policy=%u async_events_sent=%u disconnects=%u max_proc_ns=%lld\n",
             MODE_NAME, g_rx_total, g_accepted, g_rejected_csum,
             g_rejected_pol, g_events_sent, g_disconnects,
             static_cast<long long>(g_max_proc_ns));
    fputs(sum, f);
    fputs(sum, stdout);
    fclose(f);
    printf("audit log written to %s\n", path);
}

// ===================== MAIN IPC SERVER LOOP =====================
int main() {
    signal(SIGINT, handle_sigint);
    signal(SIGTERM, handle_sigint);

    printf("security_broker starting in %s mode (prio=%d, name='%s')\n",
           MODE_NAME, PRIO_BROKER, ubicomp::BROKER_NAME);
    setup_thread(PRIO_BROKER);

    // Attach global name in /dev/name/local/ucBroker
    name_attach_t* attach = name_attach(nullptr, ubicomp::BROKER_NAME, 0);
    if (!attach) {
        perror("name_attach failed (is another broker running?)");
        return EXIT_FAILURE;
    }

    g_audit.reserve(LOG_MAX);
    IncomingMsg msg;
    struct _msg_info info;

    while (g_running) {
        int rcvid = MsgReceive(attach->chid, &msg, sizeof(msg), &info);
        if (rcvid == -1) {
            if (errno == EINTR) continue;
            perror("MsgReceive failed");
            break;
        }

        // ---- Case 1: QNX Kernel Pulse (rcvid == 0) ----
        if (rcvid == 0) {
            switch (msg.pulse.code) {
                case _PULSE_CODE_DISCONNECT:
                    cleanup_disconnected_client(msg.pulse.scoid);
                    break;
                case _PULSE_CODE_UNBLOCK:
                    // Client timed out on MsgSend; unblock cleanly if still pending
                    break;
                default:
                    printf("[BROKER] Received system/user pulse code=%d val=%d\n",
                           msg.pulse.code, msg.pulse.value.sival_int);
                    break;
            }
            continue;
        }

        // ---- Case 2: Standard QNX I/O Connect/Close Messages (from name_open / name_close) ----
        if (msg.type == _IO_CONNECT) {
            MsgReply(rcvid, EOK, nullptr, 0);
            continue;
        }
        if (msg.type >= _IO_BASE && msg.type <= _IO_MAX) {
            MsgError(rcvid, ENOSYS);
            continue;
        }

        // ---- Case 3: Member 1 AlertMsg Validation ----
        if (msg.type == static_cast<uint16_t>(ubicomp::AlertType::FallDetected) ||
            msg.type == static_cast<uint16_t>(ubicomp::AlertType::Anomaly) ||
            msg.type == static_cast<uint16_t>(ubicomp::AlertType::SensorFault)) {

            uint64_t c0 = ClockCycles();
            uint64_t t_rx = now_ns();
            g_rx_total++;

            const char* reason = "UNKNOWN";
            bool ok = validate_alert(msg.alert, reason);

            ubicomp::AlertReply reply = {};
            reply.status = ok ? 0 : -1;

            // Synchronous reply back to Member 1 (sensor_node)
            MsgReply(rcvid, EOK, &reply, sizeof(reply));

            if (ok) {
                g_accepted++;
                g_last_valid_seq = msg.alert.seq;
                g_latest_alert   = msg.alert;
                g_has_latest     = true;

                printf("[BROKER ACCEPT] type=%s seq=%u peak=%.2fg loc=(%.4f,%.4f) flags=0x%02X\n",
                       alert_type_name(msg.alert.type),
                       static_cast<unsigned>(msg.alert.seq),
                       msg.alert.peak_g, msg.alert.lat, msg.alert.lon,
                       static_cast<unsigned>(msg.alert.reserved));

                // Asynchronous notification to Member 4 (telemetry_genai_client)
                notify_subscribers();
            } else {
                printf("[BROKER REJECT] seq=%u reason=%s (csum=0x%08X)\n",
                       static_cast<unsigned>(msg.alert.seq), reason,
                       static_cast<unsigned>(msg.alert.checksum));
            }

            int64_t proc_ns = cycles_to_ns(ClockCycles() - c0);
            g_max_proc_ns = std::max(g_max_proc_ns, proc_ns);

            if (g_audit.size() < LOG_MAX) {
                AuditRecord rec = {};
                rec.rx_ns    = t_rx;
                rec.seq      = msg.alert.seq;
                rec.msg_type = static_cast<uint16_t>(msg.alert.type);
                rec.flags    = msg.alert.reserved;
                rec.peak_g   = msg.alert.peak_g;
                rec.lat      = msg.alert.lat;
                rec.lon      = msg.alert.lon;
                rec.status   = reply.status;
                rec.proc_ns  = proc_ns;
                snprintf(rec.reason, sizeof(rec.reason), "%s", reason);
                g_audit.push_back(rec);
            }
            continue;
        }

        // ---- Case 4: Member 4 Subscriber Registration (for MsgDeliverEvent) ----
        if (msg.type == static_cast<uint16_t>(broker_ext::ExtMsgType::RegisterSubscriber)) {
            broker_ext::RegisterSubReply rep = {};
            rep.status = register_subscriber(rcvid, info, msg.reg_sub.event);
            MsgReply(rcvid, EOK, &rep, sizeof(rep));
            printf("[BROKER] Registered async subscriber pid=%d (status=%d)\n",
                   static_cast<int>(info.pid), static_cast<int>(rep.status));
            continue;
        }

        // ---- Case 5: Member 4 Fetch Latest Validated Alert ----
        if (msg.type == static_cast<uint16_t>(broker_ext::ExtMsgType::FetchLatestAlert)) {
            broker_ext::FetchAlertReply rep = {};
            rep.status       = g_has_latest ? 0 : 1;
            rep.accepted_seq = g_accepted;
            rep.alert        = g_latest_alert;
            MsgReply(rcvid, EOK, &rep, sizeof(rep));
            continue;
        }

        // ---- Case 6: Unknown Message Type -> Reject ----
        g_rx_total++;
        g_rejected_pol++;
        ubicomp::AlertReply bad_rep = { -1 };
        MsgReply(rcvid, EOK, &bad_rep, sizeof(bad_rep));
        printf("[BROKER REJECT] Unknown message type 0x%04X from pid=%d\n",
               static_cast<unsigned>(msg.type), static_cast<int>(info.pid));
    }

    printf("\n[BROKER] Shutting down...\n");
    write_audit_log();
    name_detach(attach, 0);
    return 0;
}