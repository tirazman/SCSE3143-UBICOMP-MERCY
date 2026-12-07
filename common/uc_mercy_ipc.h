// SHARED RESOURCES between all four processes. Change only with team agreement.
// Only plain structs go through MsgSend / MsgSendPulse
// (no std::string, std::vector, pointers or virtual functions).
#pragma once

#include <cstddef>
#include <cstdint>
#include <type_traits>
#include <sys/neutrino.h>   // pulses, MsgSend, _PULSE_CODE_MINAVAIL

namespace ubicomp {

using namespace std;   // only applies inside ubicomp, so other members' code is not affected

// Names used with name_attach() (server) and name_open() (client)
constexpr const char* ACTUATOR_NAME = "ucActuator"; // part that acts on the fall (Member 2)
constexpr const char* BROKER_NAME   = "ucBroker";  // part that checks the alert (Member 3)
constexpr const char* TELEMETRY_NAME = "ucTelemetry"; // Member 4

// Pulse codes (user codes start at _PULSE_CODE_MINAVAIL)
constexpr int PULSE_FALL_DETECTED = _PULSE_CODE_MINAVAIL + 0; // fall happened, value = peak g x 1000 (based on paper)
constexpr int PULSE_ANOMALY       = _PULSE_CODE_MINAVAIL + 1; // something odd in the data, value = sample number
constexpr int PULSE_SENSOR_FAULT  = _PULSE_CODE_MINAVAIL + 2; // sensor broken, value = sample number

// Message types. Kept above 0x1FF so they never clash with QNX system messages.
enum class AlertType : uint16_t {
    FallDetected = 0x5001,
    Anomaly      = 0x5002,
    SensorFault  = 0x5003
};

// Bits for AlertMsg::reserved (the field name and layout did not change)
constexpr uint16_t ALERT_FLAG_STALE_GPS = 0x0001; // location in the alert is older than 1.5 s

// Alert sent to the security broker (Member 3 validates it)
struct AlertMsg {
    AlertType type;          // fall / anomaly / sensor fault (must stay the FIRST field)
    uint16_t  reserved;      // FLAGS: bit0 = stale GPS (ALERT_FLAG_STALE_GPS), else 0 (also keeps alignment fixed)
    uint32_t  seq;           // sample number triggering the alert (for logging)
    uint64_t  timestamp_ns;  // CLOCK_MONOTONIC
    float     peak_g;        // impact strength
    float     lat;
    float     lon;
    uint32_t  checksum;      // (must stay the LAST field)
};
static_assert(is_trivially_copyable<AlertMsg>::value, "plain struct only"); // safety checks
static_assert(sizeof(AlertMsg) == 32, "layout changed");

struct AlertReply { // broker's reply to the sensor node (Member 1)
    int32_t status;         // 0 = accepted, -1 = rejected
};

// FNV-1a over every byte before 'checksum'.
// This detects accidental corruption only, NOT authentication.
inline uint32_t checksum_of(const AlertMsg& m) {
    const auto* p = reinterpret_cast<const unsigned char*>(&m);
    uint32_t h = 2166136261u;
    for (size_t i = 0; i < offsetof(AlertMsg, checksum); ++i) {
        h = (h ^ p[i]) * 16777619u;
    }
    return h;
}

} // namespace ubicomp