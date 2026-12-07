// security_broker/broker_protocol.h
// Member 3: QNX IPC & Security Gateway Lead
// Extension messages (above 0x5100) for downstream subscribers (Member 4)
#pragma once

#include <cstdint>
#include <sys/neutrino.h>
#include "uc_mercy_ipc.h"

namespace broker_ext {

enum class ExtMsgType : uint16_t {
    RegisterSubscriber = 0x5101, // Member 4 sends sigevent for MsgDeliverEvent()
    FetchLatestAlert   = 0x5102  // Member 4 pulls latest validated AlertMsg
};

struct RegisterSubMsg {
    ExtMsgType      type;
    uint16_t        reserved;
    struct sigevent event;
};

struct RegisterSubReply {
    int32_t status;
};

struct FetchAlertMsg {
    ExtMsgType type;
    uint16_t   reserved;
};

struct FetchAlertReply {
    int32_t           status;
    uint32_t          accepted_seq;
    ubicomp::AlertMsg alert;
};

} // namespace broker_ext