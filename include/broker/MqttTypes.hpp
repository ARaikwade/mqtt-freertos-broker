#pragma once
#include <cstdint>
#include <cstring>

// =============================================================================
// MqttTypes.hpp — shared enumerations, result codes, and lightweight types
//
// Keeping these in a dedicated header prevents circular includes between the
// parser, session manager, and topic manager.
// =============================================================================

namespace mqtt {

// =============================================================================
// MQTT control packet type codes  (MQTT 3.1.1 §2.1.1)
// Encoded in bits [7:4] of the first fixed-header byte.
// =============================================================================
enum class PacketType : uint8_t {
    CONNECT     = 1,
    CONNACK     = 2,
    PUBLISH     = 3,
    PUBACK      = 4,   // QoS 1 acknowledgement (future use)
    PUBREC      = 5,   // QoS 2 phase 1 (future use)
    PUBREL      = 6,   // QoS 2 phase 2 (future use)
    PUBCOMP     = 7,   // QoS 2 phase 3 (future use)
    SUBSCRIBE   = 8,
    SUBACK      = 9,
    UNSUBSCRIBE = 10,
    UNSUBACK    = 11,
    PINGREQ     = 12,
    PINGRESP    = 13,
    DISCONNECT  = 14,
    UNKNOWN     = 0xFF
};

// =============================================================================
// CONNACK return codes  (MQTT 3.1.1 §3.2.2.3)
// =============================================================================
enum class ConnAckCode : uint8_t {
    ACCEPTED                    = 0x00,
    REFUSED_PROTOCOL_VERSION    = 0x01,
    REFUSED_IDENTIFIER_REJECTED = 0x02,
    REFUSED_SERVER_UNAVAILABLE  = 0x03,
    REFUSED_BAD_CREDENTIALS     = 0x04,
    REFUSED_NOT_AUTHORIZED      = 0x05
};

// =============================================================================
// Client session lifecycle state
// =============================================================================
enum class SessionState : uint8_t {
    FREE         = 0,  ///< Pool slot available for a new connection
    CONNECTING   = 1,  ///< TCP connected; waiting for MQTT CONNECT packet
    CONNECTED    = 2,  ///< MQTT handshake complete; ready for pub/sub
    DISCONNECTING = 3  ///< Graceful teardown in progress
};

// =============================================================================
// Unified result code for broker operations
// =============================================================================
enum class BrokerResult : uint8_t {
    OK          = 0,
    ERR_FULL    = 1,  ///< Resource pool exhausted (too many clients / subscriptions)
    ERR_INVALID = 2,  ///< Invalid argument or malformed packet
    ERR_TIMEOUT = 3,  ///< Mutex / I/O timeout
    ERR_IO      = 4,  ///< Network send/receive failure
    ERR_NOMEM   = 5,  ///< Static buffer too small
    ERR_EXISTS  = 6   ///< Duplicate entry (used internally)
};

// =============================================================================
// Platform socket handle
//
// lwIP and FreeRTOS+TCP both expose an int-like socket handle.
// Define it once here so higher-level code is stack-agnostic.
// =============================================================================
using SocketHandle = int;
static constexpr SocketHandle INVALID_SOCKET = -1;

// =============================================================================
// StringView — zero-copy, non-owning reference to a character buffer
//
// Avoids std::string_view's header weight and keeps the type trivially
// copyable (important for passing through FreeRTOS queue messages).
// =============================================================================
struct StringView {
    const char* data = nullptr;
    uint16_t    len  = 0;

    constexpr StringView() = default;
    constexpr StringView(const char* d, uint16_t l) : data(d), len(l) {}

    bool operator==(const StringView& o) const noexcept {
        return len == o.len && std::memcmp(data, o.data, len) == 0;
    }

    bool operator!=(const StringView& o) const noexcept {
        return !(*this == o);
    }

    bool empty() const noexcept { return len == 0; }
};

} // namespace mqtt
