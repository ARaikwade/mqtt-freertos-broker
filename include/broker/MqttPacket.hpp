#pragma once
#include "BrokerConfig.hpp"
#include "MqttTypes.hpp"
#include <cstdint>

// =============================================================================
// MqttPacket.hpp — MQTT 3.1.1 packet structures and parser/builder
//
// Design choices:
//  • All structs use fixed-size char arrays — no dynamic allocation.
//  • Parser methods are static — no object state, safe to call from any task.
//  • Builders write directly into caller-provided buffers (stack or static).
//  • Only QoS 0 is implemented; QoS 1/2 hooks are left for future extension.
// =============================================================================

namespace mqtt {

// =============================================================================
// Packet structures
// =============================================================================

/// Decoded fixed header present at the start of every MQTT packet.
struct FixedHeader {
    PacketType type            = PacketType::UNKNOWN;
    uint8_t    flags           = 0;    ///< Lower 4 bits of byte 0
    uint32_t   remainingLength = 0;    ///< Variable-length encoded value
};

/// Parsed content of a CONNECT packet.
struct ConnectPacket {
    char     clientId[MAX_CLIENT_ID_LEN] = {};
    uint8_t  clientIdLen                 = 0;
    uint16_t keepAliveSeconds            = 60;
    bool     cleanSession                = true;
    bool     hasWill                     = false;
    bool     hasUsername                 = false;
    bool     hasPassword                 = false;
    // Will, username, and password fields are intentionally omitted;
    // add them when authentication support is required.
};

/// Parsed content of a SUBSCRIBE packet (first topic filter only).
/// The MQTT spec allows multiple filters per packet; the parser returns the
/// first one. The caller may call parseSubscribe() on the remaining buffer
/// to extract subsequent filters.
struct SubscribePacket {
    uint16_t packetId                    = 0;
    char     topicFilter[MAX_TOPIC_LEN]  = {};
    uint8_t  topicFilterLen              = 0;
    uint8_t  requestedQoS               = 0;   ///< Clamped to 0 (supported QoS)
};

/// Parsed content of an UNSUBSCRIBE packet (first topic filter only).
struct UnsubscribePacket {
    uint16_t packetId                    = 0;
    char     topicFilter[MAX_TOPIC_LEN]  = {};
    uint8_t  topicFilterLen              = 0;
};

/// Parsed content of a PUBLISH packet.
struct PublishPacket {
    char     topic[MAX_TOPIC_LEN]        = {};
    uint8_t  topicLen                    = 0;
    uint8_t  payload[MAX_PAYLOAD_SIZE]   = {};
    uint16_t payloadLen                  = 0;
    uint8_t  qos                         = 0;
    bool     retain                      = false;
    bool     dup                         = false;
};

// =============================================================================
// MqttPacketParser — stateless utility class
//
// Thread-safety: all methods are static and operate only on caller-provided
// buffers, so they are inherently re-entrant and need no synchronisation.
// =============================================================================
class MqttPacketParser {
public:
    // -------------------------------------------------------------------------
    // Parsers — return bytes consumed or BrokerResult::OK/ERR_*
    // -------------------------------------------------------------------------

    /// Parse the fixed header from the start of a raw buffer.
    /// @param buf    Raw received bytes
    /// @param bufLen Number of valid bytes in buf
    /// @param out    Populated on success
    /// @return       Number of bytes consumed (1–5), or 0 if buffer too short
    ///               or the packet is malformed.
    static uint8_t parseFixedHeader(const uint8_t* buf, uint16_t bufLen,
                                    FixedHeader& out);

    /// Parse a CONNECT variable header + payload.
    /// @param buf    Points to byte immediately after the fixed header
    /// @param bufLen Remaining bytes (= FixedHeader::remainingLength)
    static BrokerResult parseConnect(const uint8_t* buf, uint16_t bufLen,
                                     ConnectPacket& out);

    /// Parse a SUBSCRIBE variable header + first topic filter.
    static BrokerResult parseSubscribe(const uint8_t* buf, uint16_t bufLen,
                                       SubscribePacket& out);

    /// Parse an UNSUBSCRIBE variable header + first topic filter.
    static BrokerResult parseUnsubscribe(const uint8_t* buf, uint16_t bufLen,
                                         UnsubscribePacket& out);

    /// Parse a PUBLISH variable header + payload.
    /// @param header Fixed header (needed for DUP/QoS/RETAIN flags and length)
    static BrokerResult parsePublish(const uint8_t* buf, uint16_t bufLen,
                                     const FixedHeader& header,
                                     PublishPacket& out);

    // -------------------------------------------------------------------------
    // Builders — write a complete packet into caller-provided buffer
    // Return bytes written, or 0 if the buffer is too small.
    // -------------------------------------------------------------------------

    /// Build CONNACK (4 bytes).
    static uint8_t buildConnAck(uint8_t* buf, uint8_t bufLen,
                                ConnAckCode code,
                                bool sessionPresent = false);

    /// Build SUBACK (5 bytes for single topic).
    /// returnCode: 0x00 = QoS 0 granted, 0x80 = failure
    static uint8_t buildSubAck(uint8_t* buf, uint8_t bufLen,
                                uint16_t packetId, uint8_t returnCode);

    /// Build UNSUBACK (4 bytes).
    static uint8_t buildUnsubAck(uint8_t* buf, uint8_t bufLen,
                                  uint16_t packetId);

    /// Build PINGRESP (2 bytes).
    static uint8_t buildPingResp(uint8_t* buf, uint8_t bufLen);

    /// Build a forwarded PUBLISH packet (QoS 0, variable length).
    /// @return Total bytes written, or 0 on failure.
    static uint16_t buildPublish(uint8_t* buf, uint16_t bufLen,
                                  const PublishPacket& pkt);

private:
    MqttPacketParser() = delete; // purely static — no instances

    /// Decode MQTT variable-length integer (1–4 bytes).
    /// @return Bytes consumed, or 0 on malformed input.
    static uint8_t decodeRemainingLength(const uint8_t* buf, uint8_t maxBytes,
                                          uint32_t& outLen);

    /// Read a 2-byte-length-prefixed UTF-8 string into dest.
    /// Null-terminates dest. Truncates silently if strLen >= destSize.
    /// @return Total bytes consumed (2 + wire string length), or 0 on error.
    static uint16_t readMqttString(const uint8_t* buf, uint16_t bufLen,
                                    char* dest, uint8_t destSize,
                                    uint8_t& outStrLen);

    /// Encode value as MQTT variable-length integer into out[].
    /// @return Number of bytes written (1–4).
    static uint8_t encodeRemainingLength(uint32_t value, uint8_t out[4]);
};

} // namespace mqtt
