#include "broker/MqttPacket.hpp"
#include <cstring>
#include <algorithm>

// =============================================================================
// MqttPacket.cpp — MQTT 3.1.1 packet parser and builder implementation
// =============================================================================

namespace mqtt {

// =============================================================================
// Private helpers
// =============================================================================

/// Decode MQTT variable-length remaining-length field (MQTT §2.2.3).
/// The field is 1–4 bytes.  Each byte contributes 7 bits of value; the MSB
/// is a continuation flag.
uint8_t MqttPacketParser::decodeRemainingLength(const uint8_t* buf,
                                                  uint8_t        maxBytes,
                                                  uint32_t&      outLen) {
    outLen = 0;
    uint32_t multiplier = 1;
    uint8_t  bytesRead  = 0;

    do {
        if (bytesRead >= maxBytes || bytesRead >= 4) {
            return 0; // buffer too short or malformed (>4 encoding bytes)
        }
        const uint8_t b = buf[bytesRead++];
        outLen += static_cast<uint32_t>(b & 0x7Fu) * multiplier;
        multiplier *= 128u;
        if (!(b & 0x80u)) break; // no continuation — done
    } while (true);

    return bytesRead;
}

/// Encode a 32-bit value into MQTT variable-length format.
uint8_t MqttPacketParser::encodeRemainingLength(uint32_t value, uint8_t out[4]) {
    uint8_t len = 0;
    do {
        uint8_t b = static_cast<uint8_t>(value % 128u);
        value /= 128u;
        if (value > 0) b |= 0x80u; // set continuation bit
        out[len++] = b;
    } while (value > 0 && len < 4);
    return len;
}

/// Read a 2-byte-length-prefixed UTF-8 string (MQTT §1.5.3).
/// Copies at most (destSize - 1) bytes and null-terminates dest.
/// Returns total wire bytes consumed (2 + actual string length), or 0 on error.
uint16_t MqttPacketParser::readMqttString(const uint8_t* buf, uint16_t bufLen,
                                           char* dest, uint8_t destSize,
                                           uint8_t& outStrLen) {
    if (bufLen < 2) { outStrLen = 0; return 0; }

    const uint16_t strLen =
        (static_cast<uint16_t>(buf[0]) << 8) | buf[1];

    if (static_cast<uint16_t>(2 + strLen) > bufLen) { outStrLen = 0; return 0; }

    // Clamp to destination buffer capacity (leave room for '\0')
    const uint8_t copyLen =
        static_cast<uint8_t>(std::min<uint16_t>(strLen, destSize - 1u));

    std::memcpy(dest, buf + 2, copyLen);
    dest[copyLen] = '\0';
    outStrLen     = copyLen;

    return static_cast<uint16_t>(2u + strLen); // advance past the full wire string
}

// =============================================================================
// Fixed header parser
// =============================================================================

uint8_t MqttPacketParser::parseFixedHeader(const uint8_t* buf, uint16_t bufLen,
                                             FixedHeader&   out) {
    if (bufLen < 2) return 0;

    out.type  = static_cast<PacketType>((buf[0] >> 4) & 0x0Fu);
    out.flags = buf[0] & 0x0Fu;

    uint32_t remaining = 0;
    const uint8_t lenBytes = decodeRemainingLength(
        buf + 1, static_cast<uint8_t>(std::min<uint16_t>(bufLen - 1u, 4u)), remaining);

    if (lenBytes == 0) return 0;

    out.remainingLength = remaining;
    return static_cast<uint8_t>(1u + lenBytes);
}

// =============================================================================
// CONNECT parser  (MQTT §3.1)
// =============================================================================

BrokerResult MqttPacketParser::parseConnect(const uint8_t* buf, uint16_t bufLen,
                                             ConnectPacket& out) {
    if (bufLen < 10) return BrokerResult::ERR_INVALID;

    uint16_t offset = 0;

    // ---- Protocol Name: 0x00 0x04 "MQTT" ----
    const uint16_t protoLen = (static_cast<uint16_t>(buf[0]) << 8) | buf[1];
    offset += 2;
    if (protoLen != 4u || bufLen < offset + protoLen) return BrokerResult::ERR_INVALID;
    if (std::memcmp(buf + offset, "MQTT", 4) != 0)    return BrokerResult::ERR_INVALID;
    offset += static_cast<uint16_t>(protoLen);

    // ---- Protocol Level: must be 0x04 for MQTT 3.1.1 ----
    if (buf[offset] != 0x04u) return BrokerResult::ERR_INVALID;
    offset++;

    // ---- Connect Flags ----
    const uint8_t flags = buf[offset++];
    out.cleanSession = (flags & 0x02u) != 0u;
    out.hasWill      = (flags & 0x04u) != 0u;
    out.hasUsername  = (flags & 0x80u) != 0u;
    out.hasPassword  = (flags & 0x40u) != 0u;

    // ---- Keep Alive (big-endian 16-bit) ----
    out.keepAliveSeconds =
        static_cast<uint16_t>((static_cast<uint16_t>(buf[offset]) << 8) | buf[offset + 1]);
    offset += 2;

    // ---- Payload: Client ID (mandatory, first field) ----
    const uint16_t consumed = readMqttString(buf + offset, bufLen - offset,
                                              out.clientId, MAX_CLIENT_ID_LEN,
                                              out.clientIdLen);
    if (consumed == 0) return BrokerResult::ERR_INVALID;

    return BrokerResult::OK;
}

// =============================================================================
// SUBSCRIBE parser  (MQTT §3.8)
// =============================================================================

BrokerResult MqttPacketParser::parseSubscribe(const uint8_t*    buf,
                                               uint16_t          bufLen,
                                               SubscribePacket&  out) {
    if (bufLen < 5u) return BrokerResult::ERR_INVALID;

    // ---- Packet Identifier (2 bytes, big-endian) ----
    out.packetId = (static_cast<uint16_t>(buf[0]) << 8) | buf[1];
    uint16_t offset = 2;

    // ---- Topic Filter ----
    const uint16_t consumed = readMqttString(buf + offset, bufLen - offset,
                                              out.topicFilter, MAX_TOPIC_LEN,
                                              out.topicFilterLen);
    if (consumed == 0) return BrokerResult::ERR_INVALID;
    offset += consumed;

    // ---- Requested QoS byte ----
    if (offset >= bufLen) return BrokerResult::ERR_INVALID;
    out.requestedQoS = buf[offset] & 0x03u; // bits [1:0] are the QoS value

    // Silently clamp to QoS 0 since that is all we currently support.
    // A future implementation can grant the requested QoS in the SUBACK.
    out.requestedQoS = 0;

    return BrokerResult::OK;
}

// =============================================================================
// UNSUBSCRIBE parser  (MQTT §3.10)
// =============================================================================

BrokerResult MqttPacketParser::parseUnsubscribe(const uint8_t*      buf,
                                                  uint16_t            bufLen,
                                                  UnsubscribePacket&  out) {
    if (bufLen < 4u) return BrokerResult::ERR_INVALID;

    out.packetId = (static_cast<uint16_t>(buf[0]) << 8) | buf[1];
    uint16_t offset = 2;

    const uint16_t consumed = readMqttString(buf + offset, bufLen - offset,
                                              out.topicFilter, MAX_TOPIC_LEN,
                                              out.topicFilterLen);
    if (consumed == 0) return BrokerResult::ERR_INVALID;

    return BrokerResult::OK;
}

// =============================================================================
// PUBLISH parser  (MQTT §3.3)
// =============================================================================

BrokerResult MqttPacketParser::parsePublish(const uint8_t*    buf,
                                             uint16_t          bufLen,
                                             const FixedHeader& header,
                                             PublishPacket&    out) {
    // ---- Flags from fixed header bits [3:0] ----
    out.dup    = (header.flags & 0x08u) != 0u;
    out.qos    = (header.flags >> 1u) & 0x03u;
    out.retain = (header.flags & 0x01u) != 0u;

    uint16_t offset = 0;

    // ---- Topic Name ----
    const uint16_t consumed = readMqttString(buf + offset, bufLen - offset,
                                              out.topic, MAX_TOPIC_LEN,
                                              out.topicLen);
    if (consumed == 0) return BrokerResult::ERR_INVALID;
    offset += consumed;

    // QoS 0: no packet identifier follows the topic.
    // QoS 1/2 would consume 2 more bytes here (future extension).

    // ---- Payload = remaining bytes ----
    const uint16_t payloadLen =
        (header.remainingLength > offset)
        ? static_cast<uint16_t>(header.remainingLength - offset)
        : 0u;

    const uint16_t safePLen = std::min(payloadLen, static_cast<uint16_t>(MAX_PAYLOAD_SIZE));
    if (offset + safePLen > bufLen) return BrokerResult::ERR_INVALID;

    std::memcpy(out.payload, buf + offset, safePLen);
    out.payloadLen = safePLen;

    return BrokerResult::OK;
}

// =============================================================================
// Packet builders
// =============================================================================

/// CONNACK  — 4 bytes (MQTT §3.2)
uint8_t MqttPacketParser::buildConnAck(uint8_t* buf, uint8_t bufLen,
                                        ConnAckCode code, bool sessionPresent) {
    if (bufLen < 4u) return 0u;
    buf[0] = 0x20u;                                       // CONNACK, flags=0
    buf[1] = 0x02u;                                       // Remaining length = 2
    buf[2] = sessionPresent ? 0x01u : 0x00u;              // Connect acknowledge flags
    buf[3] = static_cast<uint8_t>(code);                  // Connect return code
    return 4u;
}

/// SUBACK  — 5 bytes for a single topic (MQTT §3.9)
uint8_t MqttPacketParser::buildSubAck(uint8_t* buf, uint8_t bufLen,
                                       uint16_t packetId, uint8_t returnCode) {
    if (bufLen < 5u) return 0u;
    buf[0] = 0x90u;                                       // SUBACK
    buf[1] = 0x03u;                                       // Remaining length = 3
    buf[2] = static_cast<uint8_t>(packetId >> 8u);
    buf[3] = static_cast<uint8_t>(packetId & 0xFFu);
    buf[4] = returnCode;                                  // 0x00=QoS0 granted, 0x80=failure
    return 5u;
}

/// UNSUBACK  — 4 bytes (MQTT §3.11)
uint8_t MqttPacketParser::buildUnsubAck(uint8_t* buf, uint8_t bufLen,
                                          uint16_t packetId) {
    if (bufLen < 4u) return 0u;
    buf[0] = 0xB0u;                                       // UNSUBACK
    buf[1] = 0x02u;
    buf[2] = static_cast<uint8_t>(packetId >> 8u);
    buf[3] = static_cast<uint8_t>(packetId & 0xFFu);
    return 4u;
}

/// PINGRESP  — 2 bytes (MQTT §3.13)
uint8_t MqttPacketParser::buildPingResp(uint8_t* buf, uint8_t bufLen) {
    if (bufLen < 2u) return 0u;
    buf[0] = 0xD0u;  // PINGRESP
    buf[1] = 0x00u;  // No payload
    return 2u;
}

/// Build a forwarded PUBLISH packet (QoS 0 — no packet identifier).
/// Wire layout: [fixed_header][remaining_len][topic_len_hi][topic_len_lo][topic][payload]
uint16_t MqttPacketParser::buildPublish(uint8_t* buf, uint16_t bufLen,
                                         const PublishPacket& pkt) {
    // remaining_length = 2 (topic length prefix) + topicLen + payloadLen
    const uint32_t remainingLen =
        2u + static_cast<uint32_t>(pkt.topicLen) + pkt.payloadLen;

    // Encode remaining length (1–4 bytes)
    uint8_t lenEncoded[4];
    const uint8_t lenBytes = encodeRemainingLength(remainingLen, lenEncoded);

    const uint16_t totalSize =
        static_cast<uint16_t>(1u + lenBytes + remainingLen);
    if (totalSize > bufLen) return 0u;

    uint16_t offset = 0;

    // Fixed header: PUBLISH, QoS=0, DUP=0, RETAIN=0
    buf[offset++] = 0x30u;
    for (uint8_t i = 0; i < lenBytes; ++i) buf[offset++] = lenEncoded[i];

    // Topic name (length-prefixed)
    buf[offset++] = static_cast<uint8_t>(pkt.topicLen >> 8u);
    buf[offset++] = static_cast<uint8_t>(pkt.topicLen & 0xFFu);
    std::memcpy(buf + offset, pkt.topic, pkt.topicLen);
    offset += pkt.topicLen;

    // Payload
    std::memcpy(buf + offset, pkt.payload, pkt.payloadLen);

    return totalSize;
}

} // namespace mqtt
