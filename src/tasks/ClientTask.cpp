#include "tasks/ClientTask.hpp"
#include "broker/MqttBroker.hpp"
#include "broker/ClientSession.hpp"
#include "broker/MqttPacket.hpp"
#include "broker/BrokerConfig.hpp"
#include "broker/MqttTypes.hpp"

#include "FreeRTOS.h"
#include "task.h"

#include <cstring>

// =============================================================================
// ClientTask.cpp — per-client MQTT session handler
//
// Each connected client gets exactly one FreeRTOS task, spawned by
// MqttBroker::spawnClientTask().
//
// Task lifetime:
//   CONNECT received ──► packet loop ──► DISCONNECT / error / keep-alive expiry
//                                              │
//                                        releaseSession()  ← cleans up socket
//                                              │            and subscriptions
//                                        vTaskDelete(nullptr)
//
// Stack note:
//   The receive buffer (RECV_BUFFER_SIZE = 1024 B) lives on the task stack.
//   Ensure CLIENT_TASK_STACK_SIZE (in words) is large enough:
//     Minimum ≈ (RECV_BUFFER_SIZE/4) + 256 words of call-frame overhead
//     Default: 1024 words = 4 KB  → comfortable headroom.
// =============================================================================

namespace mqtt {

// =============================================================================
// Internal: process one fully-received MQTT packet
//
// Returns true  → keep the session alive, continue the receive loop.
// Returns false → session should be terminated (graceful or error).
// =============================================================================
static bool processPacket(ClientSession* session,
                           MqttBroker*    broker,
                           const uint8_t* buf,
                           uint16_t       len) {
    // ---- Parse fixed header ----
    FixedHeader header{};
    const uint8_t headerBytes = MqttPacketParser::parseFixedHeader(buf, len, header);
    if (headerBytes == 0u) return false; // Malformed — disconnect

    const uint8_t*  payload    = buf + headerBytes;
    const uint16_t  payloadLen = static_cast<uint16_t>(len - headerBytes);

    switch (header.type) {

    // ========================================================================
    // CONNECT (MQTT §3.1)
    // ========================================================================
    case PacketType::CONNECT: {
        // A CONNECT on an already-connected session is a protocol error
        if (session->getState() == SessionState::CONNECTED) return false;

        ConnectPacket cp{};
        if (MqttPacketParser::parseConnect(payload, payloadLen, cp)
                != BrokerResult::OK) {
            return false;
        }

        session->setClientId(cp.clientId, cp.clientIdLen);
        session->setKeepAlive(cp.keepAliveSeconds);
        session->setState(SessionState::CONNECTED);
        session->updateLastActivity();

        // Respond: CONNACK — accepted, no persistent session
        uint8_t connAck[4];
        const uint8_t ackLen = MqttPacketParser::buildConnAck(
            connAck, sizeof(connAck), ConnAckCode::ACCEPTED, false);
        session->sendData(connAck, ackLen);
        break;
    }

    // ========================================================================
    // SUBSCRIBE (MQTT §3.8)
    // ========================================================================
    case PacketType::SUBSCRIBE: {
        if (session->getState() != SessionState::CONNECTED) return false;

        SubscribePacket sp{};
        if (MqttPacketParser::parseSubscribe(payload, payloadLen, sp)
                != BrokerResult::OK) {
            return false;
        }

        session->updateLastActivity();

        // Register in the global subscription table
        const BrokerResult res =
            broker->subscribe(session, sp.topicFilter, sp.topicFilterLen);

        // SUBACK: 0x00 = QoS 0 granted, 0x80 = failure (table full, etc.)
        const uint8_t returnCode = (res == BrokerResult::OK) ? 0x00u : 0x80u;
        uint8_t suback[5];
        const uint8_t ackLen =
            MqttPacketParser::buildSubAck(suback, sizeof(suback),
                                           sp.packetId, returnCode);
        session->sendData(suback, ackLen);
        break;
    }

    // ========================================================================
    // UNSUBSCRIBE (MQTT §3.10)
    // ========================================================================
    case PacketType::UNSUBSCRIBE: {
        if (session->getState() != SessionState::CONNECTED) return false;

        UnsubscribePacket up{};
        if (MqttPacketParser::parseUnsubscribe(payload, payloadLen, up)
                != BrokerResult::OK) {
            return false;
        }

        session->updateLastActivity();
        broker->unsubscribe(session, up.topicFilter, up.topicFilterLen);

        uint8_t unsuback[4];
        const uint8_t ackLen =
            MqttPacketParser::buildUnsubAck(unsuback, sizeof(unsuback), up.packetId);
        session->sendData(unsuback, ackLen);
        break;
    }

    // ========================================================================
    // PUBLISH (MQTT §3.3) — QoS 0 only
    // ========================================================================
    case PacketType::PUBLISH: {
        if (session->getState() != SessionState::CONNECTED) return false;

        PublishPacket pp{};
        if (MqttPacketParser::parsePublish(payload, payloadLen, header, pp)
                != BrokerResult::OK) {
            return false;
        }

        session->updateLastActivity();

        // Route to all matching subscribers.
        // QoS 0: no PUBACK is sent — fire and forget.
        broker->routeMessage(pp);
        break;
    }

    // ========================================================================
    // PINGREQ (MQTT §3.12)
    // ========================================================================
    case PacketType::PINGREQ: {
        session->updateLastActivity();
        uint8_t pingResp[2];
        const uint8_t ackLen = MqttPacketParser::buildPingResp(
            pingResp, sizeof(pingResp));
        session->sendData(pingResp, ackLen);
        break;
    }

    // ========================================================================
    // DISCONNECT (MQTT §3.14)
    // ========================================================================
    case PacketType::DISCONNECT:
        session->setState(SessionState::DISCONNECTING);
        return false; // Signal the task to exit gracefully

    // ========================================================================
    // Unhandled packet types
    // ========================================================================
    default:
        // MQTT 3.1.1: receiving an unknown packet type is a protocol error —
        // disconnect to avoid an undefined session state.
        return false;
    }

    return true; // Session healthy — continue receive loop
}

// =============================================================================
// clientTaskFunction — task entry point
// =============================================================================

extern "C" void clientTaskFunction(void* pvParameters) {
    auto* const session = static_cast<ClientSession*>(pvParameters);
    MqttBroker* const broker = getBrokerInstance();

    configASSERT(session != nullptr);
    configASSERT(broker  != nullptr);

    INetworkInterface* const net = broker->getNetIface();

    // -------------------------------------------------------------------------
    // Receive buffer — lives on the task stack for the task's lifetime.
    // No heap allocation; size is bounded by RECV_BUFFER_SIZE (1024 B).
    // -------------------------------------------------------------------------
    uint8_t recvBuf[RECV_BUFFER_SIZE];

    // =========================================================================
    // Main receive loop
    // =========================================================================
    while (true) {
        // ---- Keep-alive check (performed before every blocking receive) ----
        if (session->isKeepAliveExpired()) {
            break; // No activity within 1.5 × keepAlive — disconnect
        }

        // ---- Blocking receive with timeout (SOCKET_RECV_TIMEOUT_MS) ----
        // The timeout ensures we re-check the keep-alive timer regularly even
        // when the client is silent (e.g., waiting for PINGREQ).
        const int bytesRx = net->receive(session->getSocket(),
                                          recvBuf, sizeof(recvBuf),
                                          SOCKET_RECV_TIMEOUT_MS);

        if (bytesRx < 0) {
            // Socket error or remote peer closed the connection
            break;
        }

        if (bytesRx == 0) {
            // Receive timeout — loop back to check keep-alive
            continue;
        }

        // ---- Process the received packet ----
        const bool keepGoing = processPacket(session, broker,
                                              recvBuf,
                                              static_cast<uint16_t>(bytesRx));
        if (!keepGoing) break;
    }

    // =========================================================================
    // Cleanup
    // Broker handles: subscription removal, socket close, session slot release.
    // After releaseSession() the session pointer must not be dereferenced.
    // =========================================================================
    broker->releaseSession(session);

    // Self-delete: FreeRTOS reclaims the task's heap-allocated stack.
    // (If using static stacks, the slot is returned to the static pool here.)
    vTaskDelete(nullptr);
}

} // namespace mqtt
