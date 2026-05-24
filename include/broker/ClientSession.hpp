#pragma once
#include "BrokerConfig.hpp"
#include "MqttTypes.hpp"
#include "MqttPacket.hpp"

// FreeRTOS — must be included before any FreeRTOS API headers
#include "FreeRTOS.h"
#include "semphr.h"
#include "task.h"

#include <cstdint>
#include <cstring>

// =============================================================================
// ClientSession.hpp — per-connection MQTT session state
//
// Design:
//  • Objects are stored in a static pool inside MqttBroker (no heap).
//  • A single FreeRTOS mutex guards state transitions and concurrent writes
//    to the underlying socket — this is the primary thread-safety primitive.
//  • Subscriptions are stored in a flat fixed-size array; lookup is O(n) but
//    n is bounded by MAX_SUBS_PER_CLIENT (default 16), which is negligible.
//  • The class is non-copyable and non-movable; only the broker pool holds
//    instances, and pointers to them are safe to pass between tasks.
// =============================================================================

namespace mqtt {

class ClientSession {
public:
    ClientSession();

    // Non-copyable / non-movable: sessions live at fixed addresses in the pool
    ClientSession(const ClientSession&)            = delete;
    ClientSession& operator=(const ClientSession&) = delete;
    ClientSession(ClientSession&&)                 = delete;
    ClientSession& operator=(ClientSession&&)      = delete;

    // =========================================================================
    // Lifecycle
    // =========================================================================

    /// Prepare this slot for a new incoming connection.
    /// Creates the session mutex using static storage (no heap).
    void init(SocketHandle socket, uint8_t index);

    /// Return this slot to the FREE state.
    /// Caller must have already closed the socket and removed subscriptions.
    void release();

    // =========================================================================
    // State  (thread-safe on 32-bit targets due to atomic 8-bit read)
    // =========================================================================
    SessionState getState() const;
    void         setState(SessionState s);

    /// Convenience: returns true when state is CONNECTING or CONNECTED.
    bool isActive() const;

    // =========================================================================
    // Identity
    // =========================================================================
    StringView getClientId() const;
    void       setClientId(const char* id, uint8_t len);

    // =========================================================================
    // Socket accessor (read-only; writes go through sendData)
    // =========================================================================
    SocketHandle getSocket() const { return socket_; }

    // =========================================================================
    // Subscription management  (not mutex-protected; called from client task only)
    //
    // These methods are intentionally lock-free because the owning client task
    // is the only writer.  TopicManager provides its own lock for the global
    // subscription table.
    // =========================================================================

    /// Add a subscription. Returns true on success, false if the slot is full
    /// or the topic is already in the list (idempotent).
    bool subscribe(const char* topic, uint8_t topicLen);

    /// Remove a subscription. Returns true if the topic was found and removed.
    bool unsubscribe(const char* topic, uint8_t topicLen);

    /// Returns true if client is subscribed to an exact topic string.
    bool isSubscribed(const char* topic, uint8_t topicLen) const;

    // =========================================================================
    // Keep-alive tracking
    // =========================================================================
    void     updateLastActivity();
    uint32_t getLastActivityTick() const;
    void     setKeepAlive(uint16_t seconds);

    /// Returns true if 1.5 × keepAlive has elapsed since the last activity.
    bool isKeepAliveExpired() const;

    // =========================================================================
    // Mutex-protected socket write
    //
    // Multiple tasks may attempt to write to the same socket simultaneously
    // (e.g., the client's own task sending SUBACK while TopicManager forwards
    // a PUBLISH).  The session mutex serialises these writes.
    // =========================================================================
    /// @return true if all bytes were sent successfully.
    bool sendData(const uint8_t* data, uint16_t len);

    // =========================================================================
    // Public metadata (set/read by broker tasks)
    // =========================================================================
    TaskHandle_t taskHandle    = nullptr;  ///< FreeRTOS task handle for this session
    uint8_t      sessionIndex  = 0xFF;     ///< Index into MqttBroker::sessionPool_

private:
    // ---- MQTT state ---------------------------------------------------------
    volatile SessionState state_  = SessionState::FREE;
    SocketHandle          socket_ = INVALID_SOCKET;

    // ---- Identity -----------------------------------------------------------
    char    clientId_[MAX_CLIENT_ID_LEN] = {};
    uint8_t clientIdLen_                 = 0;

    // ---- Local subscription cache -------------------------------------------
    // Mirrored from TopicManager for O(1) per-client lookup during disconnect.
    char    subscriptions_[MAX_SUBS_PER_CLIENT][MAX_TOPIC_LEN] = {};
    uint8_t subLens_[MAX_SUBS_PER_CLIENT]                      = {};
    uint8_t subCount_                                          = 0;

    // ---- Keep-alive ---------------------------------------------------------
    uint16_t keepAliveSeconds_ = 60;
    uint32_t lastActivityTick_ = 0;    ///< xTaskGetTickCount() at last rx

    // ---- Mutex (statically allocated — no heap) -----------------------------
    // xSemaphoreCreateMutexStatic() stores all state in mutexBuffer_,
    // so mutex_ is a lightweight handle pointing into that buffer.
    SemaphoreHandle_t mutex_       = nullptr;
    StaticSemaphore_t mutexBuffer_ = {};
};

} // namespace mqtt
