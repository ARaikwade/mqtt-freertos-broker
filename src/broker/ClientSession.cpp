#include "broker/ClientSession.hpp"
#include <cstring>
#include <algorithm>

// =============================================================================
// Platform-specific socket send
//
// Map to the appropriate TCP/IP stack API at compile time.
// Only the send call is needed here; receive is handled via
// INetworkInterface::receive() at the task level.
// =============================================================================
#if defined(USE_FREERTOS_TCP)
#   include "FreeRTOS_Sockets.h"
    static inline int platform_send(mqtt::SocketHandle s, const void* d, int l) {
        return FreeRTOS_send(s, d, static_cast<size_t>(l), 0);
    }
#else
#   include "lwip/sockets.h"
    static inline int platform_send(mqtt::SocketHandle s, const void* d, int l) {
        return lwip_send(s, d, static_cast<size_t>(l), 0);
    }
#endif

namespace mqtt {

// =============================================================================
// Constructor
// =============================================================================

ClientSession::ClientSession() {
    // Default-member-initialisers in the header cover all fields.
    // Explicit memsets ensure correct state even if the constructor is
    // invoked before the BSS segment is zeroed (uncommon but possible on
    // some bare-metal boot sequences).
    std::memset(clientId_,      0, sizeof(clientId_));
    std::memset(subscriptions_, 0, sizeof(subscriptions_));
    std::memset(subLens_,       0, sizeof(subLens_));
}

// =============================================================================
// Lifecycle
// =============================================================================

void ClientSession::init(SocketHandle socket, uint8_t index) {
    // Create (or re-create) the mutex using the embedded static buffer.
    // xSemaphoreCreateMutexStatic() never allocates heap; all state lives in
    // mutexBuffer_.  Calling it again after a previous release() is safe
    // because the buffer is re-initialised on each call.
    mutex_ = xSemaphoreCreateMutexStatic(&mutexBuffer_);
    configASSERT(mutex_ != nullptr);

    socket_           = socket;
    sessionIndex      = index;
    state_            = SessionState::CONNECTING;
    clientIdLen_      = 0;
    subCount_         = 0;
    keepAliveSeconds_ = 60u;
    lastActivityTick_ = xTaskGetTickCount();
    taskHandle        = nullptr;

    std::memset(clientId_, 0, sizeof(clientId_));
}

void ClientSession::release() {
    // Acquire the mutex to ensure no concurrent send is in flight
    if (mutex_) {
        xSemaphoreTake(mutex_, portMAX_DELAY);
        socket_    = INVALID_SOCKET;
        state_     = SessionState::FREE;
        subCount_  = 0;
        taskHandle = nullptr;
        xSemaphoreGive(mutex_);
        // Note: we intentionally do NOT delete the mutex here. The static
        // buffer remains valid and will be reused by the next init() call.
    }
}

// =============================================================================
// State
// =============================================================================

SessionState ClientSession::getState() const {
    // On 32-bit Cortex-M cores a single-byte volatile read is atomic.
    // No lock needed for a simple getter.
    return state_;
}

void ClientSession::setState(SessionState s) {
    // A mutex is taken for write consistency on multi-core targets (e.g.,
    // ESP32) where another core might be reading state_ concurrently.
    if (mutex_) xSemaphoreTake(mutex_, portMAX_DELAY);
    state_ = s;
    if (mutex_) xSemaphoreGive(mutex_);
}

bool ClientSession::isActive() const {
    const SessionState s = state_;
    return (s == SessionState::CONNECTED) || (s == SessionState::CONNECTING);
}

// =============================================================================
// Identity
// =============================================================================

StringView ClientSession::getClientId() const {
    return StringView(clientId_, clientIdLen_);
}

void ClientSession::setClientId(const char* id, uint8_t len) {
    const uint8_t copyLen =
        std::min(len, static_cast<uint8_t>(MAX_CLIENT_ID_LEN - 1u));
    std::memcpy(clientId_, id, copyLen);
    clientId_[copyLen] = '\0';
    clientIdLen_       = copyLen;
}

// =============================================================================
// Subscriptions
// =============================================================================

bool ClientSession::subscribe(const char* topic, uint8_t topicLen) {
    if (isSubscribed(topic, topicLen)) return true; // idempotent
    if (subCount_ >= MAX_SUBS_PER_CLIENT) return false;

    const uint8_t copyLen =
        std::min(topicLen, static_cast<uint8_t>(MAX_TOPIC_LEN - 1u));
    std::memcpy(subscriptions_[subCount_], topic, copyLen);
    subscriptions_[subCount_][copyLen] = '\0';
    subLens_[subCount_]                = copyLen;
    ++subCount_;
    return true;
}

bool ClientSession::unsubscribe(const char* topic, uint8_t topicLen) {
    for (uint8_t i = 0; i < subCount_; ++i) {
        if (subLens_[i] == topicLen &&
            std::memcmp(subscriptions_[i], topic, topicLen) == 0) {
            // Fill the gap by moving the last element here (O(1) removal)
            --subCount_;
            if (i != subCount_) {
                std::memcpy(subscriptions_[i], subscriptions_[subCount_],
                            subLens_[subCount_]);
                subscriptions_[i][subLens_[subCount_]] = '\0';
                subLens_[i] = subLens_[subCount_];
            }
            return true;
        }
    }
    return false;
}

bool ClientSession::isSubscribed(const char* topic, uint8_t topicLen) const {
    for (uint8_t i = 0; i < subCount_; ++i) {
        if (subLens_[i] == topicLen &&
            std::memcmp(subscriptions_[i], topic, topicLen) == 0) {
            return true;
        }
    }
    return false;
}

// =============================================================================
// Keep-alive
// =============================================================================

void ClientSession::updateLastActivity() {
    lastActivityTick_ = xTaskGetTickCount();
}

uint32_t ClientSession::getLastActivityTick() const {
    return lastActivityTick_;
}

void ClientSession::setKeepAlive(uint16_t seconds) {
    keepAliveSeconds_ = seconds;
}

bool ClientSession::isKeepAliveExpired() const {
    if (keepAliveSeconds_ == 0u) return false; // 0 = keep-alive disabled (MQTT §3.1.2.10)

    // MQTT spec: disconnect after 1.5 × keepAlive with no packet received
    const uint32_t timeoutTicks =
        pdMS_TO_TICKS(static_cast<uint32_t>(keepAliveSeconds_) * KEEPALIVE_MULTIPLIER_MS);
    return (xTaskGetTickCount() - lastActivityTick_) > timeoutTicks;
}

// =============================================================================
// Socket write  (mutex-protected)
// =============================================================================

bool ClientSession::sendData(const uint8_t* data, uint16_t len) {
    if (!mutex_ || socket_ == INVALID_SOCKET || !data || len == 0) return false;

    // The mutex serialises concurrent writes from:
    //  a) The client's own task (CONNACK, SUBACK, PINGRESP)
    //  b) TopicManager::forwardToClient() called from another publishing task
    if (xSemaphoreTake(mutex_, pdMS_TO_TICKS(MUTEX_TIMEOUT_MS)) != pdTRUE) {
        return false; // Timed out — likely a deadlock or task starvation
    }

    const int sent = platform_send(socket_, data, static_cast<int>(len));

    xSemaphoreGive(mutex_);

    return (sent == static_cast<int>(len));
}

} // namespace mqtt
