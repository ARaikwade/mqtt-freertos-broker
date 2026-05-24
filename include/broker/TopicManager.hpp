#pragma once
#include "BrokerConfig.hpp"
#include "MqttTypes.hpp"
#include "MqttPacket.hpp"

#include "FreeRTOS.h"
#include "semphr.h"

#include <cstdint>

// =============================================================================
// TopicManager.hpp — global subscription table and publish routing
//
// Design:
//  • Flat array of SubscriptionEntry records — no trees, no hash maps.
//    Predictable memory layout, zero heap fragmentation.
//  • A single FreeRTOS mutex serialises all reads and writes.
//    Rationale: routing (read) is relatively short (iterating 800 entries at
//    most) and releasing the mutex between sends (see routeMessage) keeps
//    the lock coarse-grained enough to avoid starving subscribe/unsubscribe.
//  • Wildcard matching ('+', '#') is stubbed in matchesTopic() —
//    add it later without touching the rest of the broker.
//
// Thread-safety model:
//  • subscribe / unsubscribe / removeAll → exclusive access (write lock)
//  • routeMessage                        → held across iteration, released
//    briefly around each sendData() call to avoid I/O under the lock.
// =============================================================================

namespace mqtt {

class ClientSession; // forward declaration

class TopicManager {
public:
    TopicManager();

    TopicManager(const TopicManager&)            = delete;
    TopicManager& operator=(const TopicManager&) = delete;

    // =========================================================================
    // Subscription management
    // =========================================================================

    /// Add (topic, client) to the global table.
    /// Idempotent: re-subscribing an existing (topic, client) pair returns OK.
    BrokerResult subscribe(ClientSession* client,
                            const char* topic, uint8_t topicLen);

    /// Remove a specific (topic, client) entry.
    BrokerResult unsubscribe(ClientSession* client,
                              const char* topic, uint8_t topicLen);

    /// Remove every subscription belonging to client.
    /// Called by MqttBroker::releaseSession() during cleanup.
    void removeAllSubscriptions(ClientSession* client);

    // =========================================================================
    // Publish routing
    // =========================================================================

    /// Forward pkt to every client whose subscription matches pkt.topic.
    /// Uses ClientSession::sendData() which holds the per-session mutex,
    /// so this method is safe to call from any task.
    /// @return Number of clients the message was forwarded to.
    uint8_t routeMessage(const PublishPacket& pkt);

    // =========================================================================
    // Diagnostics
    // =========================================================================
    uint16_t subscriptionCount() const;

private:
    // ---- Subscription table (static allocation) -----------------------------
    struct SubscriptionEntry {
        ClientSession* client   = nullptr;    ///< nullptr means slot is free
        char           topic[MAX_TOPIC_LEN] = {};
        uint8_t        topicLen = 0;
    };

    SubscriptionEntry table_[MAX_TOTAL_SUBSCRIPTIONS] = {};
    uint16_t          count_ = 0;   ///< Active entry count (fast short-circuit)

    // ---- Serialisation ------------------------------------------------------
    SemaphoreHandle_t mutex_       = nullptr;
    StaticSemaphore_t mutexBuffer_ = {};

    // ---- Internal helpers ---------------------------------------------------

    /// Topic matching — exact match only in this version.
    /// Extend this method to support MQTT wildcards '+' and '#'.
    static bool matchesTopic(const char* filter, uint8_t filterLen,
                              const char* topic,  uint8_t topicLen);

    /// Serialise and send pkt to one client over its socket.
    static void forwardToClient(ClientSession* client, const PublishPacket& pkt);
};

} // namespace mqtt
