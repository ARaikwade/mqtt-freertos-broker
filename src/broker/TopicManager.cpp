#include "broker/TopicManager.hpp"
#include "broker/ClientSession.hpp"
#include <cstring>
#include <algorithm>

// =============================================================================
// TopicManager.cpp — subscription table and publish routing
// =============================================================================

namespace mqtt {

// =============================================================================
// Constructor
// =============================================================================

TopicManager::TopicManager() {
    // Zero-init the table so all client pointers are null (= free slot)
    for (auto& entry : table_) {
        entry.client   = nullptr;
        entry.topicLen = 0;
        std::memset(entry.topic, 0, MAX_TOPIC_LEN);
    }

    mutex_ = xSemaphoreCreateMutexStatic(&mutexBuffer_);
    configASSERT(mutex_ != nullptr);
}

// =============================================================================
// subscribe
// =============================================================================

BrokerResult TopicManager::subscribe(ClientSession* client,
                                       const char*    topic,
                                       uint8_t        topicLen) {
    if (!client || !topic || topicLen == 0u) return BrokerResult::ERR_INVALID;

    if (xSemaphoreTake(mutex_, pdMS_TO_TICKS(MUTEX_TIMEOUT_MS)) != pdTRUE) {
        return BrokerResult::ERR_TIMEOUT;
    }

    // ---- Check for duplicate (idempotent semantics) ----
    for (uint16_t i = 0; i < MAX_TOTAL_SUBSCRIPTIONS; ++i) {
        if (table_[i].client    == client &&
            table_[i].topicLen  == topicLen &&
            std::memcmp(table_[i].topic, topic, topicLen) == 0) {
            xSemaphoreGive(mutex_);
            return BrokerResult::OK;
        }
    }

    // ---- Find a free slot ----
    for (uint16_t i = 0; i < MAX_TOTAL_SUBSCRIPTIONS; ++i) {
        if (table_[i].client == nullptr) {
            table_[i].client   = client;
            table_[i].topicLen =
                std::min(topicLen, static_cast<uint8_t>(MAX_TOPIC_LEN - 1u));
            std::memcpy(table_[i].topic, topic, table_[i].topicLen);
            table_[i].topic[table_[i].topicLen] = '\0';
            ++count_;
            xSemaphoreGive(mutex_);
            return BrokerResult::OK;
        }
    }

    xSemaphoreGive(mutex_);
    return BrokerResult::ERR_FULL;
}

// =============================================================================
// unsubscribe
// =============================================================================

BrokerResult TopicManager::unsubscribe(ClientSession* client,
                                         const char*    topic,
                                         uint8_t        topicLen) {
    if (!client || !topic) return BrokerResult::ERR_INVALID;

    if (xSemaphoreTake(mutex_, pdMS_TO_TICKS(MUTEX_TIMEOUT_MS)) != pdTRUE) {
        return BrokerResult::ERR_TIMEOUT;
    }

    for (uint16_t i = 0; i < MAX_TOTAL_SUBSCRIPTIONS; ++i) {
        if (table_[i].client   == client &&
            table_[i].topicLen == topicLen &&
            std::memcmp(table_[i].topic, topic, topicLen) == 0) {
            table_[i].client   = nullptr;
            table_[i].topicLen = 0;
            if (count_ > 0u) --count_;
            xSemaphoreGive(mutex_);
            return BrokerResult::OK;
        }
    }

    xSemaphoreGive(mutex_);
    return BrokerResult::ERR_INVALID; // entry not found
}

// =============================================================================
// removeAllSubscriptions
// =============================================================================

void TopicManager::removeAllSubscriptions(ClientSession* client) {
    if (!client) return;

    // portMAX_DELAY: we must always clean up — don't time out here
    if (xSemaphoreTake(mutex_, portMAX_DELAY) != pdTRUE) return;

    for (uint16_t i = 0; i < MAX_TOTAL_SUBSCRIPTIONS; ++i) {
        if (table_[i].client == client) {
            table_[i].client   = nullptr;
            table_[i].topicLen = 0;
            if (count_ > 0u) --count_;
        }
    }

    xSemaphoreGive(mutex_);
}

// =============================================================================
// routeMessage
// =============================================================================

uint8_t TopicManager::routeMessage(const PublishPacket& pkt) {
    uint8_t routedCount = 0;

    // We hold the mutex while iterating the table to get a consistent view.
    // The mutex is briefly released around each forwardToClient() call to
    // avoid holding it during a potentially blocking socket write.
    // This is safe because:
    //  a) forwardToClient() uses the per-session mutex, not this one.
    //  b) After re-acquiring, we check client != nullptr before forwarding.
    if (xSemaphoreTake(mutex_, pdMS_TO_TICKS(200u)) != pdTRUE) return 0u;

    for (uint16_t i = 0; i < MAX_TOTAL_SUBSCRIPTIONS; ++i) {
        ClientSession* const c = table_[i].client;
        if (!c || !c->isActive()) continue;

        if (!matchesTopic(table_[i].topic, table_[i].topicLen,
                          pkt.topic, pkt.topicLen)) {
            continue;
        }

        // Release the table lock before I/O — prevents the routing mutex from
        // being held while sendData() waits on the per-session mutex.
        xSemaphoreGive(mutex_);

        forwardToClient(c, pkt);
        ++routedCount;

        // Re-acquire to safely advance the loop
        if (xSemaphoreTake(mutex_, pdMS_TO_TICKS(200u)) != pdTRUE) {
            // Could not re-acquire; abort routing to avoid undefined state
            return routedCount;
        }
    }

    xSemaphoreGive(mutex_);
    return routedCount;
}

// =============================================================================
// subscriptionCount
// =============================================================================

uint16_t TopicManager::subscriptionCount() const {
    return count_;
}

// =============================================================================
// matchesTopic  (private, static)
//
// Current: exact match only.
//
// MQTT wildcard extension guide:
//   '+' matches exactly one topic level (e.g., "a/+/c" matches "a/b/c")
//   '#' matches zero or more remaining levels (must be last character)
//   Extending this function is the only change needed to add wildcard support.
// =============================================================================

bool TopicManager::matchesTopic(const char* filter, uint8_t filterLen,
                                  const char* topic,  uint8_t topicLen) {
    // Fast path: exact byte match
    if (filterLen != topicLen) return false;
    return std::memcmp(filter, topic, topicLen) == 0;
}

// =============================================================================
// forwardToClient  (private, static)
// =============================================================================

void TopicManager::forwardToClient(ClientSession* client, const PublishPacket& pkt) {
    // Stack-allocated send buffer — no heap.
    // Size: max PUBLISH header overhead (1+4 bytes) + topic (2+128) + payload (512)
    uint8_t  sendBuf[MAX_PAYLOAD_SIZE + MAX_TOPIC_LEN + 8u];
    const uint16_t len = MqttPacketParser::buildPublish(sendBuf, sizeof(sendBuf), pkt);
    if (len > 0u) {
        client->sendData(sendBuf, len);
    }
}

} // namespace mqtt
