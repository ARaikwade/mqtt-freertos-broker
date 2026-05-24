#include "broker/MqttBroker.hpp"
#include "tasks/ClientTask.hpp"

// =============================================================================
// MqttBroker.cpp — central coordinator implementation
// =============================================================================

namespace mqtt {

// =============================================================================
// Global instance storage
// =============================================================================

static MqttBroker* g_broker = nullptr;

MqttBroker* getBrokerInstance() { return g_broker; }
void        setBrokerInstance(MqttBroker* b) { g_broker = b; }

// =============================================================================
// Constructor
// =============================================================================

MqttBroker::MqttBroker(INetworkInterface* netIface)
    : netIface_(netIface) {
    // Static mutex — no heap allocation
    sessionPoolMutex_ = xSemaphoreCreateMutexStatic(&sessionPoolMutexBuffer_);
    configASSERT(sessionPoolMutex_ != nullptr);
}

// =============================================================================
// Lifecycle
// =============================================================================

bool MqttBroker::start() {
    if (!netIface_) return false;
    running_ = netIface_->startListening();
    return running_;
}

void MqttBroker::stop() {
    running_ = false;
    if (netIface_) netIface_->stop();
}

// =============================================================================
// Session pool management
// =============================================================================

ClientSession* MqttBroker::allocateSession(SocketHandle socket) {
    // Short timeout: if we can't allocate quickly, reject the connection
    if (xSemaphoreTake(sessionPoolMutex_, pdMS_TO_TICKS(MUTEX_TIMEOUT_MS)) != pdTRUE) {
        return nullptr;
    }

    ClientSession* found = nullptr;
    for (uint8_t i = 0; i < MAX_CLIENTS; ++i) {
        if (sessionPool_[i].getState() == SessionState::FREE) {
            sessionPool_[i].init(socket, i);
            found = &sessionPool_[i];
            break;
        }
    }

    xSemaphoreGive(sessionPoolMutex_);
    return found; // nullptr = pool full
}

void MqttBroker::releaseSession(ClientSession* session) {
    if (!session) return;

    // 1. Remove all subscriptions from the global table (TopicManager-locked)
    topicManager_.removeAllSubscriptions(session);

    // 2. Close the TCP socket
    if (netIface_ && session->getSocket() != INVALID_SOCKET) {
        netIface_->closeSocket(session->getSocket());
    }

    // 3. Return the pool slot to FREE state (session-locked internally)
    session->release();
}

// =============================================================================
// Pub/Sub delegation
// =============================================================================

BrokerResult MqttBroker::subscribe(ClientSession* client,
                                     const char* topic, uint8_t topicLen) {
    // Also track locally in the session for fast bulk-removal on disconnect
    client->subscribe(topic, topicLen);
    return topicManager_.subscribe(client, topic, topicLen);
}

BrokerResult MqttBroker::unsubscribe(ClientSession* client,
                                       const char* topic, uint8_t topicLen) {
    client->unsubscribe(topic, topicLen);
    return topicManager_.unsubscribe(client, topic, topicLen);
}

void MqttBroker::removeAllSubscriptions(ClientSession* client) {
    topicManager_.removeAllSubscriptions(client);
}

uint8_t MqttBroker::routeMessage(const PublishPacket& pkt) {
    return topicManager_.routeMessage(pkt);
}

// =============================================================================
// Accept loop  (called from AcceptTask — runs for the lifetime of the broker)
// =============================================================================

void MqttBroker::acceptLoop() {
    while (running_) {
        SocketHandle clientSock = netIface_->acceptConnection();

        if (clientSock == INVALID_SOCKET) {
            // Transient failure (e.g., interrupted accept) — yield and retry
            vTaskDelay(pdMS_TO_TICKS(10u));
            continue;
        }

        // Allocate a session slot from the static pool
        ClientSession* session = allocateSession(clientSock);
        if (!session) {
            // Pool is full: send CONNACK "server unavailable" then close.
            // This is polite and allows the client to retry after a backoff.
            uint8_t connAck[4];
            MqttPacketParser::buildConnAck(connAck, sizeof(connAck),
                                            ConnAckCode::REFUSED_SERVER_UNAVAILABLE);
            netIface_->send(clientSock, connAck, sizeof(connAck));
            netIface_->closeSocket(clientSock);
            continue;
        }

        // Spawn a FreeRTOS task to handle this client
        if (!spawnClientTask(session)) {
            // Task creation failed (e.g., insufficient heap for task stack)
            releaseSession(session);
        }
    }
}

// =============================================================================
// Task spawning
// =============================================================================

bool MqttBroker::spawnClientTask(ClientSession* session) {
    // xTaskCreate() uses heap for the stack.  For fully static task stacks,
    // pre-allocate a pool of StackType_t[CLIENT_TASK_STACK_SIZE] buffers and
    // use xTaskCreateStatic() — see the comment in ClientTask.cpp.
    const BaseType_t result = xTaskCreate(
        clientTaskFunction,                     // task entry point (extern "C")
        "MqttClient",                           // debug name
        CLIENT_TASK_STACK_SIZE,                 // stack depth in words
        static_cast<void*>(session),            // pvParameters → ClientSession*
        CLIENT_TASK_PRIORITY,                   // priority
        &session->taskHandle                    // store handle for diagnostics
    );
    return result == pdPASS;
}

// =============================================================================
// Diagnostics
// =============================================================================

uint8_t MqttBroker::activeClientCount() const {
    uint8_t count = 0;
    for (const auto& s : sessionPool_) {
        if (s.getState() != SessionState::FREE) ++count;
    }
    return count;
}

uint16_t MqttBroker::totalSubscriptionCount() const {
    return topicManager_.subscriptionCount();
}

} // namespace mqtt
