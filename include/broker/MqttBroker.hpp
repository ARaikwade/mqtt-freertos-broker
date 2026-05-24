#pragma once
#include "BrokerConfig.hpp"
#include "MqttTypes.hpp"
#include "MqttPacket.hpp"
#include "ClientSession.hpp"
#include "TopicManager.hpp"
#include "NetworkInterface.hpp"

#include "FreeRTOS.h"
#include "semphr.h"
#include "task.h"

#include <array>
#include <cstdint>

// =============================================================================
// MqttBroker.hpp — central coordinator
//
// Responsibilities:
//  1. Own and manage the static ClientSession pool.
//  2. Own the TopicManager (global subscription table).
//  3. Hold a reference to the injected INetworkInterface.
//  4. Accept TCP connections and spawn per-client FreeRTOS tasks.
//  5. Provide the only public API for subscribing, unsubscribing, and routing.
//
// Ownership model:
//  ┌──────────────────────────────────────────────┐
//  │  MqttBroker (single instance, static storage)│
//  │  ┌──────────────────┐  ┌──────────────────┐  │
//  │  │ ClientSession[50]│  │  TopicManager    │  │
//  │  └──────────────────┘  └──────────────────┘  │
//  │  ┌──────────────────────────────────────────┐ │
//  │  │  INetworkInterface* (injected)            │ │
//  │  └──────────────────────────────────────────┘ │
//  └──────────────────────────────────────────────┘
//
// Thread-safety:
//  • sessionPoolMutex_ protects allocateSession() / releaseSession().
//  • Once allocated, a session is exclusively owned by its task.
//  • TopicManager has its own internal mutex.
//  • ClientSession::sendData() uses a per-session mutex for socket writes.
// =============================================================================

namespace mqtt {

class MqttBroker {
public:
    /// @param netIface  Injected network interface. Must outlive this object.
    ///                  Passing via pointer (not unique_ptr) avoids heap and
    ///                  keeps the ownership explicit for static instances.
    explicit MqttBroker(INetworkInterface* netIface);

    MqttBroker(const MqttBroker&)            = delete;
    MqttBroker& operator=(const MqttBroker&) = delete;

    // =========================================================================
    // Lifecycle
    // =========================================================================

    /// Initialise the network socket and start listening on MQTT_PORT.
    bool start();

    /// Signal the accept loop to stop. Existing sessions continue until
    /// their tasks finish naturally.
    void stop();

    // =========================================================================
    // Session pool management
    // =========================================================================

    /// Allocate the next free session slot and bind it to socket.
    /// @return Pointer into the static pool, or nullptr if pool is full.
    ClientSession* allocateSession(SocketHandle socket);

    /// Return a session to the pool.  Handles socket close and subscription
    /// cleanup automatically.  Safe to call from the client's own task.
    void releaseSession(ClientSession* session);

    // =========================================================================
    // Pub/Sub delegation  (thin wrappers around TopicManager)
    // =========================================================================
    BrokerResult subscribe(ClientSession* client,
                            const char* topic, uint8_t topicLen);

    BrokerResult unsubscribe(ClientSession* client,
                              const char* topic, uint8_t topicLen);

    void removeAllSubscriptions(ClientSession* client);

    /// Route pkt to all matching subscribers.
    /// @return Number of clients the message was forwarded to.
    uint8_t routeMessage(const PublishPacket& pkt);

    // =========================================================================
    // Accept loop  (called from AcceptTask)
    // =========================================================================

    /// Blocking loop: accept connections, allocate sessions, spawn tasks.
    /// Returns when stop() is called.
    void acceptLoop();

    // =========================================================================
    // Accessors
    // =========================================================================
    INetworkInterface* getNetIface() { return netIface_; }

    uint8_t  activeClientCount()      const;
    uint16_t totalSubscriptionCount() const;

private:
    // Static session pool — 50 objects × ~350 B ≈ 17 KB; no heap involvement
    std::array<ClientSession, MAX_CLIENTS> sessionPool_;

    TopicManager       topicManager_;
    INetworkInterface* netIface_  = nullptr;
    bool               running_   = false;

    // Protects pool allocation/deallocation (not per-session operations)
    SemaphoreHandle_t sessionPoolMutex_       = nullptr;
    StaticSemaphore_t sessionPoolMutexBuffer_ = {};

    /// Spawn a FreeRTOS task to handle the given session.
    bool spawnClientTask(ClientSession* session);
};

// =============================================================================
// Global broker accessor
//
// Using a raw pointer and explicit setter avoids static-initialisation-order
// issues that can arise with global objects on some embedded toolchains.
// Call setBrokerInstance() once from main() before starting the scheduler.
// =============================================================================
MqttBroker* getBrokerInstance();
void        setBrokerInstance(MqttBroker* broker);

} // namespace mqtt
