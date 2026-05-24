#pragma once
#include "MqttTypes.hpp"
#include "BrokerConfig.hpp"
#include <cstdint>

// =============================================================================
// NetworkInterface.hpp — abstract TCP/IP socket abstraction
//
// Design rationale:
//  • An abstract base class (INetworkInterface) isolates broker logic from
//    the concrete TCP/IP stack.  Swapping lwIP for FreeRTOS+TCP is a
//    single-line CMake change (USE_FREERTOS_TCP=ON) with no broker-code edits.
//  • The virtual-call overhead is negligible compared to network latency.
//  • LwipNetworkInterface and FreeRtosTcpInterface provide concrete
//    implementations; the active one is selected at compile time but could
//    also be selected at runtime for testing with a mock.
// =============================================================================

namespace mqtt {

// =============================================================================
// INetworkInterface — pure interface
// =============================================================================
class INetworkInterface {
public:
    virtual ~INetworkInterface() = default;

    /// Bind to MQTT_PORT and begin listening.  Must be called once before
    /// acceptConnection().  Returns true on success.
    virtual bool startListening() = 0;

    /// Block until a new TCP client connects.
    /// @return A valid SocketHandle, or INVALID_SOCKET on error.
    virtual SocketHandle acceptConnection() = 0;

    /// Non-blocking receive with timeout.
    /// @return Bytes received (>0), 0 on timeout, <0 on error/close.
    virtual int receive(SocketHandle sock, uint8_t* buf, uint16_t bufLen,
                        uint32_t timeoutMs) = 0;

    /// Send exactly len bytes.
    /// @return Bytes sent (should equal len), or <0 on error.
    virtual int send(SocketHandle sock, const uint8_t* data, uint16_t len) = 0;

    /// Close and invalidate a client socket.
    virtual void closeSocket(SocketHandle sock) = 0;

    /// Close the listening socket and clean up.
    virtual void stop() = 0;
};

// =============================================================================
// LwipNetworkInterface — lwIP POSIX-like socket API implementation
//
// Compile with: (default — no extra defines needed)
// =============================================================================
class LwipNetworkInterface final : public INetworkInterface {
public:
    LwipNetworkInterface();
    ~LwipNetworkInterface() override;

    bool         startListening()                                     override;
    SocketHandle acceptConnection()                                   override;
    int          receive(SocketHandle sock, uint8_t* buf,
                         uint16_t bufLen, uint32_t timeoutMs)         override;
    int          send(SocketHandle sock, const uint8_t* data,
                      uint16_t len)                                   override;
    void         closeSocket(SocketHandle sock)                       override;
    void         stop()                                               override;

private:
    SocketHandle serverSocket_ = INVALID_SOCKET;
};

// =============================================================================
// FreeRtosTcpInterface — FreeRTOS+TCP implementation
//
// Compile with: -DUSE_FREERTOS_TCP  (set via CMake option)
// =============================================================================
class FreeRtosTcpInterface final : public INetworkInterface {
public:
    FreeRtosTcpInterface();
    ~FreeRtosTcpInterface() override;

    bool         startListening()                                     override;
    SocketHandle acceptConnection()                                   override;
    int          receive(SocketHandle sock, uint8_t* buf,
                         uint16_t bufLen, uint32_t timeoutMs)         override;
    int          send(SocketHandle sock, const uint8_t* data,
                      uint16_t len)                                   override;
    void         closeSocket(SocketHandle sock)                       override;
    void         stop()                                               override;

private:
    SocketHandle serverSocket_ = INVALID_SOCKET;
};

} // namespace mqtt
