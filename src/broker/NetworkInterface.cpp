#include "broker/NetworkInterface.hpp"
#include <cstring>

// =============================================================================
// NetworkInterface.cpp — concrete TCP/IP implementations
//
// Compile-time selection:
//   Default (no defines) → lwIP POSIX-like socket API
//   -DUSE_FREERTOS_TCP    → FreeRTOS+TCP socket API
//
// Only the active implementation's code path compiles to avoid pulling in
// unnecessary header dependencies from the inactive stack.
// =============================================================================

// ----------------------------------------------------------------------------
// Unified macro layer — maps generic calls to the active stack's API.
// Using macros (rather than conditional includes in each method) keeps the
// implementation methods readable and stack-agnostic.
// ----------------------------------------------------------------------------
#if defined(USE_FREERTOS_TCP)
// ---- FreeRTOS+TCP -----------------------------------------------------------
#   include "FreeRTOS_Sockets.h"

    // Socket type used internally for FreeRTOS+TCP
    using PlatSocket = Socket_t;
    static constexpr PlatSocket kInvalidPlatSocket = FREERTOS_INVALID_SOCKET;

#   define PLAT_AF_INET          FREERTOS_AF_INET
#   define PLAT_SOCK_STREAM      FREERTOS_SOCK_STREAM
#   define PLAT_IPPROTO_TCP      FREERTOS_IPPROTO_TCP
#   define PLAT_INADDR_ANY       0u
#   define PLAT_SOCKET(d,t,p)    FreeRTOS_socket(d, t, p)
#   define PLAT_BIND(s,a,l)      FreeRTOS_bind(s, a, l)
#   define PLAT_LISTEN(s,b)      FreeRTOS_listen(s, b)
#   define PLAT_ACCEPT(s,a,l)    FreeRTOS_accept(s, a, l)
#   define PLAT_RECV(s,b,l,f)    FreeRTOS_recv(s, b, l, f)
#   define PLAT_SEND(s,d,l,f)    FreeRTOS_send(s, d, l, f)
#   define PLAT_CLOSE(s)         FreeRTOS_closesocket(s)

    using SockAddr = struct freertos_sockaddr;
    static inline void setAddrPort(SockAddr& a, uint16_t port) {
        std::memset(&a, 0, sizeof(a));
        a.sin_port = FreeRTOS_htons(port);
        a.sin_addr = PLAT_INADDR_ANY;
    }
    static inline void setRecvTimeout(mqtt::SocketHandle s, uint32_t ms) {
        TickType_t t = pdMS_TO_TICKS(ms);
        FreeRTOS_setsockopt(s, 0, FREERTOS_SO_RCVTIMEO, &t, sizeof(t));
    }

#else
// ---- lwIP -------------------------------------------------------------------
#   include "lwip/sockets.h"
#   include "lwip/netdb.h"

    using PlatSocket = int;
    static constexpr PlatSocket kInvalidPlatSocket = -1;

#   define PLAT_AF_INET          AF_INET
#   define PLAT_SOCK_STREAM      SOCK_STREAM
#   define PLAT_IPPROTO_TCP      IPPROTO_TCP
#   define PLAT_INADDR_ANY       INADDR_ANY
#   define PLAT_SOCKET(d,t,p)    lwip_socket(d, t, p)
#   define PLAT_BIND(s,a,l)      lwip_bind(s, reinterpret_cast<const struct sockaddr*>(a), l)
#   define PLAT_LISTEN(s,b)      lwip_listen(s, b)
#   define PLAT_ACCEPT(s,a,l)    lwip_accept(s, reinterpret_cast<struct sockaddr*>(a), l)
#   define PLAT_RECV(s,b,l,f)    lwip_recv(s, b, l, f)
#   define PLAT_SEND(s,d,l,f)    lwip_send(s, d, l, f)
#   define PLAT_CLOSE(s)         lwip_close(s)

    using SockAddr = struct sockaddr_in;
    static inline void setAddrPort(SockAddr& a, uint16_t port) {
        std::memset(&a, 0, sizeof(a));
        a.sin_family      = AF_INET;
        a.sin_port        = htons(port);
        a.sin_addr.s_addr = INADDR_ANY;
    }
    static inline void setRecvTimeout(mqtt::SocketHandle s, uint32_t ms) {
        struct timeval tv{};
        tv.tv_sec  = static_cast<long>(ms / 1000u);
        tv.tv_usec = static_cast<long>((ms % 1000u) * 1000u);
        lwip_setsockopt(s, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    }
#endif

namespace mqtt {

// ============================================================================
// LwipNetworkInterface
// ============================================================================

LwipNetworkInterface::LwipNetworkInterface() = default;

LwipNetworkInterface::~LwipNetworkInterface() {
    stop();
}

bool LwipNetworkInterface::startListening() {
    serverSocket_ = PLAT_SOCKET(PLAT_AF_INET, PLAT_SOCK_STREAM, PLAT_IPPROTO_TCP);
    if (serverSocket_ < 0) return false;

#if !defined(USE_FREERTOS_TCP)
    // SO_REUSEADDR allows re-binding immediately after a reset without
    // waiting for the TIME_WAIT state to expire — helpful during development.
    int opt = 1;
    lwip_setsockopt(serverSocket_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
#endif

    SockAddr addr{};
    setAddrPort(addr, MQTT_PORT);

    if (PLAT_BIND(serverSocket_, &addr, sizeof(addr)) != 0) {
        PLAT_CLOSE(serverSocket_);
        serverSocket_ = INVALID_SOCKET;
        return false;
    }

    // Backlog set to MAX_CLIENTS so the TCP stack can queue simultaneous
    // connection requests even if the accept task is briefly delayed.
    if (PLAT_LISTEN(serverSocket_, MAX_CLIENTS) != 0) {
        PLAT_CLOSE(serverSocket_);
        serverSocket_ = INVALID_SOCKET;
        return false;
    }

    return true;
}

SocketHandle LwipNetworkInterface::acceptConnection() {
    SockAddr  clientAddr{};
    socklen_t addrLen = sizeof(clientAddr);
    return PLAT_ACCEPT(serverSocket_, &clientAddr, &addrLen);
}

int LwipNetworkInterface::receive(SocketHandle sock, uint8_t* buf,
                                   uint16_t bufLen, uint32_t timeoutMs) {
    setRecvTimeout(sock, timeoutMs);
    return static_cast<int>(PLAT_RECV(sock, buf, bufLen, 0));
}

int LwipNetworkInterface::send(SocketHandle sock,
                                const uint8_t* data, uint16_t len) {
    return static_cast<int>(PLAT_SEND(sock, data, len, 0));
}

void LwipNetworkInterface::closeSocket(SocketHandle sock) {
    if (sock != INVALID_SOCKET) PLAT_CLOSE(sock);
}

void LwipNetworkInterface::stop() {
    if (serverSocket_ != INVALID_SOCKET) {
        PLAT_CLOSE(serverSocket_);
        serverSocket_ = INVALID_SOCKET;
    }
}

// ============================================================================
// FreeRtosTcpInterface
// (Physically identical logic; the macro layer handles the API differences.)
// ============================================================================

FreeRtosTcpInterface::FreeRtosTcpInterface() = default;

FreeRtosTcpInterface::~FreeRtosTcpInterface() {
    stop();
}

bool FreeRtosTcpInterface::startListening() {
#if defined(USE_FREERTOS_TCP)
    serverSocket_ = PLAT_SOCKET(PLAT_AF_INET, PLAT_SOCK_STREAM, PLAT_IPPROTO_TCP);
    if (serverSocket_ == static_cast<SocketHandle>(kInvalidPlatSocket)) return false;

    SockAddr addr{};
    setAddrPort(addr, MQTT_PORT);

    if (PLAT_BIND(serverSocket_, &addr, sizeof(addr)) != 0) {
        PLAT_CLOSE(serverSocket_);
        serverSocket_ = INVALID_SOCKET;
        return false;
    }
    if (PLAT_LISTEN(serverSocket_, MAX_CLIENTS) != 0) {
        PLAT_CLOSE(serverSocket_);
        serverSocket_ = INVALID_SOCKET;
        return false;
    }
    return true;
#else
    return false; // should not be called when USE_FREERTOS_TCP is not defined
#endif
}

SocketHandle FreeRtosTcpInterface::acceptConnection() {
#if defined(USE_FREERTOS_TCP)
    SockAddr  clientAddr{};
    socklen_t addrLen = sizeof(clientAddr);
    return static_cast<SocketHandle>(PLAT_ACCEPT(serverSocket_, &clientAddr, &addrLen));
#else
    return INVALID_SOCKET;
#endif
}

int FreeRtosTcpInterface::receive(SocketHandle sock, uint8_t* buf,
                                   uint16_t bufLen, uint32_t timeoutMs) {
#if defined(USE_FREERTOS_TCP)
    setRecvTimeout(sock, timeoutMs);
    return static_cast<int>(PLAT_RECV(sock, buf, bufLen, 0));
#else
    (void)sock; (void)buf; (void)bufLen; (void)timeoutMs;
    return -1;
#endif
}

int FreeRtosTcpInterface::send(SocketHandle sock,
                                const uint8_t* data, uint16_t len) {
#if defined(USE_FREERTOS_TCP)
    return static_cast<int>(PLAT_SEND(sock, data, len, 0));
#else
    (void)sock; (void)data; (void)len;
    return -1;
#endif
}

void FreeRtosTcpInterface::closeSocket(SocketHandle sock) {
#if defined(USE_FREERTOS_TCP)
    if (sock != INVALID_SOCKET) PLAT_CLOSE(sock);
#else
    (void)sock;
#endif
}

void FreeRtosTcpInterface::stop() {
#if defined(USE_FREERTOS_TCP)
    if (serverSocket_ != INVALID_SOCKET) {
        PLAT_CLOSE(serverSocket_);
        serverSocket_ = INVALID_SOCKET;
    }
#endif
}

} // namespace mqtt
