#pragma once
#include <cstdint>

// =============================================================================
// BrokerConfig.hpp — compile-time constants for the MQTT broker
//
// All capacity limits are resolved at compile time and used to size static
// arrays throughout the broker. Tuning these values controls total RAM usage.
//
// RAM budget estimate (default values):
//   ClientSession pool  : 50 × ~350 B  ≈ 17 KB
//   TopicManager table  : 800 × ~130 B ≈ 104 KB   (largest consumer)
//   Per-task stacks     : 50 × 1024 W  ≈ 200 KB   (FreeRTOS)
//   Total               : ~321 KB  (reduce MAX_CLIENTS / MAX_TOPIC_LEN if tight)
// =============================================================================

namespace mqtt {

// ---- Client limits ----------------------------------------------------------

/// Maximum number of simultaneously connected MQTT clients.
static constexpr uint8_t  MAX_CLIENTS             = 50;

/// Maximum MQTT client ID length (MQTT 3.1.1 recommends ≤23 chars; +1 for '\0').
static constexpr uint8_t  MAX_CLIENT_ID_LEN       = 24;

// ---- Topic limits -----------------------------------------------------------

/// Maximum byte length of a topic string (including null terminator).
static constexpr uint8_t  MAX_TOPIC_LEN           = 128;

/// Maximum number of topic subscriptions a single client may hold.
static constexpr uint8_t  MAX_SUBS_PER_CLIENT     = 16;

/// Global subscription table capacity (MAX_CLIENTS × MAX_SUBS_PER_CLIENT).
static constexpr uint16_t MAX_TOTAL_SUBSCRIPTIONS = static_cast<uint16_t>(MAX_CLIENTS)
                                                   * MAX_SUBS_PER_CLIENT;  // 800

// ---- Packet limits ----------------------------------------------------------

/// Maximum PUBLISH payload size in bytes. Keep small for embedded targets.
static constexpr uint16_t MAX_PAYLOAD_SIZE        = 512;

/// Per-client socket receive buffer. Must be ≥ largest expected packet.
static constexpr uint16_t RECV_BUFFER_SIZE        = 1024;

// ---- Network ----------------------------------------------------------------

/// TCP port the broker listens on.
static constexpr uint16_t MQTT_PORT               = 1883;

// ---- FreeRTOS tasks ---------------------------------------------------------

/// Stack depth in 32-bit words for the TCP accept task.
static constexpr uint16_t ACCEPT_TASK_STACK_SIZE  = 512;

/// Stack depth in 32-bit words per client handler task.
/// Must comfortably hold RECV_BUFFER_SIZE + call stack overhead.
static constexpr uint16_t CLIENT_TASK_STACK_SIZE  = 1024;

/// Accept task priority (higher = runs sooner when multiple tasks are ready).
static constexpr uint8_t  ACCEPT_TASK_PRIORITY    = 3;

/// Client handler task priority.
static constexpr uint8_t  CLIENT_TASK_PRIORITY    = 2;

// ---- Timeouts ---------------------------------------------------------------

/// Socket receive timeout in milliseconds. Controls how often a client task
/// wakes up to check the keep-alive timer even with no incoming data.
static constexpr uint32_t SOCKET_RECV_TIMEOUT_MS  = 5000;

/// MQTT spec §3.1.2.10: server should disconnect after 1.5 × keepAlive
/// with no activity. Using integer arithmetic: timeout_ms = keepAlive_s × 1500.
static constexpr uint32_t KEEPALIVE_MULTIPLIER_MS = 1500U;

/// Mutex acquire timeout used inside the broker (ms). Prevents deadlocks.
static constexpr uint32_t MUTEX_TIMEOUT_MS        = 100U;

} // namespace mqtt
