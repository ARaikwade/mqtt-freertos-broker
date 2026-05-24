# Lightweight MQTT Broker for FreeRTOS

A production-style, embedded-friendly MQTT 3.1.1 broker written in **modern C++17**, designed to run on FreeRTOS with constrained-resource targets (Cortex-M, ESP32, etc.).

---

## Features

- **MQTT 3.1.1** broker (not a client)
- Up to **50 concurrent clients** (configurable)
- Core packet support: `CONNECT`, `CONNACK`, `SUBSCRIBE`, `SUBACK`, `UNSUBSCRIBE`, `UNSUBACK`, `PUBLISH` (QoS 0), `PINGREQ`, `PINGRESP`, `DISCONNECT`
- Topic-based publish routing to all matching subscribers
- Keep-alive enforcement (1.5× keepAlive timeout per MQTT spec §3.1.2.10)
- **Static memory allocation** throughout — no heap fragmentation in the hot path
- **Thread-safe** using FreeRTOS mutexes (per-session + pool + topic table)
- Dual TCP/IP stack support: **lwIP** (default) or **FreeRTOS+TCP** (CMake option)
- Clean network interface abstraction — swap stacks with a single CMake flag
- No external MQTT libraries — minimal manual packet parser/builder

---

## Project Structure

```
mqtt_broker/
├── CMakeLists.txt
├── main.cpp
├── include/
│   ├── broker/
│   │   ├── BrokerConfig.hpp        # Compile-time capacity constants
│   │   ├── MqttTypes.hpp           # Shared enums, result codes, StringView
│   │   ├── MqttPacket.hpp          # Packet structs + parser/builder API
│   │   ├── ClientSession.hpp       # Per-connection MQTT session state
│   │   ├── TopicManager.hpp        # Subscription table + publish routing
│   │   ├── NetworkInterface.hpp    # INetworkInterface + lwIP/FreeRTOS+TCP impls
│   │   └── MqttBroker.hpp          # Central coordinator
│   └── tasks/
│       ├── AcceptTask.hpp          # TCP accept loop task
│       └── ClientTask.hpp          # Per-client packet handler task
└── src/
    ├── broker/
    │   ├── MqttPacket.cpp
    │   ├── ClientSession.cpp
    │   ├── TopicManager.cpp
    │   ├── NetworkInterface.cpp
    │   └── MqttBroker.cpp
    └── tasks/
        ├── AcceptTask.cpp
        └── ClientTask.cpp
```

---

## Architecture Overview

```
                        ┌──────────────────────────────────────┐
                        │            MqttBroker                │
                        │                                      │
  TCP connections ──►   │  ClientSession[50]  TopicManager     │
  (AcceptTask)          │  ┌─────────────┐   ┌─────────────┐  │
                        │  │ session[0]  │   │ sub table   │  │
  Per-client task  ──►  │  │ session[1]  │   │ [800 slots] │  │
  (ClientTask×N)        │  │   ...       │   └─────────────┘  │
                        │  └─────────────┘                     │
                        │                                      │
                        │  INetworkInterface*  (injected)      │
                        └──────────────────────────────────────┘
```

### Modules

| Module | File(s) | Responsibility |
|--------|---------|----------------|
| **Broker Core** | `MqttBroker` | Session pool, task spawning, accept loop |
| **Client Session** | `ClientSession` | Per-connection state, socket writes, keep-alive |
| **Topic Manager** | `TopicManager` | Subscription table, topic matching, routing |
| **Packet Parser** | `MqttPacket` | MQTT fixed/variable header encode/decode |
| **Network Interface** | `NetworkInterface` | lwIP / FreeRTOS+TCP abstraction |
| **FreeRTOS Tasks** | `AcceptTask`, `ClientTask` | OS task entry points |

---

## Memory Model

All hot-path objects use **static allocation** — no `new`/`delete` in steady state.

| Object | Location | Size (default config) |
|--------|----------|-----------------------|
| `ClientSession[50]` pool | `MqttBroker` member (BSS) | ~17 KB |
| `SubscriptionEntry[800]` table | `TopicManager` member (BSS) | ~104 KB |
| FreeRTOS mutexes | `StaticSemaphore_t` in-place | negligible |
| Accept task stack + TCB | `static` in `AcceptTask.cpp` | 2 KB |
| Per-client receive buffer | Task stack (per task) | 1 KB |
| PUBLISH forward buffer | Stack in `forwardToClient()` | ~648 B |

> **Total static footprint ≈ 123 KB** (dominant cost is the subscription table).  
> Reduce `MAX_CLIENTS`, `MAX_SUBS_PER_CLIENT`, `MAX_TOPIC_LEN`, or `MAX_PAYLOAD_SIZE` in `BrokerConfig.hpp` to fit tighter targets.

Client task stacks are allocated via `xTaskCreate` (heap). To eliminate heap entirely, replace with `xTaskCreateStatic` and a pre-allocated stack pool.

---

## Thread-Safety Strategy

Three independent mutex layers prevent data races without global locking:

```
┌─────────────────────────────────────────────────────┐
│ Layer 1 — sessionPoolMutex_ (MqttBroker)            │
│   Protects: allocateSession() / releaseSession()    │
│   Held for: microseconds during pool scan           │
├─────────────────────────────────────────────────────┤
│ Layer 2 — TopicManager::mutex_                      │
│   Protects: subscription table reads/writes         │
│   Released: briefly around each sendData() I/O call │
├─────────────────────────────────────────────────────┤
│ Layer 3 — ClientSession::mutex_ (per session)       │
│   Protects: concurrent socket writes from:          │
│     • Client task (SUBACK, PINGRESP, CONNACK)       │
│     • TopicManager forwarding a PUBLISH             │
└─────────────────────────────────────────────────────┘
```

---

## Building

### Prerequisites

- CMake ≥ 3.20
- ARM GCC toolchain (or any C++17 cross-compiler)
- FreeRTOS kernel source
- lwIP **or** FreeRTOS+TCP source

### Configure & Build (lwIP — default)

```bash
cmake -B build \
  -DCMAKE_TOOLCHAIN_FILE=cmake/arm-gcc.cmake \
  -DFREERTOS_ROOT=/path/to/FreeRTOS-Kernel \
  -DLWIP_ROOT=/path/to/lwip \
  -DCMAKE_BUILD_TYPE=Release

cmake --build build -j4
```

### Configure & Build (FreeRTOS+TCP)

```bash
cmake -B build \
  -DCMAKE_TOOLCHAIN_FILE=cmake/arm-gcc.cmake \
  -DFREERTOS_ROOT=/path/to/FreeRTOS-Kernel \
  -DFREERTOS_TCP_ROOT=/path/to/FreeRTOS-Plus-TCP \
  -DUSE_FREERTOS_TCP=ON \
  -DCMAKE_BUILD_TYPE=Release

cmake --build build -j4
```

### CMake Options

| Option | Default | Description |
|--------|---------|-------------|
| `USE_FREERTOS_TCP` | `OFF` | Use FreeRTOS+TCP instead of lwIP |
| `MQTT_ENABLE_SANITIZERS` | `OFF` | Enable ASan + UBSan (host builds only) |
| `BUILD_TESTS` | `OFF` | Build unit tests (requires host toolchain) |
| `FREERTOS_ROOT` | `third_party/FreeRTOS-Kernel` | Path to FreeRTOS kernel |
| `FREERTOS_PORT` | `…/portable/GCC/ARM_CM4F` | Portable layer for your core |
| `LWIP_ROOT` | `third_party/lwip` | Path to lwIP |
| `FREERTOS_TCP_ROOT` | `third_party/FreeRTOS-Plus-TCP` | Path to FreeRTOS+TCP |

---

## Configuration

All capacity and timing constants are in [`include/broker/BrokerConfig.hpp`](include/broker/BrokerConfig.hpp):

```cpp
// Client capacity
static constexpr uint8_t  MAX_CLIENTS             = 50;
static constexpr uint8_t  MAX_CLIENT_ID_LEN       = 24;

// Topic limits
static constexpr uint8_t  MAX_TOPIC_LEN           = 128;
static constexpr uint8_t  MAX_SUBS_PER_CLIENT     = 16;

// Packet limits
static constexpr uint16_t MAX_PAYLOAD_SIZE        = 512;
static constexpr uint16_t RECV_BUFFER_SIZE        = 1024;

// Network
static constexpr uint16_t MQTT_PORT               = 1883;

// FreeRTOS task stacks (in 32-bit words)
static constexpr uint16_t ACCEPT_TASK_STACK_SIZE  = 512;
static constexpr uint16_t CLIENT_TASK_STACK_SIZE  = 1024;
```

---

## FreeRTOS Configuration Requirements

In your `FreeRTOSConfig.h`:

```c
#define configSUPPORT_STATIC_ALLOCATION     1   // required for static tasks/mutexes
#define configSUPPORT_DYNAMIC_ALLOCATION    1   // required for client task stacks
#define configUSE_MUTEXES                   1
#define configUSE_TIMERS                    1
#define configTIMER_TASK_STACK_DEPTH        256
```

If `configSUPPORT_STATIC_ALLOCATION = 1`, implement the two callbacks already provided in `main.cpp`:
- `vApplicationGetIdleTaskMemory()`
- `vApplicationGetTimerTaskMemory()`

---

## Platform Integration

`app_main()` in `main.cpp` is the single entry point. Ensure your BSP calls it **after**:
1. Clock and memory initialisation
2. TCP/IP stack initialisation (lwIP `tcpip_init()` or FreeRTOS+TCP `FreeRTOS_IPInit()`)

On bare-metal targets without a BSP shim, rename `app_main` to `main`.

---

## Extending the Broker

### Adding MQTT Wildcard Support (`+`, `#`)
Only one method needs changing — `TopicManager::matchesTopic()` in [`src/broker/TopicManager.cpp`](src/broker/TopicManager.cpp). No other broker code is affected.

### Adding QoS 1
1. Parse the Packet Identifier in `MqttPacketParser::parsePublish()`.
2. Send a `PUBACK` in the `PUBLISH` case of `processPacket()` in `ClientTask.cpp`.
3. Update `buildPublish()` to include the Packet Identifier for QoS 1 forwards.

### Swapping the Network Stack
Pass a different `INetworkInterface*` to `MqttBroker`'s constructor. Implement the six virtual methods to wrap any TCP/IP API.

---

## Limitations (Current Version)

| Feature | Status |
|---------|--------|
| QoS 0 | ✅ Supported |
| QoS 1 / QoS 2 | ❌ Not implemented |
| Topic wildcards (`+`, `#`) | ❌ Exact match only |
| Retained messages | ❌ Not implemented |
| Persistent sessions | ❌ Clean sessions only |
| Authentication (username/password) | ❌ Parsed but not validated |
| TLS / SSL | ❌ Not implemented |
| MQTT 5.0 | ❌ MQTT 3.1.1 only |

---

## License

This project is licensed under the **MIT License** — see the [LICENSE](LICENSE) file for details.
