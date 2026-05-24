#include "broker/MqttBroker.hpp"
#include "broker/NetworkInterface.hpp"
#include "broker/BrokerConfig.hpp"
#include "tasks/AcceptTask.hpp"

#include "FreeRTOS.h"
#include "task.h"

// =============================================================================
// main.cpp — application entry point
//
// Initialisation sequence:
//   1. Construct static broker + network interface objects.
//      Static construction avoids heap fragmentation and ensures these objects
//      exist before any FreeRTOS task accesses them.
//   2. Register the broker as the global instance (used by tasks).
//   3. Bind the server socket and begin listening.
//   4. Create the accept task with a static stack (no heap for the task itself).
//   5. Start the FreeRTOS scheduler — this call does not return.
//
// Platform notes:
//   • The TCP/IP stack (lwIP or FreeRTOS+TCP) must be fully initialised
//     before MqttBroker::start() is called.  On most BSPs this is done
//     inside the BSP init routine that runs before app_main().
//   • On bare-metal targets without a BSP shim, rename app_main() to main()
//     and add the IP stack initialisation call before s_broker.start().
//   • FreeRTOSConfig.h must define configSUPPORT_STATIC_ALLOCATION = 1
//     and provide vApplicationGetIdleTaskMemory() / vApplicationGetTimerTaskMemory()
//     to allow the static accept task to compile without heap.
// =============================================================================

// -----------------------------------------------------------------------------
// Static (no-heap) broker and network interface instances.
// Constructed before main() / app_main() by the C++ runtime.
// -----------------------------------------------------------------------------

// Select the network interface that matches the active TCP/IP stack.
// The same CMake USE_FREERTOS_TCP option controls both this selection and
// which implementation is compiled into NetworkInterface.cpp.
#if defined(USE_FREERTOS_TCP)
static mqtt::FreeRtosTcpInterface s_netIface;
#else
static mqtt::LwipNetworkInterface s_netIface;
#endif

static mqtt::MqttBroker s_broker(&s_netIface);

// -----------------------------------------------------------------------------
// app_main — called after the BSP has initialised clocks, memory, and IP stack
// -----------------------------------------------------------------------------
extern "C" void app_main(void) {
    // Register global broker pointer — tasks access it via getBrokerInstance()
    mqtt::setBrokerInstance(&s_broker);

    // Bind to MQTT_PORT and start listening for TCP connections
    if (!s_broker.start()) {
        // Socket bind failed — halt with a visible indicator
        // In production: blink an error LED or write to a fault log
        while (true) { /* system halt */ }
    }

    // Create the accept task using static storage (no heap allocation)
    if (mqtt::startAcceptTask() != pdPASS) {
        while (true) { /* system halt */ }
    }

    // Hand control to the FreeRTOS scheduler — never returns on success
    vTaskStartScheduler();

    // Reaching here means the scheduler failed to start, typically because
    // configTOTAL_HEAP_SIZE is too small for the idle/timer tasks.
    while (true) { /* should never reach here */ }
}

// =============================================================================
// FreeRTOS static-allocation callbacks
// Required when configSUPPORT_STATIC_ALLOCATION = 1
// =============================================================================

#if (configSUPPORT_STATIC_ALLOCATION == 1)

static StaticTask_t s_idleTaskTCB;
static StackType_t  s_idleTaskStack[configMINIMAL_STACK_SIZE];

extern "C" void vApplicationGetIdleTaskMemory(StaticTask_t** ppxIdleTaskTCBBuffer,
                                               StackType_t**  ppxIdleTaskStackBuffer,
                                               uint32_t*      pulIdleTaskStackSize) {
    *ppxIdleTaskTCBBuffer   = &s_idleTaskTCB;
    *ppxIdleTaskStackBuffer = s_idleTaskStack;
    *pulIdleTaskStackSize   = configMINIMAL_STACK_SIZE;
}

static StaticTask_t s_timerTaskTCB;
static StackType_t  s_timerTaskStack[configTIMER_TASK_STACK_DEPTH];

extern "C" void vApplicationGetTimerTaskMemory(StaticTask_t** ppxTimerTaskTCBBuffer,
                                                StackType_t**  ppxTimerTaskStackBuffer,
                                                uint32_t*      pulTimerTaskStackSize) {
    *ppxTimerTaskTCBBuffer   = &s_timerTaskTCB;
    *ppxTimerTaskStackBuffer = s_timerTaskStack;
    *pulTimerTaskStackSize   = configTIMER_TASK_STACK_DEPTH;
}

#endif // configSUPPORT_STATIC_ALLOCATION
