#include "tasks/AcceptTask.hpp"
#include "broker/MqttBroker.hpp"
#include "broker/BrokerConfig.hpp"

// =============================================================================
// AcceptTask.cpp — FreeRTOS task that drives the TCP accept loop
//
// Static allocation strategy:
//   xTaskCreateStatic() requires the caller to provide:
//     1. StackType_t[]  — raw stack memory (word-aligned, fixed size)
//     2. StaticTask_t   — FreeRTOS TCB storage
//   Both are declared with static storage duration here, giving them a
//   deterministic, permanent address that outlives any task deletion.
//   This eliminates heap involvement for the accept task entirely.
// =============================================================================

namespace mqtt {

// Static stack and TCB for the accept task
static StackType_t  s_acceptStack[ACCEPT_TASK_STACK_SIZE];
static StaticTask_t s_acceptTCB;
static TaskHandle_t s_acceptHandle = nullptr;

// =============================================================================
// Task function
// =============================================================================

extern "C" void acceptTaskFunction(void* /*pvParameters*/) {
    MqttBroker* broker = getBrokerInstance();

    // Defensive check: broker must be registered before the scheduler starts
    configASSERT(broker != nullptr);

    // Blocking accept loop — returns only when broker->stop() is called
    broker->acceptLoop();

    // Reached only after stop(): self-delete this task
    s_acceptHandle = nullptr;
    vTaskDelete(nullptr);
}

// =============================================================================
// startAcceptTask
// =============================================================================

BaseType_t startAcceptTask() {
    s_acceptHandle = xTaskCreateStatic(
        acceptTaskFunction,         // entry point
        "MqttAccept",               // task name (visible in RTOS debuggers)
        ACCEPT_TASK_STACK_SIZE,     // stack depth in 32-bit words
        nullptr,                    // pvParameters — not needed, uses global broker
        ACCEPT_TASK_PRIORITY,       // priority
        s_acceptStack,              // static stack storage
        &s_acceptTCB                // static TCB storage
    );

    return (s_acceptHandle != nullptr) ? pdPASS : pdFAIL;
}

} // namespace mqtt
