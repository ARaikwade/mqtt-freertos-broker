#pragma once
#include "broker/BrokerConfig.hpp"

#include "FreeRTOS.h"
#include "task.h"

// =============================================================================
// AcceptTask.hpp — FreeRTOS task that drives the TCP accept loop
//
// This task has one job: call MqttBroker::acceptLoop(), which blocks inside
// the network stack until a client connects and then spawns a client task.
//
// The task stack and TCB are statically allocated (no heap).
// =============================================================================

namespace mqtt {

/// FreeRTOS-compatible task entry point.
/// pvParameters is unused — the global broker instance is used directly.
extern "C" void acceptTaskFunction(void* pvParameters);

/// Create the accept task using static storage.
/// Call once from main() after MqttBroker::start() succeeds but before
/// vTaskStartScheduler().
/// @return pdPASS on success, pdFAIL otherwise.
BaseType_t startAcceptTask();

} // namespace mqtt
