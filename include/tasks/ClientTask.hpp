#pragma once
#include "FreeRTOS.h"
#include "task.h"

// =============================================================================
// ClientTask.hpp — per-client MQTT session handler task
//
// One task is spawned per connected client by MqttBroker::spawnClientTask().
// The task processes incoming MQTT packets in a loop, forwards PUBLISH
// messages through TopicManager, and cleans up on disconnect or error.
//
// The entry point is declared extern "C" for xTaskCreate() compatibility.
// pvParameters points to the ClientSession allocated by the broker.
// =============================================================================

namespace mqtt {

/// Task entry point.  pvParameters must be a valid ClientSession*.
extern "C" void clientTaskFunction(void* pvParameters);

} // namespace mqtt
