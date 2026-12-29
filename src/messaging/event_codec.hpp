#pragma once

#include <optional>
#include <string>
#include <string_view>

#include "common/events.hpp"

namespace eq
{

    // Returns the parent OrderId associated with any event (used as Kafka partition key)
    OrderId event_order_id(const Event &ev) noexcept;

    // Serializes an Event to compact JSON
    std::string serialize_event(const Event &ev);

    // Parses JSON back into an Event; returns std::nullopt on malformed JSON or unknown type
    std::optional<Event> deserialize_event(std::string_view json_str);

}
