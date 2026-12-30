#pragma once

#include <cstdint>
#include <string>
#include <variant>

#include "types.hpp"

namespace eq
{

    struct OrderAccepted
    {
        OrderId order_id{};
        std::string client_id;
        std::string cl_ord_id;
        std::string symbol;
        Side side{};
        OrderType ord_type{};
        TimeInForce tif{};
        AlgoStrategy strategy{};
        Price price{};
        Qty qty{};
        TimestampNs expires_at{};
    };

    struct ChildRouted
    {
        OrderId order_id{};
        ChildOrderId child_order_id{};
        std::string venue_id;
        Price price{};
        Qty qty{};
    };

    struct SliceCancelled
    {
        OrderId order_id{};
        ChildOrderId child_order_id{};
        std::string venue_id;
        Qty cancelled_qty{};
    };

    struct SliceReplaced
    {
        OrderId order_id{};
        ChildOrderId child_order_id{};
        std::string venue_id;
        ChildOrderId replaced_by{};
    };

    struct OrderExecuted
    {
        OrderId order_id{};
        ChildOrderId child_order_id{};
        std::string venue_id;
        Price price{};
        Qty fill_qty{};
        Qty cum_qty{};
        Qty leaves_qty{};
        bool is_final{};
    };

    struct OrderExpired
    {
        OrderId order_id{};
        Qty leaves_qty{};
    };

    struct OrderCancelled
    {
        OrderId order_id{};
        Qty leaves_qty{};
    };

    using EventPayload = std::variant<OrderAccepted, ChildRouted, SliceCancelled, SliceReplaced, OrderExecuted, OrderExpired, OrderCancelled>;

    struct Event
    {
        std::uint64_t seq{};
        TimestampNs ts{};
        EventPayload payload;
    };
}