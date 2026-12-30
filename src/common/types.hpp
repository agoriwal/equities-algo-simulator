#pragma once

#include <cstdint>

namespace eq
{
    using OrderId = std::uint64_t;
    using ChildOrderId = std::uint64_t;
    using TimestampNs = std::int64_t;
    using Price = std::int64_t;
    using Qty = std::int64_t;

    inline constexpr Price kPriceScale = 1'000'000;
    inline constexpr Qty kQtyScale = 1'000'000;

    enum class Side : std::uint8_t
    {
        Buy,
        Sell
    };
    enum class OrderType : std::uint8_t
    {
        Market,
        Limit
    };
    enum class TimeInForce : std::uint8_t
    {
        Day,
        IOC
    };
    enum class AlgoStrategy : std::uint8_t
    {
        Direct,
        SOR,
        TWAP
    };
    enum class OrderStatus : std::uint8_t
    {
        New,
        PartiallyFilled,
        Filled,
        Canceled,
        Expired,
        Rejected
    };
    enum class SliceStatus : std::uint8_t
    {
        Active,
        PartiallyFilled,
        Filled,
        Canceled,
        Rejected
    };
    enum class ErrorCode : std::uint8_t
    {
        Ok,
        InvalidOrder,
        RiskLimitExceeded,
        InvalidTickSize,
        NoVenuesAvailable,
        UnknownOrder,
        UnknownSlice,
        OrderClosed,
        OrderExpired,
        Overfill,
        PriceViolation,
        UnauthorizedClient,
        TradingHalted,
        ThrottleExceeded,
        PriceBandBreached,
    };

    constexpr bool is_terminal(OrderStatus s) noexcept
    {
        return s == OrderStatus::Filled || s == OrderStatus::Canceled || s == OrderStatus::Expired || s == OrderStatus::Rejected;
    }

    constexpr bool is_terminal(SliceStatus s) noexcept
    {
        return s == SliceStatus::Filled || s == SliceStatus::Canceled || s == SliceStatus::Rejected;
    }

    constexpr const char *to_string(ErrorCode e) noexcept
    {
        switch (e)
        {
        case ErrorCode::Ok:
            return "Ok";
        case ErrorCode::InvalidOrder:
            return "InvalidOrder";
        case ErrorCode::RiskLimitExceeded:
            return "RiskLimitExceeded";
        case ErrorCode::InvalidTickSize:
            return "InvalidTickSize";
        case ErrorCode::NoVenuesAvailable:
            return "NoVenuesAvailable";
        case ErrorCode::UnknownOrder:
            return "UnknownOrder";
        case ErrorCode::UnknownSlice:
            return "UnknownSlice";
        case ErrorCode::OrderClosed:
            return "OrderClosed";
        case ErrorCode::OrderExpired:
            return "OrderExpired";
        case ErrorCode::Overfill:
            return "Overfill";
        case ErrorCode::PriceViolation:
            return "PriceViolation";
        case ErrorCode::UnauthorizedClient:
            return "UnauthorizedClient";
        case ErrorCode::TradingHalted:
            return "TradingHalted";
        case ErrorCode::ThrottleExceeded:
            return "ThrottleExceeded";
        case ErrorCode::PriceBandBreached:
            return "PriceBandBreached";
        }
        return "Unknown";
    }

    template <typename T>
    struct Result
    {
        ErrorCode error{ErrorCode::Ok};
        T value{};

        bool ok() const noexcept { return error == ErrorCode::Ok; }
    };

    struct RiskLimits
    {
        Qty max_order_qty{100'000 * kQtyScale};
        Price max_notional{10'000'000 * kPriceScale};
        Price tick_size{10'000};
        std::uint32_t max_orders_per_sec{1'000};
        std::uint32_t max_price_deviation_bps{500};
    };
}