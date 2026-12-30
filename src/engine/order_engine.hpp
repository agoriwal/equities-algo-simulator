#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <unordered_map>
#include <vector>
#include <deque>

#include "common/events.hpp"
#include "common/types.hpp"

namespace eq
{

    using EventSink = std::function<void(const Event &)>;

    struct NewOrderRequest
    {
        std::string client_id;
        std::string cl_ord_id;
        std::string symbol;
        Side side{Side::Buy};
        OrderType ord_type{OrderType::Limit};
        TimeInForce tif{TimeInForce::Day};
        AlgoStrategy strategy{AlgoStrategy::SOR};
        Price price{0};
        Qty qty{0};
        TimestampNs expires_at{};
    };

    struct ChildSlice
    {
        ChildOrderId child_order_id{0};
        OrderId order_id{0};
        std::string venue_id;
        Price price{0};
        Qty qty{0};
        Qty filled_qty{0};
        SliceStatus status{SliceStatus::Active};
    };

    struct ParentOrder
    {
        OrderId order_id{0};
        std::string client_id;
        std::string cl_ord_id;
        std::string symbol;
        Side side{Side::Buy};
        OrderType ord_type{OrderType::Limit};
        TimeInForce tif{TimeInForce::Day};
        AlgoStrategy strategy{AlgoStrategy::SOR};
        OrderStatus state{OrderStatus::New};

        Price limit_price{0};
        Qty order_qty{0};
        Qty cum_qty{0};
        Qty leaves_qty{0};
        TimestampNs expires_at{0};

        std::vector<ChildOrderId> child_ids;
    };

    class OrderEngine
    {
    public:
        explicit OrderEngine(RiskLimits limits = {}, EventSink sink = nullptr, std::uint64_t id_base = 1);

        void set_trading_enabled(bool enabled) noexcept { trading_enabled_ = enabled; }
        bool is_trading_enabled() const noexcept { return trading_enabled_; }
        void update_market_price(const std::string &symbol, Price ref_price);
        Price get_market_price(const std::string &symbol) const noexcept;

        Result<OrderId> submit_order(const NewOrderRequest &req, const std::vector<std::string> &venues, TimestampNs now);

        Result<Qty> on_venue_fill(ChildOrderId child_id, Qty fill_qty, Price fill_price, TimestampNs now);

        Result<Qty> cancel_order(OrderId order_id, const std::string &client_id, TimestampNs now);

        std::size_t sweep_expired(TimestampNs now);

        void erase(OrderId order_id);

        const ParentOrder *find_order(OrderId order_id) const noexcept;
        const ChildSlice *find_slice(ChildOrderId child_id) const noexcept;
        std::size_t open_order_count() const noexcept { return orders_.size(); }

    private:
        void emit(EventPayload payload, TimestampNs now);

        RiskLimits limits_;
        EventSink sink_;
        std::uint64_t next_id_;
        std::uint64_t seq_{0};

        std::unordered_map<OrderId, ParentOrder> orders_;
        std::unordered_map<ChildOrderId, ChildSlice> slices_;
        std::multimap<TimestampNs, OrderId> expiry_index_;

        bool trading_enabled_{true};
        std::deque<TimestampNs> recent_order_timestamps_;
        std::unordered_map<std::string, Price> market_prices_;
    };

}
