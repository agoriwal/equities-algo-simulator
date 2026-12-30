#include "engine/order_engine.hpp"

#include <algorithm>
#include <utility>

namespace eq
{

    OrderEngine::OrderEngine(RiskLimits limits, EventSink sink, std::uint64_t id_base)
        : limits_(limits), sink_(std::move(sink)), next_id_(id_base * 1'000'000'000ULL + 1) {}

    void OrderEngine::emit(EventPayload payload, TimestampNs now)
    {
        if (!sink_)
        {
            return;
        }
        sink_(Event{++seq_, now, std::move(payload)});
    }

    void OrderEngine::update_market_price(const std::string &symbol, Price ref_price)
    {
        if (!symbol.empty() && ref_price > 0)
        {
            market_prices_[symbol] = ref_price;
        }
    }

    Price OrderEngine::get_market_price(const std::string &symbol) const noexcept
    {
        auto it = market_prices_.find(symbol);
        return (it != market_prices_.end()) ? it->second : 0;
    }

    Result<OrderId> OrderEngine::submit_order(const NewOrderRequest &req, const std::vector<std::string> &venues, TimestampNs now)
    {
        // Operational Kill-Switch Gate
        if (!trading_enabled_)
        {
            return {ErrorCode::TradingHalted, 0};
        }
        // Sliding-Window Order-Rate Throttle (1 second = 1,000,000,000 ns)
        if (limits_.max_orders_per_sec > 0)
        {
            const TimestampNs window_start = now - 1'000'000'000LL;
            while (!recent_order_timestamps_.empty() &&
                   recent_order_timestamps_.front() <= window_start)
            {
                recent_order_timestamps_.pop_front();
            }
            if (recent_order_timestamps_.size() >= limits_.max_orders_per_sec)
            {
                return {ErrorCode::ThrottleExceeded, 0};
            }
        }
        if (req.client_id.empty() || req.symbol.empty() || req.qty <= 0 || (req.qty % kQtyScale) != 0)
        {
            return {ErrorCode::InvalidOrder, 0};
        }
        if (req.qty > limits_.max_order_qty)
        {
            return {ErrorCode::RiskLimitExceeded, 0};
        }
        if (venues.empty())
        {
            return {ErrorCode::NoVenuesAvailable, 0};
        }
        if (req.ord_type == OrderType::Limit)
        {
            if (req.price <= 0)
            {
                return {ErrorCode::InvalidOrder, 0};
            }
            if (limits_.tick_size > 0 && (req.price % limits_.tick_size) != 0)
            {
                return {ErrorCode::InvalidTickSize, 0};
            }
            __int128 notional = (static_cast<__int128>(req.price) * req.qty) / kQtyScale;
            if (notional > limits_.max_notional)
            {
                return {ErrorCode::RiskLimitExceeded, 0};
            }
            if (limits_.max_price_deviation_bps > 0)
            {
                const Price ref_px = get_market_price(req.symbol);
                if (ref_px > 0)
                {
                    const Price diff = (req.price > ref_px) ? (req.price - ref_px) : (ref_px - req.price);
                    // diff / ref_px > max_price_deviation_bps / 10,000
                    const __int128 lhs = static_cast<__int128>(diff) * 10'000;
                    const __int128 rhs = static_cast<__int128>(ref_px) * limits_.max_price_deviation_bps;
                    if (lhs > rhs)
                    {
                        return {ErrorCode::PriceBandBreached, 0};
                    }
                }
            }
        }

        const OrderId order_id = next_id_++;

        ParentOrder order{
            .order_id = order_id,
            .client_id = req.client_id,
            .cl_ord_id = req.cl_ord_id,
            .symbol = req.symbol,
            .side = req.side,
            .ord_type = req.ord_type,
            .tif = req.tif,
            .strategy = req.strategy,
            .state = OrderStatus::New,
            .limit_price = req.price,
            .order_qty = req.qty,
            .cum_qty = 0,
            .leaves_qty = req.qty,
            .expires_at = req.expires_at,
        };

        emit(OrderAccepted{
                 .order_id = order_id,
                 .client_id = order.client_id,
                 .cl_ord_id = order.cl_ord_id,
                 .symbol = order.symbol,
                 .side = order.side,
                 .ord_type = order.ord_type,
                 .tif = order.tif,
                 .strategy = order.strategy,
                 .price = order.limit_price,
                 .qty = order.order_qty,
                 .expires_at = order.expires_at,
             },
             now);

        // Slice evenly across venues in whole shares
        const std::int64_t total_shares = req.qty / kQtyScale;
        const std::size_t venue_count =
            std::min<std::size_t>(venues.size(), static_cast<std::size_t>(total_shares));
        const std::int64_t base_shares = total_shares / static_cast<std::int64_t>(venue_count);
        const std::int64_t rem_shares = total_shares % static_cast<std::int64_t>(venue_count);

        for (std::size_t i = 0; i < venue_count; ++i)
        {
            const std::int64_t slice_shares =
                base_shares + (static_cast<std::int64_t>(i) < rem_shares ? 1 : 0);
            const Qty slice_qty = slice_shares * kQtyScale;
            const ChildOrderId child_id = next_id_++;

            slices_.emplace(child_id, ChildSlice{
                                          .child_order_id = child_id,
                                          .order_id = order_id,
                                          .venue_id = venues[i],
                                          .price = req.price,
                                          .qty = slice_qty,
                                          .filled_qty = 0,
                                          .status = SliceStatus::Active,
                                      });
            order.child_ids.push_back(child_id);

            emit(ChildRouted{
                     .order_id = order_id,
                     .child_order_id = child_id,
                     .venue_id = venues[i],
                     .price = req.price,
                     .qty = slice_qty,
                 },
                 now);
        }

        if (order.expires_at > 0)
        {
            expiry_index_.emplace(order.expires_at, order_id);
        }
        if (limits_.max_orders_per_sec > 0)
        {
            recent_order_timestamps_.push_back(now);
        }
        orders_.emplace(order_id, std::move(order));
        return {ErrorCode::Ok, order_id};
    }

    Result<Qty> OrderEngine::on_venue_fill(ChildOrderId child_id,
                                           Qty fill_qty,
                                           Price fill_price,
                                           TimestampNs now)
    {
        auto sit = slices_.find(child_id);
        if (sit == slices_.end())
        {
            return {ErrorCode::UnknownSlice, 0};
        }
        ChildSlice &slice = sit->second;
        if (is_terminal(slice.status))
        {
            return {ErrorCode::OrderClosed, 0};
        }

        auto oit = orders_.find(slice.order_id);
        if (oit == orders_.end())
        {
            return {ErrorCode::UnknownOrder, 0};
        }
        ParentOrder &parent = oit->second;
        if (is_terminal(parent.state))
        {
            return {ErrorCode::OrderClosed, 0};
        }
        if (parent.expires_at > 0 && now >= parent.expires_at)
        {
            return {ErrorCode::OrderExpired, 0};
        }
        if (fill_qty <= 0 || fill_qty > (slice.qty - slice.filled_qty) || fill_qty > parent.leaves_qty)
        {
            return {ErrorCode::Overfill, 0};
        }
        if (parent.ord_type == OrderType::Limit)
        {
            const bool price_ok = (parent.side == Side::Buy) ? (fill_price <= parent.limit_price)
                                                             : (fill_price >= parent.limit_price);
            if (!price_ok)
            {
                return {ErrorCode::PriceViolation, 0};
            }
        }

        slice.filled_qty += fill_qty;
        slice.status = (slice.filled_qty == slice.qty) ? SliceStatus::Filled
                                                       : SliceStatus::PartiallyFilled;

        parent.cum_qty += fill_qty;
        parent.leaves_qty -= fill_qty;
        const bool is_final = (parent.leaves_qty == 0);
        parent.state = is_final ? OrderStatus::Filled : OrderStatus::PartiallyFilled;

        emit(OrderExecuted{
                 .order_id = parent.order_id,
                 .child_order_id = slice.child_order_id,
                 .venue_id = slice.venue_id,
                 .price = fill_price,
                 .fill_qty = fill_qty,
                 .cum_qty = parent.cum_qty,
                 .leaves_qty = parent.leaves_qty,
                 .is_final = is_final,
             },
             now);

        return {ErrorCode::Ok, parent.leaves_qty};
    }

    Result<Qty> OrderEngine::cancel_order(OrderId order_id,
                                          const std::string &client_id,
                                          TimestampNs now)
    {
        auto oit = orders_.find(order_id);
        if (oit == orders_.end())
        {
            return {ErrorCode::UnknownOrder, 0};
        }
        ParentOrder &parent = oit->second;
        if (parent.client_id != client_id)
        {
            return {ErrorCode::UnauthorizedClient, 0};
        }
        if (is_terminal(parent.state))
        {
            return {ErrorCode::OrderClosed, 0};
        }

        parent.state = OrderStatus::Canceled;
        for (ChildOrderId cid : parent.child_ids)
        {
            auto sit = slices_.find(cid);
            if (sit != slices_.end() && !is_terminal(sit->second.status))
            {
                const Qty open_slice_qty = sit->second.qty - sit->second.filled_qty;
                sit->second.status = SliceStatus::Canceled;
                emit(SliceCancelled{
                         .order_id = parent.order_id,
                         .child_order_id = cid,
                         .venue_id = sit->second.venue_id,
                         .cancelled_qty = open_slice_qty,
                     },
                     now);
            }
        }

        emit(OrderCancelled{
                 .order_id = parent.order_id,
                 .leaves_qty = parent.leaves_qty,
             },
             now);

        return {ErrorCode::Ok, parent.leaves_qty};
    }

    std::size_t OrderEngine::sweep_expired(TimestampNs now)
    {
        std::size_t count = 0;
        while (!expiry_index_.empty() && expiry_index_.begin()->first <= now)
        {
            const OrderId order_id = expiry_index_.begin()->second;
            expiry_index_.erase(expiry_index_.begin());

            auto oit = orders_.find(order_id);
            if (oit == orders_.end() || is_terminal(oit->second.state))
            {
                continue;
            }
            ParentOrder &parent = oit->second;
            parent.state = OrderStatus::Expired;

            for (ChildOrderId cid : parent.child_ids)
            {
                auto sit = slices_.find(cid);
                if (sit != slices_.end() && !is_terminal(sit->second.status))
                {
                    sit->second.status = SliceStatus::Canceled;
                }
            }

            emit(OrderExpired{
                     .order_id = parent.order_id,
                     .leaves_qty = parent.leaves_qty,
                 },
                 now);
            ++count;
        }
        return count;
    }

    void OrderEngine::erase(OrderId order_id)
    {
        auto oit = orders_.find(order_id);
        if (oit == orders_.end() || !is_terminal(oit->second.state))
        {
            return;
        }
        for (ChildOrderId cid : oit->second.child_ids)
        {
            slices_.erase(cid);
        }
        orders_.erase(oit);
    }

    const ParentOrder *OrderEngine::find_order(OrderId order_id) const noexcept
    {
        auto it = orders_.find(order_id);
        return (it != orders_.end()) ? &it->second : nullptr;
    }

    const ChildSlice *OrderEngine::find_slice(ChildOrderId child_id) const noexcept
    {
        auto it = slices_.find(child_id);
        return (it != slices_.end()) ? &it->second : nullptr;
    }
}