#include "fix/fix_gateway.hpp"

#include <chrono>
#include <cmath>
#include <vector>

#include <quickfix/Fields.h>
#include <quickfix/fix44/BusinessMessageReject.h>

namespace eq
{

    namespace
    {

        TimestampNs system_now_ns()
        {
            using namespace std::chrono;
            return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();
        }

        std::string client_key(const std::string &client_id, const std::string &cl_ord_id)
        {
            return client_id + ":" + cl_ord_id;
        }

    } // namespace

    FixGateway::FixGateway(OrderEngine &engine,
                           FixSender &sender,
                           GatewayObserver &observer,
                           ClockFn clock)
        : engine_(engine),
          sender_(sender),
          observer_(observer),
          clock_(clock ? std::move(clock) : system_now_ns) {}

    TimestampNs FixGateway::now_ns() const { return clock_(); }

    void FixGateway::register_session_role(const std::string &target_comp_id, SessionRole role)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        roles_[target_comp_id] = role;
    }

    SessionRole FixGateway::role_for(const FIX::SessionID &session_id) const
    {
        auto it = roles_.find(session_id.getTargetCompID().getValue());
        return (it != roles_.end()) ? it->second : SessionRole::Unknown;
    }

    void FixGateway::onCreate(const FIX::SessionID &) {}

    void FixGateway::onLogon(const FIX::SessionID &session_id)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::string comp_id = session_id.getTargetCompID().getValue();
        active_sessions_[comp_id] = session_id;
        if (role_for(session_id) == SessionRole::Venue)
        {
            online_venues_.insert(comp_id);
            observer_.on_venues_online_changed(online_venues_.size());
        }
    }

    void FixGateway::onLogout(const FIX::SessionID &session_id)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::string comp_id = session_id.getTargetCompID().getValue();
        active_sessions_.erase(comp_id);
        if (role_for(session_id) == SessionRole::Venue)
        {
            online_venues_.erase(comp_id);
            observer_.on_venues_online_changed(online_venues_.size());
        }
    }

    void FixGateway::toAdmin(FIX::Message &, const FIX::SessionID &) {}
    void FixGateway::fromAdmin(const FIX::Message &, const FIX::SessionID &) {}
    void FixGateway::toApp(FIX::Message &, const FIX::SessionID &) {}

    void FixGateway::fromApp(const FIX::Message &message, const FIX::SessionID &session_id)
    {
        const TimestampNs start = now_ns();
        std::string msg_type = "UNKNOWN";
        if (message.getHeader().isSetField(FIX::FIELD::MsgType))
        {
            msg_type = message.getHeader().getField(FIX::FIELD::MsgType);
        }

        try
        {
            crack(message, session_id);
        }
        catch (const FIX::UnsupportedMessageType &)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            send_business_reject(message, session_id, "Unsupported MsgType");
        }
        catch (const FIX::FieldNotFound &e)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            send_business_reject(message, session_id, std::string("Missing field: ") + e.what());
        }
        catch (const std::exception &e)
        {
            std::lock_guard<std::mutex> lock(mutex_);
            send_business_reject(message, session_id, e.what());
        }

        const TimestampNs end = now_ns();
        const double sec = static_cast<double>(end - start) / 1e9;
        observer_.on_message_processed(msg_type, sec > 0.0 ? sec : 0.0);
    }

    void FixGateway::onMessage(const FIX44::NewOrderSingle &msg, const FIX::SessionID &session_id)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_for(session_id) != SessionRole::Client)
        {
            send_business_reject(msg, session_id, "Only CLIENT sessions can submit NewOrderSingle");
            return;
        }

        const std::string client_id = session_id.getTargetCompID().getValue();
        FIX::ClOrdID cl_ord_id;
        FIX::Symbol symbol;
        FIX::Side fix_side;
        FIX::OrdType fix_ord_type;
        FIX::OrderQty fix_qty;

        msg.get(cl_ord_id);
        msg.get(symbol);
        msg.get(fix_side);
        msg.get(fix_ord_type);
        msg.get(fix_qty);

        const double raw_qty = fix_qty.getValue();
        if (raw_qty <= 0.0 || std::floor(raw_qty) != raw_qty)
        {
            send_business_reject(msg, session_id, "OrderQty must be a positive whole number");
            return;
        }

        const std::string ckey = client_key(client_id, cl_ord_id.getValue());
        if (cl_ord_to_order_id_.find(ckey) != cl_ord_to_order_id_.end())
        {
            send_business_reject(msg, session_id, "Duplicate ClOrdID");
            return;
        }

        Side side = Side::Buy;
        if (fix_side.getValue() == FIX::Side_BUY)
        {
            side = Side::Buy;
        }
        else if (fix_side.getValue() == FIX::Side_SELL)
        {
            side = Side::Sell;
        }
        else
        {
            send_business_reject(msg, session_id, "Unsupported Side");
            return;
        }

        OrderType ord_type = OrderType::Limit;
        Price limit_price = 0;
        if (fix_ord_type.getValue() == FIX::OrdType_LIMIT)
        {
            ord_type = OrderType::Limit;
            FIX::Price fix_px;
            msg.get(fix_px);
            limit_price =
                static_cast<Price>(std::llround(fix_px.getValue() * static_cast<double>(kPriceScale)));
        }
        else if (fix_ord_type.getValue() == FIX::OrdType_MARKET)
        {
            ord_type = OrderType::Market;
        }
        else
        {
            send_business_reject(msg, session_id, "Unsupported OrdType");
            return;
        }

        TimeInForce tif = TimeInForce::Day;
        if (msg.isSetField(FIX::FIELD::TimeInForce))
        {
            FIX::TimeInForce fix_tif;
            msg.get(fix_tif);
            if (fix_tif.getValue() == FIX::TimeInForce_IMMEDIATE_OR_CANCEL)
            {
                tif = TimeInForce::IOC;
            }
        }

        const TimestampNs now = now_ns();
        const TimestampNs expires_at =
            (tif == TimeInForce::IOC) ? (now + 2'000'000'000LL) : (now + 300'000'000'000LL);

        std::vector<std::string> venues(online_venues_.begin(), online_venues_.end());
        NewOrderRequest req{
            .client_id = client_id,
            .cl_ord_id = cl_ord_id.getValue(),
            .symbol = symbol.getValue(),
            .side = side,
            .ord_type = ord_type,
            .tif = tif,
            .strategy = AlgoStrategy::SOR,
            .price = limit_price,
            .qty = static_cast<Qty>(std::llround(raw_qty)) * kQtyScale,
            .expires_at = expires_at,
        };

        auto res = engine_.submit_order(req, venues, now);
        if (!res.ok())
        {
            observer_.on_reject(to_string(res.error));
            FIX44::ExecutionReport er;
            er.set(FIX::OrderID("0"));
            er.set(cl_ord_id);
            er.set(FIX::ExecID("EXEC-" + std::to_string(++exec_seq_)));
            er.set(FIX::ExecType(FIX::ExecType_REJECTED));
            er.set(FIX::OrdStatus(FIX::OrdStatus_REJECTED));
            er.set(symbol);
            er.set(fix_side);
            er.set(FIX::LeavesQty(0));
            er.set(FIX::CumQty(0));
            er.set(FIX::AvgPx(0));
            er.set(FIX::Text(to_string(res.error)));
            sender_.send_to_target(er, session_id);
            return;
        }

        const OrderId order_id = res.value;
        cl_ord_to_order_id_[ckey] = order_id;
        order_id_to_cl_ord_[order_id] = cl_ord_id.getValue();
        order_id_to_client_[order_id] = client_id;

        observer_.on_order_accepted();
        observer_.on_open_orders_changed(engine_.open_order_count());

        const ParentOrder *parent = engine_.find_order(order_id);
        if (!parent)
            return;

        send_client_exec_report(*parent, FIX::ExecType_NEW, FIX::OrdStatus_NEW, 0, 0);

        for (ChildOrderId cid : parent->child_ids)
        {
            const ChildSlice *slice = engine_.find_slice(cid);
            if (slice)
            {
                send_venue_new_order(*parent, cid, slice->venue_id, slice->qty);
                observer_.on_child_routed(slice->venue_id);
            }
        }
    }

    void FixGateway::onMessage(const FIX44::OrderCancelRequest &msg, const FIX::SessionID &session_id)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_for(session_id) != SessionRole::Client)
        {
            send_business_reject(msg, session_id, "Only CLIENT sessions can cancel orders");
            return;
        }

        const std::string client_id = session_id.getTargetCompID().getValue();
        FIX::OrigClOrdID orig_cl_ord_id;
        FIX::ClOrdID cl_ord_id;
        msg.get(orig_cl_ord_id);
        msg.get(cl_ord_id);

        auto it = cl_ord_to_order_id_.find(client_key(client_id, orig_cl_ord_id.getValue()));
        if (it == cl_ord_to_order_id_.end())
        {
            send_business_reject(msg, session_id, "Unknown OrigClOrdID");
            return;
        }

        const OrderId order_id = it->second;
        auto res = engine_.cancel_order(order_id, client_id, now_ns());
        if (!res.ok())
        {
            send_business_reject(msg, session_id, to_string(res.error));
            return;
        }

        observer_.on_order_cancelled();
        const ParentOrder *parent = engine_.find_order(order_id);
        if (parent)
        {
            order_id_to_cl_ord_[order_id] = cl_ord_id.getValue();
            send_client_exec_report(*parent, FIX::ExecType_CANCELED, FIX::OrdStatus_CANCELED, 0, 0);
            engine_.erase(order_id);
        }
        observer_.on_open_orders_changed(engine_.open_order_count());
    }

    void FixGateway::onMessage(const FIX44::ExecutionReport &msg, const FIX::SessionID &session_id)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (role_for(session_id) != SessionRole::Venue)
        {
            send_business_reject(msg, session_id, "Only VENUE sessions can send ExecutionReport");
            return;
        }

        FIX::ClOrdID venue_cl_ord_id;
        FIX::ExecType exec_type;
        msg.get(venue_cl_ord_id);
        msg.get(exec_type);

        if (exec_type.getValue() != FIX::ExecType_TRADE &&
            exec_type.getValue() != FIX::ExecType_FILL &&
            exec_type.getValue() != FIX::ExecType_PARTIAL_FILL)
        {
            return;
        }

        FIX::LastQty last_qty;
        FIX::LastPx last_px;
        msg.get(last_qty);
        msg.get(last_px);

        const ChildOrderId child_id = std::stoull(venue_cl_ord_id.getValue());
        const Qty fill_qty =
            static_cast<Qty>(std::llround(last_qty.getValue() * static_cast<double>(kQtyScale)));
        const Price fill_px =
            static_cast<Price>(std::llround(last_px.getValue() * static_cast<double>(kPriceScale)));

        const ChildSlice *slice = engine_.find_slice(child_id);
        if (!slice)
        {
            send_business_reject(msg, session_id, "Unknown child slice ID");
            return;
        }
        const OrderId parent_id = slice->order_id;

        auto res = engine_.on_venue_fill(child_id, fill_qty, fill_px, now_ns());
        if (!res.ok())
        {
            send_business_reject(msg, session_id, to_string(res.error));
            return;
        }

        const ParentOrder *parent = engine_.find_order(parent_id);
        if (!parent)
            return;

        const bool is_final = is_terminal(parent->state);

        observer_.on_execution(is_final);
        const char ord_status = is_final ? FIX::OrdStatus_FILLED : FIX::OrdStatus_PARTIALLY_FILLED;
        send_client_exec_report(*parent, FIX::ExecType_TRADE, ord_status, fill_qty, fill_px);
        if (is_final)
        {
            engine_.erase(parent_id);
        }
        observer_.on_open_orders_changed(engine_.open_order_count());
    }
    void FixGateway::on_timer_tick()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const std::size_t expired = engine_.sweep_expired(now_ns());
        for (std::size_t i = 0; i < expired; ++i)
        {
            observer_.on_order_expired();
        }
        observer_.on_open_orders_changed(engine_.open_order_count());
    }
    void FixGateway::send_business_reject(const FIX::Message &ref_msg,
                                          const FIX::SessionID &session_id,
                                          const std::string &reason)
    {
        observer_.on_reject(reason);
        FIX44::BusinessMessageReject rej;
        if (ref_msg.getHeader().isSetField(FIX::FIELD::MsgType))
        {
            rej.set(FIX::RefMsgType(ref_msg.getHeader().getField(FIX::FIELD::MsgType)));
        }
        rej.set(FIX::BusinessRejectReason(FIX::BusinessRejectReason_OTHER));
        rej.set(FIX::Text(reason));
        sender_.send_to_target(rej, session_id);
    }
    void FixGateway::send_client_exec_report(const ParentOrder &order,
                                             char exec_type,
                                             char ord_status,
                                             Qty last_qty,
                                             Price last_px,
                                             const std::string &text)
    {
        auto sit = active_sessions_.find(order.client_id);
        if (sit == active_sessions_.end())
            return;
        FIX44::ExecutionReport er;
        er.set(FIX::OrderID(std::to_string(order.order_id)));
        er.set(FIX::ClOrdID(order_id_to_cl_ord_[order.order_id]));
        er.set(FIX::ExecID("EXEC-" + std::to_string(++exec_seq_)));
        er.set(FIX::ExecType(exec_type));
        er.set(FIX::OrdStatus(ord_status));
        er.set(FIX::Symbol(order.symbol));
        er.set(FIX::Side(order.side == Side::Buy ? FIX::Side_BUY : FIX::Side_SELL));
        er.set(FIX::LeavesQty(static_cast<double>(order.leaves_qty) / static_cast<double>(kQtyScale)));
        er.set(FIX::CumQty(static_cast<double>(order.cum_qty) / static_cast<double>(kQtyScale)));
        er.set(FIX::AvgPx(last_px > 0 ? static_cast<double>(last_px) / static_cast<double>(kPriceScale)
                                      : 0.0));
        if (last_qty > 0)
        {
            er.set(FIX::LastQty(static_cast<double>(last_qty) / static_cast<double>(kQtyScale)));
            er.set(FIX::LastPx(static_cast<double>(last_px) / static_cast<double>(kPriceScale)));
        }
        if (!text.empty())
        {
            er.set(FIX::Text(text));
        }
        sender_.send_to_target(er, sit->second);
    }
    void FixGateway::send_venue_new_order(const ParentOrder &parent,
                                          ChildOrderId child_id,
                                          const std::string &venue_id,
                                          Qty slice_qty)
    {
        auto sit = active_sessions_.find(venue_id);
        if (sit == active_sessions_.end())
            return;
        FIX44::NewOrderSingle nos;
        nos.set(FIX::ClOrdID(std::to_string(child_id)));
        nos.set(FIX::Symbol(parent.symbol));
        nos.set(FIX::Side(parent.side == Side::Buy ? FIX::Side_BUY : FIX::Side_SELL));
        nos.set(FIX::TransactTime());
        nos.set(FIX::OrderQty(static_cast<double>(slice_qty) / static_cast<double>(kQtyScale)));
        if (parent.ord_type == OrderType::Limit)
        {
            nos.set(FIX::OrdType(FIX::OrdType_LIMIT));
            nos.set(FIX::Price(static_cast<double>(parent.limit_price) / static_cast<double>(kPriceScale)));
        }
        else
        {
            nos.set(FIX::OrdType(FIX::OrdType_MARKET));
        }
        sender_.send_to_target(nos, sit->second);
    }
} // namespace eq