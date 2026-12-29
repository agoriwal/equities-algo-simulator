#include "messaging/event_codec.hpp"

#include <nlohmann/json.hpp>
#include <type_traits>

namespace eq
{

    namespace
    {

        using json = nlohmann::json;

        const char *side_to_str(Side s) { return (s == Side::Buy) ? "BUY" : "SELL"; }
        Side str_to_side(const std::string &s) { return (s == "SELL") ? Side::Sell : Side::Buy; }

        const char *ord_type_to_str(OrderType t) { return (t == OrderType::Market) ? "MARKET" : "LIMIT"; }
        OrderType str_to_ord_type(const std::string &s)
        {
            return (s == "MARKET") ? OrderType::Market : OrderType::Limit;
        }

        const char *tif_to_str(TimeInForce t) { return (t == TimeInForce::IOC) ? "IOC" : "DAY"; }
        TimeInForce str_to_tif(const std::string &s)
        {
            return (s == "IOC") ? TimeInForce::IOC : TimeInForce::Day;
        }

        const char *strategy_to_str(AlgoStrategy a)
        {
            switch (a)
            {
            case AlgoStrategy::Direct:
                return "DIRECT";
            case AlgoStrategy::SOR:
                return "SOR";
            case AlgoStrategy::TWAP:
                return "TWAP";
            }
            return "SOR";
        }

        AlgoStrategy str_to_strategy(const std::string &s)
        {
            if (s == "DIRECT")
                return AlgoStrategy::Direct;
            if (s == "TWAP")
                return AlgoStrategy::TWAP;
            return AlgoStrategy::SOR;
        }

    } // namespace

    OrderId event_order_id(const Event &ev) noexcept
    {
        return std::visit([](const auto &p) noexcept -> OrderId
                          { return p.order_id; }, ev.payload);
    }

    std::string serialize_event(const Event &ev)
    {
        json j;
        j["seq"] = ev.seq;
        j["ts"] = ev.ts;

        std::visit(
            [&j](const auto &p)
            {
                using T = std::decay_t<decltype(p)>;
                j["order_id"] = p.order_id;

                if constexpr (std::is_same_v<T, OrderAccepted>)
                {
                    j["type"] = "ORDER_ACCEPTED";
                    j["client_id"] = p.client_id;
                    j["cl_ord_id"] = p.cl_ord_id;
                    j["symbol"] = p.symbol;
                    j["side"] = side_to_str(p.side);
                    j["ord_type"] = ord_type_to_str(p.ord_type);
                    j["tif"] = tif_to_str(p.tif);
                    j["strategy"] = strategy_to_str(p.strategy);
                    j["price"] = p.price;
                    j["qty"] = p.qty;
                    j["expires_at"] = p.expires_at;
                }
                else if constexpr (std::is_same_v<T, ChildRouted>)
                {
                    j["type"] = "CHILD_ROUTED";
                    j["child_order_id"] = p.child_order_id;
                    j["venue_id"] = p.venue_id;
                    j["price"] = p.price;
                    j["qty"] = p.qty;
                }
                else if constexpr (std::is_same_v<T, SliceCancelled>)
                {
                    j["type"] = "SLICE_CANCELLED";
                    j["child_order_id"] = p.child_order_id;
                    j["venue_id"] = p.venue_id;
                    j["cancelled_qty"] = p.cancelled_qty;
                }
                else if constexpr (std::is_same_v<T, SliceReplaced>)
                {
                    j["type"] = "SLICE_REPLACED";
                    j["child_order_id"] = p.child_order_id;
                    j["venue_id"] = p.venue_id;
                    j["replaced_by"] = p.replaced_by;
                }
                else if constexpr (std::is_same_v<T, OrderExecuted>)
                {
                    j["type"] = "ORDER_EXECUTED";
                    j["child_order_id"] = p.child_order_id;
                    j["venue_id"] = p.venue_id;
                    j["price"] = p.price;
                    j["fill_qty"] = p.fill_qty;
                    j["cum_qty"] = p.cum_qty;
                    j["leaves_qty"] = p.leaves_qty;
                    j["is_final"] = p.is_final;
                }
                else if constexpr (std::is_same_v<T, OrderExpired>)
                {
                    j["type"] = "ORDER_EXPIRED";
                    j["leaves_qty"] = p.leaves_qty;
                }
                else if constexpr (std::is_same_v<T, OrderCancelled>)
                {
                    j["type"] = "ORDER_CANCELLED";
                    j["leaves_qty"] = p.leaves_qty;
                }
            },
            ev.payload);

        return j.dump();
    }

    std::optional<Event> deserialize_event(std::string_view json_str)
    {
        try
        {
            const json j = json::parse(json_str);
            if (!j.is_object() || !j.contains("type") || !j.contains("order_id"))
            {
                return std::nullopt;
            }

            Event ev;
            ev.seq = j.value("seq", 0ULL);
            ev.ts = j.value("ts", 0LL);

            const std::string type = j.at("type").get<std::string>();
            const OrderId order_id = j.at("order_id").get<OrderId>();

            if (type == "ORDER_ACCEPTED")
            {
                ev.payload = OrderAccepted{
                    .order_id = order_id,
                    .client_id = j.at("client_id").get<std::string>(),
                    .cl_ord_id = j.value("cl_ord_id", ""),
                    .symbol = j.at("symbol").get<std::string>(),
                    .side = str_to_side(j.at("side").get<std::string>()),
                    .ord_type = str_to_ord_type(j.at("ord_type").get<std::string>()),
                    .tif = str_to_tif(j.value("tif", "DAY")),
                    .strategy = str_to_strategy(j.value("strategy", "SOR")),
                    .price = j.value("price", 0LL),
                    .qty = j.at("qty").get<Qty>(),
                    .expires_at = j.value("expires_at", 0LL),
                };
            }
            else if (type == "CHILD_ROUTED")
            {
                ev.payload = ChildRouted{
                    .order_id = order_id,
                    .child_order_id = j.at("child_order_id").get<ChildOrderId>(),
                    .venue_id = j.at("venue_id").get<std::string>(),
                    .price = j.value("price", 0LL),
                    .qty = j.at("qty").get<Qty>(),
                };
            }
            else if (type == "SLICE_CANCELLED")
            {
                ev.payload = SliceCancelled{
                    .order_id = order_id,
                    .child_order_id = j.at("child_order_id").get<ChildOrderId>(),
                    .venue_id = j.at("venue_id").get<std::string>(),
                    .cancelled_qty = j.at("cancelled_qty").get<Qty>(),
                };
            }
            else if (type == "SLICE_REPLACED")
            {
                ev.payload = SliceReplaced{
                    .order_id = order_id,
                    .child_order_id = j.at("child_order_id").get<ChildOrderId>(),
                    .venue_id = j.at("venue_id").get<std::string>(),
                    .replaced_by = j.at("replaced_by").get<ChildOrderId>(),
                };
            }
            else if (type == "ORDER_EXECUTED")
            {
                ev.payload = OrderExecuted{
                    .order_id = order_id,
                    .child_order_id = j.at("child_order_id").get<ChildOrderId>(),
                    .venue_id = j.at("venue_id").get<std::string>(),
                    .price = j.at("price").get<Price>(),
                    .fill_qty = j.at("fill_qty").get<Qty>(),
                    .cum_qty = j.at("cum_qty").get<Qty>(),
                    .leaves_qty = j.at("leaves_qty").get<Qty>(),
                    .is_final = j.at("is_final").get<bool>(),
                };
            }
            else if (type == "ORDER_EXPIRED")
            {
                ev.payload = OrderExpired{
                    .order_id = order_id,
                    .leaves_qty = j.at("leaves_qty").get<Qty>(),
                };
            }
            else if (type == "ORDER_CANCELLED")
            {
                ev.payload = OrderCancelled{
                    .order_id = order_id,
                    .leaves_qty = j.at("leaves_qty").get<Qty>(),
                };
            }
            else
            {
                return std::nullopt;
            }

            return ev;
        }
        catch (...)
        {
            return std::nullopt;
        }
    }

}