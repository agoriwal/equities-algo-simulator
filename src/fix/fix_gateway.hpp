#pragma once

#include <cstdint>
#include <functional>
#include <mutex>
#include <set>
#include <string>
#include <unordered_map>
#include <vector>

#include <quickfix/Application.h>
#include <quickfix/MessageCracker.h>
#include <quickfix/fix44/ExecutionReport.h>
#include <quickfix/fix44/NewOrderSingle.h>
#include <quickfix/fix44/OrderCancelRequest.h>

#include "engine/order_engine.hpp"
#include "fix/gateway_observer.hpp"

namespace eq
{

  enum class SessionRole : std::uint8_t
  {
    Unknown,
    Client,
    Venue
  };

  using ClockFn = std::function<TimestampNs()>;

  class FixGateway : public FIX::Application, public FIX::MessageCracker
  {
  public:
    FixGateway(OrderEngine &engine,
               FixSender &sender,
               GatewayObserver &observer = null_observer(),
               ClockFn clock = nullptr);

    void register_session_role(const std::string &target_comp_id, SessionRole role);
    void on_timer_tick();

    // FIX::Application interface
    void onCreate(const FIX::SessionID &session_id) override;
    void onLogon(const FIX::SessionID &session_id) override;
    void onLogout(const FIX::SessionID &session_id) override;
    void toAdmin(FIX::Message &message, const FIX::SessionID &session_id) override;
    void fromAdmin(const FIX::Message &message, const FIX::SessionID &session_id) override;
    void toApp(FIX::Message &message, const FIX::SessionID &session_id) override;
    void fromApp(const FIX::Message &message, const FIX::SessionID &session_id) override;

    // FIX::MessageCracker overrides
    void onMessage(const FIX44::NewOrderSingle &msg, const FIX::SessionID &session_id) override;
    void onMessage(const FIX44::OrderCancelRequest &msg, const FIX::SessionID &session_id) override;
    void onMessage(const FIX44::ExecutionReport &msg, const FIX::SessionID &session_id) override;

  private:
    TimestampNs now_ns() const;
    SessionRole role_for(const FIX::SessionID &session_id) const;
    void send_business_reject(const FIX::Message &ref_msg,
                              const FIX::SessionID &session_id,
                              const std::string &reason);
    void send_client_exec_report(const ParentOrder &order,
                                 char exec_type,
                                 char ord_status,
                                 Qty last_qty,
                                 Price last_px,
                                 const std::string &text = "");
    void send_venue_new_order(const ParentOrder &parent,
                              ChildOrderId child_id,
                              const std::string &venue_id,
                              Qty slice_qty);

    OrderEngine &engine_;
    FixSender &sender_;
    GatewayObserver &observer_;
    ClockFn clock_;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, SessionRole> roles_;
    std::unordered_map<std::string, FIX::SessionID> active_sessions_;
    std::set<std::string> online_venues_;

    // Correlation maps: (client_id + ":" + cl_ord_id) <-> OrderId
    std::unordered_map<std::string, OrderId> cl_ord_to_order_id_;
    std::unordered_map<OrderId, std::string> order_id_to_cl_ord_;
    std::unordered_map<OrderId, std::string> order_id_to_client_;
    std::uint64_t exec_seq_{0};
  };

}