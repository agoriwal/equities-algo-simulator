#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

#include <quickfix/Message.h>
#include <quickfix/SessionID.h>

#include "common/types.hpp"

namespace eq {
    // Abstract sender so unit tests can capture outbound FIX messages without sockets
    class FixSender {
    public:
        virtual ~FixSender() = default;
        virtual bool send_to_target(FIX::Message& msg, const FIX::SessionID& session_id) = 0;
    };

    // Abstract observer so FIX logic stays free of prometheus-cpp headers
    class GatewayObserver {
    public:
        virtual ~GatewayObserver() = default;
        virtual void on_message_processed(const std::string& msg_type, double duration_sec) {}
        virtual void on_order_accepted() {}
        virtual void on_child_routed(const std::string& venue_id) {}
        virtual void on_execution(bool is_final) {}
        virtual void on_order_cancelled() {}
        virtual void on_order_expired() {}
        virtual void on_reject(const std::string& reason) {}
        virtual void on_venues_online_changed(std::size_t count) {}
        virtual void on_open_orders_changed(std::size_t count) {}
    };

    inline GatewayObserver& null_observer() {
        static GatewayObserver instance;
        return instance;
    }

} // namespace eq