#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>

#include <prometheus/counter.h>
#include <prometheus/exposer.h>
#include <prometheus/family.h>
#include <prometheus/gauge.h>
#include <prometheus/histogram.h>
#include <prometheus/registry.h>

#include "fix/gateway_observer.hpp"

namespace eq
{

    class PrometheusObserver : public GatewayObserver
    {
    public:
        // Pass bind_addr = "0.0.0.0:9100" (or empty string to disable HTTP exposer in tests)
        explicit PrometheusObserver(const std::string &bind_addr = "0.0.0.0:9100");

        void on_message_processed(const std::string &msg_type, double duration_sec) override;
        void on_order_accepted() override;
        void on_child_routed(const std::string &venue_id) override;
        void on_execution(bool is_final) override;
        void on_order_cancelled() override;
        void on_order_expired() override;
        void on_reject(const std::string &reason) override;
        void on_venues_online_changed(std::size_t count) override;
        void on_open_orders_changed(std::size_t count) override;

        // Pipeline health gauges updated periodically by the gateway loop
        void set_dispatcher_metrics(std::uint64_t dropped, std::uint64_t errors);
        void set_kafka_delivery_failures(std::uint64_t failures);

        std::shared_ptr<prometheus::Registry> registry() const noexcept { return registry_; }

    private:
        std::shared_ptr<prometheus::Registry> registry_;
        std::unique_ptr<prometheus::Exposer> exposer_;

        prometheus::Family<prometheus::Histogram> &msg_latency_family_;
        prometheus::Counter &orders_accepted_;
        prometheus::Family<prometheus::Counter> &child_routed_family_;
        prometheus::Counter &partial_fills_;
        prometheus::Counter &full_fills_;
        prometheus::Counter &orders_cancelled_;
        prometheus::Counter &orders_expired_;
        prometheus::Family<prometheus::Counter> &rejects_family_;

        prometheus::Gauge &venues_online_;
        prometheus::Gauge &open_orders_;
        prometheus::Gauge &dispatcher_dropped_;
        prometheus::Gauge &dispatcher_errors_;
        prometheus::Gauge &kafka_failures_;
    };

}