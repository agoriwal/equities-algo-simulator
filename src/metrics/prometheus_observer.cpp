#include "metrics/prometheus_observer.hpp"

namespace eq
{

    PrometheusObserver::PrometheusObserver(const std::string &bind_addr)
        : registry_(std::make_shared<prometheus::Registry>()),
          msg_latency_family_(prometheus::BuildHistogram()
                                  .Name("algo_message_processing_seconds")
                                  .Help("Time spent processing inbound FIX messages")
                                  .Register(*registry_)),
          orders_accepted_(prometheus::BuildCounter()
                               .Name("algo_orders_accepted_total")
                               .Help("Total parent orders accepted")
                               .Register(*registry_)
                               .Add({})),
          child_routed_family_(prometheus::BuildCounter()
                                   .Name("algo_child_slices_routed_total")
                                   .Help("Total child slices routed to venues")
                                   .Register(*registry_)),
          partial_fills_(prometheus::BuildCounter()
                             .Name("algo_partial_fills_total")
                             .Help("Total partial execution reports received")
                             .Register(*registry_)
                             .Add({})),
          full_fills_(prometheus::BuildCounter()
                          .Name("algo_orders_filled_total")
                          .Help("Total parent orders completely filled")
                          .Register(*registry_)
                          .Add({})),
          orders_cancelled_(prometheus::BuildCounter()
                                .Name("algo_orders_cancelled_total")
                                .Help("Total parent orders cancelled")
                                .Register(*registry_)
                                .Add({})),
          orders_expired_(prometheus::BuildCounter()
                              .Name("algo_orders_expired_total")
                              .Help("Total parent orders expired")
                              .Register(*registry_)
                              .Add({})),
          rejects_family_(prometheus::BuildCounter()
                              .Name("algo_rejects_total")
                              .Help("Total rejected messages by reason")
                              .Register(*registry_)),
          venues_online_(prometheus::BuildGauge()
                             .Name("algo_venues_online")
                             .Help("Current number of connected venue FIX sessions")
                             .Register(*registry_)
                             .Add({})),
          open_orders_(prometheus::BuildGauge()
                           .Name("algo_open_orders")
                           .Help("Current number of active parent orders in engine")
                           .Register(*registry_)
                           .Add({})),
          dispatcher_dropped_(prometheus::BuildGauge()
                                  .Name("algo_dispatcher_dropped_events_total")
                                  .Help("Events dropped due to bounded queue overflow")
                                  .Register(*registry_)
                                  .Add({})),
          dispatcher_errors_(prometheus::BuildGauge()
                                 .Name("algo_dispatcher_consumer_errors_total")
                                 .Help("Errors thrown by async event consumers")
                                 .Register(*registry_)
                                 .Add({})),
          kafka_failures_(prometheus::BuildGauge()
                              .Name("algo_kafka_delivery_failures_total")
                              .Help("Kafka broker delivery failures")
                              .Register(*registry_)
                              .Add({}))
    {
        if (!bind_addr.empty())
        {
            exposer_ = std::make_unique<prometheus::Exposer>(bind_addr);
            exposer_->RegisterCollectable(registry_);
        }
    }

    void PrometheusObserver::on_message_processed(const std::string &msg_type, double duration_sec)
    {
        static const prometheus::Histogram::BucketBoundaries buckets{
            0.00005, 0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.05, 0.1};
        msg_latency_family_.Add({{"msg_type", msg_type}}, buckets).Observe(duration_sec);
    }

    void PrometheusObserver::on_order_accepted() { orders_accepted_.Increment(); }

    void PrometheusObserver::on_child_routed(const std::string &venue_id)
    {
        child_routed_family_.Add({{"venue", venue_id}}).Increment();
    }

    void PrometheusObserver::on_execution(bool is_final)
    {
        if (is_final)
        {
            full_fills_.Increment();
        }
        else
        {
            partial_fills_.Increment();
        }
    }

    void PrometheusObserver::on_order_cancelled() { orders_cancelled_.Increment(); }

    void PrometheusObserver::on_order_expired() { orders_expired_.Increment(); }

    void PrometheusObserver::on_reject(const std::string &reason)
    {
        rejects_family_.Add({{"reason", reason}}).Increment();
    }

    void PrometheusObserver::on_venues_online_changed(std::size_t count)
    {
        venues_online_.Set(static_cast<double>(count));
    }

    void PrometheusObserver::on_open_orders_changed(std::size_t count)
    {
        open_orders_.Set(static_cast<double>(count));
    }

    void PrometheusObserver::set_dispatcher_metrics(std::uint64_t dropped, std::uint64_t errors)
    {
        dispatcher_dropped_.Set(static_cast<double>(dropped));
        dispatcher_errors_.Set(static_cast<double>(errors));
    }

    void PrometheusObserver::set_kafka_delivery_failures(std::uint64_t failures)
    {
        kafka_failures_.Set(static_cast<double>(failures));
    }

}