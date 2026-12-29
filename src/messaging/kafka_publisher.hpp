#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

#include <librdkafka/rdkafkacpp.h>

#include "common/events.hpp"

namespace eq
{

    class KafkaEventPublisher
    {
    public:
        KafkaEventPublisher(const std::string &brokers, std::string topic = "equity.order.events");
        ~KafkaEventPublisher();

        KafkaEventPublisher(const KafkaEventPublisher &) = delete;
        KafkaEventPublisher &operator=(const KafkaEventPublisher &) = delete;

        // Serializes event to JSON and produces to Kafka keyed by order_id
        void publish(const Event &ev);

        // Polls delivery reports and flushes queued messages
        void poll(int timeout_ms = 0);
        void flush(int timeout_ms = 3000);

        std::uint64_t delivery_failures() const noexcept
        {
            return delivery_failures_.load(std::memory_order_relaxed);
        }
        std::uint64_t published_count() const noexcept
        {
            return published_count_.load(std::memory_order_relaxed);
        }

    private:
        class DeliveryReportCb : public RdKafka::DeliveryReportCb
        {
        public:
            explicit DeliveryReportCb(std::atomic<std::uint64_t> &failures) : failures_(failures) {}
            void dr_cb(RdKafka::Message &message) override;

        private:
            std::atomic<std::uint64_t> &failures_;
        };

        std::string topic_;
        std::atomic<std::uint64_t> delivery_failures_{0};
        std::atomic<std::uint64_t> published_count_{0};
        DeliveryReportCb dr_cb_;
        std::unique_ptr<RdKafka::Producer> producer_;
    };

}