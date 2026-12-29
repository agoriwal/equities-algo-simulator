#include "messaging/kafka_publisher.hpp"

#include <stdexcept>

#include "messaging/event_codec.hpp"

namespace eq
{

    void KafkaEventPublisher::DeliveryReportCb::dr_cb(RdKafka::Message &message)
    {
        if (message.err() != RdKafka::ERR_NO_ERROR)
        {
            failures_.fetch_add(1, std::memory_order_relaxed);
        }
    }

    KafkaEventPublisher::KafkaEventPublisher(const std::string &brokers, std::string topic)
        : topic_(std::move(topic)), dr_cb_(delivery_failures_)
    {
        std::string errstr;
        std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));

        auto set_conf = [&](const std::string &key, const std::string &val)
        {
            if (conf->set(key, val, errstr) != RdKafka::Conf::CONF_OK)
            {
                throw std::runtime_error("Kafka config error (" + key + "): " + errstr);
            }
        };

        set_conf("bootstrap.servers", brokers);
        set_conf("enable.idempotence", "true");
        set_conf("linger.ms", "1");
        set_conf("acks", "all");

        if (conf->set("dr_cb", &dr_cb_, errstr) != RdKafka::Conf::CONF_OK)
        {
            throw std::runtime_error("Kafka dr_cb error: " + errstr);
        }

        producer_.reset(RdKafka::Producer::create(conf.get(), errstr));
        if (!producer_)
        {
            throw std::runtime_error("Failed to create Kafka producer: " + errstr);
        }
    }

    KafkaEventPublisher::~KafkaEventPublisher()
    {
        if (producer_)
        {
            producer_->flush(2000);
        }
    }

    void KafkaEventPublisher::publish(const Event &ev)
    {
        const std::string key = std::to_string(event_order_id(ev));
        const std::string payload = serialize_event(ev);

        RdKafka::ErrorCode resp = producer_->produce(
            topic_,
            RdKafka::Topic::PARTITION_UA,
            RdKafka::Producer::RK_MSG_COPY,
            const_cast<char *>(payload.data()),
            payload.size(),
            key.data(),
            key.size(),
            0,
            nullptr);

        if (resp != RdKafka::ERR_NO_ERROR)
        {
            delivery_failures_.fetch_add(1, std::memory_order_relaxed);
        }
        else
        {
            published_count_.fetch_add(1, std::memory_order_relaxed);
        }
        producer_->poll(0);
    }

    void KafkaEventPublisher::poll(int timeout_ms)
    {
        if (producer_)
        {
            producer_->poll(timeout_ms);
        }
    }

    void KafkaEventPublisher::flush(int timeout_ms)
    {
        if (producer_)
        {
            producer_->flush(timeout_ms);
        }
    }

}