#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>
#include <thread>

#include <quickfix/FileLog.h>
#include <quickfix/NullStore.h>
#include <quickfix/Session.h>
#include <quickfix/SessionSettings.h>
#include <quickfix/SocketAcceptor.h>

#include "engine/order_engine.hpp"
#include "fix/fix_gateway.hpp"
#include "messaging/event_dispatcher.hpp"
#include "messaging/kafka_publisher.hpp"
#include "metrics/prometheus_observer.hpp"
#include "store/redis_store.hpp"

namespace
{

    std::atomic<bool> g_shutdown{false};

    void signal_handler(int) { g_shutdown.store(true, std::memory_order_relaxed); }

    class LiveQuickFixSender : public eq::FixSender
    {
    public:
        bool send_to_target(FIX::Message &msg, const FIX::SessionID &session_id) override
        {
            return FIX::Session::sendToTarget(msg, session_id);
        }
    };

} // namespace

int main(int argc, char *argv[])
{
    if (argc < 2)
    {
        std::cerr << "Usage: " << argv[0]
                  << " <gateway.cfg> [kafka_brokers|none] [redis_host[:port]|none] [metrics_port|0]\n";
        return 1;
    }

    const std::string cfg_path = argv[1];
    const std::string kafka_arg = (argc >= 3) ? argv[2] : "none";
    const std::string redis_arg = (argc >= 4) ? argv[3] : "none";
    const int metrics_port = (argc >= 5) ? std::stoi(argv[4]) : 9100;

    std::signal(SIGINT, signal_handler);
    std::signal(SIGTERM, signal_handler);

    try
    {
        const std::string bind_addr =
            (metrics_port > 0) ? ("0.0.0.0:" + std::to_string(metrics_port)) : "";
        eq::PrometheusObserver observer(bind_addr);

        eq::EventDispatcher dispatcher(65'536);

        std::unique_ptr<eq::KafkaEventPublisher> kafka_pub;
        if (kafka_arg != "none" && !kafka_arg.empty())
        {
            kafka_pub = std::make_unique<eq::KafkaEventPublisher>(kafka_arg, "equity.order.events");
            dispatcher.add_consumer([&kafka_pub](const eq::Event &ev)
                                    { kafka_pub->publish(ev); });
            std::cout << "[algo_gateway] Kafka enabled: " << kafka_arg << "\n";
        }

        std::unique_ptr<eq::RedisStateStore> redis_store;
        if (redis_arg != "none" && !redis_arg.empty())
        {
            std::string host = redis_arg;
            int port = 6379;
            if (const auto pos = redis_arg.find(':'); pos != std::string::npos)
            {
                host = redis_arg.substr(0, pos);
                port = std::stoi(redis_arg.substr(pos + 1));
            }
            redis_store = std::make_unique<eq::RedisStateStore>(host, port, 3600);
            dispatcher.add_consumer([&redis_store](const eq::Event &ev)
                                    { redis_store->apply(ev); });
            std::cout << "[algo_gateway] Redis enabled: " << host << ":" << port << "\n";
        }

        dispatcher.start();

        // Seed epoch from current steady_clock seconds so IDs never collide across restarts
        const auto epoch_seed = static_cast<std::uint64_t>(
            std::chrono::duration_cast<std::chrono::seconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count());

        eq::OrderEngine engine(
            eq::RiskLimits{},
            [&dispatcher](const eq::Event &ev)
            { dispatcher.enqueue(ev); },
            epoch_seed);

        LiveQuickFixSender sender;
        eq::FixGateway gateway(engine, sender, observer);

        FIX::SessionSettings settings(cfg_path);
        for (const auto &session_id : settings.getSessions())
        {
            const FIX::Dictionary &dict = settings.get(session_id);
            const std::string role = dict.has("Role") ? dict.getString("Role") : "";
            const std::string target = session_id.getTargetCompID().getValue();
            if (role == "CLIENT")
            {
                gateway.register_session_role(target, eq::SessionRole::Client);
            }
            else if (role == "VENUE")
            {
                gateway.register_session_role(target, eq::SessionRole::Venue);
            }
        }

        FIX::MemoryStoreFactory store_factory;
        FIX::FileLogFactory log_factory(settings);
        FIX::SocketAcceptor acceptor(gateway, store_factory, settings, log_factory);

        acceptor.start();
        std::cout << "[algo_gateway] FIX 4.4 acceptor started using " << cfg_path << "\n";

        while (!g_shutdown.load(std::memory_order_relaxed))
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            gateway.on_timer_tick();
            observer.set_dispatcher_metrics(dispatcher.dropped_events(), dispatcher.consumer_errors());
            if (kafka_pub)
            {
                kafka_pub->poll(0);
                observer.set_kafka_delivery_failures(kafka_pub->delivery_failures());
            }
        }

        std::cout << "\n[algo_gateway] Shutting down...\n";
        acceptor.stop();
        dispatcher.stop();
        if (kafka_pub)
        {
            kafka_pub->flush(2000);
        }
    }
    catch (const std::exception &e)
    {
        std::cerr << "[algo_gateway] Fatal error: " << e.what() << "\n";
        return 1;
    }

    return 0;
}
