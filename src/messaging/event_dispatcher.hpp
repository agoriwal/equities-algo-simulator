#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

#include "common/events.hpp"

namespace eq
{

    using EventConsumer = std::function<void(const Event &)>;

    class EventDispatcher
    {
    public:
        explicit EventDispatcher(std::size_t max_queue_size = 65'536);
        ~EventDispatcher();

        EventDispatcher(const EventDispatcher &) = delete;
        EventDispatcher &operator=(const EventDispatcher &) = delete;

        // Register downstream consumers (e.g., Kafka publisher, Redis state store) before start()
        void add_consumer(EventConsumer consumer);

        void start();
        void stop();

        // Hot-path enqueue: non-blocking; drops and increments counter if queue is full
        bool enqueue(const Event &ev);

        std::uint64_t dropped_events() const noexcept
        {
            return dropped_events_.load(std::memory_order_relaxed);
        }
        std::uint64_t consumer_errors() const noexcept
        {
            return consumer_errors_.load(std::memory_order_relaxed);
        }
        std::uint64_t published_events() const noexcept
        {
            return published_events_.load(std::memory_order_relaxed);
        }

    private:
        void worker_loop();

        const std::size_t max_queue_size_;
        std::vector<EventConsumer> consumers_;

        mutable std::mutex mutex_;
        std::condition_variable cv_;
        std::deque<Event> queue_;
        bool running_{false};
        std::thread worker_;

        std::atomic<std::uint64_t> dropped_events_{0};
        std::atomic<std::uint64_t> consumer_errors_{0};
        std::atomic<std::uint64_t> published_events_{0};
    };

}