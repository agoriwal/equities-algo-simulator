#include "messaging/event_dispatcher.hpp"

#include <utility>

namespace eq
{

    EventDispatcher::EventDispatcher(std::size_t max_queue_size)
        : max_queue_size_(max_queue_size > 0 ? max_queue_size : 1) {}

    EventDispatcher::~EventDispatcher() { stop(); }

    void EventDispatcher::add_consumer(EventConsumer consumer)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        consumers_.push_back(std::move(consumer));
    }

    void EventDispatcher::start()
    {
        std::lock_guard<std::mutex> lock(mutex_);
        if (running_)
            return;
        running_ = true;
        worker_ = std::thread(&EventDispatcher::worker_loop, this);
    }

    void EventDispatcher::stop()
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (!running_)
                return;
            running_ = false;
        }
        cv_.notify_all();
        if (worker_.joinable())
        {
            worker_.join();
        }
    }

    bool EventDispatcher::enqueue(const Event &ev)
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            if (queue_.size() >= max_queue_size_)
            {
                dropped_events_.fetch_add(1, std::memory_order_relaxed);
                return false;
            }
            queue_.push_back(ev);
        }
        cv_.notify_one();
        return true;
    }

    void EventDispatcher::worker_loop()
    {
        while (true)
        {
            Event ev;
            {
                std::unique_lock<std::mutex> lock(mutex_);
                cv_.wait(lock, [this]()
                         { return !queue_.empty() || !running_; });
                if (queue_.empty() && !running_)
                {
                    break;
                }
                ev = std::move(queue_.front());
                queue_.pop_front();
            }

            for (const auto &consumer : consumers_)
            {
                try
                {
                    consumer(ev);
                }
                catch (...)
                {
                    consumer_errors_.fetch_add(1, std::memory_order_relaxed);
                }
            }
            published_events_.fetch_add(1, std::memory_order_relaxed);
        }
    }

}