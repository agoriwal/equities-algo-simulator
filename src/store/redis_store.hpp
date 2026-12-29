#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include <hiredis/hiredis.h>

#include "common/events.hpp"

namespace eq
{

    class RedisStateStore
    {
    public:
        RedisStateStore(std::string host = "127.0.0.1", int port = 6379, int ttl_seconds = 3600);
        ~RedisStateStore();

        RedisStateStore(const RedisStateStore &) = delete;
        RedisStateStore &operator=(const RedisStateStore &) = delete;

        // Applies an Event to live Redis hashes (order:{id}, order:{id}:slices, slice:{cid})
        void apply(const Event &ev);

        bool is_connected() const noexcept { return ctx_ != nullptr && ctx_->err == 0; }

    private:
        bool connect();
        void disconnect();
        bool exec_argv(const std::vector<std::string> &args);

        std::string host_;
        int port_;
        int ttl_seconds_;
        redisContext *ctx_{nullptr};
    };

}