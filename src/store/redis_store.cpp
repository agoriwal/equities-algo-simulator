#include "store/redis_store.hpp"

#include <stdexcept>
#include <type_traits>

namespace eq
{

    RedisStateStore::RedisStateStore(std::string host, int port, int ttl_seconds)
        : host_(std::move(host)), port_(port), ttl_seconds_(ttl_seconds)
    {
        if (!connect())
        {
            throw std::runtime_error("Failed to connect to Redis at " + host_ + ":" +
                                     std::to_string(port_));
        }
    }

    RedisStateStore::~RedisStateStore() { disconnect(); }

    bool RedisStateStore::connect()
    {
        disconnect();
        timeval timeout{1, 500000}; // 1.5s connect timeout
        ctx_ = redisConnectWithTimeout(host_.c_str(), port_, timeout);
        if (!ctx_ || ctx_->err)
        {
            disconnect();
            return false;
        }
        return true;
    }

    void RedisStateStore::disconnect()
    {
        if (ctx_)
        {
            redisFree(ctx_);
            ctx_ = nullptr;
        }
    }

    bool RedisStateStore::exec_argv(const std::vector<std::string> &args)
    {
        if (args.empty())
            return true;

        std::vector<const char *> argv;
        std::vector<size_t> argvlen;
        argv.reserve(args.size());
        argvlen.reserve(args.size());
        for (const auto &s : args)
        {
            argv.push_back(s.data());
            argvlen.push_back(s.size());
        }

        for (int attempt = 0; attempt < 2; ++attempt)
        {
            if (!ctx_ && !connect())
            {
                return false;
            }
            void *raw_reply = redisCommandArgv(
                ctx_, static_cast<int>(argv.size()), argv.data(), argvlen.data());
            if (raw_reply)
            {
                auto *reply = static_cast<redisReply *>(raw_reply);
                const bool ok = (reply->type != REDIS_REPLY_ERROR);
                freeReplyObject(reply);
                return ok;
            }
            // Connection dropped — reconnect and retry once (safe because HSET/SADD/EXPIRE are idempotent)
            connect();
        }
        return false;
    }

    void RedisStateStore::apply(const Event &ev)
    {
        std::visit(
            [&](const auto &p)
            {
                using T = std::decay_t<decltype(p)>;
                const std::string order_key = "order:" + std::to_string(p.order_id);
                const std::string slices_key = order_key + ":slices";

                if constexpr (std::is_same_v<T, OrderAccepted>)
                {
                    exec_argv({"HSET",
                               order_key,
                               "state",
                               "NEW",
                               "client_id",
                               p.client_id,
                               "cl_ord_id",
                               p.cl_ord_id,
                               "symbol",
                               p.symbol,
                               "side",
                               (p.side == Side::Buy ? "BUY" : "SELL"),
                               "price",
                               std::to_string(p.price),
                               "order_qty",
                               std::to_string(p.qty),
                               "cum_qty",
                               "0",
                               "leaves_qty",
                               std::to_string(p.qty),
                               "expires_at",
                               std::to_string(p.expires_at)});
                }
                else if constexpr (std::is_same_v<T, ChildRouted>)
                {
                    const std::string cid_str = std::to_string(p.child_order_id);
                    const std::string slice_key = "slice:" + cid_str;
                    exec_argv({"SADD", slices_key, cid_str});
                    exec_argv({"HSET",
                               slice_key,
                               "order_id",
                               std::to_string(p.order_id),
                               "venue_id",
                               p.venue_id,
                               "price",
                               std::to_string(p.price),
                               "qty",
                               std::to_string(p.qty),
                               "filled_qty",
                               "0",
                               "status",
                               "ACTIVE"});
                }
                else if constexpr (std::is_same_v<T, SliceCancelled>)
                {
                    const std::string slice_key = "slice:" + std::to_string(p.child_order_id);
                    exec_argv({"HSET", slice_key, "status", "CANCELED"});
                }
                else if constexpr (std::is_same_v<T, SliceReplaced>)
                {
                    const std::string slice_key = "slice:" + std::to_string(p.child_order_id);
                    exec_argv({"HSET",
                               slice_key,
                               "status",
                               "REPLACED",
                               "replaced_by",
                               std::to_string(p.replaced_by)});
                }
                else if constexpr (std::is_same_v<T, OrderExecuted>)
                {
                    const std::string slice_key = "slice:" + std::to_string(p.child_order_id);
                    exec_argv({"HSET",
                               slice_key,
                               "status",
                               (p.is_final ? "FILLED" : "PARTIALLY_FILLED"),
                               "last_px",
                               std::to_string(p.price)});
                    exec_argv({"HSET",
                               order_key,
                               "state",
                               (p.is_final ? "FILLED" : "PARTIALLY_FILLED"),
                               "cum_qty",
                               std::to_string(p.cum_qty),
                               "leaves_qty",
                               std::to_string(p.leaves_qty),
                               "last_px",
                               std::to_string(p.price)});
                    if (p.is_final)
                    {
                        exec_argv({"EXPIRE", order_key, std::to_string(ttl_seconds_)});
                        exec_argv({"EXPIRE", slices_key, std::to_string(ttl_seconds_)});
                    }
                }
                else if constexpr (std::is_same_v<T, OrderExpired>)
                {
                    exec_argv({"HSET",
                               order_key,
                               "state",
                               "EXPIRED",
                               "leaves_qty",
                               std::to_string(p.leaves_qty)});
                    exec_argv({"EXPIRE", order_key, std::to_string(ttl_seconds_)});
                    exec_argv({"EXPIRE", slices_key, std::to_string(ttl_seconds_)});
                }
                else if constexpr (std::is_same_v<T, OrderCancelled>)
                {
                    exec_argv({"HSET",
                               order_key,
                               "state",
                               "CANCELED",
                               "leaves_qty",
                               std::to_string(p.leaves_qty)});
                    exec_argv({"EXPIRE", order_key, std::to_string(ttl_seconds_)});
                    exec_argv({"EXPIRE", slices_key, std::to_string(ttl_seconds_)});
                }
            },
            ev.payload);
    }

}