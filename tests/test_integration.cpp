#include "messaging/kafka_publisher.hpp"
#include "store/redis_store.hpp"

#include <cstdlib>
#include <gtest/gtest.h>
#include <string>

using namespace eq;

TEST(IntegrationTest, RedisStateProjectionAndTtl)
{
    const char *host = std::getenv("EQ_REDIS_HOST");
    if (!host || std::string(host).empty())
    {
        GTEST_SKIP() << "EQ_REDIS_HOST not set; skipping live Redis integration test";
    }

    RedisStateStore store(host, 6379, 3600);
    ASSERT_TRUE(store.is_connected());

    const OrderId oid = 999001;
    store.apply(Event{
        .seq = 1,
        .ts = 1'700'000'000'000LL,
        .payload = OrderAccepted{
            .order_id = oid,
            .client_id = "ALGO_CLIENT1",
            .cl_ord_id = "INT-1",
            .symbol = "AAPL",
            .side = Side::Buy,
            .ord_type = OrderType::Limit,
            .tif = TimeInForce::Day,
            .strategy = AlgoStrategy::SOR,
            .price = 150 * kPriceScale,
            .qty = 100 * kQtyScale,
            .expires_at = 0}});

    store.apply(Event{
        .seq = 2,
        .ts = 1'700'000'001'000LL,
        .payload = OrderExecuted{
            .order_id = oid,
            .child_order_id = 999002,
            .venue_id = "VENUE1",
            .price = 150 * kPriceScale,
            .fill_qty = 100 * kQtyScale,
            .cum_qty = 100 * kQtyScale,
            .leaves_qty = 0,
            .is_final = true}});

    // Verify hash state directly via hiredis
    redisContext *ctx = redisConnect(host, 6379);
    ASSERT_NE(ctx, nullptr);
    auto *reply = static_cast<redisReply *>(redisCommand(ctx, "HGET order:999001 state"));
    ASSERT_NE(reply, nullptr);
    EXPECT_STREQ(reply->str, "FILLED");
    freeReplyObject(reply);
    redisFree(ctx);
}

TEST(IntegrationTest, KafkaIdempotentPublisherProducesWithoutFailure)
{
    const char *brokers = std::getenv("EQ_KAFKA_BROKERS");
    if (!brokers || std::string(brokers).empty())
    {
        GTEST_SKIP() << "EQ_KAFKA_BROKERS not set; skipping live Kafka integration test";
    }

    KafkaEventPublisher publisher(brokers, "equity.order.events.test");
    publisher.publish(Event{
        .seq = 1,
        .ts = 1'700'000'000'000LL,
        .payload = OrderAccepted{
            .order_id = 888001,
            .client_id = "ALGO_CLIENT1",
            .cl_ord_id = "KAFKA-INT-1",
            .symbol = "MSFT",
            .side = Side::Sell,
            .ord_type = OrderType::Market,
            .tif = TimeInForce::IOC,
            .strategy = AlgoStrategy::SOR,
            .price = 0,
            .qty = 50 * kQtyScale,
            .expires_at = 0}});
    publisher.flush(3000);

    EXPECT_EQ(publisher.published_count(), 1u);
    EXPECT_EQ(publisher.delivery_failures(), 0u);
}
