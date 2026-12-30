#include "messaging/event_codec.hpp"
#include "messaging/event_dispatcher.hpp"

#include <atomic>
#include <chrono>
#include <gtest/gtest.h>
#include <stdexcept>
#include <thread>

using namespace eq;

TEST(EventCodecTest, RoundTripsOrderAcceptedAndExecutedPayloads)
{
  Event accepted_ev{
      .seq = 1,
      .ts = 1'700'000'000'000LL,
      .payload = OrderAccepted{
          .order_id = 42,
          .client_id = "ALGO_CLIENT1",
          .cl_ord_id = "CL-42",
          .symbol = "AAPL",
          .side = Side::Buy,
          .ord_type = OrderType::Limit,
          .tif = TimeInForce::IOC,
          .strategy = AlgoStrategy::SOR,
          .price = 150 * kPriceScale,
          .qty = 100 * kQtyScale,
          .expires_at = 1'700'002'000'000LL}};

  EXPECT_EQ(event_order_id(accepted_ev), 42u);
  const std::string json_str = serialize_event(accepted_ev);
  auto decoded = deserialize_event(json_str);
  ASSERT_TRUE(decoded.has_value());
  EXPECT_EQ(decoded->seq, 1u);
  EXPECT_EQ(decoded->ts, 1'700'000'000'000LL);
  ASSERT_TRUE(std::holds_alternative<OrderAccepted>(decoded->payload));
  EXPECT_EQ(std::get<OrderAccepted>(decoded->payload).symbol, "AAPL");

  // Malformed JSON or unknown event type returns std::nullopt
  EXPECT_FALSE(deserialize_event("{bad json").has_value());
  EXPECT_FALSE(deserialize_event(R"({"type":"UNKNOWN","order_id":1})").has_value());
}

TEST(EventDispatcherTest, DropsOnOverflowAndIsolatesThrowingConsumers)
{
  EventDispatcher bounded_disp(2);
  Event ev{.seq = 1, .ts = 100, .payload = OrderCancelled{.order_id = 10, .leaves_qty = 0}};

  EXPECT_TRUE(bounded_disp.enqueue(ev));
  EXPECT_TRUE(bounded_disp.enqueue(ev));
  EXPECT_FALSE(bounded_disp.enqueue(ev));
  EXPECT_EQ(bounded_disp.dropped_events(), 1u);

  std::atomic<int> healthy_count{0};
  bounded_disp.add_consumer([](const Event &)
                            { throw std::runtime_error("simulated failure"); });
  bounded_disp.add_consumer([&healthy_count](const Event &)
                            { healthy_count.fetch_add(1); });

  bounded_disp.start();
  for (int i = 0; i < 30 && bounded_disp.published_events() < 2; ++i)
  {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  bounded_disp.stop();

  EXPECT_EQ(bounded_disp.published_events(), 2u);
  EXPECT_EQ(bounded_disp.consumer_errors(), 2u);
  EXPECT_EQ(healthy_count.load(), 2);
}