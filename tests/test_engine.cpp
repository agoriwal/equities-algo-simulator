#include "engine/order_engine.hpp"

#include <gtest/gtest.h>
#include <variant>
#include <vector>

using namespace eq;

class OrderEngineTest : public ::testing::Test
{
protected:
    std::vector<Event> events;
    OrderEngine engine{
        RiskLimits{
            .max_order_qty = 10'000 * kQtyScale,
            .max_notional = 2'000'000 * kPriceScale,
            .tick_size = 10'000 // $0.01
        },
        [this](const Event &ev)
        { events.push_back(ev); },
        1};
};

TEST_F(OrderEngineTest, MultiVenueSlicingAndPartialToFullFill)
{
    NewOrderRequest req{
        .client_id = "ALGO_CLIENT1",
        .cl_ord_id = "ORD-100",
        .symbol = "AAPL",
        .side = Side::Buy,
        .ord_type = OrderType::Limit,
        .tif = TimeInForce::Day,
        .strategy = AlgoStrategy::SOR,
        .price = 150 * kPriceScale + 250'000, // $150.25
        .qty = 100 * kQtyScale,
        .expires_at = 10'000'000'000LL};

    auto res = engine.submit_order(req, {"VENUE1", "VENUE2"}, 1'000'000'000LL);
    ASSERT_TRUE(res.ok());
    ASSERT_EQ(engine.open_order_count(), 1u);

    // Expect 1 OrderAccepted + 2 ChildRouted events (50 shares each)
    ASSERT_EQ(events.size(), 3u);
    ASSERT_TRUE(std::holds_alternative<OrderAccepted>(events[0].payload));
    ASSERT_TRUE(std::holds_alternative<ChildRouted>(events[1].payload));
    ASSERT_TRUE(std::holds_alternative<ChildRouted>(events[2].payload));

    const auto &slice1 = std::get<ChildRouted>(events[1].payload);
    const auto &slice2 = std::get<ChildRouted>(events[2].payload);
    EXPECT_EQ(slice1.qty, 50 * kQtyScale);
    EXPECT_EQ(slice2.qty, 50 * kQtyScale);

    // 1. Fill 50 shares on VENUE1 -> PartiallyFilled
    auto fill1 = engine.on_venue_fill(slice1.child_order_id, 50 * kQtyScale,
                                      150 * kPriceScale + 200'000, 1'001'000'000LL);
    ASSERT_TRUE(fill1.ok());
    EXPECT_EQ(fill1.value, 50 * kQtyScale); // leaves_qty
    ASSERT_TRUE(std::holds_alternative<OrderExecuted>(events.back().payload));
    const auto &exec1 = std::get<OrderExecuted>(events.back().payload);
    EXPECT_EQ(exec1.cum_qty, 50 * kQtyScale);
    EXPECT_EQ(exec1.leaves_qty, 50 * kQtyScale);
    EXPECT_FALSE(exec1.is_final);

    // 2. Overfill attempt on VENUE2 (60 > 50 leaves) -> Rejected
    auto overfill = engine.on_venue_fill(slice2.child_order_id, 60 * kQtyScale,
                                         150 * kPriceScale + 250'000, 1'002'000'000LL);
    EXPECT_FALSE(overfill.ok());
    EXPECT_EQ(overfill.error, ErrorCode::Overfill);

    // 3. Fill remaining 50 shares on VENUE2 -> Filled, then erase from memory
    auto fill2 = engine.on_venue_fill(slice2.child_order_id, 50 * kQtyScale,
                                      150 * kPriceScale + 250'000, 1'003'000'000LL);
    ASSERT_TRUE(fill2.ok());
    EXPECT_EQ(fill2.value, 0);
    const auto &exec2 = std::get<OrderExecuted>(events.back().payload);
    EXPECT_EQ(exec2.cum_qty, 100 * kQtyScale);
    EXPECT_EQ(exec2.leaves_qty, 0);
    EXPECT_TRUE(exec2.is_final);

    engine.erase(res.value);
    EXPECT_EQ(engine.open_order_count(), 0u);
}

TEST_F(OrderEngineTest, CancelAfterPartialFillAndLateFillRejection)
{
    NewOrderRequest req{
        .client_id = "ALGO_CLIENT1",
        .cl_ord_id = "ORD-200",
        .symbol = "MSFT",
        .side = Side::Sell,
        .ord_type = OrderType::Limit,
        .tif = TimeInForce::IOC,
        .price = 400 * kPriceScale,
        .qty = 100 * kQtyScale,
        .expires_at = 5'000'000'000LL};

    auto res = engine.submit_order(req, {"VENUE1"}, 1'000'000'000LL);
    ASSERT_TRUE(res.ok());
    const ChildOrderId child_id = std::get<ChildRouted>(events[1].payload).child_order_id;

    // Partial fill 30 shares
    ASSERT_TRUE(engine.on_venue_fill(child_id, 30 * kQtyScale, 400 * kPriceScale, 2'000'000'000LL).ok());

    // Unauthorized client cannot cancel
    auto bad_cancel = engine.cancel_order(res.value, "OTHER_CLIENT", 2'500'000'000LL);
    EXPECT_FALSE(bad_cancel.ok());
    EXPECT_EQ(bad_cancel.error, ErrorCode::UnauthorizedClient);

    // Authorized client cancels remaining 70 shares
    auto cancel_res = engine.cancel_order(res.value, "ALGO_CLIENT1", 3'000'000'000LL);
    ASSERT_TRUE(cancel_res.ok());
    EXPECT_EQ(cancel_res.value, 70 * kQtyScale);
    ASSERT_TRUE(std::holds_alternative<OrderCancelled>(events.back().payload));

    // Late fill arriving after cancel must be rejected
    auto late_fill = engine.on_venue_fill(child_id, 70 * kQtyScale, 400 * kPriceScale, 3'100'000'000LL);
    EXPECT_FALSE(late_fill.ok());
    EXPECT_EQ(late_fill.error, ErrorCode::OrderClosed);

    engine.erase(res.value);
    EXPECT_EQ(engine.open_order_count(), 0u);
}

TEST_F(OrderEngineTest, PreTradeRiskChecksAndLimitPriceProtection)
{
    // 1. Sub-penny tick size violation ($100.005)
    NewOrderRequest bad_tick{
        .client_id = "ALGO_CLIENT1",
        .cl_ord_id = "BAD-TICK",
        .symbol = "NVDA",
        .side = Side::Buy,
        .ord_type = OrderType::Limit,
        .price = 100 * kPriceScale + 5'000,
        .qty = 10 * kQtyScale};
    auto r1 = engine.submit_order(bad_tick, {"VENUE1"}, 100);
    EXPECT_FALSE(r1.ok());
    EXPECT_EQ(r1.error, ErrorCode::InvalidTickSize);

    // 2. Max notional exceeded ($250 * 10,000 shares = $2.5M > $2.0M limit)
    NewOrderRequest big_notional{
        .client_id = "ALGO_CLIENT1",
        .cl_ord_id = "BIG-NOTIONAL",
        .symbol = "NVDA",
        .side = Side::Buy,
        .ord_type = OrderType::Limit,
        .price = 250 * kPriceScale,
        .qty = 10'000 * kQtyScale};
    auto r2 = engine.submit_order(big_notional, {"VENUE1"}, 100);
    EXPECT_FALSE(r2.ok());
    EXPECT_EQ(r2.error, ErrorCode::RiskLimitExceeded);

    // 3. Venue fill worse than Buy Limit price must be rejected
    NewOrderRequest valid_buy{
        .client_id = "ALGO_CLIENT1",
        .cl_ord_id = "BUY-1",
        .symbol = "NVDA",
        .side = Side::Buy,
        .ord_type = OrderType::Limit,
        .price = 120 * kPriceScale,
        .qty = 10 * kQtyScale};
    auto r3 = engine.submit_order(valid_buy, {"VENUE1"}, 100);
    ASSERT_TRUE(r3.ok());
    const ChildOrderId cid = std::get<ChildRouted>(events.back().payload).child_order_id;

    auto bad_px_fill = engine.on_venue_fill(cid, 10 * kQtyScale, 121 * kPriceScale, 200);
    EXPECT_FALSE(bad_px_fill.ok());
    EXPECT_EQ(bad_px_fill.error, ErrorCode::PriceViolation);
}

TEST_F(OrderEngineTest, ExpirySweepFreesOverdueOrders)
{
    NewOrderRequest exp_req{
        .client_id = "ALGO_CLIENT1",
        .cl_ord_id = "EXP-1",
        .symbol = "TSLA",
        .side = Side::Buy,
        .ord_type = OrderType::Limit,
        .tif = TimeInForce::IOC,
        .price = 200 * kPriceScale,
        .qty = 25 * kQtyScale,
        .expires_at = 500};

    auto res = engine.submit_order(exp_req, {"VENUE1"}, 100);
    ASSERT_TRUE(res.ok());

    // Before deadline -> 0 expired
    EXPECT_EQ(engine.sweep_expired(499), 0u);
    EXPECT_EQ(engine.open_order_count(), 1u);

    // At deadline -> 1 expired
    EXPECT_EQ(engine.sweep_expired(500), 1u);
    ASSERT_TRUE(std::holds_alternative<OrderExpired>(events.back().payload));
    EXPECT_EQ(std::get<OrderExpired>(events.back().payload).leaves_qty, 25 * kQtyScale);

    engine.erase(res.value);
    EXPECT_EQ(engine.open_order_count(), 0u);
}

TEST_F(OrderEngineTest, KillSwitchAndRateThrottleProtection)
{
    NewOrderRequest req{
        .client_id = "ALGO_CLIENT1",
        .cl_ord_id = "ORD-300",
        .symbol = "AAPL",
        .side = Side::Buy,
        .ord_type = OrderType::Limit,
        .price = 150 * kPriceScale,
        .qty = 10 * kQtyScale};

    // 1. Trip Kill Switch -> New orders rejected with TradingHalted
    engine.set_trading_enabled(false);
    EXPECT_FALSE(engine.is_trading_enabled());
    auto halted = engine.submit_order(req, {"VENUE1"}, 1'000'000'000LL);
    EXPECT_FALSE(halted.ok());
    EXPECT_EQ(halted.error, ErrorCode::TradingHalted);

    // 2. Re-enable trading -> Order succeeds
    engine.set_trading_enabled(true);
    auto ok_res = engine.submit_order(req, {"VENUE1"}, 1'000'000'000LL);
    ASSERT_TRUE(ok_res.ok());

    // 3. Verify 1-second sliding-window throttle with max_orders_per_sec = 2
    OrderEngine throttled_engine{RiskLimits{.max_orders_per_sec = 2}, nullptr, 2};
    EXPECT_TRUE(throttled_engine.submit_order(req, {"VENUE1"}, 2'000'000'000LL).ok());
    EXPECT_TRUE(throttled_engine.submit_order(req, {"VENUE1"}, 2'200'000'000LL).ok());

    // 3rd order within the same 1s window -> ThrottleExceeded
    auto throttled = throttled_engine.submit_order(req, {"VENUE1"}, 2'500'000'000LL);
    EXPECT_FALSE(throttled.ok());
    EXPECT_EQ(throttled.error, ErrorCode::ThrottleExceeded);

    // Once 1s window slides past 2'000'000'000LL (at 3'000'000'001LL) -> Accepted again
    EXPECT_TRUE(throttled_engine.submit_order(req, {"VENUE1"}, 3'000'000'001LL).ok());
}

TEST_F(OrderEngineTest, MarketDataCircuitBreakerRejectsFatFingerPrice)
{
    // Reference price for AAPL = $150.00 (default 500 bps = 5% -> allowed band [$142.50, $157.50])
    engine.update_market_price("AAPL", 150 * kPriceScale);
    EXPECT_EQ(engine.get_market_price("AAPL"), 150 * kPriceScale);

    // Order at $160.00 (+6.67% > 5% band) -> Rejected with PriceBandBreached
    NewOrderRequest fat_finger{
        .client_id = "ALGO_CLIENT1",
        .cl_ord_id = "ORD-CB-1",
        .symbol = "AAPL",
        .side = Side::Buy,
        .ord_type = OrderType::Limit,
        .price = 160 * kPriceScale,
        .qty = 10 * kQtyScale};
    auto bad_res = engine.submit_order(fat_finger, {"VENUE1"}, 1'000'000'000LL);
    EXPECT_FALSE(bad_res.ok());
    EXPECT_EQ(bad_res.error, ErrorCode::PriceBandBreached);

    // Order at $155.00 (+3.33% within 5% band) -> Accepted
    fat_finger.cl_ord_id = "ORD-CB-2";
    fat_finger.price = 155 * kPriceScale;
    EXPECT_TRUE(engine.submit_order(fat_finger, {"VENUE1"}, 1'000'000'000LL).ok());
}
