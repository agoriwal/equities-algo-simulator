#include "engine/order_engine.hpp"

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <vector>

using namespace eq;

int main()
{
  constexpr std::size_t kWarmup = 10'000;
  constexpr std::size_t kIterations = 200'000;

  std::vector<ChildOrderId> routed_ids;
  routed_ids.reserve(4);

  OrderEngine engine(
      RiskLimits{.max_orders_per_sec = 0},
      [&routed_ids](const Event &ev)
      {
        if (const auto *r = std::get_if<ChildRouted>(&ev.payload))
        {
          routed_ids.push_back(r->child_order_id);
        }
      },
      1);

  const std::vector<std::string> venues{"VENUE1", "VENUE2", "VENUE3", "VENUE4"};
  NewOrderRequest req{
      .client_id = "BENCH_CLIENT",
      .cl_ord_id = "B-1",
      .symbol = "AAPL",
      .side = Side::Buy,
      .ord_type = OrderType::Limit,
      .tif = TimeInForce::Day,
      .strategy = AlgoStrategy::SOR,
      .price = 150 * kPriceScale,
      .qty = 100 * kQtyScale,
      .expires_at = 0};

  for (std::size_t i = 0; i < kWarmup; ++i)
  {
    routed_ids.clear();
    auto res = engine.submit_order(req, venues, 1'000'000);
    for (ChildOrderId cid : routed_ids)
    {
      engine.on_venue_fill(cid, 25 * kQtyScale, 150 * kPriceScale, 1'000'100);
    }
    engine.erase(res.value);
  }

  std::vector<double> cycle_ns;
  cycle_ns.reserve(kIterations);

  const auto bench_start = std::chrono::steady_clock::now();
  for (std::size_t i = 0; i < kIterations; ++i)
  {
    routed_ids.clear();
    const auto t0 = std::chrono::steady_clock::now();

    auto res = engine.submit_order(req, venues, 2'000'000);
    for (ChildOrderId cid : routed_ids)
    {
      engine.on_venue_fill(cid, 25 * kQtyScale, 150 * kPriceScale, 2'000'100);
    }
    engine.erase(res.value);

    const auto t1 = std::chrono::steady_clock::now();
    cycle_ns.push_back(
        static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count()));
  }
  const auto bench_end = std::chrono::steady_clock::now();

  std::sort(cycle_ns.begin(), cycle_ns.end());
  const double total_sec =
      static_cast<double>(std::chrono::duration_cast<std::chrono::nanoseconds>(bench_end - bench_start).count()) /
      1e9;

  auto pct = [&](double p) -> double
  {
    const std::size_t idx = static_cast<std::size_t>((p / 100.0) * static_cast<double>(cycle_ns.size() - 1));
    return cycle_ns[idx];
  };

  std::printf("Orders (submit + 4-venue slice + 4 fills + erase): %zu\n", kIterations);
  std::printf("Throughput: %.0f full order lifecycles/sec\n", static_cast<double>(kIterations) / total_sec);
  std::printf("Full lifecycle latency (ns): p50=%.0f  p90=%.0f  p99=%.0f  p99.9=%.0f\n",
              pct(50.0), pct(90.0), pct(99.0), pct(99.9));
  return 0;
}
