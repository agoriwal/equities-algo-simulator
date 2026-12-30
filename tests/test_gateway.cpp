#include "fix/fix_gateway.hpp"

#include <gtest/gtest.h>
#include <string>
#include <vector>

#include <quickfix/Fields.h>
#include <quickfix/fix44/BusinessMessageReject.h>
#include <quickfix/fix44/ExecutionReport.h>
#include <quickfix/fix44/NewOrderSingle.h>
#include <quickfix/fix44/OrderCancelRequest.h>

using namespace eq;

namespace
{

  struct SentMessage
  {
    FIX::SessionID session_id;
    FIX::Message msg;
  };

  class FakeFixSender : public FixSender
  {
  public:
    std::vector<SentMessage> sent;

    bool send_to_target(FIX::Message &msg, const FIX::SessionID &session_id) override
    {
      sent.push_back(SentMessage{session_id, msg});
      return true;
    }

    void clear() { sent.clear(); }
  };

} // namespace

class FixGatewayTest : public ::testing::Test
{
protected:
  TimestampNs fake_now{1'000'000'000LL};
  OrderEngine engine{RiskLimits{}, nullptr, 1};
  FakeFixSender sender;
  FixGateway gateway{engine, sender, null_observer(), [this]()
                     { return fake_now; }};

  FIX::SessionID client1{"FIX.4.4", "ALGO_GW", "ALGO_CLIENT1"};
  FIX::SessionID venue1{"FIX.4.4", "ALGO_GW", "VENUE1"};
  FIX::SessionID venue2{"FIX.4.4", "ALGO_GW", "VENUE2"};

  void SetUp() override
  {
    gateway.register_session_role("ALGO_CLIENT1", SessionRole::Client);
    gateway.register_session_role("VENUE1", SessionRole::Venue);
    gateway.register_session_role("VENUE2", SessionRole::Venue);

    gateway.onLogon(client1);
    gateway.onLogon(venue1);
    gateway.onLogon(venue2);
  }
};

TEST_F(FixGatewayTest, RoutesNewOrderToTwoVenuesAndRelaysPartialAndFullFills)
{
  FIX44::NewOrderSingle nos;
  nos.set(FIX::ClOrdID("CL-101"));
  nos.set(FIX::Symbol("AAPL"));
  nos.set(FIX::Side(FIX::Side_BUY));
  nos.set(FIX::TransactTime());
  nos.set(FIX::OrderQty(100));
  nos.set(FIX::OrdType(FIX::OrdType_LIMIT));
  nos.set(FIX::Price(150.25));

  gateway.fromApp(nos, client1);

  // Expect 3 messages: 1 ExecutionReport(NEW) to client + 2 child NewOrderSingles to VENUE1/VENUE2
  ASSERT_EQ(sender.sent.size(), 3u);
  EXPECT_EQ(sender.sent[0].session_id.getTargetCompID().getValue(), "ALGO_CLIENT1");
  EXPECT_EQ(sender.sent[0].msg.getHeader().getField(FIX::FIELD::MsgType),
            FIX::MsgType_ExecutionReport);

  const std::string child1_id = sender.sent[1].msg.getField(FIX::FIELD::ClOrdID);
  const std::string child2_id = sender.sent[2].msg.getField(FIX::FIELD::ClOrdID);
  EXPECT_EQ(sender.sent[1].msg.getField(FIX::FIELD::OrderQty), "50");
  EXPECT_EQ(sender.sent[2].msg.getField(FIX::FIELD::OrderQty), "50");

  sender.clear();

  // VENUE1 fills 50 shares -> Client receives PARTIALLY_FILLED ExecutionReport
  FIX44::ExecutionReport v1_fill;
  v1_fill.set(FIX::OrderID("V-ORD-1"));
  v1_fill.set(FIX::ClOrdID(child1_id));
  v1_fill.set(FIX::ExecID("V-EXEC-1"));
  v1_fill.set(FIX::ExecType(FIX::ExecType_TRADE));
  v1_fill.set(FIX::OrdStatus(FIX::OrdStatus_FILLED));
  v1_fill.set(FIX::Symbol("AAPL"));
  v1_fill.set(FIX::Side(FIX::Side_BUY));
  v1_fill.set(FIX::LeavesQty(0));
  v1_fill.set(FIX::CumQty(50));
  v1_fill.set(FIX::AvgPx(150.20));
  v1_fill.set(FIX::LastQty(50));
  v1_fill.set(FIX::LastPx(150.20));

  gateway.fromApp(v1_fill, venue1);
  ASSERT_EQ(sender.sent.size(), 1u);
  EXPECT_EQ(sender.sent[0].session_id.getTargetCompID().getValue(), "ALGO_CLIENT1");
  EXPECT_EQ(sender.sent[0].msg.getField(FIX::FIELD::OrdStatus),
            std::string(1, FIX::OrdStatus_PARTIALLY_FILLED));
  EXPECT_EQ(sender.sent[0].msg.getField(FIX::FIELD::LeavesQty), "50");
  EXPECT_EQ(sender.sent[0].msg.getField(FIX::FIELD::CumQty), "50");

  sender.clear();

  // VENUE2 fills remaining 50 shares -> Client receives FILLED ExecutionReport & order freed
  FIX44::ExecutionReport v2_fill = v1_fill;
  v2_fill.set(FIX::ClOrdID(child2_id));
  v2_fill.set(FIX::ExecID("V-EXEC-2"));
  v2_fill.set(FIX::LastPx(150.25));

  gateway.fromApp(v2_fill, venue2);
  ASSERT_EQ(sender.sent.size(), 1u);
  EXPECT_EQ(sender.sent[0].msg.getField(FIX::FIELD::OrdStatus),
            std::string(1, FIX::OrdStatus_FILLED));
  EXPECT_EQ(sender.sent[0].msg.getField(FIX::FIELD::LeavesQty), "0");
  EXPECT_EQ(sender.sent[0].msg.getField(FIX::FIELD::CumQty), "100");
  EXPECT_EQ(engine.open_order_count(), 0u);
}

TEST_F(FixGatewayTest, RejectsFractionalShareQtyAndWrongSessionRoles)
{
  // 1. Fractional OrderQty (100.4 shares) -> BusinessMessageReject
  FIX44::NewOrderSingle frac_nos;
  frac_nos.set(FIX::ClOrdID("CL-FRAC"));
  frac_nos.set(FIX::Symbol("MSFT"));
  frac_nos.set(FIX::Side(FIX::Side_BUY));
  frac_nos.set(FIX::TransactTime());
  frac_nos.set(FIX::OrderQty(100.4));
  frac_nos.set(FIX::OrdType(FIX::OrdType_LIMIT));
  frac_nos.set(FIX::Price(400.00));

  gateway.fromApp(frac_nos, client1);
  ASSERT_EQ(sender.sent.size(), 1u);
  EXPECT_EQ(sender.sent[0].msg.getHeader().getField(FIX::FIELD::MsgType),
            FIX::MsgType_BusinessMessageReject);

  sender.clear();

  // 2. Venue attempting to send NewOrderSingle -> BusinessMessageReject
  frac_nos.set(FIX::OrderQty(100));
  gateway.fromApp(frac_nos, venue1);
  ASSERT_EQ(sender.sent.size(), 1u);
  EXPECT_EQ(sender.sent[0].msg.getHeader().getField(FIX::FIELD::MsgType),
            FIX::MsgType_BusinessMessageReject);
}

TEST_F(FixGatewayTest, CancelsOpenOrderViaOrderCancelRequest)
{
  FIX44::NewOrderSingle nos;
  nos.set(FIX::ClOrdID("CL-CANCEL-1"));
  nos.set(FIX::Symbol("NVDA"));
  nos.set(FIX::Side(FIX::Side_SELL));
  nos.set(FIX::TransactTime());
  nos.set(FIX::OrderQty(40));
  nos.set(FIX::OrdType(FIX::OrdType_LIMIT));
  nos.set(FIX::Price(130.00));

  gateway.fromApp(nos, client1);
  ASSERT_EQ(engine.open_order_count(), 1u);
  sender.clear();

  FIX44::OrderCancelRequest cancel_req;
  cancel_req.set(FIX::OrigClOrdID("CL-CANCEL-1"));
  cancel_req.set(FIX::ClOrdID("CL-CANCEL-2"));
  cancel_req.set(FIX::Symbol("NVDA"));
  cancel_req.set(FIX::Side(FIX::Side_SELL));
  cancel_req.set(FIX::TransactTime());

  gateway.fromApp(cancel_req, client1);
  ASSERT_EQ(sender.sent.size(), 1u);
  EXPECT_EQ(sender.sent[0].msg.getField(FIX::FIELD::OrdStatus),
            std::string(1, FIX::OrdStatus_CANCELED));
  EXPECT_EQ(engine.open_order_count(), 0u);
}
