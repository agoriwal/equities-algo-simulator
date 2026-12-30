import asyncio
import json
import os
import subprocess
import tempfile
import time
import pytest
import simplefix
from sims.fix_client import AsyncFixInitiator, fix_utc_timestamp
from sims.replay import run_replay
from sims.venue import SimulatedVenue

GATEWAY_BIN = os.environ.get("EQ_GATEWAY_BIN", "./build/algo_gateway")
GATEWAY_CFG = os.environ.get("EQ_GATEWAY_CFG", "./build/gateway.cfg")


@pytest.fixture
def live_gateway():
    proc = subprocess.Popen(
        [GATEWAY_BIN, GATEWAY_CFG, "none", "none", "0"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    time.sleep(0.4)
    yield proc
    proc.terminate()
    proc.wait(timeout=5)


def test_end_to_end_order_fill_and_bad_tick_reject(live_gateway):
    async def scenario():
        venues = [SimulatedVenue("VENUE1"), SimulatedVenue("VENUE2")]
        await asyncio.gather(*(v.start() for v in venues))
        await asyncio.sleep(0.1)

        reports: list[simplefix.FixMessage] = []
        filled_ev = asyncio.Event()

        async def on_msg(msg: simplefix.FixMessage):
            reports.append(msg)
            if msg.get(35) == b"8" and msg.get(39) == b"2":
                filled_ev.set()

        client = AsyncFixInitiator(
            "127.0.0.1", 5001, "ALGO_CLIENT1", on_app_message=on_msg
        )
        await client.connect()

        # Valid 100-share AAPL order -> sliced across VENUE1 & VENUE2 -> Filled
        await client.send(
            "D",
            [
                (11, "E2E-1"),
                (55, "AAPL"),
                (54, "1"),
                (60, fix_utc_timestamp()),
                (38, 100),
                (40, "2"),
                (44, "150.25"),
            ],
        )
        await asyncio.wait_for(filled_ev.wait(), timeout=3.0)

        # Sub-penny tick violation ($150.255) -> Rejected (OrdStatus=8)
        await client.send(
            "D",
            [
                (11, "E2E-BAD-TICK"),
                (55, "AAPL"),
                (54, "1"),
                (60, fix_utc_timestamp()),
                (38, 10),
                (40, "2"),
                (44, "150.255"),
            ],
        )
        await asyncio.sleep(0.2)

        await client.close()
        await asyncio.gather(*(v.stop() for v in venues))
        return reports

    reports = asyncio.run(scenario())
    statuses = [r.get(39) for r in reports if r.get(35) == b"8"]
    assert b"0" in statuses  # New
    assert b"2" in statuses  # Filled
    assert b"8" in statuses  # Rejected (InvalidTickSize)


def test_deterministic_replay_matches_expected_outcomes(live_gateway):
    scenarios = [
        {
            "cl_ord_id": "REP-1",
            "symbol": "AAPL",
            "side": "BUY",
            "qty": 100,
            "price": 150.00,
            "expected_status": "FILLED",
            "expected_cum_qty": 100,
        },
        {
            "cl_ord_id": "REP-2",
            "symbol": "MSFT",
            "side": "SELL",
            "qty": 40,
            "price": 400.50,
            "expected_status": "FILLED",
            "expected_cum_qty": 40,
        },
        {
            "cl_ord_id": "REP-3",
            "symbol": "NVDA",
            "side": "BUY",
            "qty": 10,
            "price": 120.005,
            "expected_status": "REJECTED",
            "expected_cum_qty": 0,
        },
    ]
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as tf:
        json.dump(scenarios, tf)
        temp_path = tf.name

    try:
        rc = asyncio.run(run_replay("127.0.0.1", 5001, temp_path))
        assert rc == 0
    finally:
        os.remove(temp_path)
