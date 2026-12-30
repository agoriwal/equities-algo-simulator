import argparse
import asyncio
import json
import sys
import simplefix
from sims.fix_client import AsyncFixInitiator, fix_utc_timestamp
from sims.venue import SimulatedVenue

STATUS_MAP = {
    b"0": "NEW",
    b"1": "PARTIALLY_FILLED",
    b"2": "FILLED",
    b"4": "CANCELED",
    b"8": "REJECTED",
}


async def run_replay(host: str, port: int, scenario_file: str) -> int:
    with open(scenario_file) as f:
        orders = json.load(f)

    venues = [
        SimulatedVenue(f"VENUE{i}", host=host, port=port, partial_fill_prob=0.0)
        for i in range(1, 5)
    ]
    await asyncio.gather(*(v.start() for v in venues))
    await asyncio.sleep(0.1)

    final_states: dict[str, tuple[str, int]] = {}
    done_event = asyncio.Event()
    expected_count = len(orders)

    async def on_report(msg: simplefix.FixMessage) -> None:
        msg_type = msg.get(35)
        if msg_type == b"j":
            ref_seq = msg.get(45).decode() if msg.get(45) else "UNKNOWN"
            final_states[f"REJECT-{ref_seq}"] = ("REJECTED", 0)
        elif msg_type == b"8":
            cl_ord_id = msg.get(11).decode()
            status = STATUS_MAP.get(msg.get(39), "UNKNOWN")
            cum_qty = int(float(msg.get(14).decode())) if msg.get(14) else 0
            if status in ("FILLED", "CANCELED", "REJECTED"):
                final_states[cl_ord_id] = (status, cum_qty)
        if len(final_states) >= expected_count:
            done_event.set()

    client = AsyncFixInitiator(
        host=host, port=port, sender_comp_id="ALGO_CLIENT1", on_app_message=on_report
    )
    await client.connect()

    for item in orders:
        await client.send(
            "D",
            [
                (11, item["cl_ord_id"]),
                (55, item["symbol"]),
                (54, "1" if item["side"] == "BUY" else "2"),
                (60, fix_utc_timestamp()),
                (38, item["qty"]),
                (40, "2"),
                (44, f"{item['price']}"),
                (59, "0"),
            ],
        )
        await asyncio.sleep(0.005)

    try:
        await asyncio.wait_for(done_event.wait(), timeout=5.0)
    except asyncio.TimeoutError:
        pass

    await client.close()
    await asyncio.gather(*(v.stop() for v in venues))

    mismatches = 0
    for item in orders:
        cid = item["cl_ord_id"]
        actual_status, actual_qty = final_states.get(cid, ("MISSING", 0))
        exp_status = item["expected_status"]
        exp_qty = item["expected_cum_qty"]
        if actual_status != exp_status or actual_qty != exp_qty:
            print(
                f"MISMATCH {cid}: expected=({exp_status}, {exp_qty}), actual=({actual_status}, {actual_qty})",
                file=sys.stderr,
            )
            mismatches += 1
        else:
            print(f"PASS {cid}: status={actual_status} cum_qty={actual_qty}")

    return 1 if mismatches > 0 else 0


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Deterministic Order-Flow Replay Harness"
    )
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5001)
    parser.add_argument("--file", required=True)
    args = parser.parse_args()
    sys.exit(asyncio.run(run_replay(args.host, args.port, args.file)))


if __name__ == "__main__":
    main()
