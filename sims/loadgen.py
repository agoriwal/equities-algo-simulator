import argparse
import asyncio
import json
import math
import sys
import time
import simplefix
from sims.fix_client import AsyncFixInitiator, fix_utc_timestamp
from sims.venue import SimulatedVenue


def percentile(sorted_vals: list[float], pct: float) -> float:
    if not sorted_vals:
        return 0.0
    idx = min(len(sorted_vals) - 1, math.ceil((pct / 100.0) * len(sorted_vals)) - 1)
    return sorted_vals[max(0, idx)]


class LoadGenerator:
    def __init__(self, host: str, port: int, num_clients: int):
        self.clients: list[AsyncFixInitiator] = []
        self.send_times: dict[str, float] = {}
        self.first_ack_latencies_ms: list[float] = []
        self.order_to_fill_latencies_ms: list[float] = []
        self.sent = 0
        self.executed = 0
        self.errors = 0

        for i in range(1, num_clients + 1):
            client = AsyncFixInitiator(
                host=host,
                port=port,
                sender_comp_id=f"ALGO_CLIENT{i}",
                on_app_message=self._on_exec_report,
            )
            self.clients.append(client)

    async def connect(self) -> None:
        await asyncio.gather(*(c.connect() for c in self.clients))

    async def close(self) -> None:
        await asyncio.gather(*(c.close() for c in self.clients))

    async def _on_exec_report(self, msg: simplefix.FixMessage) -> None:
        now = time.perf_counter()
        msg_type = msg.get(35)
        if msg_type == b"j":  # BusinessMessageReject
            self.errors += 1
            return
        if msg_type != b"8":
            return

        cl_ord_id_raw = msg.get(11)
        ord_status = msg.get(39)
        if not cl_ord_id_raw or not ord_status:
            return
        cl_ord_id = cl_ord_id_raw.decode()
        t0 = self.send_times.get(cl_ord_id)
        if t0 is None:
            return

        elapsed_ms = (now - t0) * 1000.0
        if ord_status == b"0":  # New ack
            self.first_ack_latencies_ms.append(elapsed_ms)
        elif ord_status == b"2":  # Filled
            self.order_to_fill_latencies_ms.append(elapsed_ms)
            self.executed += 1
            self.send_times.pop(cl_ord_id, None)
        elif ord_status == b"8":  # Rejected
            self.errors += 1
            self.send_times.pop(cl_ord_id, None)

    async def run_open_loop(self, rate: float, duration_sec: float) -> None:
        symbols = ["AAPL", "MSFT", "NVDA", "TSLA"]
        interval = 1.0 / rate
        start_time = time.perf_counter()
        next_send = start_time
        idx = 0

        while True:
            now = time.perf_counter()
            if now - start_time >= duration_sec:
                break
            if now < next_send:
                await asyncio.sleep(next_send - now)

            idx += 1
            client = self.clients[idx % len(self.clients)]
            cl_ord_id = f"LOAD-{idx}"
            sym = symbols[idx % len(symbols)]
            self.send_times[cl_ord_id] = time.perf_counter()
            self.sent += 1

            await client.send(
                "D",
                [
                    (11, cl_ord_id),
                    (55, sym),
                    (54, "1"),      # Buy
                    (60, fix_utc_timestamp()),
                    (38, 100),      # 100 shares
                    (40, "2"),      # Limit
                    (44, "150.25"),
                    (59, "0"),      # DAY
                ],
            )
            next_send += interval

        # Drain in-flight fills for up to 1.5s
        deadline = time.perf_counter() + 1.5
        while self.send_times and time.perf_counter() < deadline:
            await asyncio.sleep(0.02)
        self.errors += len(self.send_times)  # Any uncompleted orders count as errors


async def main_async(args: argparse.Namespace) -> int:
    venues = [
        SimulatedVenue(f"VENUE{i}", host=args.host, port=args.port)
        for i in range(1, args.dealers + 1)
    ]
    await asyncio.gather(*(v.start() for v in venues))
    await asyncio.sleep(0.1)

    gen = LoadGenerator(args.host, args.port, args.clients)
    await gen.connect()

    t_start = time.perf_counter()
    await gen.run_open_loop(args.rate, args.duration)
    elapsed = time.perf_counter() - t_start

    await gen.close()
    await asyncio.gather(*(v.stop() for v in venues))

    ack_s = sorted(gen.first_ack_latencies_ms)
    fill_s = sorted(gen.order_to_fill_latencies_ms)
    err_rate = (gen.errors / gen.sent) if gen.sent > 0 else 1.0
    throughput = gen.executed / elapsed if elapsed > 0 else 0.0

    print(
        f"sent={gen.sent} executed={gen.executed} errors={gen.errors} "
        f"(error rate {err_rate * 100:.2f}%) throughput={throughput:.1f}/s"
    )
    print("latency (ms)     p50      p90      p99    p99.9      max")
    if ack_s:
        print(
            f"order_to_ack  {percentile(ack_s, 50):6.3f}   {percentile(ack_s, 90):6.3f}   "
            f"{percentile(ack_s, 99):6.3f}   {percentile(ack_s, 99.9):6.3f}   {ack_s[-1]:6.3f}"
        )
    if fill_s:
        print(
            f"order_to_fill {percentile(fill_s, 50):6.3f}   {percentile(fill_s, 90):6.3f}   "
            f"{percentile(fill_s, 99):6.3f}   {percentile(fill_s, 99.9):6.3f}   {fill_s[-1]:6.3f}"
        )

    p99_fill = percentile(fill_s, 99) if fill_s else 9999.0
    if args.json:
        with open(args.json, "w") as f:
            json.dump(
                {
                    "sent": gen.sent,
                    "executed": gen.executed,
                    "errors": gen.errors,
                    "error_rate": err_rate,
                    "throughput": throughput,
                    "p50_ms": percentile(fill_s, 50),
                    "p99_ms": p99_fill,
                },
                f,
                indent=2,
            )

    if err_rate > args.max_error_rate or p99_fill > args.max_p99_ms:
        print(
            f"FAIL: error_rate={err_rate:.4f} (limit {args.max_error_rate}), "
            f"p99={p99_fill:.2f}ms (limit {args.max_p99_ms}ms)",
            file=sys.stderr,
        )
        return 1
    return 0


def main() -> None:
    parser = argparse.ArgumentParser(description="Open-loop FIX 4.4 Equities Load Generator")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5001)
    parser.add_argument("--dealers", "--venues", type=int, default=4)
    parser.add_argument("--clients", type=int, default=2)
    parser.add_argument("--rate", type=float, default=100.0)
    parser.add_argument("--duration", type=float, default=10.0)
    parser.add_argument("--max-error-rate", type=float, default=0.01)
    parser.add_argument("--max-p99-ms", type=float, default=150.0)
    parser.add_argument("--json", default="")
    args = parser.parse_args()
    sys.exit(asyncio.run(main_async(args)))


if __name__ == "__main__":
    main()
