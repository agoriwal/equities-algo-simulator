import asyncio
import random
import simplefix
from sims.fix_client import AsyncFixInitiator, fix_utc_timestamp


class SimulatedVenue:
    def __init__(
        self,
        venue_id: str,
        host: str = "127.0.0.1",
        port: int = 5001,
        min_delay_ms: float = 0.5,
        max_delay_ms: float = 2.0,
        partial_fill_prob: float = 0.35,
    ):
        self.venue_id = venue_id
        self.min_delay_ms = min_delay_ms
        self.max_delay_ms = max_delay_ms
        self.partial_fill_prob = partial_fill_prob
        self._exec_seq = 0
        self._bg_tasks: set[asyncio.Task] = set()
        self.client = AsyncFixInitiator(
            host=host,
            port=port,
            sender_comp_id=venue_id,
            on_app_message=self._on_message,
        )

    async def start(self) -> None:
        await self.client.connect()

    async def stop(self) -> None:
        for t in list(self._bg_tasks):
            t.cancel()
        await self.client.close()

    async def _on_message(self, msg: simplefix.FixMessage) -> None:
        if msg.get(35) != b"D":  # NewOrderSingle
            return
        task = asyncio.create_task(self._process_order(msg))
        self._bg_tasks.add(task)
        task.add_done_callback(self._bg_tasks.discard)

    async def _process_order(self, msg: simplefix.FixMessage) -> None:
        cl_ord_id = msg.get(11).decode()
        symbol = msg.get(55).decode()
        side = msg.get(54).decode()
        qty = int(float(msg.get(38).decode()))
        price = float(msg.get(44).decode()) if msg.get(44) else 150.00

        await asyncio.sleep(
            random.uniform(self.min_delay_ms, self.max_delay_ms) / 1000.0
        )

        if qty >= 2 and random.random() < self.partial_fill_prob:
            first_qty = qty // 2
            second_qty = qty - first_qty
            await self._send_fill(
                cl_ord_id,
                symbol,
                side,
                first_qty,
                qty,
                first_qty,
                price,
                is_final=False,
            )
            await asyncio.sleep(random.uniform(0.2, 0.8) / 1000.0)
            await self._send_fill(
                cl_ord_id, symbol, side, second_qty, qty, qty, price, is_final=True
            )
        else:
            await self._send_fill(
                cl_ord_id, symbol, side, qty, qty, qty, price, is_final=True
            )

    async def _send_fill(
        self,
        cl_ord_id: str,
        symbol: str,
        side: str,
        last_qty: int,
        total_qty: int,
        cum_qty: int,
        price: float,
        is_final: bool,
    ) -> None:
        self._exec_seq += 1
        leaves_qty = total_qty - cum_qty
        ord_status = "2" if is_final else "1"
        await self.client.send(
            "8",
            [
                (37, f"{self.venue_id}-ORD-{self._exec_seq}"),
                (11, cl_ord_id),
                (17, f"{self.venue_id}-EXEC-{self._exec_seq}"),
                (150, "F"),
                (39, ord_status),
                (55, symbol),
                (54, side),
                (151, leaves_qty),
                (14, cum_qty),
                (6, f"{price:.2f}"),
                (32, last_qty),
                (31, f"{price:.2f}"),
                (60, fix_utc_timestamp()),
            ],
        )
