import asyncio
from datetime import datetime, timezone
from typing import Awaitable, Callable, Optional
import simplefix

MessageHandler = Callable[[simplefix.FixMessage], Awaitable[None]]


def fix_utc_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%d-%H:%M:%S.%f")[:-3]


class AsyncFixInitiator:
    def __init__(
        self,
        host: str,
        port: int,
        sender_comp_id: str,
        target_comp_id: str = "ALGO_GW",
        heartbeat_int: int = 30,
        on_app_message: Optional[MessageHandler] = None,
    ):
        self.host = host
        self.port = port
        self.sender = sender_comp_id
        self.target = target_comp_id
        self.heartbeat_int = heartbeat_int
        self.on_app_message = on_app_message

        self.reader: Optional[asyncio.StreamReader] = None
        self.writer: Optional[asyncio.StreamWriter] = None
        self.parser = simplefix.FixParser()
        self.out_seq = 1
        self.logged_on = asyncio.Event()
        self._running = False
        self._tasks: list[asyncio.Task] = []

    def _new_message(self, msg_type: str) -> simplefix.FixMessage:
        msg = simplefix.FixMessage()
        msg.append_pair(8, "FIX.4.4", header=True)
        msg.append_pair(35, msg_type, header=True)
        msg.append_pair(49, self.sender, header=True)
        msg.append_pair(56, self.target, header=True)
        msg.append_pair(34, self.out_seq, header=True)
        msg.append_pair(52, fix_utc_timestamp(), header=True)
        self.out_seq += 1
        return msg

    async def send(
        self, msg_type: str, fields: list[tuple[int, str | int | float]]
    ) -> None:
        if not self.writer:
            return
        msg = self._new_message(msg_type)
        for tag, val in fields:
            msg.append_pair(tag, val)
        self.writer.write(msg.encode())
        await self.writer.drain()

    async def connect(self, timeout: float = 5.0) -> None:
        self.reader, self.writer = await asyncio.open_connection(self.host, self.port)
        self._running = True
        self._tasks = [
            asyncio.create_task(self._read_loop()),
            asyncio.create_task(self._heartbeat_loop()),
        ]
        # Send Logon (35=A) with ResetSeqNumFlag (141=Y)
        await self.send("A", [(98, 0), (108, self.heartbeat_int), (141, "Y")])
        await asyncio.wait_for(self.logged_on.wait(), timeout=timeout)

    async def close(self) -> None:
        self._running = False
        if self.writer:
            try:
                await self.send("5", [])  # Logout
                self.writer.close()
                await self.writer.wait_closed()
            except Exception:
                pass
        for t in self._tasks:
            t.cancel()
        self._tasks.clear()

    async def _heartbeat_loop(self) -> None:
        while self._running:
            await asyncio.sleep(self.heartbeat_int)
            if self.logged_on.is_set():
                await self.send("0", [])

    async def _read_loop(self) -> None:
        assert self.reader is not None
        while self._running:
            data = await self.reader.read(4096)
            if not data:
                break
            self.parser.append_buffer(data)
            while True:
                msg = self.parser.get_message()
                if msg is None:
                    break
                msg_type = msg.get(35)
                if msg_type == b"A":
                    self.logged_on.set()
                elif (
                    msg_type == b"1"
                ):  # TestRequest -> reply with Heartbeat (112=TestReqID)
                    req_id = msg.get(112)
                    fields = [(112, req_id.decode())] if req_id else []
                    await self.send("0", fields)
                elif msg_type not in (b"0", b"2", b"4", b"5"):
                    if self.on_app_message:
                        await self.on_app_message(msg)
