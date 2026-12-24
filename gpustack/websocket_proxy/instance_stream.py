"""A bounded instance channel carried by an authenticated Worker connection."""

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncIterator, Awaitable
from uuid import uuid4

from .connection import TunnelConnection
from .message import ConnectRequestMessage, pack_message

INSTANCE_CHANNEL = "instance-ssh"
MAX_CHUNK = 65536


class InstanceStream(TunnelConnection):
    """Bound buffered input without blocking unrelated sessions on the same Worker."""

    def __init__(self, session_id, websocket):
        super().__init__(session_id, websocket)
        self._closed = asyncio.Event()
        self.disconnected = asyncio.Event()

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    async def handle_data(self, data: bytes) -> None:
        if self.closed:
            return
        if len(data) > MAX_CHUNK or self._response_queue.qsize() >= 32:
            await self.close()
            return
        await super().handle_data(data)

    async def write(self, data: bytes) -> None:
        if self.closed or len(data) > MAX_CHUNK:
            raise ConnectionError()
        await super().write(data)

    async def read(self, _n: int = -1, timeout: float = 3000.0) -> bytes:
        if self.closed:
            return b""
        return await super().read(_n, timeout)

    async def wait_closed(self) -> None:
        """Wake a session even when a pump is blocked sending to its peer."""
        await self._closed.wait()

    async def close(self) -> None:
        if self.closed:
            self.disconnected.set()
            return
        self._closed.set()
        if self.is_pending:
            self.connect_result.set_result(False)
        await super().close()


@asynccontextmanager
async def instance_stream(manager) -> AsyncIterator[InstanceStream]:
    """Use only the selected worker's live WebSocket, with no direct dial fallback."""
    if manager.websocket is None:
        raise ConnectionError()
    sid = uuid4()
    channel = InstanceStream(sid, manager.websocket)
    manager.connections()[sid] = channel

    async def handshake():
        pending = channel.connect_result
        msg = ConnectRequestMessage(session_id=sid, target_url=INSTANCE_CHANNEL)
        await manager._send_to_websocket(pack_message(msg))
        if not await pending or channel.closed:
            raise ConnectionError("Worker disconnected during handshake")

    try:
        await asyncio.wait_for(handshake(), timeout=6)
        yield channel
    finally:
        try:
            await channel.close()
            # Keep a closing stream registered until the Worker acknowledges
            # the disconnect. In-flight frames belong to this stream only.
            if manager.get_connection(sid) is channel and channel.is_connected:
                await asyncio.wait_for(channel.disconnected.wait(), timeout=0.5)
        except asyncio.TimeoutError:
            pass
        finally:
            manager.pop_connection(sid)


async def run_until_closed(*jobs: Awaitable) -> None:
    """Cancel both pumps and the identity watcher on EOF, denial or disconnect."""
    tasks = [asyncio.create_task(job) for job in jobs]
    try:
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            task.result()
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
