"""A bounded instance channel carried by an authenticated Worker connection."""

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncIterator, Awaitable, Optional
from uuid import uuid4

from .connection import TunnelConnection
from .message import ConnectRequestMessage, pack_message

INSTANCE_CHANNEL = "instance-ssh"
MAX_CHUNK = 65536
DRAIN_TIMEOUT = 5.0
CLOSE_TIMEOUT = 0.5
HANDSHAKE_TIMEOUT = 6.0
LOOKUP_TIMEOUT = 5.0
# The gateway can spend its entire reply window before the two sequential
# control-plane reads begin. Leave a second for each hop's scheduling and I/O.
RECHECK_TIMEOUT = 2 * LOOKUP_TIMEOUT + 1.0
START_TIMEOUT = HANDSHAKE_TIMEOUT + RECHECK_TIMEOUT + 1.0


class InstanceStream(TunnelConnection):
    """Bound buffered input without blocking unrelated sessions on the same Worker."""

    def __init__(self, session_id, websocket):
        super().__init__(session_id, websocket)
        self._closed = asyncio.Event()
        self.disconnected = asyncio.Event()
        self._disconnect_sent = False
        self._drain_timer = None

    @property
    def closed(self) -> bool:
        return self._closed.is_set()

    async def handle_data(self, data: bytes) -> None:
        if self.closed or self.disconnected.is_set():
            return
        if len(data) > MAX_CHUNK or self._response_queue.qsize() >= 32:
            await self.close()
            return
        await super().handle_data(data)

    async def write(self, data: bytes) -> None:
        if self.closed or self.disconnected.is_set() or len(data) > MAX_CHUNK:
            raise ConnectionError()
        await super().write(data)

    async def read(self, _n: int = -1, timeout: Optional[float] = None) -> bytes:
        """Keep quiet terminals open. Handshake reads supply their own deadline."""
        if self.closed or (self.disconnected.is_set() and self._response_queue.empty()):
            return b""
        if timeout is None:
            data = await self._response_queue.get()
        else:
            data = await super().read(_n, timeout)
        # A replacement link can invalidate a reader already waiting on get().
        return b"" if self.closed else data

    async def wait_closed(self) -> None:
        """Wake a session even when a pump is blocked sending to its peer."""
        await self._closed.wait()

    def abort(self) -> None:
        """Invalidate the channel immediately, without waiting for socket I/O."""
        if self._drain_timer is not None:
            self._drain_timer.cancel()
            self._drain_timer = None
        if self.closed:
            return
        self._closed.set()
        if self.is_pending:
            self.connect_result.set_result(False)
        self._response_queue.put_nowait(b"")

    def worker_disconnected(self) -> None:
        """Deliver the Worker's EOF after its last DATA frame, in wire order."""
        if self.disconnected.is_set():
            return
        self.disconnected.set()
        if not self.is_connected:
            self.abort()
        elif not self.closed:
            self._response_queue.put_nowait(b"")
            # Bound the drain if the gateway has stopped reading entirely.
            self._drain_timer = asyncio.get_running_loop().call_later(
                DRAIN_TIMEOUT, self.abort
            )

    async def close(self) -> None:
        self.abort()
        if not self._disconnect_sent and not self.disconnected.is_set():
            self._disconnect_sent = True
            try:
                async with asyncio.timeout(CLOSE_TIMEOUT):
                    await super().close()
            except TimeoutError:
                # The local channel has already been revoked. Never close the
                # shared Worker socket to recover a single blocked session.
                pass


@asynccontextmanager
async def instance_stream(manager) -> AsyncIterator[InstanceStream]:
    """Use only the selected worker's live WebSocket, with no direct dial fallback."""
    if manager.websocket is None:
        raise ConnectionError()
    sid = uuid4()
    channel = InstanceStream(sid, manager.websocket)
    manager.register_instance(channel)

    async def handshake():
        if channel.closed:
            raise ConnectionError("Worker disconnected before handshake")
        pending = channel.connect_result
        msg = ConnectRequestMessage(session_id=sid, target_url=INSTANCE_CHANNEL)
        await manager._send_to_websocket(pack_message(msg))
        if not await pending or channel.closed or channel.disconnected.is_set():
            raise ConnectionError("Worker disconnected during handshake")

    try:
        await asyncio.wait_for(handshake(), timeout=HANDSHAKE_TIMEOUT)
        yield channel
    finally:
        try:
            await channel.close()
            # Keep a closing stream registered until the Worker acknowledges
            # the disconnect. In-flight frames belong to this stream only.
            if manager.get_connection(sid) is channel and channel.is_connected:
                await asyncio.wait_for(
                    channel.disconnected.wait(), timeout=CLOSE_TIMEOUT
                )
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
