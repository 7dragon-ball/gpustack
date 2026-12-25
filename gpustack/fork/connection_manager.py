"""Extend dispatch for instance SSH while inheriting ordinary tunnel behavior."""

import asyncio
import logging
import os

from gpustack.websocket_proxy.connection_manager import (
    ClientConnectionManager as UpstreamClientConnectionManager,
    ConnectionManager as UpstreamConnectionManager,
)
from gpustack.websocket_proxy.instance_stream import INSTANCE_CHANNEL, InstanceStream
from gpustack.websocket_proxy.message import (
    ConnectRequestMessage,
    ConnectResponseMessage,
    DisconnectMessage,
    SessionBaseMessage,
    pack_message,
)

logger = logging.getLogger(__name__)


class ConnectionManager(UpstreamConnectionManager):
    """Track the lifetime of SSH sessions on a single Server-to-Worker link."""

    def __init__(self, websocket=None) -> None:
        super().__init__(websocket)
        self._instance_retired = False

    def register_instance(self, channel: InstanceStream) -> None:
        """Refuse a stale manager selected before a Worker link replacement."""
        if self._instance_retired:
            raise ConnectionError("Worker link is no longer current")
        self._connections[channel.session_id] = channel

    def retire_instance_sessions(self) -> None:
        """Stop instance traffic before publishing a replacement Worker link."""
        self._instance_retired = True
        for channel in self._connections.values():
            if isinstance(channel, InstanceStream):
                channel.abort()

    async def close_instance_sessions(self) -> None:
        """Wake all instance streams bound to this exact Worker connection."""
        self.retire_instance_sessions()
        closing = []
        for sid, channel in list(self._connections.items()):
            if isinstance(channel, InstanceStream):
                self.pop_connection(sid)
                closing.append(channel.close())
        if closing:
            await asyncio.gather(*closing)

    async def dispatch(self, msg: SessionBaseMessage) -> None:
        if isinstance(msg, DisconnectMessage):
            channel = self.get_connection(msg.session_id)
            if isinstance(channel, InstanceStream):
                # Keep ownership during the bounded drain so link retirement
                # can still revoke buffered output.
                channel.worker_disconnected()
                return
        await super().dispatch(msg)


class ClientConnectionManager(UpstreamClientConnectionManager):
    """Handle the reserved instance target alongside ordinary Worker traffic."""

    def __init__(self, websocket) -> None:
        super().__init__(websocket)
        self._instance_tasks: set[asyncio.Task] = set()

    async def dispatch(self, msg: SessionBaseMessage) -> None:
        # Reserve this channel synchronously, outside the ordinary TCP dial
        # queue. A DISCONNECT may be the very next frame on this socket.
        if (
            isinstance(msg, ConnectRequestMessage)
            and msg.target_url == INSTANCE_CHANNEL
        ):
            await self._start_instance(msg)
            return
        await super().dispatch(msg)

    async def close_all(self) -> None:
        """Cancel Pod lookups while the Worker tears down its ordinary sessions."""
        # Cancel before yielding so a queued task cannot start on a dead link.
        tasks = self._cancel_instance_tasks()
        try:
            await super().close_all()
        finally:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _start_instance(self, msg: ConnectRequestMessage) -> None:
        # Reserve the session before acknowledging it. Slow Kubernetes reads
        # must run outside the dispatch loop shared by all Worker streams.
        sid = msg.session_id
        if (
            sid in self._connections
            or len(self._instance_tasks) >= 64
            or not os.getenv("GPUSTACK_INSTANCE_SSH_PREFIX")
            or not os.getenv("GPUSTACK_INSTANCE_SSH_NAMESPACE")
            or not os.getenv("GPUSTACK_RUNTIME_KUBERNETES_NODE_NAME")
        ):
            reply = ConnectResponseMessage(
                session_id=sid, success=False, error="unavailable"
            )
            await self._send_to_websocket(pack_message(reply))
            return
        channel = InstanceStream(sid, self.websocket)
        channel.set_connected()
        self._connections[sid] = channel

        async def serve():
            try:
                from gpustack.worker.instance_ssh import serve_instance

                reply = ConnectResponseMessage(session_id=sid, success=True)
                await self._send_to_websocket(pack_message(reply))
                await serve_instance(channel)
            except Exception:
                logger.debug("Instance SSH channel closed: %s", sid)
            finally:
                await channel.close()

        def finished(task):
            # A task cancelled before its first turn never enters serve().
            if self.get_connection(sid) is channel:
                self.pop_connection(sid)
            self._instance_tasks.discard(task)

        task = asyncio.create_task(serve())
        self._instance_tasks.add(task)
        task.add_done_callback(finished)

    def _cancel_instance_tasks(self):
        tasks = list(self._instance_tasks)
        for task in tasks:
            task.cancel()
        return tasks

    async def close_instance_sessions(self) -> None:
        """Release Pod connections on v2.3.1, which has no close_all hook."""
        await asyncio.gather(*self._cancel_instance_tasks(), return_exceptions=True)
