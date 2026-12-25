"""Worker receive loop with per-link instance task cleanup."""

import asyncio
import logging
import random

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

from gpustack.fork.connection_manager import ClientConnectionManager
from gpustack.ssl_context import make_ssl_context
from gpustack.websocket_proxy.message import SessionBaseMessage, parse_message
from gpustack.websocket_proxy.message_client import (
    INITIAL_RECONNECT_DELAY,
    MAX_RECONNECT_DELAY,
    RECONNECT_JITTER_FACTOR,
    MessageClient as UpstreamMessageClient,
)

logger = logging.getLogger(__name__)


class MessageClient(UpstreamMessageClient):
    """Bind the instance manager to each socket, including after a reconnect."""

    async def run(self) -> None:
        """Connect to server and handle incoming messages with automatic reconnect"""
        reconnect_delay = INITIAL_RECONNECT_DELAY

        while True:
            async with self._lock:
                headers = self._client_info.to_headers()
            self._authenticator.inject_headers(headers)
            try:
                self._websocket = await connect(
                    self.server_uri,
                    proxy=None,
                    additional_headers=headers,
                    ssl=(
                        make_ssl_context()
                        if self.server_uri.startswith('wss://')
                        else None
                    ),
                )
                logger.debug(
                    f"[Client] Connected to {self.server_uri} "
                    f"with client_id: {self._client_info.client_id}"
                )
                connection_manager = ClientConnectionManager(self._websocket)
                reconnect_delay = (
                    INITIAL_RECONNECT_DELAY  # Reset delay on successful connection
                )

                try:
                    async for raw_data in self._websocket:
                        msg = parse_message(raw_data)
                        logger.trace(f"[Client] Received: {msg.get_type()}")

                        if isinstance(msg, SessionBaseMessage):
                            await connection_manager.dispatch(msg)
                finally:
                    await connection_manager.close_instance_sessions()

            except ConnectionClosed:
                # Suppress ConnectionClosed - reconnect automatically
                logger.debug("[Client] Server disconnected, reconnecting...")

            except asyncio.CancelledError:
                # Task was cancelled externally - exit gracefully
                logger.debug("[Client] Task was cancelled, stopping")
                return

            except Exception as e:
                logger.error(f"[Client] Unexpected error: {e}, reconnecting...")

            # Exponential backoff with jitter
            jitter = (
                reconnect_delay * RECONNECT_JITTER_FACTOR * (2 * random.random() - 1)
            )
            actual_delay = min(reconnect_delay + jitter, MAX_RECONNECT_DELAY)
            logger.debug(f"[Client] Reconnecting in {actual_delay:.2f} seconds")
            await asyncio.sleep(actual_delay)
            reconnect_delay = min(reconnect_delay * 2, MAX_RECONNECT_DELAY)
