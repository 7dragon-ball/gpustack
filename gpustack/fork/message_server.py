"""Server link lifecycle for ComputeMaster instance SSH and WebShell."""

import asyncio
import logging
import uuid
from typing import List, Optional

from fastapi import Request, WebSocket

from gpustack.fork.connection_manager import ConnectionManager
from gpustack.websocket_proxy.instance_stream import CLOSE_TIMEOUT
from gpustack.websocket_proxy.message import (
    HeartbeatMessage,
    RegisteredClientInfo,
    SessionBaseMessage,
    pack_message,
    parse_message,
)
from gpustack.websocket_proxy.message_server import (
    MessageServerHandler as UpstreamMessageServerHandler,
    _authorized_host_route,
    _invalid_client_claims,
)

logger = logging.getLogger(__name__)


async def release_worker_tunnel(request: Optional[Request], worker_uuid: str) -> None:
    """Revoke only the deleted Worker's link after its database change succeeds."""
    if request is None or not worker_uuid:
        return
    handler = getattr(request.app.state, "message_server_handler", None)
    if handler is None:
        return
    try:
        await handler.release_client(uuid.UUID(worker_uuid))
    except Exception as exc:
        # The row has already been deleted. Do not turn a cleanup failure
        # into a retry of the completed operation.
        logger.warning("Worker tunnel release failed (%s)", type(exc).__name__)


class MessageServerHandler(UpstreamMessageServerHandler):
    """Tie instance streams and route ownership to the same Worker socket."""

    async def release_client(self, client_id: uuid.UUID) -> bool:
        """Revoke instance streams before the Server releases the Worker."""
        manager = self.connection_managers.get(client_id)
        if manager is not None:
            manager.retire_instance_sessions()
        release = getattr(super(), "release_client", None)
        if release is not None:
            return await release(client_id)
        return await self._release_legacy_client(client_id)

    async def _release_legacy_client(self, client_id: uuid.UUID) -> bool:
        """Provide explicit Worker removal on v2.3.1, which lacks release_client."""
        client_info = self.client_registry.pop(client_id, None)
        connection_manager = self.connection_managers.pop(client_id, None)
        if client_info is None and connection_manager is None:
            return False

        self._cidr_registry.remove_client(client_id)
        # Advance the generation so the socket's own disconnect path treats
        # its callback as stale: the client is gone on purpose, and writing
        # its state back to the database would resurrect a deleted worker.
        await self._get_next_generation(client_id)

        if connection_manager is not None and connection_manager.websocket is not None:
            try:
                async with asyncio.timeout(CLOSE_TIMEOUT):
                    await connection_manager.websocket.close()
            except Exception as e:
                logger.debug(f"[Server] Error closing released client {client_id}: {e}")

        cidr_list = client_info.cidrs if client_info else []
        socket_list = client_info.unix_sockets if client_info else []
        await self.broadcast_client_update("remove", client_id, cidr_list, socket_list)
        logger.debug(f"[Server] Released client: {client_id}")
        return True

    async def handle_client_connection(
        self,
        websocket: WebSocket,
        client_info: RegisteredClientInfo,
        authorized_addresses: Optional[List[str]] = None,
    ):
        """Handle a client WebSocket connection.

        ``authorized_addresses`` are the addresses the authenticated client is
        allowed to register routes for (a worker's own ``ip`` /
        ``advertise_address``). When provided, every claimed CIDR must be the
        host route of one of them. It is ``None`` for unauthenticated
        deployments, where only the generic claim policy (which also permits
        subnet claims) applies.
        """
        # Accept first — if the handshake fails nothing needs cleanup.
        await websocket.accept()

        client_id = client_info.client_id
        invalid = _invalid_client_claims(client_info)
        invalid += self._foreign_cidr_claims(client_id, client_info.cidrs)
        if authorized_addresses is not None:
            invalid += [
                cidr
                for cidr in client_info.cidrs
                if not _authorized_host_route(cidr, authorized_addresses)
            ]
        if invalid:
            logger.warning(
                f"[Server] Rejecting client {client_id} with out-of-policy claims: {invalid}"
            )
            await websocket.close(
                code=1008, reason="invalid client registration claims"
            )
            return
        cidr_list = client_info.cidrs
        socket_list = client_info.unix_sockets

        reconnecting = client_id in self.client_registry
        previous = self.connection_managers.get(client_id)
        if previous is not None:
            previous.retire_instance_sessions()
        connection_manager = ConnectionManager(websocket)
        self.connection_managers[client_id] = connection_manager

        # Set server_id so send_client_update_to_peer can filter correctly
        client_info.server_id = self._server_info.server_id
        self.client_registry[client_id] = client_info

        # A reconnect replaces the host routes of the previous socket.
        if reconnecting:
            self._cidr_registry.update_client(client_id, cidr_list)
        else:
            for cidr in cidr_list:
                self._cidr_registry.insert(cidr, client_id)

        # Get generation for this connection (used to filter stale disconnect
        # callbacks). Taken before the next await so generations follow
        # registration order even when a reconnect registers in between.
        generation = await self._get_next_generation(client_id)

        logger.debug(
            f"[Server] Client registered via WS: {client_id}, CIDRs: {cidr_list}"
        )

        # Broadcast new client to peers
        await self.broadcast_client_update("add", client_id, cidr_list, socket_list)

        if self._callback_on_connect:
            await self._safe_callback(self._callback_on_connect, None, client_info)
        try:
            await self.handle_client(websocket, client_id, generation)
        finally:
            await connection_manager.close_instance_sessions()

    async def handle_client(
        self, websocket: WebSocket, client_id: uuid.UUID, generation: int
    ):
        """Handle a client connection"""
        try:
            while True:
                try:
                    message = await websocket.receive()
                    if message.get("type") == "websocket.disconnect":
                        break

                    if "text" in message:
                        raw_data = (
                            message["text"].encode()
                            if isinstance(message["text"], str)
                            else message["text"]
                        )
                    elif "bytes" in message:
                        raw_data = message["bytes"]
                    else:
                        continue

                    msg = parse_message(raw_data)
                    logger.trace(f"[Server] Received: {msg.get_type()}")

                    if isinstance(msg, SessionBaseMessage):
                        manager = self.connection_managers.get(client_id)
                        if manager is None or manager.websocket is not websocket:
                            break
                        await manager.dispatch(msg)
                    elif isinstance(msg, HeartbeatMessage):
                        response = HeartbeatMessage(timestamp=msg.timestamp)
                        await websocket.send_bytes(pack_message(response))

                except asyncio.CancelledError:
                    # Client is being closed, exit gracefully
                    break
                except Exception as e:
                    logger.debug(f"[Server] Error processing message: {e}")

        except Exception as e:
            logger.debug(f"[Server] Client error: {e}")
        finally:
            # The UUID is stable across reconnects. Only the current socket
            # owns the routes, registry entry and disconnect callback.
            manager = self.connection_managers.get(client_id)
            if manager is not None and manager.websocket is websocket:
                manager.retire_instance_sessions()
                await self._unregister_client(client_id, generation)

    async def _unregister_client(self, client_id: uuid.UUID, generation: int) -> None:
        client_info = self.client_registry.pop(client_id, None)
        cidr_list = client_info.cidrs if client_info else []
        socket_list = client_info.unix_sockets if client_info else []
        self._cidr_registry.remove_client(client_id)
        del self.connection_managers[client_id]

        # Broadcast client disconnection to peers
        await self.broadcast_client_update("remove", client_id, cidr_list, socket_list)

        # Call disconnect callback (filtered by generation to avoid stale callbacks)
        if self._callback_on_disconnect:
            await self._safe_disconnect_callback(
                self._callback_on_disconnect, client_info, generation
            )

        logger.debug(f"[Server] Client disconnected: {client_id}")
