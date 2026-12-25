
"""Async TCP server for peer registration and bidirectional task routing."""

import asyncio
import inspect
import logging

from .health import HealthTracker
from .ndjson import MAX_MESSAGE_SIZE, encode_message
from .protocol import MESSAGE_TYPES, Message, parse_message
from .registry import PeerRegistry

logger = logging.getLogger(__name__)

TASK_MESSAGE_TYPES = {
    "TASK_SUBMIT",
    "TASK_ACK",
    "TASK_REJECT",
    "TASK_STARTED",
    "TASK_RESULT",
    "TASK_FAILED",
    "STATUS_REQUEST",
}


class TCPServer:
    def __init__(
        self,
        host="127.0.0.1",
        port=8888,
        registry=None,
        health_tracker=None,
        on_message=None,
    ):
        self.host = host
        self.port = port
        self.registry = registry if registry is not None else PeerRegistry()
        self._health_tracker = (
            health_tracker if health_tracker is not None else HealthTracker()
        )
        self.on_message = on_message

        self._server = None
        self._stale_task = None

        # One active writer per peer. A later connection replaces an older one.
        self._peer_writers = {}
        self._writer_peer_ids = {}
        self._writer_locks = {}

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle_client,
            self.host,
            self.port,
            limit=MAX_MESSAGE_SIZE + 1024,
        )
        self._stale_task = asyncio.create_task(self._scan_stale_peers())

        logger.info("TCP server started on %s:%s", self.host, self.port)
        return self

    async def _send_response(self, writer, response):
        if isinstance(response, Message):
            response = response.to_dict()

        if not isinstance(response, dict):
            raise TypeError("TCP response must be a Message or dict")

        writer.write(encode_message(response))
        await writer.drain()

    async def send_to_peer(self, peer_id, message):
        """Send one wire-format message to a connected peer."""
        writer = self._peer_writers.get(peer_id)

        if writer is None or writer.is_closing():
            raise ConnectionError(f"Peer {peer_id!r} is not connected")

        if isinstance(message, Message):
            message = message.to_dict()

        if not isinstance(message, dict):
            raise TypeError("Message must be a dict or TCP Message")

        if message.get("type") not in MESSAGE_TYPES:
            raise ValueError("Unsupported TCP message type")

        lock = self._writer_locks.setdefault(peer_id, asyncio.Lock())

        async with lock:
            # Confirm the connection is still the current connection.
            if self._peer_writers.get(peer_id) is not writer or writer.is_closing():
                raise ConnectionError(f"Peer {peer_id!r} disconnected")

            await self._send_response(writer, message)

    def connected_peers(self):
        """Return IDs of peers with active TCP connections."""
        return [
            peer_id
            for peer_id, writer in self._peer_writers.items()
            if not writer.is_closing()
        ]

    async def _route_task_message(self, peer_id, msg, writer):
        if not peer_id:
            await self._send_response(
                writer,
                {
                    "type": "ERROR",
                    "payload": {
                        "reason": "peer must register before sending task messages"
                    },
                },
            )
            return

        if self.on_message is None:
            await self._send_response(
                writer,
                {
                    "type": "ERROR",
                    "payload": {
                        "reason": "task message handler is not configured"
                    },
                },
            )
            return

        try:
            result = self.on_message(peer_id, msg)

            if inspect.isawaitable(result):
                result = await result

            if result is not None:
                await self._send_response(writer, result)

        except Exception:
            logger.exception(
                "Task message routing failed: peer=%s type=%s",
                peer_id,
                msg.type,
            )
            await self._send_response(
                writer,
                {
                    "type": "ERROR",
                    "payload": {"reason": "task message routing failed"},
                },
            )

    async def _register_connection(self, peer_id, host, port, writer):
        """Register a peer and associate its active TCP writer."""
        current_peer_id = self._writer_peer_ids.get(writer)

        if current_peer_id and current_peer_id != peer_id:
            raise ValueError("Connection is already registered to another peer")

        if current_peer_id == peer_id:
            self.registry.update_last_seen(peer_id)
            return

        if not self.registry.can_accept_connection(peer_id):
            raise ValueError("connection limit reached")

        existing = self.registry.get_peer(peer_id)

        if existing is None:
            self.registry.add_peer(peer_id, host, port)
        else:
            existing.host = host
            existing.port = port
            self.registry.update_last_seen(peer_id)

        self.registry.increment_connection(peer_id)

        self._writer_peer_ids[writer] = peer_id
        self._peer_writers[peer_id] = writer
        self._writer_locks.setdefault(peer_id, asyncio.Lock())

    async def _handle_client(self, reader, writer):
        peer_id = None
        peername = writer.get_extra_info("peername")

        logger.info("Connection from %s", peername)

        try:
            while True:
                data = await reader.readline()

                if not data:
                    break

                try:
                    msg = parse_message(data)

                    if msg.type == "HELLO":
                        hello_peer_id = msg.payload.get("peer_id")

                        if not isinstance(hello_peer_id, str) or not hello_peer_id:
                            await self._send_response(
                                writer,
                                {
                                    "type": "ERROR",
                                    "payload": {"reason": "missing peer_id"},
                                },
                            )
                            continue

                        address = writer.get_extra_info("peername")
                        await self._register_connection(
                            hello_peer_id,
                            address[0],
                            address[1],
                            writer,
                        )
                        peer_id = hello_peer_id

                        await self._send_response(
                            writer,
                            {
                                "type": "HELLO_ACK",
                                "payload": {"peer_id": peer_id},
                            },
                        )

                    elif msg.type == "PEER_REGISTER":
                        reg_peer_id = msg.payload.get("peer_id")
                        host = msg.payload.get("host")
                        port = msg.payload.get("port")

                        if (
                            not isinstance(reg_peer_id, str)
                            or not reg_peer_id
                            or not isinstance(host, str)
                            or not host.strip()
                            or not isinstance(port, int)
                            or isinstance(port, bool)
                            or not 0 < port <= 65535
                        ):
                            await self._send_response(
                                writer,
                                {
                                    "type": "ERROR",
                                    "payload": {
                                        "reason": "missing or invalid peer_id/host/port"
                                    },
                                },
                            )
                            continue

                        await self._register_connection(
                            reg_peer_id,
                            host,
                            port,
                            writer,
                        )
                        peer_id = reg_peer_id

                        await self._send_response(
                            writer,
                            {
                                "type": "PEER_REGISTERED",
                                "payload": {"peer_id": peer_id},
                            },
                        )

                    elif msg.type == "HEARTBEAT":
                        hb_peer_id = msg.payload.get("peer_id")

                        if (
                            hb_peer_id
                            and self.registry.get_peer(hb_peer_id)
                            and peer_id == hb_peer_id
                        ):
                            self.registry.update_last_seen(hb_peer_id)
                            await self._send_response(
                                writer,
                                {
                                    "type": "HEARTBEAT_ACK",
                                    "payload": {"peer_id": hb_peer_id},
                                },
                            )
                        else:
                            await self._send_response(
                                writer,
                                {
                                    "type": "ERROR",
                                    "payload": {
                                        "reason": "unknown or unauthorized peer_id"
                                    },
                                },
                            )

                    elif msg.type in TASK_MESSAGE_TYPES:
                        await self._route_task_message(peer_id, msg, writer)

                    elif msg.type in MESSAGE_TYPES:
                        await self._send_response(
                            writer,
                            {
                                "type": "ERROR",
                                "payload": {
                                    "reason": (
                                        f"unsupported server operation: {msg.type}"
                                    )
                                },
                            },
                        )

                except (ValueError, TypeError) as error:
                    logger.warning("Invalid message from %s: %s", peername, error)
                    await self._send_response(
                        writer,
                        {
                            "type": "ERROR",
                            "payload": {"reason": str(error)},
                        },
                    )

        except (ConnectionResetError, BrokenPipeError, OSError):
            logger.info("Connection lost: %s", peername)

        finally:
            registered_peer_id = self._writer_peer_ids.pop(writer, None)

            if registered_peer_id:
                if self._peer_writers.get(registered_peer_id) is writer:
                    self._peer_writers.pop(registered_peer_id, None)
                    self._writer_locks.pop(registered_peer_id, None)

                if self.registry.get_peer(registered_peer_id):
                    self.registry.decrement_connection(registered_peer_id)

                    peer = self.registry.get_peer(registered_peer_id)
                    if peer and peer.connection_count == 0:
                        self.registry.remove_peer(registered_peer_id)

            writer.close()

            try:
                await writer.wait_closed()
            except (ConnectionResetError, BrokenPipeError, OSError):
                pass

    async def _scan_stale_peers(self):
        while True:
            await asyncio.sleep(5.0)
            self._health_tracker.mark_stale_peers(self.registry)
            self.registry.cleanup_dead_peers(self._health_tracker)

    async def stop(self):
        if self._stale_task:
            self._stale_task.cancel()
            try:
                await self._stale_task
            except asyncio.CancelledError:
                pass
            self._stale_task = None

        if self._server:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

        writers = list(set(self._writer_peer_ids.keys()))
        for writer in writers:
            writer.close()

        if writers:
            await asyncio.gather(
                *(writer.wait_closed() for writer in writers),
                return_exceptions=True,
            )

        self._peer_writers.clear()
        self._writer_peer_ids.clear()
        self._writer_locks.clear()

        logger.info("TCP server stopped")
