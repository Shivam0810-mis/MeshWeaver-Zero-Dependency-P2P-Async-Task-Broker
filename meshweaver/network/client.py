
"""Persistent asynchronous TCP client for MeshWeaver."""

import asyncio
import logging

from meshweaver.network.reconnect import (
    ReconnectPolicy,
    reconnect_with_backoff,
)

from .ndjson import MAX_MESSAGE_SIZE, encode_message
from .protocol import parse_message

logger = logging.getLogger(__name__)


class TCPClient:
    def __init__(self, host="127.0.0.1", port=8888):
        self.host = host
        self.port = port

        self._reader = None
        self._writer = None

        self._receive_queue = asyncio.Queue()
        self._reader_task = None
        self._send_lock = asyncio.Lock()

        self._connected = False
        self._closed = False

    async def connect(self):
        """Establish a persistent TCP connection."""
        if self._connected:
            return

        logger.info("Connecting to %s:%s", self.host, self.port)

        self._closed = False
        self._receive_queue = asyncio.Queue()

        self._reader, self._writer = await asyncio.open_connection(
            self.host,
            self.port,
            limit=MAX_MESSAGE_SIZE + 1024,
        )

        self._connected = True

        self._reader_task = asyncio.create_task(
            self._reader_loop()
        )

        logger.info("Connected to %s:%s", self.host, self.port)

    async def _reader_loop(self):
        """Continuously receive messages without blocking send operations."""
        try:
            while self._connected:
                data = await self._reader.readline()

                if not data:
                    raise ConnectionError("TCP connection closed by remote peer")

                if len(data) > MAX_MESSAGE_SIZE:
                    raise ValueError("Received TCP message exceeds size limit")

                await self._receive_queue.put(data)

        except asyncio.CancelledError:
            raise

        except Exception as error:
            logger.warning("TCP receive loop stopped: %s", error)

            self._connected = False

            await self._receive_queue.put(error)

    async def send(self, data: bytes):
        """Send raw encoded NDJSON bytes."""
        if not self._connected or self._writer is None:
            raise ConnectionError("TCP client is not connected")

        if not isinstance(data, bytes):
            raise TypeError("TCP send expects bytes")

        if len(data) > MAX_MESSAGE_SIZE:
            raise ValueError("Outgoing TCP message exceeds size limit")

        async with self._send_lock:
            if not self._connected:
                raise ConnectionError("TCP connection is no longer active")

            self._writer.write(data)
            await self._writer.drain()

    async def send_message(self, msg_type: str, payload: dict):
        """Encode and send a protocol message."""
        if not isinstance(msg_type, str) or not msg_type:
            raise ValueError("Message type must be a non-empty string")

        if not isinstance(payload, dict):
            raise TypeError("Message payload must be a dictionary")

        from .protocol import MESSAGE_TYPES

        if msg_type not in MESSAGE_TYPES:
            raise ValueError(f"Unsupported message type: {msg_type}")

        await self.send(
            encode_message({
                "type": msg_type,
                "payload": payload,
            })
        )

    async def receive(self) -> bytes:
        """Return the next raw message from the persistent connection."""
        item = await self._receive_queue.get()

        if isinstance(item, Exception):
            raise item

        return item

    async def receive_message(self):
        """Receive and parse the next protocol message."""
        data = await self.receive()
        return parse_message(data)

    async def register(self, peer_id: str, host: str, port: int):
        """Register this peer with the server."""
        await self.send_message(
            "PEER_REGISTER",
            {
                "peer_id": peer_id,
                "host": host,
                "port": port,
            },
        )

        return await self.receive_message()

    async def send_heartbeat(self, peer_id: str):
        """Send heartbeat and wait for its acknowledgement."""
        await self.send_message(
            "HEARTBEAT",
            {"peer_id": peer_id},
        )

        return await self.receive_message()

    async def reconnect(self, max_attempts: int = 5):
        """Reconnect using exponential backoff."""
        if self._connected:
            return True

        policy = ReconnectPolicy(max_attempts=max_attempts)

        return await reconnect_with_backoff(self, policy)

    async def close(self):
        """Close the persistent connection and reader task."""
        self._closed = True
        self._connected = False

        reader_task = self._reader_task
        self._reader_task = None

        if reader_task and not reader_task.done():
            reader_task.cancel()

            try:
                await reader_task
            except asyncio.CancelledError:
                pass

        if self._writer:
            logger.info("Closing connection to %s:%s", self.host, self.port)

            self._writer.close()

            try:
                await self._writer.wait_closed()
            except (ConnectionError, OSError):
                pass

        self._reader = None
        self._writer = None

        logger.info("TCP connection closed")
