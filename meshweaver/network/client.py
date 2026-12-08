from meshweaver.network.reconnect import ReconnectPolicy, reconnect_with_backoff
import asyncio
from .ndjson import MAX_MESSAGE_SIZE, encode_message
from .protocol import parse_message
import logging

logger = logging.getLogger(__name__)

class TCPClient:
    def __init__(self, host="127.0.0.1", port=8888):
        self.host = host
        self.port = port
        self._reader = None
        self._writer = None

    async def connect(self):
        logger.info(f"Connecting to {self.host}:{self.port}")
        self._reader, self._writer = await asyncio.open_connection(
            self.host, self.port, limit=MAX_MESSAGE_SIZE + 1024
        )
        logger.info(f"Connected to {self.host}:{self.port}")

    async def send(self, data: bytes):
        self._writer.write(data)
        await self._writer.drain()

    async def receive(self) -> bytes:
        return await self._reader.readline()

    async def close(self):
        if self._writer:
            logger.info(f"Closing connection to {self.host}:{self.port}")
            self._writer.close()
            await self._writer.wait_closed()

    async def register(self, peer_id: str, host: str, port: int):
        msg = {"type": "PEER_REGISTER", "payload": {"peer_id": peer_id, "host": host, "port": port}}
        await self.send(encode_message(msg))
        data = await self.receive()
        return parse_message(data)

    async def send_heartbeat(self, peer_id: str):
        msg = {"type": "HEARTBEAT", "payload": {"peer_id": peer_id}}
        await self.send(encode_message(msg))
        data = await self.receive()
        return parse_message(data)

    async def reconnect(self, max_attempts: int = 5):
        policy = ReconnectPolicy(max_attempts=max_attempts)
        return await reconnect_with_backoff(self, policy)    