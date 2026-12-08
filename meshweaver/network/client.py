from meshweaver.network.reconnect import ReconnectPolicy, reconnect_with_backoff
from meshweaver.models.message import Message as BrokerMessage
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
        logger.info("Connecting to %s:%s", self.host, self.port)
        self._reader, self._writer = await asyncio.open_connection(
            self.host, self.port, limit=MAX_MESSAGE_SIZE + 1024
        )
        logger.info("Connected to %s:%s", self.host, self.port)

    async def send(self, data: bytes):
        if not self._writer:
            raise ConnectionError("TCP client is not connected")
        self._writer.write(data)
        await self._writer.drain()

    async def receive(self) -> bytes:
        if not self._reader:
            raise ConnectionError("TCP client is not connected")
        data = await self._reader.readline()
        if not data:
            raise ConnectionError("Peer closed the connection")
        return data

    async def send_message(self, message: BrokerMessage):
        if not isinstance(message, BrokerMessage):
            raise TypeError("message must be a shared Message instance")
        await self.send(encode_message(message.to_dict()))

    async def receive_message(self) -> BrokerMessage:
        message = parse_message(await self.receive())
        if not isinstance(message, BrokerMessage):
            raise ValueError("Received a network control message, not a task message")
        return message

    async def close(self):
        if self._writer:
            logger.info("Closing connection to %s:%s", self.host, self.port)
            self._writer.close()
            await self._writer.wait_closed()
            self._writer = None
            self._reader = None

    async def register(self, peer_id: str, host: str, port: int):
        msg = {
            "type": "PEER_REGISTER",
            "payload": {"peer_id": peer_id, "host": host, "port": port},
        }
        await self.send(encode_message(msg))
        return parse_message(await self.receive())

    async def send_heartbeat(self, peer_id: str):
        msg = {"type": "HEARTBEAT", "payload": {"peer_id": peer_id}}
        await self.send(encode_message(msg))
        return parse_message(await self.receive())

    async def reconnect(self, max_attempts: int = 5):
        policy = ReconnectPolicy(max_attempts=max_attempts)
        return await reconnect_with_backoff(self, policy)
