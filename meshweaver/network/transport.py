from typing import Mapping, Tuple, Callable, Optional

from meshweaver.models.message import Message
from meshweaver.models.enums import MessageType
from meshweaver.broker.interfaces import TaskTransportProtocol
from .client import TCPClient
from .ndjson import encode_message
from .protocol import parse_message


class TCPTransport:
    """TCP implementation of the broker TaskTransportProtocol."""

    def __init__(
        self,
        peers: Mapping[str, Tuple[str, int]],
        sender_id: str,
        response_handler: Optional[Callable] = None,
    ):
        self.peers = dict(peers)
        self.sender_id = sender_id
        self.response_handler = response_handler

    async def send_message(self, peer_id: str, message: Message) -> None:
        if peer_id not in self.peers:
            raise ConnectionError(f"Unknown peer: {peer_id}")

        host, port = self.peers[peer_id]
        client = TCPClient(host, port)

        try:
            await client.connect()

            await client.send(
                encode_message({
                    "type": "HELLO",
                    "payload": {"peer_id": self.sender_id},
                })
            )

            acknowledgement = parse_message(await client.receive())
            if getattr(acknowledgement, "type", None) != "HELLO_ACK":
                raise ConnectionError("Peer did not acknowledge HELLO")

            await client.send_message(message)

            if message.message_type != MessageType.TASK_SUBMIT:
                return

            terminal_types = {
                MessageType.TASK_RESULT,
                MessageType.TASK_FAILED,
                MessageType.TASK_REJECT,
            }

            while True:
                response = await client.receive_message()

                if self.response_handler is not None:
                    handled = self.response_handler(response)
                    if hasattr(handled, "__await__"):
                        await handled

                if response.message_type in terminal_types:
                    break
        finally:
            await client.close()
