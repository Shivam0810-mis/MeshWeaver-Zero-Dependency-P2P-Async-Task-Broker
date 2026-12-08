"""LOCAL IN-PROCESS transport. Not TCP: no sockets, no remote peers.
Implements the broker's TaskTransportProtocol so a real TCP transport can replace it later."""
from meshweaver.models.message import Message

class LocalInProcessTransport:
    def __init__(self, on_message):
        self._on_message = on_message  # async callback(peer_id, Message)
    async def send_message(self, peer_id: str, message: Message) -> None:
        await self._on_message(peer_id, message)
