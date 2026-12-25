
"""Local and TCP implementations of the MeshWeaver task transport."""

from meshweaver.models.message import Message as SharedMessage


class LocalInProcessTransport:
    """Deliver messages through an in-process async callback."""

    def __init__(self, on_message):
        self._on_message = on_message

    async def send_message(self, peer_id: str, message: SharedMessage) -> None:
        if not isinstance(message, SharedMessage):
            raise TypeError("message must be a shared Message instance")

        await self._on_message(peer_id, message)


class TCPTransport:
    """Deliver shared MeshWeaver messages through a connected TCPServer."""

    def __init__(self, tcp_server):
        if not hasattr(tcp_server, "send_to_peer"):
            raise TypeError("tcp_server must provide send_to_peer()")

        self._tcp_server = tcp_server

    async def send_message(self, peer_id: str, message: SharedMessage) -> None:
        if not isinstance(peer_id, str) or not peer_id:
            raise ValueError("peer_id must be a non-empty string")

        if not isinstance(message, SharedMessage):
            raise TypeError("message must be a shared Message instance")

        wire_message = {
            "type": message.message_type.value,
            "payload": message.payload,
            "sender_id": message.sender_id,
            "message_id": message.message_id,
            "timestamp": message.timestamp,
            "version": message.version,
        }

        await self._tcp_server.send_to_peer(peer_id, wire_message)
