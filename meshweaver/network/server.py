import asyncio
from .ndjson import encode_message
from .protocol import parse_message
from .registry import PeerRegistry

class TCPServer:
    def __init__(self, host="127.0.0.1", port=8888, registry=None):
        self.host = host
        self.port = port
        self.registry = registry if registry is not None else PeerRegistry()
        self._server = None

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle_client, self.host, self.port
        )
        return self

    async def _handle_client(self, reader, writer):
        try:
            data = await reader.readline()
            if data:
                try:
                    msg = parse_message(data)
                    if msg.type == "HELLO":
                        peer_id = msg.payload.get("peer_id")
                        if peer_id:
                            peername = writer.get_extra_info("peername")
                            self.registry.add_peer(peer_id, peername[0], peername[1])
                            response = {"type": "HELLO_ACK", "payload": {"peer_id": peer_id}}
                            writer.write(encode_message(response))
                            await writer.drain()
                except ValueError:
                    pass
        finally:
            writer.close()
            await writer.wait_closed()

    async def stop(self):
        if self._server:
            self._server.close()
            await self._server.wait_closed()
            

