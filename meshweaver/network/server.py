import asyncio
from .health import HealthTracker
from .ndjson import MAX_MESSAGE_SIZE, encode_message
from .protocol import parse_message
from .registry import PeerRegistry
import logging

logger = logging.getLogger(__name__)    


class TCPServer:
    def __init__(
        self,
        host="127.0.0.1",
        port=8888,
        registry=None,
        health_tracker=None,
        message_handler=None,
    ):
        self.host = host
        self.port = port
        self.registry = registry if registry is not None else PeerRegistry()
        self._health_tracker = health_tracker if health_tracker is not None else HealthTracker()
        self.message_handler = message_handler
        self._server = None
        self._stale_task = None

    async def start(self):
        self._server = await asyncio.start_server(
            self._handle_client, self.host, self.port, limit=MAX_MESSAGE_SIZE + 1024
        )
        self._stale_task = asyncio.create_task(self._scan_stale_peers())
        return self

    async def _handle_client(self, reader, writer):
        peer_id = None
        peername = writer.get_extra_info("peername")
        logger.info(f"Connection from {peername}")
        try:
            while True:
                data = await reader.readline()
                if not data:
                    break
                try:
                    msg = parse_message(data)
                    if hasattr(msg, "message_type"):
                        if self.message_handler is None:
                            logger.warning(
                                "Received task message %s but no message_handler is configured",
                                msg.message_type.value,
                            )
                        else:
                            result = self.message_handler(msg)

                            if hasattr(result, "__aiter__"):
                                async for response_message in result:
                                    writer.write(
                                        encode_message(response_message.to_dict())
                                    )
                                    await writer.drain()
                            elif asyncio.iscoroutine(result):
                                result = await result
                                if result is not None:
                                    responses = (
                                        result if isinstance(result, (list, tuple))
                                        else [result]
                                    )
                                    for response_message in responses:
                                        writer.write(
                                            encode_message(response_message.to_dict())
                                        )
                                        await writer.drain()
                            elif result is not None:
                                responses = (
                                    result if isinstance(result, (list, tuple))
                                    else [result]
                                )
                                for response_message in responses:
                                    writer.write(
                                        encode_message(response_message.to_dict())
                                    )
                                    await writer.drain()

                    elif msg.type == "HELLO":
                        hello_peer_id = msg.payload.get("peer_id")
                        if hello_peer_id:
                            if self.registry.can_accept_connection(hello_peer_id):
                                peer_id = hello_peer_id
                                peername = writer.get_extra_info("peername")
                                if not self.registry.get_peer(peer_id):
                                    self.registry.add_peer(peer_id, peername[0], peername[1])
                                self.registry.increment_connection(peer_id)
                                response = {"type": "HELLO_ACK", "payload": {"peer_id": peer_id}}
                                writer.write(encode_message(response))
                                await writer.drain()
                            else:
                                response = {"type": "ERROR", "payload": {"reason": "connection limit reached"}}
                                writer.write(encode_message(response))
                                await writer.drain()
                    elif msg.type == "PEER_REGISTER":
                        reg_peer_id = msg.payload.get("peer_id")
                        host = msg.payload.get("host")
                        port = msg.payload.get("port")
                        if reg_peer_id and host and port is not None:
                            if self.registry.can_accept_connection(reg_peer_id):
                                peer_id = reg_peer_id
                                existing = self.registry.get_peer(peer_id)
                                if existing:
                                    existing.host = host
                                    existing.port = port
                                    self.registry.update_last_seen(peer_id)
                                else:
                                    self.registry.add_peer(peer_id, host, port)
                                self.registry.increment_connection(peer_id)
                                response = {"type": "PEER_REGISTERED", "payload": {"peer_id": peer_id}}
                                writer.write(encode_message(response))
                                await writer.drain()
                            else:
                                response = {"type": "ERROR", "payload": {"reason": "connection limit reached"}}
                                writer.write(encode_message(response))
                                await writer.drain()
                        else:
                            response = {"type": "ERROR", "payload": {"reason": "missing peer_id/host/port"}}
                            writer.write(encode_message(response))
                            await writer.drain()
                    elif msg.type == "HEARTBEAT":
                        hb_peer_id = msg.payload.get("peer_id")
                        if hb_peer_id and self.registry.get_peer(hb_peer_id):
                            self.registry.update_last_seen(hb_peer_id)
                            response = {"type": "HEARTBEAT_ACK", "payload": {"peer_id": hb_peer_id}}
                            writer.write(encode_message(response))
                            await writer.drain()
                        else:
                            response = {"type": "ERROR", "payload": {"reason": "unknown or missing peer_id"}}
                            writer.write(encode_message(response))
                            await writer.drain()
                except ValueError:
                    pass
        except ConnectionResetError:
            pass
        finally:
            if peer_id and self.registry.get_peer(peer_id):
                logger.info(f"Peer {peer_id} disconnected , cleaning up")
                self.registry.decrement_connection(peer_id)
                if self.registry.get_peer(peer_id).connection_count == 0:
                    self.registry.remove_peer(peer_id)
            writer.close()
            await writer.wait_closed()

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

