
import asyncio
import unittest

from meshweaver.models.enums import MessageType
from meshweaver.models.message import Message
from web.transport import TCPTransport


class FakeTCPServer:
    def __init__(self):
        self.calls = []

    async def send_to_peer(self, peer_id, message):
        self.calls.append((peer_id, message))


class TestTCPTransport(unittest.TestCase):
    def test_shared_message_is_converted_and_sent(self):
        async def run():
            server = FakeTCPServer()
            transport = TCPTransport(server)

            message = Message(
                message_type=MessageType.TASK_SUBMIT,
                sender_id="broker-1",
                payload={"task_id": "task-1"},
            )

            await transport.send_message("worker-1", message)

            self.assertEqual(len(server.calls), 1)

            peer_id, wire_message = server.calls[0]

            self.assertEqual(peer_id, "worker-1")
            self.assertEqual(wire_message["type"], "TASK_SUBMIT")
            self.assertEqual(wire_message["sender_id"], "broker-1")
            self.assertEqual(
                wire_message["payload"]["task_id"],
                "task-1",
            )
            self.assertEqual(
                wire_message["message_id"],
                message.message_id,
            )

        asyncio.run(run())

    def test_invalid_message_is_rejected(self):
        async def run():
            transport = TCPTransport(FakeTCPServer())

            with self.assertRaises(TypeError):
                await transport.send_message("worker-1", {})

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()