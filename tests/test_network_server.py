
import asyncio
import unittest

from meshweaver.network import TCPServer, TCPClient
from meshweaver.models.message import Message
from meshweaver.models.enums import MessageType
from meshweaver.network.protocol import parse_message


class TestTCPServer(unittest.TestCase):
    def test_server_starts_and_stops(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()
            self.assertIsNotNone(server._server)
            await server.stop()

        asyncio.run(run())

    def test_server_sends_message_to_registered_peer(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()

            port = server._server.sockets[0].getsockname()[1]
            client = TCPClient(host="127.0.0.1", port=port)

            try:
                await client.connect()
                response = await client.register("worker-1", "127.0.0.1", 9001)
                self.assertEqual(response.type, "PEER_REGISTERED")

                await server.send_to_peer(
                    "worker-1",
                    {
                        "type": "TASK_SUBMIT",
                        "payload": {
                            "task_id": "task-1",
                            "assignment_id": "assignment-1",
                        },
                    },
                )

                received = await client.receive_message()
                self.assertEqual(received.type, "TASK_SUBMIT")
                self.assertEqual(
                    received.payload["task_id"],
                    "task-1",
                )
            finally:
                await client.close()
                await server.stop()

        asyncio.run(run())

    def test_send_to_unknown_peer_raises(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()

            try:
                with self.assertRaises(ConnectionError):
                    await server.send_to_peer(
                        "missing-peer",
                        {
                            "type": "TASK_SUBMIT",
                            "payload": {},
                        },
                    )
            finally:
                await server.stop()

        asyncio.run(run())

    def test_duplicate_registration_does_not_increment_connection_count(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()

            port = server._server.sockets[0].getsockname()[1]
            client = TCPClient(host="127.0.0.1", port=port)

            try:
                await client.connect()

                await client.register("worker-1", "127.0.0.1", 9001)
                await client.register("worker-1", "127.0.0.1", 9001)

                peer = server.registry.get_peer("worker-1")
                self.assertIsNotNone(peer)
                self.assertEqual(peer.connection_count, 1)
            finally:
                await client.close()
                await server.stop()

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
