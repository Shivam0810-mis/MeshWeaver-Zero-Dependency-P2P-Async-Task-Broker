import asyncio
import unittest
from meshweaver.network import TCPServer, TCPClient
from meshweaver.network.ndjson import encode_message
from meshweaver.network.protocol import parse_message

class TestPeerRegistration(unittest.TestCase):
    def test_peer_register_success(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()
            port = server._server.sockets[0].getsockname()[1]
            client = TCPClient(host="127.0.0.1", port=port)
            await client.connect()
            response = await client.register("p1", "127.0.0.1", 9001)
            self.assertEqual(response.type, "PEER_REGISTERED")
            self.assertEqual(response.payload["peer_id"], "p1")
            self.assertIsNotNone(server.registry.get_peer("p1"))
            await client.close()
            await server.stop()
        asyncio.run(run())

    def test_peer_register_missing_fields(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()
            port = server._server.sockets[0].getsockname()[1]
            client = TCPClient(host="127.0.0.1", port=port)
            await client.connect()
            await client.send(encode_message({"type": "PEER_REGISTER", "payload": {"peer_id": "p1"}}))
            data = await client.receive()
            msg = parse_message(data)
            self.assertEqual(msg.type, "ERROR")
            await client.close()
            await server.stop()
        asyncio.run(run())

if __name__ == "__main__":
    unittest.main()