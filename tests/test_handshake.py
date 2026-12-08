import asyncio
import unittest
from meshweaver.network import TCPServer, TCPClient
from meshweaver.network.ndjson import encode_message
from meshweaver.network.protocol import parse_message

class TestHandshake(unittest.TestCase):
    def test_hello_handshake_registers_peer(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()
            port = server._server.sockets[0].getsockname()[1]
            client = TCPClient(host="127.0.0.1", port=port)
            await client.connect()
            await client.send(encode_message({"type": "HELLO", "payload": {"peer_id": "p1"}}))
            data = await client.receive()
            msg = parse_message(data)
            self.assertEqual(msg.type, "HELLO_ACK")
            self.assertEqual(msg.payload["peer_id"], "p1")
            self.assertIsNotNone(server.registry.get_peer("p1"))
            await client.close()
            await server.stop()
        asyncio.run(run())

if __name__ == "__main__":
    unittest.main()
