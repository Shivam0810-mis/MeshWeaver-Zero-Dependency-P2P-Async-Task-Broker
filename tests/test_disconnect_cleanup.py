import asyncio
import unittest
from meshweaver.network import TCPServer, TCPClient
from meshweaver.network.ndjson import encode_message
from meshweaver.network.protocol import parse_message

class TestDisconnectCleanup(unittest.TestCase):
    def test_disconnect_removes_peer_from_registry(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()
            port = server._server.sockets[0].getsockname()[1]
            client = TCPClient(host="127.0.0.1", port=port)
            await client.connect()
            await client.register("p1", "127.0.0.1", 9001)
            self.assertIsNotNone(server.registry.get_peer("p1"))
            await client.close()
            await asyncio.sleep(0.05)  # give server time to cleanup
            self.assertIsNone(server.registry.get_peer("p1"))
            await server.stop()
        asyncio.run(run())

if __name__ == "__main__":
    unittest.main()