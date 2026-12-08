import asyncio
import unittest
from meshweaver.network import TCPServer, TCPClient
from meshweaver.network.ndjson import encode_message
from meshweaver.network.protocol import parse_message

class TestStressReconnect(unittest.TestCase):
    def test_repeated_disconnect_reconnect(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()
            port = server._server.sockets[0].getsockname()[1]
            for i in range(3):
                client = TCPClient(host="127.0.0.1", port=port)
                await client.connect()
                response = await client.register(f"p{i}", "127.0.0.1", 9001 + i)
                self.assertEqual(response.type, "PEER_REGISTERED")
                await client.close()
                await asyncio.sleep(0.05)
            # All peers should be cleaned up after disconnect
            await asyncio.sleep(0.1)
            self.assertEqual(len(server.registry.list_peers()), 0)
            await server.stop()
        asyncio.run(run())

    def test_multiple_peers_concurrent(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()
            port = server._server.sockets[0].getsockname()[1]
            clients = []
            for i in range(3):
                client = TCPClient(host="127.0.0.1", port=port)
                await client.connect()
                await client.register(f"p{i}", "127.0.0.1", 9001 + i)
                clients.append(client)
            await asyncio.sleep(0.05)
            self.assertEqual(len(server.registry.list_peers()), 3)
            for client in clients:
                await client.close()
            await server.stop()
        asyncio.run(run())

if __name__ == "__main__":
    unittest.main()