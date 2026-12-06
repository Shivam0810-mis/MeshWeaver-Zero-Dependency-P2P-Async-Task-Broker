import asyncio
import unittest
from meshweaver.network import TCPServer, TCPClient
from meshweaver.network.ndjson import encode_message
from meshweaver.network.protocol import parse_message

class TestHeartbeat(unittest.TestCase):
    def test_heartbeat_updates_last_seen(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()
            port = server._server.sockets[0].getsockname()[1]
            client = TCPClient(host="127.0.0.1", port=port)
            await client.connect()
            await client.register("p1", "127.0.0.1", 9001)
            old = server.registry.get_peer("p1").last_seen
            await asyncio.sleep(0.01)
            response = await client.send_heartbeat("p1")
            self.assertEqual(response.type, "HEARTBEAT_ACK")
            self.assertGreater(server.registry.get_peer("p1").last_seen, old)
            await client.close()
            await server.stop()
        asyncio.run(run())

if __name__ == "__main__":
    unittest.main()