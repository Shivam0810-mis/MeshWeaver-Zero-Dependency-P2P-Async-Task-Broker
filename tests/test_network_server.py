import asyncio
import unittest
from meshweaver.network import TCPServer

class TestTCPServer(unittest.TestCase):
    def test_server_starts_and_stops(self):
        async def run():
            server = TCPServer(host="127.0.0.1", port=0)
            await server.start()
            self.assertIsNotNone(server._server)
            await server.stop()
        asyncio.run(run())

if __name__ == "__main__":
    unittest.main()