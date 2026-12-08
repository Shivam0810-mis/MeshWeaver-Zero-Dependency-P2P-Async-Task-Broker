import unittest
from meshweaver.network.registry import PeerRegistry

class TestConnectionLimits(unittest.TestCase):
    def test_connection_limit_enforced(self):
        reg = PeerRegistry(max_connections_per_peer=2)
        reg.add_peer("p1", "127.0.0.1", 9001)
        reg.increment_connection("p1")
        reg.increment_connection("p1")
        self.assertFalse(reg.can_accept_connection("p1"))

    def test_connection_limit_not_reached(self):
        reg = PeerRegistry(max_connections_per_peer=5)
        reg.add_peer("p1", "127.0.0.1", 9001)
        reg.increment_connection("p1")
        self.assertTrue(reg.can_accept_connection("p1"))

    def test_decrement_connection(self):
        reg = PeerRegistry(max_connections_per_peer=2)
        reg.add_peer("p1", "127.0.0.1", 9001)
        reg.increment_connection("p1")
        reg.increment_connection("p1")
        reg.decrement_connection("p1")
        self.assertTrue(reg.can_accept_connection("p1"))

if __name__ == "__main__":
    unittest.main()