import unittest
from meshweaver.network.registry import PeerRegistry

class TestPeerRegistry(unittest.TestCase):
    def test_add_and_get_peer(self):
        reg = PeerRegistry()
        reg.add_peer("p1", "127.0.0.1", 9001)
        peer = reg.get_peer("p1")
        self.assertIsNotNone(peer)
        self.assertEqual(peer.peer_id, "p1")

    def test_remove_peer(self):
        reg = PeerRegistry()
        reg.add_peer("p1", "127.0.0.1", 9001)
        reg.remove_peer("p1")
        self.assertIsNone(reg.get_peer("p1"))

    def test_list_peers(self):
        reg = PeerRegistry()
        reg.add_peer("p1", "127.0.0.1", 9001)
        reg.add_peer("p2", "127.0.0.1", 9002)
        self.assertEqual(len(reg.list_peers()), 2)

    def test_update_last_seen(self):
        reg = PeerRegistry()
        reg.add_peer("p1", "127.0.0.1", 9001)
        old = reg.get_peer("p1").last_seen
        reg.update_last_seen("p1")
        self.assertGreaterEqual(reg.get_peer("p1").last_seen, old)

if __name__ == "__main__":
    unittest.main()