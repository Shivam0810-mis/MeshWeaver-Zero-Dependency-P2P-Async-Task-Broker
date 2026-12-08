import unittest
import time
from meshweaver.network.registry import PeerRegistry
from meshweaver.network.health import HealthTracker, HEALTH_UNHEALTHY

class TestRegistryCleanup(unittest.TestCase):
    def test_dead_peer_removed(self):
        reg = PeerRegistry(dead_peer_threshold=10.0)
        tracker = HealthTracker(stale_threshold=10.0)
        reg.add_peer("p1", "127.0.0.1", 9001)
        reg.get_peer("p1").health = HEALTH_UNHEALTHY
        reg.get_peer("p1").last_seen = time.time() - 20
        removed = reg.cleanup_dead_peers(tracker)
        self.assertIn("p1", removed)
        self.assertIsNone(reg.get_peer("p1"))

    def test_fresh_peer_not_removed(self):
        reg = PeerRegistry(dead_peer_threshold=10.0)
        tracker = HealthTracker(stale_threshold=10.0)
        reg.add_peer("p1", "127.0.0.1", 9001)
        removed = reg.cleanup_dead_peers(tracker)
        self.assertEqual(removed, [])
        self.assertIsNotNone(reg.get_peer("p1"))

if __name__ == "__main__":
    unittest.main()