import unittest
import time
from meshweaver.network.registry import PeerRegistry
from meshweaver.network.health import HealthTracker, HEALTH_UNHEALTHY, HEALTH_ONLINE

class TestStaleDetection(unittest.TestCase):
    def test_stale_peer_marked_unhealthy(self):
        reg = PeerRegistry()
        tracker = HealthTracker(stale_threshold=10.0)
        reg.add_peer("p1", "127.0.0.1", 9001)
        # Simulate old last_seen
        reg.get_peer("p1").last_seen = time.time() - 20
        tracker.mark_stale_peers(reg)
        self.assertEqual(reg.get_peer("p1").health, HEALTH_UNHEALTHY)

    def test_fresh_peer_stays_online(self):
        reg = PeerRegistry()
        tracker = HealthTracker(stale_threshold=10.0)
        reg.add_peer("p1", "127.0.0.1", 9001)
        tracker.mark_stale_peers(reg)
        self.assertEqual(reg.get_peer("p1").health, HEALTH_ONLINE)

if __name__ == "__main__":
    unittest.main()