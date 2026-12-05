import unittest
import time 
from meshweaver.network.health import HealthTracker, HEALTH_ONLINE, HEALTH_UNHEALTHY


class TestHealth(unittest.TestCase):
    def test_recent_last_seen_is_online(self):
        tracker = HealthTracker(stale_threshold=10.0)
        self.assertEqual(tracker.get_health(time.time()), HEALTH_ONLINE)

    def test_old_last_seen_is_unhealthy(self):
        tracker = HealthTracker(stale_threshold=10.0)
        old = time.time() -20
        self.assertEqual(tracker.get_health(old), HEALTH_UNHEALTHY)

    def test_is_stale(self):
        tracker = HealthTracker(stale_threshold=10.0)
        self.assertFalse(tracker.is_stale(time.time()))
        self.assertTrue(tracker.is_stale(time.time() - 20))

if __name__ == "__main__":
    unittest.main()         