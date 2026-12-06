import unittest
from meshweaver.network.reconnect import ReconnectPolicy

class TestReconnectPolicy(unittest.TestCase):
    def test_exponential_backoff(self):
        policy = ReconnectPolicy(base_delay=1.0, max_delay=30.0, max_attempts=5)
        delays = [policy.next_delay() for _ in range(4)]
        self.assertEqual(delays, [1.0, 2.0, 4.0, 8.0])

    def test_max_delay_cap(self):
        policy = ReconnectPolicy(base_delay=1.0, max_delay=5.0, max_attempts=10)
        for _ in range(5):
            policy.next_delay()
        self.assertEqual(policy.next_delay(), 5.0)

    def test_can_retry(self):
        policy = ReconnectPolicy(max_attempts=3)
        self.assertTrue(policy.can_retry())
        policy.next_delay()
        policy.next_delay()
        self.assertTrue(policy.can_retry())
        policy.next_delay()
        self.assertFalse(policy.can_retry())

    def test_reset(self):
        policy = ReconnectPolicy(max_attempts=3)
        policy.next_delay()
        policy.next_delay()
        policy.reset()
        self.assertEqual(policy.attempt, 0)
        self.assertTrue(policy.can_retry())

if __name__ == "__main__":
    unittest.main()