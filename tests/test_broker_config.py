import unittest
from datetime import datetime, timedelta, timezone

from meshweaver.broker.config import BrokerConfig, BrokerConfigError


class TestBrokerConfig(unittest.TestCase):
    def test_defaults_are_valid(self):
        config = BrokerConfig()
        self.assertEqual(config.max_attempts, 3)
        self.assertEqual(config.ack_timeout, 5.0)
        self.assertIsNone(config.default_deadline_seconds)

    def test_invalid_max_attempts_rejected(self):
        for bad in (0, -1, 11, True, 2.5, "3"):
            with self.assertRaises(BrokerConfigError):
                BrokerConfig(max_attempts=bad)

    def test_invalid_ack_timeout_rejected(self):
        for bad in (0, -1, 301, float("nan"), float("inf"), True):
            with self.assertRaises(BrokerConfigError):
                BrokerConfig(ack_timeout=bad)

    def test_invalid_deadline_seconds_rejected(self):
        for bad in (0, -5, float("inf"), 10**9, False):
            with self.assertRaises(BrokerConfigError):
                BrokerConfig(default_deadline_seconds=bad)

    def test_multiple_errors_reported_together(self):
        with self.assertRaises(BrokerConfigError) as ctx:
            BrokerConfig(max_attempts=0, ack_timeout=-1)
        message = str(ctx.exception)
        self.assertIn("max_attempts", message)
        self.assertIn("ack_timeout", message)

    def test_deadline_from_adds_seconds_in_utc(self):
        config = BrokerConfig(default_deadline_seconds=60)
        now = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
        self.assertEqual(
            config.deadline_from(now), now + timedelta(seconds=60)
        )

    def test_deadline_none_without_default(self):
        self.assertIsNone(BrokerConfig().deadline_from())

    def test_naive_now_rejected(self):
        config = BrokerConfig(default_deadline_seconds=60)
        with self.assertRaises(BrokerConfigError):
            config.deadline_from(datetime(2026, 12, 6, 12, 0))

    def test_options_helpers(self):
        config = BrokerConfig(max_attempts=5, ack_timeout=2)
        now = datetime(2026, 12, 6, tzinfo=timezone.utc)
        self.assertEqual(
            config.task_options(now),
            {"max_attempts": 5, "deadline_at": None},
        )
        self.assertEqual(config.dispatch_options(), {"ack_timeout": 2.0})

    def test_config_is_immutable(self):
        config = BrokerConfig()
        with self.assertRaises(Exception):
            config.max_attempts = 9


if __name__ == "__main__":
    unittest.main()