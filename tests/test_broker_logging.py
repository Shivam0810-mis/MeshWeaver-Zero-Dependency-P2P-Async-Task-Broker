"""Tests for broker queue and assignment state logging."""

import unittest

from meshweaver.broker import DispatchBroker, PeerInfo, TaskStatus


class FakeMonotonicClock:
    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _peers():
    return [PeerInfo("peer-a", cpu_usage=10, running_tasks=0, max_tasks=1)]


class TestBrokerLogging(unittest.TestCase):
    def setUp(self):
        self.clock = FakeMonotonicClock()
        self.broker = DispatchBroker(ack_timeout=5.0, ack_clock=self.clock)

    def test_assignment_creation_is_logged(self):
        task = self.broker.submit_task("compute", 10, 20)
        with self.assertLogs("meshweaver.broker", level="INFO") as logs:
            assignment = self.broker.assign_next(_peers())
        self.assertIsNotNone(assignment)
        output = "\n".join(logs.output)
        self.assertIn("Assignment", output)
        self.assertIn(task.task_id, output)
        self.assertIn("peer-a", output)

    def test_ack_timeout_and_retry_are_logged(self):
        task = self.broker.submit_task("compute", 10, 20)
        self.broker.assign_next(_peers())
        self.clock.advance(6.0)
        with self.assertLogs("meshweaver.broker", level="INFO") as logs:
            processed = self.broker.process_ack_timeouts()
        self.assertEqual(processed, 1)
        output = "\n".join(logs.output)
        self.assertIn("ACK timeout", output)
        self.assertIn("scheduled for retry", output)
        self.assertIn(task.task_id, output)

    def test_retry_exhaustion_is_logged(self):
        task = self.broker.submit_task("compute", 10, 20)
        with self.assertLogs("meshweaver.broker", level="INFO") as logs:
            for _ in range(task.max_attempts):
                self.assertIsNotNone(self.broker.assign_next(_peers()))
                self.clock.advance(6.0)
                self.broker.process_ack_timeouts()
        self.assertEqual(task.status, TaskStatus.FAILED)
        output = "\n".join(logs.output)
        self.assertIn("failed permanently", output)
        self.assertIn(task.task_id, output)


if __name__ == "__main__":
    unittest.main()