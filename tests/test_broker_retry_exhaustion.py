"""Tests for retry exhaustion and terminal task states (Day 24)."""

import unittest
from datetime import datetime, timedelta, timezone

from meshweaver.broker import (
    DispatchBroker,
    PeerInfo,
    TaskStatus,
    TaskValidationError,
)


class FakeMonotonicClock:
    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _peers():
    return [PeerInfo("peer-a", cpu_usage=10, running_tasks=0, max_tasks=1)]


def _flag(value):
    return value() if callable(value) else value


class TestRetryExhaustionAndTerminalStates(unittest.TestCase):
    def setUp(self):
        self.clock = FakeMonotonicClock()
        self.broker = DispatchBroker(ack_timeout=5.0, ack_clock=self.clock)

    def _exhaust_by_ack_timeouts(self, task):
        for _ in range(task.max_attempts):
            assignment = self.broker.assign_next(_peers())
            self.assertIsNotNone(assignment)
            self.clock.advance(6.0)
            self.assertEqual(self.broker.process_ack_timeouts(), 1)
        return assignment

    def test_ack_timeouts_exhaust_attempts_and_fail_task(self):
        task = self.broker.submit_task("compute", 10, 20)
        self._exhaust_by_ack_timeouts(task)
        self.assertEqual(task.status, TaskStatus.FAILED)
        self.assertEqual(task.attempt_count, task.max_attempts)
        self.assertTrue(task.is_terminal)
        self.assertEqual(self.broker.pending_count(), 0)

    def test_worker_failures_retry_until_last_attempt_then_fail(self):
        task = self.broker.submit_task("compute", 10, 20)
        for attempt in range(1, task.max_attempts + 1):
            assignment = self.broker.assign_next(_peers())
            self.assertIsNotNone(assignment)
            self.assertEqual(assignment.attempt_number, attempt)
            self.assertTrue(
                self.broker.fail_assignment(
                    assignment.assignment_id,
                    assignment.peer_id,
                    "worker crashed",
                )
            )
            if attempt < task.max_attempts:
                self.assertEqual(task.status, TaskStatus.QUEUED)
                self.assertEqual(self.broker.pending_count(), 1)
        self.assertEqual(task.status, TaskStatus.FAILED)
        self.assertEqual(self.broker.pending_count(), 0)

    def test_single_attempt_task_fails_without_retry(self):
        task = self.broker.submit_task("compute", 10, 20)
        task.max_attempts = 1
        assignment = self.broker.assign_next(_peers())
        self.assertTrue(
            self.broker.fail_assignment(
                assignment.assignment_id, assignment.peer_id, "boom"
            )
        )
        self.assertEqual(task.status, TaskStatus.FAILED)
        self.assertEqual(self.broker.pending_count(), 0)

    def test_exhausted_task_cannot_retry(self):
        task = self.broker.submit_task("compute", 10, 20)
        self._exhaust_by_ack_timeouts(task)
        self.assertFalse(_flag(task.can_retry))
        self.assertEqual(_flag(task.attempts_remaining), 0)

    def test_exhaustion_releases_reservation_and_ack_state(self):
        task = self.broker.submit_task("compute", 10, 20)
        self._exhaust_by_ack_timeouts(task)
        self.assertEqual(self.broker.reservation_count("peer-a"), 0)
        self.assertEqual(self.broker.pending_ack_count(), 0)

    def test_failure_after_deadline_expires_instead_of_retrying(self):
        task = self.broker.submit_task("compute", 10, 20)
        assignment = self.broker.assign_next(_peers())
        task.deadline_at = datetime.now(timezone.utc) - timedelta(seconds=1)
        self.assertTrue(
            self.broker.fail_assignment(
                assignment.assignment_id, assignment.peer_id, "too slow"
            )
        )
        self.assertEqual(task.status, TaskStatus.EXPIRED)
        self.assertEqual(self.broker.pending_count(), 0)

    def test_late_failure_for_old_assignment_is_ignored(self):
        task = self.broker.submit_task("compute", 10, 20)
        last = self._exhaust_by_ack_timeouts(task)
        self.assertFalse(
            self.broker.fail_assignment(
                last.assignment_id, last.peer_id, "late message"
            )
        )
        self.assertEqual(task.status, TaskStatus.FAILED)

    def test_terminal_task_cannot_be_requeued(self):
        task = self.broker.submit_task("compute", 10, 20)
        self._exhaust_by_ack_timeouts(task)
        with self.assertRaises(TaskValidationError):
            self.broker.requeue_task(task.task_id)
        self.assertFalse(self.broker.requeue_retry_task(task.task_id))
        self.assertEqual(task.status, TaskStatus.FAILED)

    def test_assign_next_returns_none_after_exhaustion(self):
        task = self.broker.submit_task("compute", 10, 20)
        self._exhaust_by_ack_timeouts(task)
        self.assertIsNone(self.broker.assign_next(_peers()))


if __name__ == "__main__":
    unittest.main()