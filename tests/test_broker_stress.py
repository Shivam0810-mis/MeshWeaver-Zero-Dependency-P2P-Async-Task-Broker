import unittest

from meshweaver.broker import DispatchBroker, PeerInfo, TaskStatus


class FakeMonotonicClock:
    def __init__(self, initial: float = 100.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def make_peers(count: int, capacity: int):
    return [
        PeerInfo(
            f"peer-{i}",
            cpu_usage=10 + i,
            running_tasks=0,
            max_tasks=capacity,
        )
        for i in range(count)
    ]


def drain(broker, peers, limit=10_000):
    assignments = []
    for _ in range(limit):
        assignment = broker.assign_next(peers)
        if assignment is None:
            break
        assignments.append(assignment)
    return assignments


class TestBrokerStress(unittest.TestCase):
    def setUp(self):
        self.clock = FakeMonotonicClock()
        self.broker = DispatchBroker(ack_timeout=5.0, ack_clock=self.clock)

    def test_assignments_never_exceed_peer_capacity(self):
        for i in range(100):
            self.broker.submit_task("compute", i, i + 1)
        peers = make_peers(count=5, capacity=4)

        assignments = drain(self.broker, peers)

        self.assertEqual(len(assignments), 20)
        self.assertEqual(
            len({a.task_id for a in assignments}), len(assignments)
        )
        self.assertEqual(
            len({a.assignment_id for a in assignments}), len(assignments)
        )
        for peer in peers:
            self.assertEqual(self.broker.reservation_count(peer.peer_id), 4)
        self.assertEqual(self.broker.pending_count(), 80)

    def test_repeated_worker_failures_exhaust_every_task(self):
        tasks = [self.broker.submit_task("compute", i, i + 1) for i in range(50)]
        peers = make_peers(count=3, capacity=100)

        for _ in range(tasks[0].max_attempts):
            assignments = drain(self.broker, peers)
            self.assertEqual(len(assignments), 50)
            for assignment in assignments:
                self.assertTrue(
                    self.broker.fail_assignment(
                        assignment.assignment_id,
                        assignment.peer_id,
                        "worker crashed",
                    )
                )

        for task in tasks:
            self.assertEqual(task.status, TaskStatus.FAILED)
            self.assertEqual(task.attempt_count, task.max_attempts)
        self.assertEqual(self.broker.pending_count(), 0)
        self.assertEqual(self.broker.pending_ack_count(), 0)
        for peer in peers:
            self.assertEqual(self.broker.reservation_count(peer.peer_id), 0)
        self.assertEqual(drain(self.broker, peers), [])

    def test_mass_ack_timeouts_exhaust_every_task(self):
        tasks = [self.broker.submit_task("compute", i, i + 1) for i in range(50)]
        peers = make_peers(count=3, capacity=100)

        for _ in range(tasks[0].max_attempts):
            self.assertEqual(len(drain(self.broker, peers)), 50)
            self.clock.advance(6.0)
            self.assertEqual(self.broker.process_ack_timeouts(), 50)

        for task in tasks:
            self.assertEqual(task.status, TaskStatus.FAILED)
        self.assertEqual(self.broker.pending_count(), 0)
        self.assertEqual(self.broker.pending_ack_count(), 0)

    def test_limited_capacity_churn_loses_no_task(self):
        tasks = [self.broker.submit_task("compute", i, i + 1) for i in range(100)]
        peers = make_peers(count=5, capacity=4)

        for _ in range(200):
            assignments = drain(self.broker, peers)
            if not assignments:
                break
            for assignment in assignments:
                self.assertTrue(
                    self.broker.fail_assignment(
                        assignment.assignment_id,
                        assignment.peer_id,
                        "worker crashed",
                    )
                )

        for task in tasks:
            self.assertEqual(task.status, TaskStatus.FAILED)
            self.assertEqual(task.attempt_count, task.max_attempts)
        self.assertEqual(self.broker.pending_count(), 0)
        for peer in peers:
            self.assertEqual(self.broker.reservation_count(peer.peer_id), 0)


if __name__ == "__main__":
    unittest.main()
