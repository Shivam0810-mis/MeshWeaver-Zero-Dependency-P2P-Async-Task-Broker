
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

from meshweaver.broker.broker import Broker
from meshweaver.broker.models import TaskStatus
from meshweaver.broker.peers import PeerInfo
from meshweaver.core.errors import StorageError
from meshweaver.storage.database import Database


class TestBrokerStorage(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        db_path = Path(self.temp_dir.name) / "broker_test.db"

        self.db = Database(str(db_path))
        self.db.initialize()

        self.broker = Broker(database=self.db)

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_submit_task_persists_to_database(self):
        task = self.broker.submit_task("add_numbers", 10, 20)

        stored_task = self.db.get_task(task.task_id)

        self.assertIsNotNone(stored_task)
        self.assertEqual(stored_task["task_type"], "add_numbers")
        self.assertEqual(stored_task["status"], "QUEUED")

        payload = json.loads(stored_task["payload"])
        self.assertEqual(payload["args"], [10, 20])
        self.assertEqual(payload["kwargs"], {})

        self.assertEqual(self.broker.task_count(), 1)
        self.assertEqual(self.broker.pending_count(), 1)

    def test_submit_task_once_does_not_duplicate(self):
        first = self.broker.submit_task_once(
            "request-1", "add_numbers", 10, 20
        )

        second = self.broker.submit_task_once(
            "request-1", "add_numbers", 10, 20
        )

        self.assertEqual(first.task_id, second.task_id)
        self.assertEqual(len(self.db.get_all_tasks()), 1)
        self.assertEqual(self.broker.task_count(), 1)
        self.assertEqual(self.broker.pending_count(), 1)

    def test_storage_failure_does_not_enqueue_task(self):
        failing_database = Mock()
        failing_database.get_all_tasks.return_value = []
        failing_database.add_task.side_effect = RuntimeError(
            "Simulated database failure"
        )

        broker = Broker(database=failing_database)

        with self.assertRaises(StorageError):
            broker.submit_task("add_numbers", 10, 20)

        self.assertEqual(broker.task_count(), 0)
        self.assertEqual(broker.pending_count(), 0)

    def test_task_lifecycle_persists_all_status_updates(self):
        # Register peer in database
        self.db.add_peer(
            peer_id="peer-1",
            host="127.0.0.1",
            port=5001,
            status="online",
        )

        peer = PeerInfo(
            peer_id="peer-1",
            cpu_usage=20,
            running_tasks=0,
            max_tasks=5,
            is_online=True,
        )

        # Submit task
        task = self.broker.submit_task("add_numbers", 10, 20)

        stored_task = self.db.get_task(task.task_id)
        self.assertEqual(
            stored_task["status"],
            TaskStatus.QUEUED.value,
        )

        # Assign task through Broker
        assignment = self.broker.assign_next_task([peer])

        self.assertIsNotNone(assignment)

        assigned_task, selected_peer = assignment

        self.assertEqual(assigned_task.task_id, task.task_id)
        self.assertEqual(selected_peer.peer_id, "peer-1")

        stored_task = self.db.get_task(task.task_id)

        self.assertEqual(
            stored_task["status"],
            TaskStatus.ASSIGNED.value,
        )
        self.assertEqual(stored_task["assigned_peer_id"], "peer-1")

        # Update task to RUNNING
        self.db.update_task(
            task_id=task.task_id,
            status=TaskStatus.RUNNING.value,
        )

        stored_task = self.db.get_task(task.task_id)

        self.assertEqual(
            stored_task["status"],
            TaskStatus.RUNNING.value,
        )

        # Update task to COMPLETED and save result
        self.db.update_task(
            task_id=task.task_id,
            status=TaskStatus.COMPLETED.value,
            result=json.dumps(30),
        )

        # Verify final persisted state
        stored_task = self.db.get_task(task.task_id)

        self.assertEqual(
            stored_task["status"],
            TaskStatus.COMPLETED.value,
        )
        self.assertEqual(stored_task["assigned_peer_id"], "peer-1")
        self.assertEqual(json.loads(stored_task["result"]), 30)

    def test_queued_task_is_restored_after_broker_restart(self):
        deadline = datetime.now(timezone.utc) + timedelta(hours=2)

        original_task = self.broker.register_task(
            "add_numbers",
            args=(10, 20),
            max_attempts=5,
            deadline_at=deadline,
        )

        # Create a new Broker using the same database.
        restored_broker = Broker(database=self.db)

        restored_task = restored_broker.get_task(
            original_task.task_id
        )

        self.assertEqual(
            restored_task.task_id,
            original_task.task_id,
        )
        self.assertEqual(restored_task.name, "add_numbers")
        self.assertEqual(restored_task.args, (10, 20))
        self.assertEqual(restored_task.max_attempts, 5)
        self.assertEqual(restored_task.deadline_at, deadline)
        self.assertEqual(restored_task.status, TaskStatus.QUEUED)

        self.assertEqual(restored_broker.task_count(), 1)
        self.assertEqual(restored_broker.pending_count(), 1)

    def test_overdue_task_is_expired_after_broker_restart(self):
        deadline = datetime.now(timezone.utc) - timedelta(minutes=5)

        original_task = self.broker.register_task(
            "add_numbers",
            args=(10, 20),
            deadline_at=deadline,
        )

        restored_broker = Broker(database=self.db)

        restored_task = restored_broker.get_task(
            original_task.task_id
        )

        self.assertEqual(restored_task.status, TaskStatus.EXPIRED)

        stored_task = self.db.get_task(original_task.task_id)
        self.assertEqual(
            stored_task["status"],
            TaskStatus.EXPIRED.value,
        )

        self.assertEqual(restored_broker.task_count(), 1)
        self.assertEqual(restored_broker.pending_count(), 0)

    def test_active_tasks_are_restored_without_requeueing(self):
        assigned_task = self.broker.register_task(
            "add_numbers",
            args=(10, 20),
        )

        running_task = self.broker.register_task(
            "multiply_numbers",
            args=(5, 6),
        )

        self.db.update_task(
            task_id=assigned_task.task_id,
            status=TaskStatus.ASSIGNED.value,
        )

        self.db.update_task(
            task_id=running_task.task_id,
            status=TaskStatus.RUNNING.value,
        )

        restored_broker = Broker(database=self.db)

        restored_assigned = restored_broker.get_task(
            assigned_task.task_id
        )
        restored_running = restored_broker.get_task(
            running_task.task_id
        )

        self.assertEqual(
            restored_assigned.status,
            TaskStatus.ASSIGNED,
        )
        self.assertEqual(
            restored_running.status,
            TaskStatus.RUNNING,
        )

        self.assertEqual(restored_broker.task_count(), 2)
        self.assertEqual(restored_broker.pending_count(), 0)

    def test_expiration_persistence_failure_raises_storage_error(self):
        future_deadline = datetime.now(timezone.utc) + timedelta(hours=2)

        original_task = self.broker.register_task(
            "add_numbers",
            args=(10, 20),
            deadline_at=future_deadline,
        )

        # Simulate a task that was queued earlier but became overdue
        # before the broker restarted.
        past_deadline = datetime.now(timezone.utc) - timedelta(minutes=5)

        self.db.update_task(
            task_id=original_task.task_id,
            status=TaskStatus.QUEUED.value,
            deadline_at=past_deadline.isoformat(),
        )

        self.db.update_task = Mock(return_value=False)

        with self.assertRaises(StorageError):
            Broker(database=self.db)

        self.assertEqual(
            self.db.get_task(original_task.task_id)["status"],
            TaskStatus.QUEUED.value,
        )

if __name__ == "__main__":
    unittest.main()