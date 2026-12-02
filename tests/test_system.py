
import tempfile
import unittest
from pathlib import Path

from meshweaver.broker.broker import Broker
from meshweaver.broker.peers import PeerInfo
from meshweaver.storage.database import Database


class TestMultiPeerSystem(unittest.TestCase):

    def test_multiple_tasks_assigned_across_multiple_peers(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = Path(temp_dir) / "system_test.db"
            db = Database(str(db_path))
            db.initialize()

            db.add_peer("peer-a", "127.0.0.1", 5001, "online")
            db.add_peer("peer-b", "127.0.0.1", 5002, "online")

            broker = Broker(database=db)

            task_one = broker.submit_task("addition", 10, 20)
            task_two = broker.submit_task("addition", 30, 40)

            # Initial peer snapshots
            peers = [
                PeerInfo("peer-a", cpu_usage=10, running_tasks=0, max_tasks=3),
                PeerInfo("peer-b", cpu_usage=10, running_tasks=0, max_tasks=3),
            ]

            first_assignment = broker.assign_next_task(peers)
            self.assertIsNotNone(first_assignment)

            first_task, first_peer = first_assignment

            self.assertEqual(first_task.task_id, task_one.task_id)
            self.assertEqual(first_peer.peer_id, "peer-a")

            # Simulate refreshed peer load after the first assignment.
            updated_peers = [
                PeerInfo("peer-a", cpu_usage=10, running_tasks=1, max_tasks=3),
                PeerInfo("peer-b", cpu_usage=10, running_tasks=0, max_tasks=3),
            ]

            second_assignment = broker.assign_next_task(updated_peers)
            self.assertIsNotNone(second_assignment)

            second_task, second_peer = second_assignment

            self.assertEqual(second_task.task_id, task_two.task_id)
            self.assertEqual(second_peer.peer_id, "peer-b")

            # Verify persisted assignment records.
            stored_first = db.get_task(task_one.task_id)
            stored_second = db.get_task(task_two.task_id)

            self.assertEqual(stored_first["assigned_peer_id"], "peer-a")
            self.assertEqual(stored_second["assigned_peer_id"], "peer-b")


    def test_ineligible_peers_are_not_selected(self):
        broker = Broker()
        task = broker.submit_task("addition", 5, 10)

        peers = [
            PeerInfo(
                "peer-offline", 1, 0, 5,
                is_online=False,
            ),
            PeerInfo(
                "peer-unhealthy", 2, 0, 5,
                health="unhealthy",
            ),
            PeerInfo(
                "peer-full", 3, 5, 5,
            ),
            PeerInfo(
                "peer-healthy", 40, 0, 5,
            ),
        ]

        assignment = broker.assign_next_task(peers)

        self.assertIsNotNone(assignment)

        assigned_task, selected_peer = assignment

        self.assertEqual(assigned_task.task_id, task.task_id)
        self.assertEqual(selected_peer.peer_id, "peer-healthy")
        self.assertEqual(broker.pending_count(), 0)

    def test_task_remains_queued_when_all_peers_are_ineligible(self):
        broker = Broker()
        task = broker.submit_task("addition", 100, 200)

        peers = [
            PeerInfo("peer-offline", 10, 0, 5, is_online=False),
            PeerInfo("peer-full", 20, 5, 5),
            PeerInfo("peer-unhealthy", 30, 0, 5, health="unhealthy"),
        ]

        assignment = broker.assign_next_task(peers)

        self.assertIsNone(assignment)
        self.assertEqual(task.status.value, "QUEUED")
        self.assertEqual(broker.pending_count(), 1)

if __name__ == "__main__":
    unittest.main()
