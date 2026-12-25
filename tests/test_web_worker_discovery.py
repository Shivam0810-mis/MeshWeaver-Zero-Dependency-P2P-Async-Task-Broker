import tempfile
import unittest
from pathlib import Path

from web.service import PEER_ID, TaskService


class FakeTCPServer:
    """Simulate connected remote TCP workers."""

    def __init__(self, peers=None):
        self.peers = peers or []

    def connected_peers(self):
        return list(self.peers)


class TestWebWorkerDiscovery(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.db_path = str(
            Path(self.temp_dir.name) / "test.db"
        )

    def tearDown(self):
        self.temp_dir.cleanup()

    def create_service(self, max_concurrency=2):
        return TaskService(
            db_path=self.db_path,
            max_concurrency=max_concurrency,
            enable_tcp=False,
        )

    def test_local_worker_available_when_tcp_disabled(self):
        service = self.create_service()

        peers = service._available_peers()

        self.assertEqual(len(peers), 1)
        self.assertEqual(peers[0].peer_id, PEER_ID)
        self.assertTrue(peers[0].is_eligible)

        service._pool.shutdown(wait=True)

    def test_local_worker_available_when_no_remote_connected(self):
        service = self.create_service()
        service.tcp_server = FakeTCPServer([])

        peers = service._available_peers()

        self.assertEqual(
            [peer.peer_id for peer in peers],
            [PEER_ID],
        )

        service._pool.shutdown(wait=True)

    def test_local_and_remote_workers_are_discovered(self):
        service = self.create_service()
        service.tcp_server = FakeTCPServer(
            ["remote-worker-1"]
        )

        peers = service._available_peers()

        peer_ids = {peer.peer_id for peer in peers}

        self.assertEqual(
            peer_ids,
            {PEER_ID, "remote-worker-1"},
        )

        service._pool.shutdown(wait=True)

    def test_local_worker_remains_available_when_remote_is_at_capacity(self):
        service = self.create_service(max_concurrency=2)
        service.tcp_server = FakeTCPServer(
            ["remote-worker-1"]
        )

        service._remote_running["remote-worker-1"] = 2

        peers = service._available_peers()

        local_peer = next(
            peer for peer in peers
            if peer.peer_id == PEER_ID
        )

        remote_peer = next(
            peer for peer in peers
            if peer.peer_id == "remote-worker-1"
        )

        self.assertTrue(local_peer.is_eligible())
        self.assertFalse(remote_peer.is_eligible())

        service._pool.shutdown(wait=True)

    def test_multiple_remote_workers_are_discovered(self):
        service = self.create_service()
        service.tcp_server = FakeTCPServer(
            [
                "remote-worker-1",
                "remote-worker-2",
                "remote-worker-3",
            ]
        )

        peers = service._available_peers()

        peer_ids = {peer.peer_id for peer in peers}

        self.assertEqual(
            peer_ids,
            {
                PEER_ID,
                "remote-worker-1",
                "remote-worker-2",
                "remote-worker-3",
            },
        )

        self.assertEqual(len(peers), 4)

        service._pool.shutdown(wait=True)


if __name__ == "__main__":
    unittest.main()
