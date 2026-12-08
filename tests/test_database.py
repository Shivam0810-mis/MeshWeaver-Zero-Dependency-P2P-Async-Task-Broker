
import sqlite3
import tempfile
import unittest
from pathlib import Path

from meshweaver.storage.database import Database


class TestDatabase(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        db_path = Path(self.temp_dir.name) / "test_meshweaver.db"

        self.db = Database(str(db_path))
        self.db.initialize()

    def tearDown(self):
        self.temp_dir.cleanup()

    # Peer tests

    def test_add_and_get_peer(self):
        self.db.add_peer("peer-1", "127.0.0.1", 5000)

        peer = self.db.get_peer("peer-1")

        self.assertIsNotNone(peer)
        self.assertEqual(peer["host"], "127.0.0.1")
        self.assertEqual(peer["port"], 5000)

    def test_get_all_peers(self):
        self.db.add_peer("peer-1", "127.0.0.1", 5000)
        self.db.add_peer("peer-2", "127.0.0.2", 5001)

        peers = self.db.get_all_peers()

        self.assertEqual(len(peers), 2)

    def test_update_peer(self):
        self.db.add_peer("peer-1", "127.0.0.1", 5000)

        updated = self.db.update_peer(
            "peer-1", "127.0.0.5", 6000, "active"
        )

        peer = self.db.get_peer("peer-1")

        self.assertTrue(updated)
        self.assertEqual(peer["host"], "127.0.0.5")
        self.assertEqual(peer["status"], "active")

    def test_delete_peer(self):
        self.db.add_peer("peer-1", "127.0.0.1", 5000)

        deleted = self.db.delete_peer("peer-1")

        self.assertTrue(deleted)
        self.assertIsNone(self.db.get_peer("peer-1"))

    # Task tests

    def test_add_and_get_task(self):
        self.db.add_task("task-1", "calculation", '{"value": 10}')

        task = self.db.get_task("task-1")

        self.assertIsNotNone(task)
        self.assertEqual(task["task_type"], "calculation")
        self.assertEqual(task["status"], "pending")
        self.assertIsNone(task["deadline_at"])

    def test_add_task_with_deadline(self):
        deadline = "2026-12-01T12:00:00+00:00"

        self.db.add_task(
            "task-deadline",
            "calculation",
            '{"value": 10}',
            deadline_at=deadline,
        )

        task = self.db.get_task("task-deadline")

        self.assertEqual(task["deadline_at"], deadline)

    def test_get_all_tasks(self):
        self.db.add_task("task-1", "calculation", '{"value": 10}')
        self.db.add_task("task-2", "processing", '{"value": 20}')

        tasks = self.db.get_all_tasks()

        self.assertEqual(len(tasks), 2)

    def test_update_task(self):
        self.db.add_task("task-1", "calculation", '{"value": 10}')

        updated = self.db.update_task(
            "task-1", "completed", result='{"answer": 20}'
        )

        task = self.db.get_task("task-1")

        self.assertTrue(updated)
        self.assertEqual(task["status"], "completed")
        self.assertEqual(task["result"], '{"answer": 20}')

    def test_update_task_deadline(self):
        self.db.add_task("task-1", "calculation", '{"value": 10}')

        deadline = "2026-12-01T12:00:00+00:00"

        updated = self.db.update_task(
            "task-1",
            "assigned",
            deadline_at=deadline,
        )

        task = self.db.get_task("task-1")

        self.assertTrue(updated)
        self.assertEqual(task["deadline_at"], deadline)

    def test_update_task_preserves_deadline_when_omitted(self):
        deadline = "2026-12-01T12:00:00+00:00"

        self.db.add_task(
            "task-1",
            "calculation",
            '{"value": 10}',
            deadline_at=deadline,
        )

        self.db.update_task("task-1", "completed")

        task = self.db.get_task("task-1")

        self.assertEqual(task["deadline_at"], deadline)

    def test_update_task_preserves_optional_fields_when_omitted(self):
        self.db.add_peer("peer-1", "127.0.0.1", 5000)
        self.db.add_task("task-1", "calculation", '{"value": 10}')

        self.db.update_task(
            "task-1",
            "assigned",
            assigned_peer_id="peer-1",
            result='{"answer": 20}',
        )

        updated = self.db.update_task("task-1", "completed")

        task = self.db.get_task("task-1")

        self.assertTrue(updated)
        self.assertEqual(task["status"], "completed")
        self.assertEqual(task["assigned_peer_id"], "peer-1")
        self.assertEqual(task["result"], '{"answer": 20}')

    def test_task_status_persists_after_database_restart(self):
        self.db.add_peer("peer-1", "127.0.0.1", 5000)

        self.db.add_task(
            "task-restart",
            "calculation",
            '{"value": 10}'
        )

        self.db.update_task(
            "task-restart",
            "assigned",
            assigned_peer_id="peer-1"
        )

        restarted_db = Database(self.db.database_path)
        restarted_db.initialize()

        task = restarted_db.get_task("task-restart")

        self.assertIsNotNone(task)
        self.assertEqual(task["status"], "assigned")
        self.assertEqual(task["assigned_peer_id"], "peer-1")

    def test_task_deadline_persists_after_database_restart(self):
        deadline = "2026-12-01T12:00:00+00:00"

        self.db.add_task(
            "task-restart",
            "calculation",
            '{"value": 10}',
            deadline_at=deadline,
        )

        restarted_db = Database(self.db.database_path)
        restarted_db.initialize()

        task = restarted_db.get_task("task-restart")

        self.assertIsNotNone(task)
        self.assertEqual(task["deadline_at"], deadline)

    def test_task_error_persists_after_database_restart(self):
        error_message = "ValueError: Unsupported operation"

        self.db.add_task(
            "task-error",
            "calculation",
            '{"value": 10}',
        )

        self.db.update_task(
            "task-error",
            "failed",
            last_error=error_message,
        )

        # A status update without last_error must preserve the saved error.
        self.db.update_task("task-error", "failed")

        restarted_db = Database(self.db.database_path)
        restarted_db.initialize()

        task = restarted_db.get_task("task-error")

        self.assertIsNotNone(task)
        self.assertEqual(task["status"], "failed")
        self.assertEqual(task["last_error"], error_message)

    def test_delete_task(self):
        self.db.add_task("task-1", "calculation", '{"value": 10}')

        deleted = self.db.delete_task("task-1")

        self.assertTrue(deleted)
        self.assertIsNone(self.db.get_task("task-1"))

    # Migration tests

    def test_initial_migration_version(self):
        connection = self.db.get_connection()
        try:
            versions = connection.execute(
                "SELECT version FROM schema_migrations ORDER BY version"
            ).fetchall()

            self.assertEqual(
                [row["version"] for row in versions],
                [1, 2, 3],
            )
        finally:
            connection.close()

    def test_initialize_does_not_duplicate_migration(self):
        self.db.initialize()
        self.db.initialize()

        connection = self.db.get_connection()
        try:
            count = connection.execute(
                "SELECT COUNT(*) FROM schema_migrations"
            ).fetchone()[0]

            self.assertEqual(count, 3)
        finally:
            connection.close()

    def test_initialize_preserves_existing_data(self):
        self.db.add_peer("peer-migration", "127.0.0.1", 5000)
        self.db.add_task("task-migration", "calculation", '{"value": 10}')

        self.db.initialize()

        self.assertIsNotNone(self.db.get_peer("peer-migration"))
        self.assertIsNotNone(self.db.get_task("task-migration"))

    def test_initialize_applies_new_migration(self):
        legacy_db_path = Path(self.temp_dir.name) / "legacy.db"

        class DatabaseV1(Database):
            def _get_migrations(self):
                migrations = super()._get_migrations()
                return {1: migrations[1]}

        legacy_db = DatabaseV1(str(legacy_db_path))
        legacy_db.initialize()

        # Insert data using the original Version 1 schema.
        connection = legacy_db.get_connection()
        try:
            connection.execute(
                """
                INSERT INTO tasks (
                    task_id, task_type, payload, status
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    "legacy-task",
                    "calculation",
                    '{"value": 10}',
                    "pending",
                ),
            )
            connection.commit()
        finally:
            connection.close()

        # Apply Version 2 migration.
        upgraded_db = Database(str(legacy_db_path))
        upgraded_db.initialize()

        task = upgraded_db.get_task("legacy-task")

        connection = upgraded_db.get_connection()
        try:
            version = connection.execute(
                "SELECT MAX(version) FROM schema_migrations"
            ).fetchone()[0]

            columns = [
                row["name"]
                for row in connection.execute(
                    "PRAGMA table_info(tasks)"
                ).fetchall()
            ]

            self.assertEqual(version, 3)
            self.assertIn("last_error", columns)
            self.assertIn("deadline_at", columns)
            self.assertIsNotNone(task)
            self.assertIsNone(task["deadline_at"])
        finally:
            connection.close()

    def test_initialize_rolls_back_failed_migration(self):
        legacy_db_path = Path(self.temp_dir.name) / "rollback.db"

        class DatabaseV1(Database):
            def _get_migrations(self):
                migrations = super()._get_migrations()
                return {1: migrations[1]}

        legacy_db = DatabaseV1(str(legacy_db_path))
        legacy_db.initialize()

        class DatabaseWithFailedV2(Database):
            def _get_migrations(self):
                migrations = super()._get_migrations()
                migrations[2] = [
                    "ALTER TABLE tasks ADD COLUMN temporary_column TEXT",
                    "INVALID SQL STATEMENT",
                ]
                return migrations

        failing_db = DatabaseWithFailedV2(str(legacy_db_path))

        with self.assertRaises(sqlite3.OperationalError):
            failing_db.initialize()

        connection = failing_db.get_connection()
        try:
            columns = [
                row["name"]
                for row in connection.execute(
                    "PRAGMA table_info(tasks)"
                ).fetchall()
            ]

            version = connection.execute(
                "SELECT MAX(version) FROM schema_migrations"
            ).fetchone()[0]

            self.assertNotIn("temporary_column", columns)
            self.assertNotIn("deadline_at", columns)
            self.assertEqual(version, 1)
        finally:
            connection.close()

    
    def test_multiple_peers_and_tasks_recover_after_database_restart(self):
        self.db.add_peer("peer-1", "127.0.0.1", 5000)
        self.db.add_peer("peer-2", "127.0.0.2", 5001)

        self.db.add_task("task-queued", "calculation", '{"value": 10}')
        self.db.add_task("task-assigned", "processing", '{"value": 20}')
        self.db.add_task("task-completed", "calculation", '{"value": 30}')

        self.db.update_task(
            "task-assigned",
            "assigned",
            assigned_peer_id="peer-1"
        )
        self.db.update_task(
            "task-completed",
            "completed",
            assigned_peer_id="peer-2",
            result='{"answer": 60}'
        )

        restarted_db = Database(self.db.database_path)
        restarted_db.initialize()

        peers = restarted_db.get_all_peers()
        tasks = restarted_db.get_all_tasks()

        self.assertEqual(len(peers), 2)
        self.assertIsNotNone(restarted_db.get_peer("peer-1"))
        self.assertIsNotNone(restarted_db.get_peer("peer-2"))

        self.assertEqual(len(tasks), 3)

        queued = restarted_db.get_task("task-queued")
        assigned = restarted_db.get_task("task-assigned")
        completed = restarted_db.get_task("task-completed")

        self.assertEqual(queued["status"], "pending")
        self.assertEqual(assigned["status"], "assigned")
        self.assertEqual(assigned["assigned_peer_id"], "peer-1")
        self.assertEqual(completed["status"], "completed")
        self.assertEqual(completed["assigned_peer_id"], "peer-2")
        self.assertEqual(completed["result"], '{"answer": 60}')
