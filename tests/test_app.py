"""Tests for MeshWeaver application startup and shutdown."""

import json
import tempfile
import unittest
from pathlib import Path

from meshweaver.app import MeshWeaverApp
from meshweaver.core.errors import ConfigurationError


class TestMeshWeaverApp(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.directory = Path(self.temp_dir.name)
        self.config_path = self.directory / "config.json"
        self.database_path = self.directory / "test.db"

        self.config_path.write_text(
            json.dumps({
                "node_id": "test-node",
                "host": "127.0.0.1",
                "port": 5000,
                "database_path": str(self.database_path),
            }),
            encoding="utf-8",
        )

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_application_starts_successfully(self):
        app = MeshWeaverApp(str(self.config_path))

        result = app.start()

        self.assertIs(result, app)
        self.assertTrue(app.is_running)
        self.assertIsNotNone(app.config)
        self.assertIsNotNone(app.database)
        self.assertIsNotNone(app.broker)
        self.assertTrue(self.database_path.exists())

        app.stop()

    def test_start_is_idempotent(self):
        app = MeshWeaverApp(str(self.config_path))

        app.start()
        broker = app.broker
        database = app.database

        app.start()

        self.assertIs(app.broker, broker)
        self.assertIs(app.database, database)

        app.stop()

    def test_application_stops_successfully(self):
        app = MeshWeaverApp(str(self.config_path))
        app.start()

        app.stop()

        self.assertFalse(app.is_running)
        self.assertIsNone(app.config)
        self.assertIsNone(app.database)
        self.assertIsNone(app.broker)

    def test_stop_before_start_is_safe(self):
        app = MeshWeaverApp(str(self.config_path))

        app.stop()

        self.assertFalse(app.is_running)

    def test_invalid_config_path_raises_error(self):
        missing_path = self.directory / "missing.json"
        app = MeshWeaverApp(str(missing_path))

        with self.assertRaises(ConfigurationError):
            app.start()

        self.assertFalse(app.is_running)
        self.assertIsNone(app.broker)
        self.assertIsNone(app.database)

    def test_invalid_database_path_fails_startup(self):
        invalid_config = self.directory / "invalid-db.json"
        invalid_config.write_text(
            json.dumps({
                "database_path": str(self.directory / "missing" / "test.db"),
            }),
            encoding="utf-8",
        )

        app = MeshWeaverApp(str(invalid_config))

        with self.assertRaises(Exception):
            app.start()

        self.assertFalse(app.is_running)
        self.assertIsNone(app.broker)
        self.assertIsNone(app.database)


if __name__ == "__main__":
    unittest.main()
