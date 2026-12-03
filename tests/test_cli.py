"""Tests for the MeshWeaver command-line interface."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from meshweaver import cli


class TestMeshWeaverCLI(unittest.TestCase):

    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.directory = Path(self.temp_dir.name)
        self.config_path = self.directory / "config.json"

        self.config_path.write_text(
            json.dumps({
                "node_id": "cli-test-node",
                "host": "127.0.0.1",
                "port": 5000,
                "database_path": str(self.directory / "cli-test.db"),
            }),
            encoding="utf-8",
        )

    def tearDown(self):
        self.temp_dir.cleanup()

    def test_check_command_succeeds(self):
        result = cli.main([
            "--config", str(self.config_path),
            "--check",
        ])

        self.assertEqual(result, 0)

    def test_invalid_config_returns_error_code(self):
        missing_config = self.directory / "missing.json"

        result = cli.main([
            "--config", str(missing_config),
            "--check",
        ])

        self.assertEqual(result, 1)

    @patch("meshweaver.cli.asyncio.run")
    def test_normal_mode_invokes_application_runner(self, mock_run):
        def consume_coroutine(coroutine):
            coroutine.close()

        mock_run.side_effect = consume_coroutine

        result = cli.main(["--config", str(self.config_path)])

        self.assertEqual(result, 0)
        mock_run.assert_called_once()

    @patch("meshweaver.cli.asyncio.run")
    def test_keyboard_interrupt_returns_successful_exit(self, mock_run):
        def interrupt_after_cleanup(coroutine):
            coroutine.close()
            raise KeyboardInterrupt

        mock_run.side_effect = interrupt_after_cleanup

        result = cli.main(["--config", str(self.config_path)])

        self.assertEqual(result, 0)
        mock_run.assert_called_once()


if __name__ == "__main__":
    unittest.main()
