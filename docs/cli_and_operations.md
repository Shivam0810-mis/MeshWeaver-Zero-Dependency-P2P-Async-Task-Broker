# MeshWeaver CLI and Operations Guide

## 1. Overview

MeshWeaver provides a command-line interface (CLI) to initialize and run the application.

The CLI coordinates configuration loading, logging setup, SQLite storage initialization, and broker initialization through the `MeshWeaverApp` lifecycle manager.

**Current limitation:** The CLI currently initializes the application and broker lifecycle. It does not yet start a TCP listener, peer discovery service, or complete P2P networking layer.

## 2. Requirements

- Python 3.11 or above.
- Git (for cloning the repository).
- No additional third-party runtime packages are required by the core application.

Testing uses Python's `unittest` and `pytest` frameworks. The pytest environment may require pytest and pytest-asyncio to be installed.

## 3. Starting the Application

Run commands from the project root directory.

### Start with the default configuration

```powershell
python -m meshweaver.cli
```

This loads the default configuration, initializes logging and SQLite storage, creates the broker, and keeps the application running until interrupted.

### Start with a custom configuration

```powershell
python -m meshweaver.cli --config my_config.json
```

Replace `my_config.json` with the path to your JSON configuration file.

### Check configuration and storage

```powershell
python -m meshweaver.cli --check
```

This initializes the application dependencies and storage, stops the application, and exits.

Expected success message:

```text
MeshWeaver configuration and storage check passed.
```

Use a custom configuration with:

```powershell
python -m meshweaver.cli --config my_config.json --check
```

## 4. Application Configuration

The default configuration file is:

`meshweaver/config/default_config.json`

Example:

```json
{
    "node_id": "meshweaver-node-1",
    "host": "127.0.0.1",
    "port": 5000,
    "peers": [],
    "database_path": "meshweaver.db",
    "max_concurrent_tasks": 5,
    "heartbeat_interval": 30,
    "max_message_bytes": 1048576,
    "protocol_version": 1
}
```

### Configuration fields

| Field | Default | Description |
|---|---|---|
| `node_id` | `meshweaver-node-1` | Configured node identifier |
| `host` | `127.0.0.1` | Configured host address |
| `port` | `5000` | Configured port |
| `peers` | `[]` | Configured peer list |
| `database_path` | `meshweaver.db` | SQLite database path |
| `max_concurrent_tasks` | `5` | Configured task concurrency limit |
| `heartbeat_interval` | `30` | Configured heartbeat interval |
| `max_message_bytes` | `1048576` | Configured message-size limit in bytes |
| `protocol_version` | `1` | Configured protocol version |

These values describe the available configuration fields. Their presence does not imply that TCP networking or heartbeat exchange is currently active.

### Creating a custom configuration

Create a JSON file, for example `my_config.json`, and provide the required `database_path`:

```json
{
    "node_id": "custom-node",
    "host": "127.0.0.1",
    "port": 5001,
    "peers": [],
    "database_path": "custom_meshweaver.db",
    "max_concurrent_tasks": 5,
    "heartbeat_interval": 30,
    "max_message_bytes": 1048576,
    "protocol_version": 1
}
```

Run the application using:

```powershell
python -m meshweaver.cli --config my_config.json
```

## 5. Application Lifecycle

The `MeshWeaverApp` class manages application initialization and shutdown.

### Startup sequence

1. Load the JSON configuration.
2. Configure application logging.
3. Validate the `database_path` setting.
4. Initialize SQLite storage.
5. Create the Broker instance using the database.
6. Mark the application as running.

The application also prevents repeated initialization when `start()` is called while it is already running.

### Shutdown sequence

The CLI handles a keyboard interrupt (`Ctrl+C`) and invokes the application's stop operation.

The application clears its broker, database, and configuration references and marks itself as stopped.

**Note:** The current `stop()` implementation clears references; it does not explicitly invoke a database connection close method.

## 6. Logging and Error Handling

The application uses the Python logging framework through the shared logging utilities in:

`meshweaver/core/logging_config.py`

The CLI handles startup and runtime exceptions by logging an error and returning exit code `1`.

A keyboard interrupt prints a shutdown message and returns exit code `0`.

Successful configuration and storage checks return exit code `0`.

## 7. Troubleshooting

### Configuration file not found

**Cause:** The specified configuration path does not exist.

**Resolution:** Verify the path and filename.

```powershell
python -m meshweaver.cli --config my_config.json --check
```

### Invalid JSON configuration

**Cause:** The configuration file contains invalid JSON syntax.

**Resolution:** Check the JSON structure, commas, quotation marks, and braces.

### Configuration must contain a JSON object

**Cause:** The top-level JSON content is not an object.

**Resolution:** Use a JSON object beginning with `{` and ending with `}`.

### Missing or invalid database path

**Cause:** The configuration does not contain a non-empty string for `database_path`.

**Resolution:** Add a valid non-empty database path to the JSON configuration.

### Application startup failure

**Cause:** Configuration loading, database initialization, or another startup operation failed.

**Resolution:** Check the logged error, verify the configuration and database path, and retry using `--check`.

## 8. Running Tests

### Run CLI and application lifecycle tests

```powershell
python -m pytest tests/test_app.py tests/test_cli.py -v
```

These tests cover application startup, shutdown, invalid configuration, database-path validation, idempotent startup, CLI check mode, keyboard interrupts, and normal CLI execution.

### Run the complete test suite

```powershell
python -m pytest -q
```

### Run the unittest suite

```powershell
python -m unittest discover -s tests -v
```

### Pytest configuration

The repository's `pytest.ini` contains:

```ini
[pytest]
asyncio_mode = auto
asyncio_default_fixture_loop_scope = function
```

## 9. Verification Evidence

The CLI and application lifecycle test run was verified on Python 3.13.12.

| Verification | Result |
|---|---:|
| `tests/test_app.py` | 6 passed |
| `tests/test_cli.py` | 4 passed |
| Combined execution | 10 passed |
| Execution time | 0.32 seconds |

The full regression suite was previously verified with 116 passed tests and 9 passing subtests. This is historical verification evidence, not a fresh execution recorded in this guide.

## 10. Current Operational Limitations

- The CLI initializes the application and broker but does not start a TCP listener.
- Actual peer discovery and heartbeat exchange are not established by the current CLI implementation.
- Real multi-node task distribution requires further networking integration and end-to-end verification.
- The application stop operation currently clears object references without an explicit database connection close call.

These limitations should be considered when evaluating the current operational readiness of MeshWeaver.