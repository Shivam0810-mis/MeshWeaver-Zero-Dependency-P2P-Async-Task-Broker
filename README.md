# MeshWeaver
## Zero-Dependency P2P Async Task Broker

MeshWeaver is a Python-based asynchronous task brokering system designed to manage task registration, peer management, scheduling, task distribution, and worker execution. Its core functionality is built with Python's standard library, keeping the application lightweight and avoiding third-party runtime dependencies.

The project aims to provide a modular task broker with SQLite-based persistence and clearly defined interfaces between its components. These interfaces make it possible to develop, test, and integrate the broker, scheduler, dispatcher, worker, storage, and messaging components independently.

## Table of Contents

- [Project Objectives](#project-objectives)
- [Technology Stack](#technology-stack)
- [Project Structure](#project-structure)
- [Team Responsibilities](#team-responsibilities)
- [Implemented Components](#implemented-components)
- [Installation](#installation)
- [Running the Registration Demo](#running-the-registration-demo)
- [Running the Application Using CLI](#running-the-application-using-cli)
- [Running Tests](#running-tests)
- [Python Syntax Check](#python-syntax-check)
- [Latest Verification Results](#latest-verification-results)
- [Project Development Progress](#project-development-progress)
- [Architecture and Networking Status](#architecture-and-networking-status)
- [Configuration](#configuration)
- [Logging and Troubleshooting](#logging-and-troubleshooting)
- [Documentation](#documentation)
- [Development Workflow](#development-workflow)

## Project Objectives

MeshWeaver is being developed around the following objectives:

- **Task registration and management:** Register, organize, and manage asynchronous tasks.
- **Task lifecycle tracking:** Maintain task queues and monitor task states throughout their lifecycle.
- **Peer selection:** Identify suitable peers through scheduling mechanisms.
- **Task distribution:** Distribute tasks through a transport abstraction.
- **Asynchronous execution:** Execute registered task handlers asynchronously.
- **Persistent storage:** Store peer and task records in SQLite so that information can be retained across database restarts.
- **Shared communication models:** Exchange structured data through common protocol models.
- **Reliability and maintainability:** Provide structured logging and automated test coverage.

## Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11+ | Primary programming language |
| `asyncio` | Asynchronous task execution and coordination |
| SQLite | Persistent storage for task and peer records |
| JSON | Configuration and structured data representation |
| `unittest` | Main automated test framework |
| `pytest` | Development and testing, including worker tests |
| Python logging | Application logging |
| Git and GitHub | Version control and team collaboration |

## Project Structure

The repository is organized into separate packages and modules so that broker operations, worker execution, storage, configuration, shared models, and tests remain clearly separated.

```text
MeshWeaver/
├── meshweaver/
│   ├── broker/
│   │   ├── __init__.py
│   │   ├── broker.py
│   │   ├── dispatcher.py
│   │   ├── interfaces.py
│   │   ├── models.py
│   │   ├── peers.py
│   │   ├── queue.py
│   │   └── scheduler.py
│   ├── config/
│   │   ├── __init__.py
│   │   ├── default_config.json
│   │   ├── demo_config.json
│   │   └── loader.py
│   ├── core/
│   │   ├── __init__.py
│   │   ├── errors.py
│   │   └── logging_config.py
│   ├── models/
│   │   ├── __init__.py
│   │   ├── enums.py
│   │   └── message.py
│   ├── storage/
│   │   ├── __init__.py
│   │   └── database.py
│   ├── __init__.py
│   ├── app.py
│   └── cli.py
├── worker/
│   ├── __init__.py
│   ├── registry.py
│   ├── result.py
│   ├── test_worker.py
│   └── worker.py
├── tests/
│   ├── __init__.py
│   ├── test_app.py
│   ├── test_broker_dispatcher.py
│   ├── test_broker_integration.py
│   ├── test_broker_lifecycle.py
│   ├── test_broker_models.py
│   ├── test_broker_scheduler.py
│   ├── test_broker_storage.py
│   ├── test_cli.py
│   ├── test_config.py
│   ├── test_database.py
│   ├── test_end_to_end.py
│   ├── test_errors.py
│   ├── test_helpers.py
│   ├── test_integration_smoke.py
│   ├── test_logging.py
│   ├── test_peer_integration.py
│   ├── test_system.py
│   └── test_worker_integration.py
├── docs/
│   ├── mid_review/
│   │   ├── architecture.md
│   │   ├── contribution_log.md
│   │   ├── day15_review_and_integration_plan.md
│   │   ├── mid_review_checklist.md
│   │   └── test_evidence.md
│   ├── cli_and_operations.md
│   ├── protocol.md
│   ├── quick_start.md
│   ├── system_regression_report.md
│   ├── team_workflow.md
│   ├── week1_demo.md
│   └── week2_weekly_report.md
├── demo_attempt.py
├── demo_dispatcher.py
├── demo_queue.py
├── demo_registration.py
├── demo_schedular.py
├── pytest.ini
└── README.md
```

### Main Directories at a Glance

- `meshweaver/broker/` contains the broker, dispatcher, peer, queue, scheduler, model, and interface modules.
- `meshweaver/config/` contains configuration-loading functionality and JSON configuration files.
- `meshweaver/core/` contains common error-handling and logging configuration utilities.
- `meshweaver/models/` contains shared enums and message definitions.
- `meshweaver/storage/` contains database functionality.
- `meshweaver/app.py` coordinates application initialization and shutdown.
- `meshweaver/cli.py` provides the command-line interface.
- `worker/` contains task-handler registration, execution, result handling, and worker tests.
- `tests/` contains broker, storage, configuration, logging, peer, worker, application, CLI, and integration tests.
- `docs/` contains technical documentation, project records, and verification evidence.
- Root-level demo scripts demonstrate registration, dispatching, queue behaviour, attempts, and scheduling.

## Team Responsibilities

The project work is divided across four team members, with each member responsible for a specific area.

| Member | Responsibility |
|---|---|
| Member 1 | Network and P2P |
| Member 2 | Broker and Scheduling |
| Member 3 | Worker and Async Execution |
| Member 4 | Integration, Storage and Quality |

## Implemented Components

The following sections describe the components and capabilities recorded as implemented in the current project documentation.

### 1. Broker

The Broker provides the main task-management entry point. Its responsibilities include:

- Registering tasks and validating task inputs before accepting them.
- Retrieving registered tasks and tracking their status.
- Maintaining an in-memory task queue.
- Preventing duplicate submissions through submission-key deduplication.
- Connecting broker operations with scheduling and storage components.

### 2. Scheduler

The Scheduler is responsible for selecting an appropriate peer for task execution. Its documented capabilities include:

- Selecting peers according to their current workload.
- Monitoring peer health and availability.
- Checking peer capacity and heartbeat freshness.
- Providing consistent and deterministic peer-selection behaviour.

### 3. Dispatcher

The Dispatcher coordinates task assignment and dispatch operations between the broker and the transport interface. Its responsibilities include:

- Coordinating task assignment and dispatch.
- Processing task acknowledgements.
- Tracking tasks in running and completed states.
- Rolling back and requeuing tasks when dispatch operations fail.

### 4. Worker

The Worker handles the execution of registered task handlers. Its documented capabilities include:

- Registering task handlers.
- Executing both synchronous and asynchronous handlers.
- Producing task-execution results.
- Managing errors and failures that occur during task execution.

### 5. Storage

The Storage component provides SQLite-based persistence. Its responsibilities include:

- Creating and initializing the SQLite database.
- Maintaining database migration information.
- Storing peer details and task records.
- Supporting task-status modifications.
- Retaining persisted information across database restarts.

### 6. Configuration and Logging

Configuration and logging utilities provide shared application-level support:

- Reading application settings from JSON configuration files.
- Providing common error-handling classes.
- Supporting structured, JSON-based logging.
- Providing reusable logging configuration utilities.

### 7. Shared Models

Shared models establish common data structures and contracts across the application:

- Defining message structures and message types.
- Providing common peer and task data models.
- Establishing shared interfaces and communication protocols.

### 8. Application Lifecycle and CLI

The application lifecycle and CLI components provide a unified entry point for initializing and managing the application.

Their responsibilities include:

- Loading application configuration.
- Configuring application logging.
- Initializing SQLite storage.
- Creating the Broker instance.
- Managing application startup and shutdown.
- Supporting configuration and storage validation through CLI check mode.
- Handling keyboard interrupts and startup errors.

## Installation

### Requirements

- Python **3.11 or above**.
- Git, if you are cloning the repository.

MeshWeaver's core functionality uses Python's standard library. Therefore, no additional third-party packages are required to run the core application.

### Get the Source Code

Clone the repository using its GitHub repository URL, then open the project directory:

```powershell
git clone https://github.com/Shivam0810-mis/MeshWeaver-Zero-Dependency-P2P-Async-Task-Broker.git
cd MeshWeaver-Zero-Dependency-P2P-Async-Task-Broker
```

### Testing Dependencies

The core application does not require third-party runtime packages. For the pytest-based worker tests and asynchronous pytest support, install the testing dependencies:

```powershell
python -m pip install pytest pytest-asyncio
```

## Running the Registration Demo

From the project root directory, run:

```powershell
python demo_registration.py
```

The documented expected output is:

```text
Task registered successfully
All registration checks passed.
```

This demo checks the task-registration flow, including automatic task ID generation, task retrieval, and basic input-validation functionality.

## Running the Application Using CLI

MeshWeaver provides a command-line interface to initialize and run the application.

All commands should be executed from the project root directory.

### 1. Start the Application

To start the application using the default configuration:

```powershell
python -m meshweaver.cli
```

This command:

1. Loads the default JSON configuration.
2. Configures application logging.
3. Validates the database path.
4. Initializes SQLite storage.
5. Creates the Broker instance.
6. Keeps the application running until interrupted.

### 2. Start with a Custom Configuration

To use a custom JSON configuration file:

```powershell
python -m meshweaver.cli --config my_config.json
```

Replace `my_config.json` with the path to your configuration file.

### 3. Check Configuration and Storage

To verify configuration loading and storage initialization without keeping the application running:

```powershell
python -m meshweaver.cli --check
```

Expected successful output:

```text
MeshWeaver configuration and storage check passed.
```

To check a custom configuration:

```powershell
python -m meshweaver.cli --config my_config.json --check
```

### 4. Stop the Application

When running in normal mode, press:

```text
Ctrl+C
```

The CLI handles the keyboard interrupt and invokes the application's stop operation.

Expected shutdown message:

```text
MeshWeaver shutdown requested.
```

### 5. Exit Codes

| Exit code | Meaning |
|---|---|
| `0` | Successful execution or graceful shutdown |
| `1` | Application startup or runtime error |

## Running Tests

The project includes a complete `unittest` suite, worker-specific tests, and integration tests.

### 1. Run the Complete `unittest` Suite

Run the following command from the project root:

```powershell
python -m unittest discover -s tests -v
```

This discovers and executes the tests under the `tests/` directory, displaying each test result in verbose mode.

### 2. Run the Worker Tests

The worker test file can be executed with `pytest`. If `pytest` is not already installed, install the required testing packages:

```powershell
python -m pip install pytest pytest-asyncio
```

Then run:

```powershell
python -m pytest worker/test_worker.py -v
```

### 3. Run the Integration Smoke Test

To execute the integration smoke test separately, use:

```powershell
python -m unittest tests.test_integration_smoke -v
```

### 4. Run CLI and Application Lifecycle Tests

To test the application startup, shutdown, and CLI functionality:

```powershell
python -m pytest tests/test_app.py tests/test_cli.py -v
```

These tests cover:

- Successful application startup.
- Successful application shutdown.
- Invalid configuration paths.
- Invalid database paths.
- Idempotent application startup.
- Safe shutdown before startup.
- CLI configuration and storage check.
- Invalid configuration error handling.
- Keyboard interrupt handling.
- Normal CLI execution.

### 5. Run the Complete Pytest Suite

To execute the complete test suite using pytest:

```powershell
python -m pytest -v
```

For a shorter output format:

```powershell
python -m pytest -q
```

### 6. Pytest Configuration

The repository contains a `pytest.ini` file with the following configuration:

```ini
[pytest]
asyncio_mode = auto
asyncio_default_fixture_loop_scope = function
```

- `asyncio_mode = auto` enables automatic handling of asynchronous tests by pytest-asyncio.
- `asyncio_default_fixture_loop_scope = function` sets the default event-loop scope for asynchronous fixtures to the individual test function.

## Python Syntax Check

Python's built-in `compileall` module can be used to compile the project modules and check for Python syntax errors.

Run:

```powershell
python -m compileall meshweaver tests worker
```

A successful run checks the Python files in the `meshweaver`, `tests`, and `worker` directories for syntax and compilation issues.

## Latest Verification Results

### Full Regression Verification - 5 December 2026

The full pytest regression suite was executed in the following environment:

| Environment | Version |
|---|---|
| Operating System | Windows |
| Python | 3.13.12 |
| pytest | 9.1.1 |
| pytest-asyncio | 1.5.0 |

Command:

```powershell
python -m pytest -v
```

| Verification | Result |
|---|---:|
| Complete pytest suite | **116 passed** |
| Additional subtests | **9 passed** |
| Failed tests | **0** |
| Execution time | **3.41 seconds** |

### CLI and Application Lifecycle Verification - 4 December 2026

The focused test command was:

```powershell
python -m pytest tests/test_app.py tests/test_cli.py -v
```

| Test module | Result |
|---|---:|
| `tests/test_app.py` | 6/6 passed |
| `tests/test_cli.py` | 4/4 passed |
| **Total** | **10/10 passed** |

Execution time: **0.32 seconds**.

### Day 17 Validation Activities

The Day 17 validation activities added further test coverage for:

- Malformed task payloads.
- Task-expiry conditions.
- Invalid execution results.

These changes were committed with the following details:

| Item | Recorded Value |
|---|---|
| Commit | `33cfa2e test: add day 17 expiry and dispatcher validation coverage` |
| Branch | `feature/member-4-integration` |

### Earlier Day 14 Verification

The following results were documented during preparation for the Day 14 mid-review. They are retained here as historical verification evidence and should not be confused with the latest results above.

| Verification | Result |
|---|---:|
| Registration demo | Passed |
| Integration smoke test | 1/1 passed |
| Complete `unittest` suite | 77/77 passed |
| Worker `pytest` suite | 15/15 passed |
| Compile check | Passed |

These are earlier results from a previous verification stage.

## Project Development Progress

MeshWeaver follows a **30-day development schedule** organized into four implementation phases. The focus areas and status recorded for each week are outlined below.

### Week 1 - Foundation (9-15 November 2026)

**Focus Areas:**

- Establishing the initial project architecture and package structure.
- Defining shared models and protocol contracts.
- Setting up the initial SQLite database.
- Implementing configuration management and error handling.
- Performing initial component integration and smoke testing.

### Week 2 - Core Integration (16-22 November 2026)

**Focus Areas:**

- Connecting the Broker, Worker, and Storage components.
- Testing task-lifecycle management and data persistence.
- Conducting integration tests and regression checks.
- Preparing mid-review documentation and demonstrations.
- Updating the README and other technical documentation.

### Week 3 - Reliability (23-29 November 2026)

**Focus Areas:**

- Testing peer-failure scenarios and reconnection behaviour.
- Verifying task retries, deadlines, and deduplication.
- Handling invalid payloads and execution results.
- Testing SQLite persistence and recovery.
- Developing multi-peer system integration tests.
- Updating API and protocol documentation.

### Week 4 - Final Integration (30 November-8 December 2026)

**Focus Areas:**

- Bringing all application components together.
- Improving CLI functionality and application-lifecycle management.
- Executing complete system regression tests.
- Testing installation in a clean environment.
- Completing final documentation and demonstration preparation.

### Development Status

According to the current project progress and verification evidence:

- Week 1 and Week 2 activities have been completed.
- Day 17 reliability validation has also been completed and committed as `33cfa2e`.
- Multi-peer system tests and persistence recovery work have been added.
- CLI and application lifecycle implementation has been completed and tested.
- The CLI and application lifecycle tests pass 10/10.
- The latest full pytest regression run passed 116 tests and 9 additional subtests.

A planned activity is not treated as an implemented feature merely because it appears in the schedule. Functionality is considered implemented only after the relevant source code and test results have been verified.

## Architecture and Networking Status

MeshWeaver is divided into modules for broker operations, scheduling, dispatching, worker execution, storage, configuration, and shared messaging. This modular structure provides separate responsibilities and defined interfaces between the main parts of the application.

### Transport Abstraction and TCP Networking

The Dispatcher currently follows a **transport protocol abstraction**. This provides a communication interface between components; however, the presence of this abstraction does not, by itself, confirm that a complete TCP networking implementation is available.

Real multi-node TCP communication and distributed task execution remain separate integration requirements. They should only be considered verified after successful end-to-end testing.

The current application CLI initializes the configuration, logging, database, and broker. It does not yet start a TCP listener or a complete peer-to-peer networking service.

### Multi-Peer Testing Limitations

The current multi-peer system tests use in-memory peer information and simulated load. Dispatcher tests use a fake transport.

These tests provide useful integration and regression coverage, but they do not establish successful communication between separate remote nodes or processes.

### Deduplication and Execution Guarantees

The current submission-deduplication mechanism and dispatcher reservations operate locally within an individual Broker instance.

Consequently, the project does **not** claim distributed exactly-once task execution. Local duplicate-submission handling should not be interpreted as a guarantee that a task can execute exactly once across a distributed network of nodes.

### Networking Work Remaining

The following work remains part of the networking integration:

- Implementing and verifying real TCP communication.
- Connecting separate MeshWeaver processes.
- Implementing and testing peer discovery and communication.
- Verifying remote task dispatch and acknowledgement handling.
- Verifying execution-result delivery and persistence through the complete dispatcher flow.
- Testing disconnect, reconnect, and communication-failure scenarios.
- Running end-to-end tests across multiple nodes or processes.

These items should be marked complete only after implementation and corresponding tests have been verified.

## Configuration

The default application configuration is stored at:

```text
meshweaver/config/default_config.json
```

The configuration-loading module is located at:

```text
meshweaver/config/loader.py
```

### Default Configuration

The current default JSON configuration is:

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

### Configuration Fields

| Field | Default Value | Description |
|---|---|---|
| `node_id` | `meshweaver-node-1` | Configured node identifier |
| `host` | `127.0.0.1` | Configured host address |
| `port` | `5000` | Configured port |
| `peers` | `[]` | Configured peer list |
| `database_path` | `meshweaver.db` | SQLite database path |
| `max_concurrent_tasks` | `5` | Configured task concurrency limit |
| `heartbeat_interval` | `30` | Configured heartbeat interval |
| `max_message_bytes` | `1048576` | Configured maximum message size in bytes |
| `protocol_version` | `1` | Configured protocol version |

These fields describe the available configuration settings. Their presence does not imply that all networking-related functionality is currently active.

### Example Usage

```python
from meshweaver.config.loader import load_config

config = load_config()
print(config)
```

Calling `load_config()` loads the default application configuration, which can then be accessed through the returned `config` object.

### Using a Custom Configuration

Create a JSON configuration file, for example `my_config.json`:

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

To validate the custom configuration and initialize storage:

```powershell
python -m meshweaver.cli --config my_config.json --check
```

## Logging and Troubleshooting

### Logging

MeshWeaver uses Python's built-in logging framework through shared logging utilities located at:

```text
meshweaver/core/logging_config.py
```

The application configures logging during startup and uses the shared logger for application lifecycle messages.

The CLI logs application startup or runtime exceptions through the `meshweaver.cli` logger.

### Common Troubleshooting Scenarios

#### 1. Configuration File Not Found

**Cause:** The specified configuration file does not exist at the provided path.

**Resolution:** Verify the filename and path, then retry:

```powershell
python -m meshweaver.cli --config my_config.json --check
```

#### 2. Invalid JSON Configuration

**Cause:** The JSON file contains invalid syntax, such as missing commas, quotation marks, or braces.

**Resolution:** Validate the JSON structure and ensure that the file contains a valid JSON object.

#### 3. Configuration Must Contain a JSON Object

**Cause:** The top-level JSON content is not an object.

**Resolution:** Use a JSON object beginning with `{` and ending with `}`.

#### 4. Missing or Invalid Database Path

**Cause:** The configuration does not contain a non-empty string for `database_path`.

**Resolution:** Add a valid database path to the configuration file.

Example:

```json
{
    "database_path": "meshweaver.db"
}
```

#### 5. Application Startup Failure

**Cause:** Configuration loading, database initialization, or another startup operation has failed.

**Resolution:**

- Verify the configuration file path.
- Check the JSON syntax.
- Ensure `database_path` is valid.
- Run the application using `--check` to verify configuration and storage initialization.

```powershell
python -m meshweaver.cli --check
```

#### 6. Application Shutdown

To stop the application during normal CLI execution, press `Ctrl+C`.

The CLI handles the keyboard interrupt and invokes the application stop operation.

## Documentation

Additional technical information, development records, and mid-review testing evidence are organized in the project's `docs/` directory.

| Document | Description |
|---|---|
| `docs/protocol.md` | Protocol and messaging documentation |
| `docs/team_workflow.md` | Team collaboration workflow |
| `docs/week1_demo.md` | Week 1 demonstration documentation |
| `docs/week2_weekly_report.md` | Week 2 progress report |
| `docs/quick_start.md` | Quick-start instructions |
| `docs/cli_and_operations.md` | CLI usage, configuration, application lifecycle, and troubleshooting guide |
| `docs/system_regression_report.md` | System regression results, test evidence, and identified integration limitations |
| `docs/mid_review/architecture.md` | Mid-review architecture documentation |
| `docs/mid_review/contribution_log.md` | Mid-review contribution records |
| `docs/mid_review/day15_review_and_integration_plan.md` | Day 15 review and integration plan |
| `docs/mid_review/mid_review_checklist.md` | Mid-review checklist |
| `docs/mid_review/test_evidence.md` | Mid-review testing evidence |

The documentation is intended to complement this README with more detailed implementation notes, development records, and verification evidence.

## Development Workflow

MeshWeaver is developed collaboratively using Git and GitHub. The team's workflow includes the following practices:

1. **Branch-based contributions:** Every team member contributes through their assigned Git branch.
2. **Coordinated integration:** Project changes are coordinated and integrated using Git and GitHub.
3. **Pull-request review:** Pull requests provide a process for reviewing contributions before they are integrated.
4. **Automated verification:** Automated tests are used to check component functionality and reliability.
5. **Maintained documentation:** Technical documentation is updated throughout development to reflect project progress and implementation details.

---

**MeshWeaver - Zero-Dependency P2P Async Task Broker**
