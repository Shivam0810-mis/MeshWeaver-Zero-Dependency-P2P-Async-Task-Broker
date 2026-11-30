# MeshWeaver
## Zero-Dependency P2P Async Task Broker

MeshWeaver is a Python-based asynchronous task brokering system developed to handle task distribution, peer management, scheduling, and worker execution using Python's built-in standard library.

The main goal of this project is to create a lightweight and modular task broker that supports SQLite-based data persistence and provides well-defined interfaces between its components.

## Project Objectives

- Register, organize, and manage asynchronous tasks.
- Maintain task queues and monitor their lifecycle.
- Identify suitable peers through scheduling mechanisms.
- Distribute tasks using a transport abstraction.
- Run registered task handlers asynchronously.
- Store peer and task records persistently using SQLite.
- Exchange structured data through shared protocol models.
- Implement structured logging and automated test coverage.

## Technology Stack

- Python 3.11+
- asyncio
- SQLite
- JSON
- unittest
- pytest (development and testing)
- Python logging
- Git and GitHub

## Project Structure

```text
MeshWeaver/
│
├── meshweaver/
│   ├── broker/
│   │   ├── broker.py
│   │   ├── dispatcher.py
│   │   ├── interfaces.py
│   │   ├── models.py
│   │   ├── peers.py
│   │   ├── queue.py
│   │   └── scheduler.py
│   │
│   ├── config/
│   │   └── loader.py
│   │
│   ├── core/
│   │   ├── errors.py
│   │   └── logging_config.py
│   │
│   ├── models/
│   │   ├── enums.py
│   │   └── message.py
│   │
│   └── storage/
│       └── database.py
│
├── worker/
│   ├── registry.py
│   ├── result.py
│   ├── worker.py
│   └── test_worker.py
│
├── tests/
│   ├── test_broker_dispatcher.py
│   ├── test_broker_integration.py
│   ├── test_broker_lifecycle.py
│   ├── test_broker_models.py
│   ├── test_broker_scheduler.py
│   ├── test_broker_storage.py
│   ├── test_config.py
│   ├── test_database.py
│   ├── test_end_to_end.py
│   ├── test_errors.py
│   ├── test_integration_smoke.py
│   ├── test_logging.py
│   ├── test_peer_integration.py
│   └── test_worker_integration.py
│
├── docs/
├── demo_registration.py
├── demo_dispatcher.py
├── demo_queue.py
├── demo_attempt.py
├── demo_schedular.py
└── README.md
```

## Team Responsibilities

| Member | Responsibility |
|---|---|
| Member 1 | Network and P2P |
| Member 2 | Broker and Scheduling |
| Member 3 | Worker and Async Execution |
| Member 4 | Integration, Storage and Quality |

## Implemented Components

### 1. Broker

- Provides task registration and input validation.
- Supports task retrieval and status tracking.
- Maintains an in-memory task queue.
- Prevents duplicate submissions through submission-key deduplication.
- Connects broker operations with scheduling and storage components.

### 2. Scheduler

- Chooses peers according to their current workload.
- Monitors peer health and availability.
- Checks peer capacity and heartbeat freshness.
- Provides consistent and deterministic peer selection.

### 3. Dispatcher

- Coordinates task assignment and dispatch operations.
- Processes task acknowledgements.
- Tracks running and completed task states.
- Handles rollback and task requeuing when dispatch operations fail.

### 4. Worker

- Supports registration of task handlers.
- Executes both synchronous and asynchronous handlers.
- Produces task execution results.
- Manages errors and failures during task execution.

### 5. Storage

- Creates and initializes the SQLite database.
- Maintains database migration information.
- Stores peer details and task records.
- Supports task status modification.
- Retains persisted information across database restarts.

### 6. Configuration and Logging

- Reads application settings from JSON configuration files.
- Provides common error-handling classes.
- Supports structured JSON-based logging.
- Includes reusable logging configuration utilities.

### 7. Shared Models

- Defines message structures and message types.
- Provides common peer and task data models.
- Establishes shared interfaces and communication protocols.

## Installation

The project requires Python version 3.11 or above.

Its core functionality is implemented using Python's standard library, so no additional third-party runtime packages are required.

Clone the repository and open the project directory to begin working with the application.

## Running the Registration Demo

Execute the following command:

```powershell
python demo_registration.py
```

Expected output includes:

```text
Task registered successfully
All registration checks passed.
```

This demonstration checks the task registration process, automatic task ID generation, task retrieval, and basic validation functionality.

## Running Tests

### Complete unittest suite

Run the following command to execute all tests:

```powershell
python -m unittest discover -s tests -v
```

### Worker tests

If pytest is not installed, install the required testing packages:

```powershell
python -m pip install pytest pytest-asyncio
```

Execute the worker test file using:

```powershell
python -m pytest worker/test_worker.py -v
```

### Integration smoke test

```powershell
python -m unittest tests.test_integration_smoke -v
```

## Python Syntax Check

Use the following command to compile the project modules and check for Python syntax errors:

```powershell
python -m compileall meshweaver tests worker
```

## Latest Verification Results

The most recent confirmed full regression test execution took place on 28 November 2026.

| Verification | Result |
|---|---:|
| Complete unittest suite | 79/79 passed |
| Execution time | 2.626 seconds |

The Day 17 validation activities introduced additional test coverage for malformed task payloads, task expiry conditions, and invalid execution results.

These changes were successfully committed under the following commit:

`33cfa2e test: add day 17 expiry and dispatcher validation coverage`

Branch: `feature/member-4-integration`

### Earlier Day 14 Verification

The following test results were documented during the Day 14 mid-review preparation:

| Verification | Result |
|---|---:|
| Registration demo | Passed |
| Integration smoke test | 1/1 passed |
| Complete unittest suite | 77/77 passed |
| Worker pytest suite | 15/15 passed |
| Compile check | Passed |

These results represent previous verification activities and are maintained as historical project evidence rather than the latest test results.

## Project Development Progress

MeshWeaver follows a 30-day development schedule divided into four implementation phases.

### Week 1 – Foundation (9–15 November 2026)

Focus areas:
- Establishing the initial project architecture and package structure.
- Defining shared models and protocol contracts.
- Setting up the initial SQLite database.
- Implementing configuration management and error handling.
- Performing initial component integration and smoke testing.

### Week 2 – Core Integration (16–22 November 2026)

Focus areas:
- Connecting Broker, Worker, and Storage components.
- Testing task lifecycle management and data persistence.
- Conducting integration tests and regression checks.
- Preparing mid-review documentation and demonstrations.
- Updating the README and other technical documentation.

### Week 3 – Reliability (23–29 November 2026)

Planned focus areas:
- Testing peer failure scenarios and reconnection behaviour.
- Verifying task retries, deadlines, and deduplication.
- Handling invalid payloads and execution results.
- Testing SQLite persistence and recovery.
- Developing multi-peer system integration tests.
- Updating API and protocol documentation.

### Week 4 – Final Integration (30 November–8 December 2026)

Planned focus areas:
- Bringing all application components together.
- Improving CLI functionality and application lifecycle management.
- Executing complete system regression tests.
- Testing installation in a clean environment.
- Completing final documentation and demonstration preparation.

**Development Status:** Week 1 and Week 2 activities have been completed according to the current project progress report. Day 17 reliability validation has also been completed and committed as `33cfa2e`. The remaining Week 3 activities (Days 18–20), including persistence recovery, multi-peer testing, and documentation and regression improvements, have not yet been confirmed as completed.

Any planned functionality will only be treated as implemented after its source code and relevant test results have been verified.

## Architecture and Networking Status

MeshWeaver is organized into separate modules for broker operations, scheduling, dispatching, worker execution, storage, configuration, and shared messaging.

The dispatcher currently follows a transport protocol abstraction. This establishes a communication interface between components but does not independently confirm that a complete TCP networking implementation is available.

Real multi-node TCP communication and distributed task execution remain separate integration requirements until they have been successfully verified through end-to-end testing.

The current submission deduplication mechanism and dispatcher reservations operate locally within an individual Broker instance. The project does not claim distributed exactly-once task execution.

Configuration

The default application configuration is stored at:

meshweaver/config/default_config.json

The configuration loading module is available at:

meshweaver/config/loader.py

Example usage:

from meshweaver.config.loader import load_config

config = load_config()
print(config)

Documentation

Additional technical information, development records, and mid-review testing evidence are organized within the project's docs/ directory.

Development Workflow

Every team member contributes through their assigned Git branch.

Project changes are coordinated and integrated using Git and GitHub.

Pull requests provide a process for reviewing and integrating contributions.

Automated testing is used to check component functionality and reliability.

Technical documentation is maintained and updated throughout development.

MeshWeaver – Zero-Dependency P2P Async Task Broker