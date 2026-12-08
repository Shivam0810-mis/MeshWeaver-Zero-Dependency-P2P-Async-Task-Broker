# MeshWeaver – Day 28 Architecture, Testing & Review Report

**Project:** MeshWeaver – Zero-Dependency P2P Async Task Broker
**Role:** Member 4 – Integration, Storage & Quality (Team Lead)
**Branch:** `feature/member-4-integration`
**Working environment:** Clean Git worktree (`MeshWeaver-clean-checkout`)
**Day:** 28
**Planned date:** 6 December 2026

---

## 1. Objective

The objective of Day 28 was to review the overall MeshWeaver architecture, verify the available automated test coverage, identify known implementation limitations, and prepare technical explanations for the final project review and viva.

The review focused on the broker, dispatcher, scheduler, worker, shared message models, SQLite storage, CLI, configuration, logging and dashboard integration.

## 2. Architecture Overview

MeshWeaver is organized into multiple components responsible for task management, peer selection, task execution, persistence and user interaction.

### 2.1 Main components

| Component | Responsibility |
|---|---|
| Broker | Task registration, validation, queue management and lifecycle tracking |
| Dispatcher | Assignment creation, message dispatch, ACK handling and reservation management |
| Scheduler | Selects eligible peers using health, CPU usage and available capacity |
| PeerInfo | Represents a peer's current state and available capacity |
| TaskQueue | Maintains pending tasks and supports asynchronous waiting |
| Worker | Registers task handlers and executes synchronous or asynchronous functions |
| Message Model | Defines the shared message structure and serialization contract |
| Database | Persists peer and task information using SQLite |
| App and CLI | Handles application startup, shutdown, configuration and storage initialization |
| Logging | Provides structured JSON logging |
| Web Dashboard | Provides a frontend for task submission, status monitoring and worker information |

### 2.2 Architecture flow

```mermaid
flowchart TD
    A[User / CLI / Dashboard] --> B[Broker]
    B --> C[Task Queue]
    B --> D[Dispatcher]
    D --> E[Scheduler]
    E --> F[PeerInfo]
    D --> G[Shared Message Model]
    G --> H[Transport Interface]
    H -. TCP transport integration boundary .-> I[Remote Peer]
    I -. Task execution integration .-> J[Worker]
    B --> K[(SQLite Database)]
    L[Configuration] --> M[Application Lifecycle]
    M --> B
    M --> K
    M --> N[JSON Logging]
```

**Architecture note:** This diagram represents the reviewed component structure and integration boundaries. The inspected code and tests do not establish a fully operational TCP-based distributed execution path between remote peers.

### 2.3 Task lifecycle

The reviewed task state model includes:

- QUEUED
- ASSIGNING
- ASSIGNED
- RUNNING
- RETRY_WAIT
- COMPLETED
- FAILED
- EXPIRED

The dispatcher tests verify this assignment lifecycle:

```text
Task Submission
      |
      v
    QUEUED
      |
      v
   ASSIGNING
      |
      | TASK_ACK
      v
   ASSIGNED
      |
      | TASK_STARTED
      v
    RUNNING
      |
      | TASK_RESULT
      v
   COMPLETED
```

If transport sending fails, the dispatcher rolls back the unconfirmed assignment and places the task back at the front of the queue.

## 3. Testing and Verification Summary

### 3.1 Full project test suite

The previously executed full test suite produced:

**101 passed, 9 subtests passed in 2.07 seconds.**

Command:

```powershell
pytest -q .\tests
```

### 3.2 Detailed verification runs

| Test area | Command / test file | Result |
|---|---|---:|
| Full project suite | `pytest -q .\tests` | 101 passed + 9 subtests |
| SQLite database | `tests/test_database.py` | 20 passed |
| Broker storage | `tests/test_broker_storage.py` | 8 passed |
| CLI | `tests/test_cli.py` | 4 passed |
| Worker | `worker/test_worker.py` and `tests/test_worker_integration.py` | 20 passed |
| Dispatcher | `tests/test_broker_dispatcher.py` | 7 passed |

**Important:** These test counts overlap with the full project suite and must not be added together to calculate a unique total.

### 3.3 Database verification

SQLite tests verified:

- Peer and task database operations.
- Database migrations.
- Transaction rollback.
- Data preservation.
- Persistence across database restart.

Broker storage tests verified:

- Restoration of queued and active tasks.
- Expiry of overdue tasks after restart.
- Handling of persistence failures.
- Duplicate submission prevention.
- Lifecycle status persistence.

### 3.4 CLI verification

The CLI tests covered:

- Configuration checking.
- Invalid configuration handling.
- Keyboard interruption.
- Normal application runner behaviour.

The following command was executed successfully:

```powershell
python -m meshweaver.cli --check
```

Observed output:

```text
MeshWeaver application started.
MeshWeaver application stopped.
MeshWeaver configuration and storage check passed.
```

The command also created the configured SQLite database in the clean checkout.

### 3.5 Worker verification

The worker test runs verified:

- Handler registration.
- Synchronous task execution.
- Asynchronous handler execution.
- Execution of synchronous handlers through `execute_async()`.
- Multiple task arguments.
- Invalid and unknown handler handling.
- Task-name validation.
- Exception propagation.
- WorkerResult creation and JSON serialization.
- Successful and failed result representation.

The worker tests passed **20 out of 20 tests**.

### 3.6 Dispatcher verification

The dispatcher test suite passed **7 out of 7 tests**.

It verified:

- Peer selection and TASK_SUBMIT message creation.
- Shared Message contract serialization round-trip.
- Transport failure rollback and task requeue.
- TASK_ACK, TASK_STARTED and TASK_RESULT lifecycle.
- Duplicate ACK behaviour.
- Invalid and wrong-peer result rejection.
- Stale and unhealthy peer filtering.
- Maximum attempt handling.
- Empty queue and unsupported message handling.

These tests use an in-memory FakeTransport and simulated peer information. They are not actual TCP networking tests.

### 3.7 End-to-end and multi-peer test review

The inspected end-to-end test verifies a local workflow involving:

- SQLite peer registration.
- Broker task submission.
- Task assignment.
- Worker local execution.
- Task completion and result persistence.

The multi-peer system tests verify scheduling decisions across supplied PeerInfo snapshots, including peer eligibility and assignment persistence.

These tests verify broker-side coordination and local component interaction. They do not demonstrate execution across independent remote machines.

## 4. Known Limitations and Outstanding Integration Gaps

The following points were identified during source-code and test inspection.

### 4.1 TCP and distributed networking

- The shared message model and broker-side transport interface are present.
- The inspected dispatcher tests use FakeTransport.
- Complete TCP/NDJSON transport, live peer discovery and remote message exchange were not verified.
- The dashboard health response explicitly describes transport as local in-process and TCP/P2P networking as not implemented.

### 4.2 Worker networking integration

- The inspected Worker implementation supports local synchronous and asynchronous handler execution.
- Network message reception and sending of task results back to a remote broker were not established by the inspected Worker files.

### 4.3 Dashboard backend integration

- The inspected `web/app.py` imports `web.handlers` and `web.service`.
- These modules were absent from the clean checkout during inspection.
- Consequently, the complete dashboard backend startup and its integration with the broker could not be verified.
- The frontend API service submits task names and arguments, but does not send keyword arguments even though the backend request model includes a `kwargs` field.

### 4.4 Message handling and protocol documentation

- The shared message enum contains 11 message types.
- The inspected `docs/protocol.md` describes ten message types, creating a documentation discrepancy.
- The inspected dispatcher handles TASK_ACK, TASK_STARTED and TASK_RESULT.
- Handling of TASK_REJECT, TASK_FAILED and peer-management messages was not verified in the inspected dispatcher implementation.
- TASK_RESULT completion was tested, but persistence of the returned result payload through the dispatcher was not established.

### 4.5 Delivery guarantees

- The inspected dispatch flow supports rollback and retry after a transport send failure.
- Lost acknowledgements can still lead to repeated execution attempts.
- Exactly-once remote execution is not guaranteed by the inspected implementation.

### 4.6 Configuration validation

- The configuration loader handles missing files, invalid JSON and non-object JSON.
- It does not validate every individual configuration field, type and permitted range.
- The application separately validates the database path.

These limitations should be treated as known integration gaps rather than claimed as completed features.

## 5. Technical Viva Preparation

### Q1. What is MeshWeaver?

MeshWeaver is a peer-to-peer asynchronous task broker project designed around task submission, scheduling, assignment, execution and task-state management.

### Q2. What is a broker?

A broker manages task registration, validation, queues and task lifecycle. It coordinates task assignment to eligible peers.

### Q3. What is a dispatcher?

A dispatcher handles assignment creation and communication through a transport interface. It also processes acknowledgements and task lifecycle messages.

### Q4. What is a scheduler?

A scheduler selects an eligible peer based on information such as CPU usage, health and available task capacity.

### Q5. What is PeerInfo?

PeerInfo is a data model representing a peer's state, including its identifier, CPU usage, running tasks, capacity, health and online status.

### Q6. What is a worker?

A worker registers task handlers and executes the corresponding functions. The inspected implementation supports synchronous and asynchronous execution.

### Q7. Why is SQLite used?

SQLite provides local persistent storage for peer and task information. It also supports database migrations and transaction handling.

### Q8. What is an acknowledgement?

TASK_ACK confirms that a peer has accepted an assignment. It does not mean that the task has completed.

### Q9. What happens if dispatch fails?

The dispatcher rolls back the unconfirmed assignment, releases its reservation and requeues the task so that it can be dispatched again.

### Q10. What is the difference between ASSIGNED and RUNNING?

ASSIGNED means the peer has accepted the task. RUNNING means the peer has reported that execution has started.

### Q11. Does the current test suite prove real P2P networking?

No. The inspected dispatcher tests use FakeTransport, and the end-to-end tests exercise local components. Real TCP communication between independent peers was not established.

### Q12. What was Member 4's responsibility?

Member 4 was responsible for integration, shared models and contracts, storage, application lifecycle, quality verification, documentation and team-level integration review.

## 6. Day 28 Conclusion

The Day 28 review covered the major MeshWeaver components and their responsibilities. The available automated tests were executed successfully in the clean checkout, including the full test suite and focused verification of SQLite, broker storage, CLI, Worker and Dispatcher functionality.

The review also identified important outstanding integration gaps, particularly complete TCP/P2P networking, remote worker communication and dashboard backend availability.

The architecture, test findings and known limitations documented here provide a basis for final acceptance review, project presentation and viva preparation.

**Overall conclusion:** The inspected broker-side logic, local worker execution, SQLite persistence and tested dispatcher lifecycle are functioning according to the verified test cases. Full distributed P2P operation and complete dashboard integration still require further verification.