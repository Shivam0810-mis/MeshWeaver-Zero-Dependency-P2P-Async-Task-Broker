# MeshWeaver Broker & Scheduling

The broker owns task registration, the pending queue, peer selection,
assignment dispatch, acknowledgement (ACK) handling, retries, deadlines,
and deduplication. Everything uses the Python standard library only.

## Components

| Module | Role |
|--------|------|
| `models.py` | `Task`, `TaskStatus`, allowed transitions, deadline validation |
| `queue.py` | `InMemoryTaskQueue` pending queue |
| `peers.py` | `PeerInfo` and `PeerHealth` |
| `scheduler.py` | `LeastLoadedScheduler` picks an eligible peer |
| `broker.py` | `Broker`: submission, validation, deadlines, deduplication, retry requeue |
| `dispatcher.py` | `DispatchBroker`: assignments, dispatch, ACKs, retry policy |
| `config.py` | `BrokerConfig`: validated retry, ACK-timeout and deadline policy |

## Task lifecycle

```text
QUEUED -> ASSIGNING -> ASSIGNED -> RUNNING -> (terminal)
              |            |          |
              +------------+----------+--> RETRY_WAIT -> QUEUED   (attempts remain)
              +------------+----------+--> FAILED                 (attempts exhausted)
              +------------+----------+--> EXPIRED                (deadline passed)
```

- Terminal statuses are listed in `TERMINAL_STATUSES`.
- Transitions are validated against `ALLOWED_TRANSITIONS`; invalid
  transitions raise `InvalidTaskTransitionError`.

## Scheduling and dispatch flow

1. A task is submitted and placed in the pending queue as `QUEUED`.
2. `assign_next(peers)` asks the scheduler for the least-loaded eligible
   peer, moves the task to `ASSIGNING`, increments `attempt_count`, and
   reserves capacity on that peer.
3. `dispatch_next(peers, transport)` does the same and then sends
   `TASK_SUBMIT` through the transport. If sending fails, the assignment
   is rolled back (reservation released, attempt counter reverted, task
   requeued at the front) and the error is re-raised.
4. The worker replies with `TASK_ACK` or `TASK_REJECT`, then
   `TASK_STARTED`, and finally `TASK_RESULT` or `TASK_FAILED`.
   `handle_message(message)` is the adapter for these messages.

If no peer is eligible, `assign_next` returns `None` and the queue is not
consumed. Worker execution timeouts belong to the worker module; the
broker only enforces the acceptance-ACK timeout.

## Retries

- Each task has `max_attempts` (default 3) and an `attempt_count`.
- An unacknowledged assignment is failed by `process_ack_timeouts()` once
  `ack_timeout` has passed. Acknowledged (`ASSIGNED` or `RUNNING`)
  assignments are never timed out by this check.
- `fail_assignment(assignment_id, peer_id, error)` releases the peer
  reservation, invalidates the assignment id, and then:
  - marks the task `EXPIRED` if its deadline has passed,
  - marks it `FAILED` if `attempt_count >= max_attempts`,
  - otherwise moves it `RETRY_WAIT -> QUEUED` and requeues it.
- Late messages that carry an old assignment id are ignored and return
  `False`, so they cannot change a newer attempt.

### Example

```python
from meshweaver.broker import DispatchBroker, PeerInfo

broker = DispatchBroker(ack_timeout=5.0)
task = broker.submit_task("compute", 10, 20)
peers = [PeerInfo("peer-a", cpu_usage=10, running_tasks=0, max_tasks=1)]

assignment = broker.assign_next(peers)       # task is ASSIGNING, attempt 1
broker.fail_assignment(
    assignment.assignment_id, assignment.peer_id, "worker crashed"
)                                            # task is QUEUED again
```

## Deadlines

- Deadlines must be timezone-aware datetimes; they are stored in UTC.
  Naive datetimes raise `TaskValidationError`.
- A task already past its deadline at submission is not enqueued.
- Queued or retrying tasks past their deadline become `EXPIRED`
(`expire_overdue_tasks()` sweeps and the checks inside
`requeue_retry_task` and `fail_assignment`).

## Deduplication

Idempotent submission methods (`submit_task_once` and `submit_task_once_with_deadline`) return the existing
task when the same idempotency key is submitted again, so a task is not
registered or executed twice. Retries reuse the same task and never create
a duplicate.

## Configuration

`BrokerConfig` validates and centralizes the policy values.

| Field | Default | Valid range |
|-------|---------|-------------|
| `max_attempts` | 3 | integer 1-10 |
| `ack_timeout` | 5.0 s | greater than 0, up to 300 |
| `default_deadline_seconds` | `None` | `None`, or greater than 0 up to 7 days |

```python
from meshweaver.broker import BrokerConfig, DispatchBroker

config = BrokerConfig(max_attempts=3, ack_timeout=5.0)
broker = DispatchBroker(**config.dispatch_options())
```

Invalid values raise `BrokerConfigError` listing every problem at once.
`config.deadline_from(now)` returns a UTC deadline from the default
seconds, and `config.task_options(now)` returns `max_attempts` and
`deadline_at` values for task submission.

## Logging

The broker logs through the standard `logging` module under
`meshweaver.broker.dispatcher` and `meshweaver.broker.broker`:

- `INFO`: assignment created, task scheduled for retry, task requeued.
- `WARNING`: ACK timeout, dispatch failure, retries exhausted,
  task expired.

```python
import logging
logging.basicConfig(level=logging.INFO)
```

## Running the tests

```powershell
py -3.12 -m unittest discover -s tests -t .
py -3.12 -m unittest tests.test_broker_retries tests.test_broker_retry_exhaustion -v
```

Broker tests use injectable fake clocks, so no real sleeping or sockets
are needed.