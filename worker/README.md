
# MeshWeaver – Worker Module

## Overview

The Worker module is responsible for executing tasks assigned by the MeshWeaver broker.

It supports:
- Task-handler registration.
- Synchronous task execution.
- Asynchronous task execution.
- Bounded concurrent execution.
- Task execution timeouts.
- Exception handling.
- Task payload validation.
- Worker result creation and serialization.
- Task and assignment ID tracking.
- Queue-based task processing.
- Graceful worker shutdown.

## Project Structure

```text
worker/
├── __init__.py
├── worker.py
├── registry.py
├── result.py
├── test_worker.py
├── README.md
└── examples/
    └── handler_examples.py
```

## 1. Handler Registration

A handler is a Python function that performs a particular task.

The Worker uses a handler registry to associate task names with functions.

Example:

```python
from worker.worker import Worker

def addition(a, b):
    return a + b

worker = Worker()

worker.register_handler("addition", addition)

result = worker.execute("addition", 10, 20)

print(result)
```

Output:

```text
30
```

## 2. Synchronous Handler

A synchronous handler executes normal Python code.

```python
def multiply(a, b):
    return a * b

worker.register_handler("multiply", multiply)

result = worker.execute("multiply", 5, 4)

print(result)
```

Output:

```text
20
```

## 3. Asynchronous Handler

An asynchronous handler uses `async def` and can perform asynchronous operations.

```python
import asyncio

async def greet(name):
    await asyncio.sleep(1)
    return f"Hello, {name}!"

async def main():
    worker = Worker()

    worker.register_handler("greet", greet)

    result = await worker.execute_async("greet", "MeshWeaver")

    print(result)

asyncio.run(main())
```

Output:

```text
Hello, MeshWeaver!
```

## 4. Execute a Synchronous Handler Asynchronously

The asynchronous execution interface also supports synchronous handlers.

```python
def subtraction(a, b):
    return a - b

async def main():
    worker = Worker()

    worker.register_handler("subtraction", subtraction)

    result = await worker.execute_async("subtraction", 20, 5)

    print(result)

asyncio.run(main())
```

Output:

```text
15
```

## 5. Keyword Arguments

Handlers can receive keyword arguments through the asynchronous execution interface.

```python
def introduce(name, age):
    return f"My name is {name} and I am {age}."

async def main():
    worker = Worker()

    worker.register_handler("introduce", introduce)

    result = await worker.execute_async(
        "introduce",
        name="Divya",
        age=21
    )

    print(result)

asyncio.run(main())
```

## 6. Worker Configuration

The Worker supports configuration for concurrency, execution timeouts and queue size.

```python
worker = Worker(
    max_concurrency=3,
    task_timeout=10,
    max_queue_size=20
)
```

| Configuration | Description |
|---|---|
| `max_concurrency` | Maximum number of concurrently executing tasks |
| `task_timeout` | Maximum execution time allowed for a task |
| `max_queue_size` | Maximum number of queued tasks |

Default configuration:

```python
worker = Worker()
```

The current default concurrency is 2 and the default task timeout is 5 seconds.

## 7. Broker-Compatible Task Payload

The Worker accepts the Broker's task payload format.

```python
task = {
    "assignment_id": "assignment-001",
    "task_id": "task-001",
    "name": "addition",
    "args": [10, 20],
    "kwargs": {},
    "attempt_number": 1,
    "max_attempts": 3
}
```

The Worker validates the payload, identifies the registered handler, executes the task and creates a result.

The older `task_name` field is also supported for compatibility.

## 8. Worker Result

The WorkerResult class represents the outcome of task execution.

It contains:

- `task_name`
- `task_id`
- `assignment_id`
- `success`
- `result`
- `error`

Example:

```python
result = await worker.dispatch(task)

print(result.to_dict())
print(result.to_json())
```

A successful result contains the execution output.

A failed result contains an error description.

## 9. Error Handling

The Worker handles:
- Missing task handlers.
- Invalid task payloads.
- Invalid task arguments.
- Handler exceptions.
- Execution timeouts.
- Task cancellation.

A failed task produces a failure result instead of stopping the entire Worker processing system.

## 10. Worker Queue and Processing

The Worker uses an asynchronous queue to process incoming tasks.

Main methods:

| Method | Purpose |
|---|---|
| `receive_task()` | Accepts a task into the queue |
| `process_task()` | Processes an individual task |
| `dispatch()` | Validates and executes a task |
| `run()` | Runs the task-processing loop |
| `shutdown()` | Stops accepting tasks and drains pending work |

## 11. Execution Metrics

The Worker provides execution metrics through:

```python
print(worker.get_metrics())
```

It also provides its current configuration through:

```python
print(worker.get_configuration())
```

Metrics include submitted, started, completed, failed, cancelled and timed-out tasks, active tasks, maximum active tasks and total execution time.

## 12. Running Worker Tests

Run the Worker test suite from the project root:

```powershell
python -m pytest worker/test_worker.py -v
```

Run the complete project test suite:

```powershell
python -m pytest -v
```

## 13. Important Limitation

Asynchronous timeouts can cancel asynchronous handlers. A synchronous handler that blocks the event loop cannot be forcibly stopped by `asyncio.wait_for()`.

## Conclusion

The MeshWeaver Worker module provides asynchronous task execution, handler registration, concurrency control, timeout management, error handling and result generation.

It acts as the task execution component of the peer-to-peer asynchronous task broker.
