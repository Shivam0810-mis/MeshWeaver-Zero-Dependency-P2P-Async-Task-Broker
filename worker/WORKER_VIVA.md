# MeshWeaver – Worker Module Viva Notes

## 1. Introduction

The Worker module is responsible for executing tasks assigned by the Broker.

It receives task information, identifies the appropriate handler, executes the task, and creates a result containing execution status and output.

**My responsibility:** Member 3 – Worker and Asynchronous Execution.

## 2. Worker Module Files

| File | Responsibility |
|---|---|
| `worker.py` | Main Worker implementation and task execution |
| `registry.py` | Registers and retrieves task handlers |
| `result.py` | Creates and serializes execution results |
| `test_worker.py` | Tests Worker functionality |
| `README.md` | Worker documentation |
| `examples/handler_examples.py` | Demonstrates Worker usage |

## 3. HandlerRegistry

HandlerRegistry stores task handlers in a Python dictionary.

When a handler is registered, its task name becomes the dictionary key and its function becomes the value.

Example:

```python
class HandlerRegistry:
    def __init__(self):
        self.handlers = {}

    def register(self, task_name, function):
        self.handlers[task_name] = function

    def get_handler(self, task_name):
        if task_name not in self.handlers:
            raise ValueError("Handler not found")

        return self.handlers[task_name]
```

**Why do we need it?**

It separates handler registration and lookup from the main Worker execution logic.

## 4. Synchronous Execution

Synchronous execution runs a function and waits for its result before continuing.

Example:

```python
def add(a, b):
    return a + b

worker.register_handler("addition", add)

result = worker.execute("addition", 10, 20)
```

Output:

```text
30
```

## 5. Asynchronous Execution

Asynchronous execution uses Python's `asyncio` library.

It allows tasks to cooperate while waiting for operations such as network or database I/O.

Example:

```python
async def greet():
    return "Hello, MeshWeaver!"

worker.register_handler("greeting", greet)

result = await worker.execute_async("greeting")
```

The `await` keyword waits for the asynchronous operation to complete without blocking the event loop in the usual way.

Our Worker also supports synchronous handlers through `execute_async()`.

## 6. Concurrency Control

The Worker uses `asyncio.Semaphore` to limit the number of tasks executing simultaneously.

Example:

```python
worker = Worker(max_concurrency=2)
```

This means a maximum of two tasks can hold the execution semaphore at a time.

**Why is concurrency control important?**

- Prevents too many tasks from executing at once.
- Helps manage system resources.
- Controls the Worker execution load.

## 7. Task Timeout

The Worker uses:

```python
asyncio.wait_for()
```

Example:

```python
worker = Worker(task_timeout=5)
```

A task that exceeds the configured timeout is treated as failed.

**Why do we need timeouts?**

To prevent slow or unresponsive asynchronous tasks from waiting indefinitely.

Technical limitation: An asynchronous timeout can cancel a coroutine, but it cannot forcibly stop a synchronous function that blocks the event loop.

## 8. Task Queue and Processing

The Worker uses `asyncio.Queue` to hold incoming tasks.

Main processing flow:

1. Receive a task.
2. Validate the task payload.
3. Add the task to the queue.
4. Retrieve the task for processing.
5. Execute it with concurrency control.
6. Create and store the result.
7. Mark the queue item as completed.

The queue also has a maximum capacity to provide backpressure.

## 9. Error Handling

The Worker handles execution errors such as:

- Unknown task handlers.
- Invalid task payloads.
- Handler exceptions.
- Execution timeouts.
- Task cancellation.

Instead of allowing an ordinary handler failure to terminate the entire processing loop, the Worker records a failed result.

This also allows subsequent tasks to continue processing.

## 10. WorkerResult

