
import asyncio
import json

import pytest

from worker.worker import Worker
from worker.result import WorkerResult
from worker.registry import HandlerRegistry


# ==================================================
# 1. Handler Registration
# ==================================================

def test_handler_registration():
    worker = Worker()

    def greet():
        return "Hello"

    worker.register_handler("greet", greet)

    assert "greet" in worker.handlers
    assert worker.handlers["greet"] == greet


def test_empty_task_name():
    worker = Worker()

    with pytest.raises(ValueError):
        worker.register_handler("", lambda: "Hello")


def test_whitespace_task_name():
    worker = Worker()

    with pytest.raises(ValueError):
        worker.register_handler("   ", lambda: "Hello")


def test_invalid_task_name():
    worker = Worker()

    with pytest.raises(TypeError):
        worker.register_handler(None, lambda: "Hello")


def test_non_callable_handler():
    worker = Worker()

    with pytest.raises(TypeError):
        worker.register_handler("greet", "not a function")


def test_missing_handler():
    worker = Worker()

    with pytest.raises(ValueError):
        worker.execute("unknown")


# ==================================================
# 2. Synchronous and Asynchronous Execution
# ==================================================

def test_sync_handler_execution():
    worker = Worker()
    worker.register_handler("add", lambda a, b: a + b)

    result = worker.execute("add", 10, 20)

    assert result == 30


@pytest.mark.asyncio
async def test_async_handler_execution():
    worker = Worker()

    async def greet():
        return "Hello Async"

    worker.register_handler("greet", greet)

    result = await worker.execute_async("greet")

    assert result == "Hello Async"


@pytest.mark.asyncio
async def test_sync_handler_with_execute_async():
    worker = Worker()
    worker.register_handler("add", lambda a, b: a + b)

    result = await worker.execute_async("add", 5, 10)

    assert result == 15


@pytest.mark.asyncio
async def test_handler_with_keyword_arguments():
    worker = Worker()
    worker.register_handler(
        "greet",
        lambda message="Hello": message
    )

    result = await worker.execute_async(
        "greet",
        message="Hello Divya"
    )

    assert result == "Hello Divya"


# ==================================================
# 3. WorkerResult Tests
# ==================================================

def test_worker_result_success():
    result = WorkerResult(
        "greet",
        result="Completed",
        task_id="task-1",
        assignment_id="assignment-1"
    )

    assert result.success is True
    assert result.result == "Completed"
    assert result.task_name == "greet"


def test_worker_result_failure():
    result = WorkerResult(
        "greet",
        error="Something went wrong",
        task_id="task-2",
        assignment_id="assignment-2"
    )

    assert result.success is False
    assert result.error == "Something went wrong"


def test_worker_result_serialization():
    result = WorkerResult(
        "greet",
        result={"message": "Done"},
        task_id="task-3",
        assignment_id="assignment-3"
    )

    serialized = result.to_dict()

    assert isinstance(serialized, dict)
    assert serialized["task_name"] == "greet"
    assert serialized["task_id"] == "task-3"
    assert serialized["result"] == {"message": "Done"}


def test_worker_result_json_serialization():
    result = WorkerResult(
        "greet",
        result="Completed",
        task_id="task-4",
        assignment_id="assignment-4"
    )

    json_data = result.to_json()

    assert isinstance(json_data, str)
    assert json.loads(json_data)["success"] is True


# ==================================================
# 4. Task Payload Validation
# ==================================================

def test_valid_task_payload():
    worker = Worker()

    payload = {
        "task_id": "task-1",
        "assignment_id": "assignment-1",
        "name": "add",
        "args": [10, 20],
        "kwargs": {}
    }

    assert worker.validate_task_payload(payload) is None


def test_invalid_task_payload_type():
    worker = Worker()

    with pytest.raises(TypeError):
        worker.validate_task_payload("invalid")


def test_invalid_task_arguments():
    worker = Worker()

    payload = {
        "name": "add",
        "args": "not-a-list",
        "kwargs": {}
    }

    with pytest.raises(TypeError):
        worker.validate_task_payload(payload)


def test_invalid_task_keyword_arguments():
    worker = Worker()

    payload = {
        "name": "add",
        "args": [],
        "kwargs": "not-a-dictionary"
    }

    with pytest.raises(TypeError):
        worker.validate_task_payload(payload)


# ==================================================
# 5. Dispatch Tests
# ==================================================

@pytest.mark.asyncio
async def test_dispatch_success():
    worker = Worker()
    worker.register_handler("add", lambda a, b: a + b)

    task = {
        "task_id": "task-10",
        "assignment_id": "assignment-10",
        "name": "add",
        "args": [10, 20],
        "kwargs": {}
    }

    result = await worker.dispatch(task)

    assert isinstance(result, WorkerResult)
    assert result.success is True
    assert result.result == 30


@pytest.mark.asyncio
async def test_dispatch_preserves_task_ids():
    worker = Worker()
    worker.register_handler("hello", lambda: "Hi")

    task = {
        "task_id": "task-11",
        "assignment_id": "assignment-11",
        "name": "hello",
        "args": [],
        "kwargs": {}
    }

    result = await worker.dispatch(task)

    assert result.task_id == "task-11"
    assert result.assignment_id == "assignment-11"


@pytest.mark.asyncio
async def test_dispatch_handler_exception():
    worker = Worker()

    def failing_handler():
        raise RuntimeError("Handler failed")

    worker.register_handler("fail", failing_handler)

    task = {
        "task_id": "task-12",
        "assignment_id": "assignment-12",
        "name": "fail",
        "args": [],
        "kwargs": {}
    }

    result = await worker.dispatch(task)

    assert result.success is False
    assert "Handler failed" in result.error


@pytest.mark.asyncio
async def test_dispatch_timeout():
    worker = Worker(task_timeout=0.05)

    async def slow_handler():
        await asyncio.sleep(1)
        return "Finished"

    worker.register_handler("slow", slow_handler)

    task = {
        "task_id": "task-13",
        "assignment_id": "assignment-13",
        "name": "slow",
        "args": [],
        "kwargs": {}
    }

    result = await worker.dispatch(task)

    assert result.success is False
    assert "timed out" in result.error


# ==================================================
# 6. Queue Tests
# ==================================================

@pytest.mark.asyncio
async def test_receive_task():
    worker = Worker()

    task = {
        "task_id": "task-20",
        "assignment_id": "assignment-20",
        "name": "hello",
        "args": [],
        "kwargs": {}
    }

    await worker.receive_task(task)

    assert worker.task_queue.qsize() == 1


@pytest.mark.asyncio
async def test_process_task():
    worker = Worker()
    worker.register_handler("hello", lambda: "Hello")

    task = {
        "task_id": "task-21",
        "assignment_id": "assignment-21",
        "name": "hello",
        "args": [],
        "kwargs": {}
    }

    await worker.receive_task(task)
    await worker.process_task(task)

    assert len(worker.results) == 1
    assert worker.results[0].success is True


@pytest.mark.asyncio
async def test_worker_queue_has_maximum_capacity():
    worker = Worker(max_queue_size=1)

    task1 = {
        "task_id": "task-22",
        "name": "hello",
        "args": [],
        "kwargs": {}
    }

    task2 = {
        "task_id": "task-23",
        "name": "hello",
        "args": [],
        "kwargs": {}
    }

    await worker.receive_task(task1)

    with pytest.raises(asyncio.QueueFull):
        worker.task_queue.put_nowait(task2)


# ==================================================
# 7. Bounded Concurrency
# ==================================================

@pytest.mark.asyncio
async def test_worker_respects_concurrency_limit():
    worker = Worker(max_concurrency=2)

    active = 0
    maximum_active = 0

    async def handler():
        nonlocal active, maximum_active

        active += 1
        maximum_active = max(maximum_active, active)

        try:
            await asyncio.sleep(0.05)
            return "Done"
        finally:
            active -= 1

    worker.register_handler("work", handler)

    tasks = [
        {
            "task_id": f"task-{i}",
            "assignment_id": f"assignment-{i}",
            "name": "work",
            "args": [],
            "kwargs": {}
        }
        for i in range(5)
    ]

    runner = asyncio.create_task(worker.run())

    try:
        for task in tasks:
            await worker.receive_task(task)

        await asyncio.wait_for(worker.task_queue.join(), timeout=3)

        assert maximum_active <= 2
        assert len(worker.results) == 5

    finally:
        await worker.shutdown()
        await asyncio.wait_for(runner, timeout=2)


# ==================================================
# 8. Backpressure
# ==================================================

@pytest.mark.asyncio
async def test_worker_applies_backpressure_when_queue_is_full():
    worker = Worker(max_queue_size=1)

    task1 = {
        "task_id": "task-30",
        "name": "hello",
        "args": [],
        "kwargs": {}
    }

    task2 = {
        "task_id": "task-31",
        "name": "hello",
        "args": [],
        "kwargs": {}
    }

    await worker.receive_task(task1)

    receive_task = asyncio.create_task(
        worker.receive_task(task2)
    )

    await asyncio.sleep(0.05)

    assert not receive_task.done()

    worker.task_queue.get_nowait()
    worker.task_queue.task_done()

    await asyncio.wait_for(receive_task, timeout=1)

    assert worker.task_queue.qsize() == 1


# ==================================================
# 9. Cancellation
# ==================================================

@pytest.mark.asyncio
async def test_cancel_running_task():
    worker = Worker()

    started = asyncio.Event()

    async def slow_handler():
        started.set()
        await asyncio.sleep(10)
        return "Finished"

    worker.register_handler("slow", slow_handler)

    task = {
        "task_id": "task-40",
        "assignment_id": "assignment-40",
        "name": "slow",
        "args": [],
        "kwargs": {}
    }

    await worker.receive_task(task)

    runner = asyncio.create_task(worker.run())

    try:
        await asyncio.wait_for(started.wait(), timeout=1)

        cancelled = await worker.cancel_task("task-40")

        assert cancelled is True

        await asyncio.wait_for(worker.task_queue.join(), timeout=1)

        assert any(
            result.task_id == "task-40" and not result.success
            for result in worker.results
        )

    finally:
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)


@pytest.mark.asyncio
async def test_cancel_unknown_task():
    worker = Worker()

    cancelled = await worker.cancel_task("unknown-task")

    assert cancelled is False


@pytest.mark.asyncio
async def test_cancelled_task_cleans_up_worker_state():
    worker = Worker()

    started = asyncio.Event()

    async def slow_handler():
        started.set()
        await asyncio.sleep(10)

    worker.register_handler("slow", slow_handler)

    task = {
        "task_id": "task-41",
        "assignment_id": "assignment-41",
        "name": "slow",
        "args": [],
        "kwargs": {}
    }

    await worker.receive_task(task)

    runner = asyncio.create_task(worker.run())

    try:
        await asyncio.wait_for(started.wait(), timeout=1)

        await worker.cancel_task("task-41")
        await asyncio.wait_for(worker.task_queue.join(), timeout=1)

        assert worker.task_queue.qsize() == 0
        assert worker.task_queue._unfinished_tasks == 0
        assert ("task", "task-41") not in worker._active_tasks

    finally:
        runner.cancel()
        await asyncio.gather(runner, return_exceptions=True)


# ==================================================
# 10. Result Validation
# ==================================================

@pytest.mark.asyncio
async def test_worker_validates_result_before_delivery():
    worker = Worker()
    worker.register_handler("hello", lambda: "Hello")

    task = {
        "task_id": "task-50",
        "assignment_id": "assignment-50",
        "name": "hello",
        "args": [],
        "kwargs": {}
    }

    result = await worker.dispatch(task)

    assert worker.validate_result(result, task) is True


def test_worker_rejects_result_with_wrong_task_id():
    worker = Worker()

    task = {
        "task_id": "task-51",
        "assignment_id": "assignment-51",
        "name": "hello",
        "args": [],
        "kwargs": {}
    }

    invalid_result = WorkerResult(
        "hello",
        result="Hello",
        task_id="wrong-id",
        assignment_id="assignment-51"
    )

    with pytest.raises(ValueError):
        worker.validate_result(invalid_result, task)


# ==================================================
# 11. Graceful Shutdown
# ==================================================

@pytest.mark.asyncio
async def test_worker_shutdown_drains_pending_tasks():
    worker = Worker(max_concurrency=2)

    completed = []

    async def handler(value):
        await asyncio.sleep(0.02)
        completed.append(value)
        return value

    worker.register_handler("work", handler)

    tasks = [
        {
            "task_id": f"task-{i}",
            "assignment_id": f"assignment-{i}",
            "name": "work",
            "args": [i],
            "kwargs": {}
        }
        for i in range(5)
    ]

    runner = asyncio.create_task(worker.run())

    for task in tasks:
        await worker.receive_task(task)

    await asyncio.wait_for(worker.shutdown(), timeout=3)
    await asyncio.wait_for(runner, timeout=2)

    assert len(completed) == 5
    assert worker.task_queue.qsize() == 0


# ==================================================
# 12. Simultaneous Tasks and Result Correlation
# ==================================================

@pytest.mark.asyncio
async def test_simultaneous_tasks_keep_result_ids_correlated():
    worker = Worker(max_concurrency=3)

    async def handler(value):
        await asyncio.sleep(0.02)
        return value * 2

    worker.register_handler("double", handler)

    tasks = [
        {
            "task_id": f"task-{i}",
            "assignment_id": f"assignment-{i}",
            "name": "double",
            "args": [i],
            "kwargs": {}
        }
        for i in range(5)
    ]

    results = await asyncio.gather(
        *(worker.dispatch(task) for task in tasks)
    )

    for i, result in enumerate(results):
        assert result.task_id == f"task-{i}"
        assert result.assignment_id == f"assignment-{i}"
        assert result.result == i * 2
@pytest.mark.asyncio
async def test_cancel_running_task_using_assignment_id():
    worker = Worker()
    started = asyncio.Event()

    async def slow_handler():
        started.set()
        await asyncio.sleep(10)
        return "Finished"

    worker.register_handler("slow", slow_handler)

    task = {
        "task_id": "task-60",
        "assignment_id": "assignment-60",
        "name": "slow",
        "args": [],
        "kwargs": {}
    }

    await worker.receive_task(task)
    runner = asyncio.create_task(worker.run())

    try:
        await asyncio.wait_for(started.wait(), timeout=1)

        cancelled = await worker.cancel_task(
            assignment_id="assignment-60"
        )

        assert cancelled is True

        await asyncio.wait_for(
            worker.task_queue.join(),
            timeout=2
        )

        assert any(
            result.assignment_id == "assignment-60"
            and not result.success
            for result in worker.results
        )

    finally:
        runner.cancel()
        await asyncio.gather(
            runner,
            return_exceptions=True
        )
def test_registry_register_and_get_handler():
    registry = HandlerRegistry()

    def greet():
        return "Hello"

    registry.register("greet", greet)

    handler = registry.get_handler("greet")

    assert handler == greet
    assert handler() == "Hello"


def test_registry_rejects_non_callable_handler():
    registry = HandlerRegistry()

    with pytest.raises(TypeError):
        registry.register("greet", "not a function")


def test_registry_rejects_missing_handler():
    registry = HandlerRegistry()

    with pytest.raises(ValueError):
        registry.get_handler("unknown")