
import asyncio
import json

from worker.registry import HandlerRegistry
from worker.result import WorkerResult


class Worker:

    _STOP = object()

    def __init__(
        self,
        max_concurrency=2,
        task_timeout=5,
        max_queue_size=10
    ):
        if (
            not isinstance(max_concurrency, int)
            or isinstance(max_concurrency, bool)
            or max_concurrency <= 0
        ):
            raise ValueError("max_concurrency must be a positive integer")

        if (
            not isinstance(max_queue_size, int)
            or isinstance(max_queue_size, bool)
            or max_queue_size <= 0
        ):
            raise ValueError("max_queue_size must be a positive integer")

        if (
            not isinstance(task_timeout, (int, float))
            or isinstance(task_timeout, bool)
            or task_timeout <= 0
        ):
            raise ValueError("task_timeout must be a positive number")

        # Handler registry
        self.registry = HandlerRegistry()
        self.handlers = self.registry.handlers

        # Task queue and results
        self.task_queue = asyncio.Queue(maxsize=max_queue_size)
        self.results = []

        # Result lookup by broker identifiers
        self.results_by_task_id = {}
        self.results_by_assignment_id = {}

        # Concurrency and timeout
        self.semaphore = asyncio.Semaphore(max_concurrency)
        self.task_timeout = task_timeout

        # Active task tracking
        self._active_tasks = {}

        # Shutdown management
        self._accepting_tasks = True
        self._shutdown_started = False
        self._run_task = None

    # --------------------------------------------------
    # Handler registration and execution
    # --------------------------------------------------

    def validate_task_name(self, task_name):
        if not isinstance(task_name, str):
            raise TypeError("Task name must be a string")

        if not task_name.strip():
            raise ValueError("Task name cannot be empty")

    def register_handler(self, task_name, function):
        self.validate_task_name(task_name)
        self.registry.register(task_name, function)

    def execute(self, task_name, *args):
        self.validate_task_name(task_name)

        handler = self.registry.get_handler(task_name)

        return handler(*args)

    async def execute_async(self, task_name, *args, **kwargs):
        self.validate_task_name(task_name)

        function = self.registry.get_handler(task_name)

        async def run_handler():
            if asyncio.iscoroutinefunction(function):
                return await function(*args, **kwargs)

            result = function(*args, **kwargs)

            if asyncio.iscoroutine(result):
                return await result

            return result

        return await asyncio.wait_for(
            run_handler(),
            timeout=self.task_timeout
        )

    # --------------------------------------------------
    # Task validation
    # --------------------------------------------------

    def validate_task_payload(self, task):
        if not isinstance(task, dict):
            raise TypeError("Task must be a dictionary")

        task_name = task.get("name", task.get("task_name"))

        if task_name is None:
            raise ValueError("Task name is missing")

        self.validate_task_name(task_name)

        args = task.get("args", [])
        kwargs = task.get("kwargs", {})

        if not isinstance(args, list):
            raise TypeError("Task arguments must be a list")

        if not isinstance(kwargs, dict):
            raise TypeError(
                "Task keyword arguments must be a dictionary"
            )

    # --------------------------------------------------
    # Result validation
    # --------------------------------------------------

    def validate_result(self, result, task):
        if not isinstance(result, WorkerResult):
            raise TypeError("Execution must return a WorkerResult")

        expected_name = task.get(
            "name",
            task.get("task_name", "unknown")
        )

        if result.task_name != expected_name:
            raise ValueError("Result task name does not match task")

        if result.task_id != task.get("task_id"):
            raise ValueError("Result task ID does not match task")

        if result.assignment_id != task.get("assignment_id"):
            raise ValueError(
                "Result assignment ID does not match task"
            )

        if not isinstance(result.success, bool):
            raise ValueError("Result success must be a boolean")

        if result.success and result.error is not None:
            raise ValueError(
                "Successful result cannot contain an error"
            )

        if not result.success and not result.error:
            raise ValueError(
                "Failed result must contain an error"
            )

        json.dumps(result.to_dict())

        return True

    # --------------------------------------------------
    # Task execution and result creation
    # --------------------------------------------------

    async def dispatch(self, task):
        task_name = "unknown"
        task_id = None
        assignment_id = None

        if isinstance(task, dict):
            task_name = task.get(
                "name",
                task.get("task_name", "unknown")
            )
            task_id = task.get("task_id")
            assignment_id = task.get("assignment_id")

        try:
            self.validate_task_payload(task)

            args = task.get("args", [])
            kwargs = task.get("kwargs", {})

            value = await self.execute_async(
                task_name,
                *args,
                **kwargs
            )

            return WorkerResult(
                task_name,
                result=value,
                task_id=task_id,
                assignment_id=assignment_id
            )

        except asyncio.CancelledError:
            raise

        except TimeoutError:
            return WorkerResult(
                task_name,
                error=(
                    "Task execution timed out after "
                    f"{self.task_timeout} seconds"
                ),
                task_id=task_id,
                assignment_id=assignment_id
            )

        except Exception as exc:
            return WorkerResult(
                task_name,
                error=f"{type(exc).__name__}: {exc}",
                task_id=task_id,
                assignment_id=assignment_id
            )

    # --------------------------------------------------
    # Task cancellation
    # --------------------------------------------------

    def _task_keys(self, task):
        if not isinstance(task, dict):
            return []

        keys = []

        task_id = task.get("task_id")
        assignment_id = task.get("assignment_id")

        if task_id is not None:
            keys.append(("task", task_id))

        if assignment_id is not None:
            keys.append(("assignment", assignment_id))

        return keys

    async def cancel_task(self, task_id=None, assignment_id=None):
        if task_id is not None:
            key = ("task", task_id)

        elif assignment_id is not None:
            key = ("assignment", assignment_id)

        else:
            raise ValueError(
                "Provide task_id or assignment_id"
            )

        execution = self._active_tasks.get(key)

        if execution is None or execution.done():
            return False

        execution.cancel()
        return True

    # --------------------------------------------------
    # Queue submission and backpressure
    # --------------------------------------------------

    async def receive_task(self, task):
        if not self._accepting_tasks:
            raise RuntimeError("Worker is shutting down")

        await self.task_queue.put(task)

    # --------------------------------------------------
    # Result storage and correlation
    # --------------------------------------------------

    def _store_result(self, result):
        self.results.append(result)

        if result.task_id is not None:
            self.results_by_task_id[result.task_id] = result

        if result.assignment_id is not None:
            self.results_by_assignment_id[
                result.assignment_id
            ] = result

    # --------------------------------------------------
    # Process one queued task
    # --------------------------------------------------

    async def process_task(self, task):
        execution = None
        keys = self._task_keys(task)

        try:
            execution = asyncio.create_task(self.dispatch(task))

            # Store both identifiers for cancellation
            for key in keys:
                self._active_tasks[key] = execution

            try:
                result = await execution

            except asyncio.CancelledError:
                task_name = (
                    task.get(
                        "name",
                        task.get("task_name", "unknown")
                    )
                    if isinstance(task, dict)
                    else "unknown"
                )

                result = WorkerResult(
                    task_name,
                    error="Task was cancelled",
                    task_id=(
                        task.get("task_id")
                        if isinstance(task, dict)
                        else None
                    ),
                    assignment_id=(
                        task.get("assignment_id")
                        if isinstance(task, dict)
                        else None
                    )
                )

            # Validate before storing the result
            try:
                self.validate_result(result, task)

            except Exception as exc:
                task_name = (
                    task.get(
                        "name",
                        task.get("task_name", "unknown")
                    )
                    if isinstance(task, dict)
                    else "unknown"
                )

                result = WorkerResult(
                    task_name,
                    error=f"Invalid worker result: {exc}",
                    task_id=(
                        task.get("task_id")
                        if isinstance(task, dict)
                        else None
                    ),
                    assignment_id=(
                        task.get("assignment_id")
                        if isinstance(task, dict)
                        else None
                    )
                )

            self._store_result(result)

        finally:
            # Remove both identifiers from active task tracking
            for key in keys:
                if self._active_tasks.get(key) is execution:
                    self._active_tasks.pop(key, None)

            self.task_queue.task_done()
            self.semaphore.release()

    # --------------------------------------------------
    # Worker receive-and-dispatch loop
    # --------------------------------------------------

    async def run(self):
        self._run_task = asyncio.current_task()

        while True:
            await self.semaphore.acquire()

            try:
                task = await self.task_queue.get()

            except BaseException:
                self.semaphore.release()
                raise

            if task is self._STOP:
                self.task_queue.task_done()
                self.semaphore.release()
                break

            asyncio.create_task(self.process_task(task))

    # --------------------------------------------------
    # Graceful shutdown and queue draining
    # --------------------------------------------------

    async def shutdown(self):
        if self._shutdown_started:
            return

        self._shutdown_started = True
        self._accepting_tasks = False

        # Wait until all accepted tasks have finished
        await self.task_queue.join()

        # Tell the run loop to stop
        await self.task_queue.put(self._STOP)
