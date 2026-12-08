import asyncio
import json
import logging
import math
from time import perf_counter

from worker.registry import HandlerRegistry
from worker.result import WorkerResult


logger = logging.getLogger("meshweaver.worker")


class Worker:
    _STOP = object()

    def __init__(
        self,
        max_concurrency=2,
        task_timeout=5,
        max_queue_size=10
    ):
        self._validate_configuration(
            max_concurrency,
            task_timeout,
            max_queue_size
        )

        self.max_concurrency = max_concurrency
        self.task_timeout = task_timeout
        self.max_queue_size = max_queue_size

        # Handler registry
        self.registry = HandlerRegistry()
        self.handlers = self.registry.handlers

        # Bounded task queue
        self.task_queue = asyncio.Queue(
            maxsize=max_queue_size
        )

        # Results
        self.results = []
        self.results_by_task_id = {}
        self.results_by_assignment_id = {}

        # Concurrency control
        self.semaphore = asyncio.Semaphore(
            max_concurrency
        )

        # Active task tracking
        self._active_tasks = {}

        # Shutdown management
        self._accepting_tasks = True
        self._shutdown_started = False
        self._shutdown_complete = asyncio.Event()
        self._run_task = None

        # Execution metrics
        self.metrics = {
            "tasks_submitted": 0,
            "tasks_started": 0,
            "tasks_completed": 0,
            "tasks_failed": 0,
            "tasks_cancelled": 0,
            "tasks_timed_out": 0,
            "active_tasks": 0,
            "max_active_tasks": 0,
            "total_execution_time": 0.0,
        }

        logger.info(
            "Worker initialized",
            extra={
                "max_concurrency": max_concurrency,
                "task_timeout": task_timeout,
                "max_queue_size": max_queue_size,
            },
        )

    # ==========================================
    # CONFIGURATION
    # ==========================================

    @staticmethod
    def _validate_configuration(
        max_concurrency,
        task_timeout,
        max_queue_size
    ):
        if (
            not isinstance(max_concurrency, int)
            or isinstance(max_concurrency, bool)
            or max_concurrency <= 0
        ):
            raise ValueError(
                "max_concurrency must be a positive integer"
            )

        if (
            not isinstance(max_queue_size, int)
            or isinstance(max_queue_size, bool)
            or max_queue_size <= 0
        ):
            raise ValueError(
                "max_queue_size must be a positive integer"
            )

        if (
            not isinstance(task_timeout, (int, float))
            or isinstance(task_timeout, bool)
            or not math.isfinite(task_timeout)
            or task_timeout <= 0
        ):
            raise ValueError(
                "task_timeout must be a finite positive number"
            )

    def get_configuration(self):
        return {
            "max_concurrency": self.max_concurrency,
            "task_timeout": self.task_timeout,
            "max_queue_size": self.max_queue_size,
        }

    # ==========================================
    # METRICS
    # ==========================================

    def get_metrics(self):
        snapshot = dict(self.metrics)

        snapshot.update({
            "queue_size": self.task_queue.qsize(),
            "queue_capacity": self.max_queue_size,
            "max_concurrency": self.max_concurrency,
            "task_timeout": self.task_timeout,
        })

        return snapshot

    # ==========================================
    # HANDLER REGISTRATION
    # ==========================================

    def validate_task_name(self, task_name):
        if not isinstance(task_name, str):
            raise TypeError(
                "Task name must be a string"
            )

        if not task_name.strip():
            raise ValueError(
                "Task name cannot be empty"
            )

    def register_handler(self, task_name, function):
        self.validate_task_name(task_name)

        self.registry.register(
            task_name,
            function
        )

        logger.debug(
            "Worker handler registered",
            extra={"task_name": task_name}
        )

    def execute(self, task_name, *args):
        self.validate_task_name(task_name)

        handler = self.registry.get_handler(
            task_name
        )

        return handler(*args)

    async def execute_async(
        self,
        task_name,
        *args,
        **kwargs
    ):
        self.validate_task_name(task_name)

        function = self.registry.get_handler(
            task_name
        )

        async def run_handler():

            if asyncio.iscoroutinefunction(function):
                return await function(
                    *args,
                    **kwargs
                )

            result = function(
                *args,
                **kwargs
            )

            if asyncio.iscoroutine(result):
                return await result

            return result

        return await asyncio.wait_for(
            run_handler(),
            timeout=self.task_timeout
        )

    # ==========================================
    # TASK VALIDATION
    # ==========================================

    def validate_task_payload(self, task):

        if not isinstance(task, dict):
            raise TypeError(
                "Task must be a dictionary"
            )

        task_name = task.get(
            "name",
            task.get("task_name")
        )

        if task_name is None:
            raise ValueError(
                "Task name is missing"
            )

        self.validate_task_name(task_name)

        if not isinstance(task.get("args", []), list):
            raise TypeError(
                "Task arguments must be a list"
            )

        if not isinstance(task.get("kwargs", {}), dict):
            raise TypeError(
                "Task keyword arguments must be a dictionary"
            )

    # ==========================================
    # RESULT VALIDATION
    # ==========================================

    def validate_result(self, result, task):

        if not isinstance(result, WorkerResult):
            raise TypeError(
                "Execution must return a WorkerResult"
            )

        expected_name = task.get(
            "name",
            task.get("task_name", "unknown")
        )

        if result.task_name != expected_name:
            raise ValueError(
                "Result task name does not match task"
            )

        if result.task_id != task.get("task_id"):
            raise ValueError(
                "Result task ID does not match task"
            )

        if result.assignment_id != task.get("assignment_id"):
            raise ValueError(
                "Result assignment ID does not match task"
            )

        if not isinstance(result.success, bool):
            raise ValueError(
                "Result success must be a boolean"
            )

        if result.success and result.error is not None:
            raise ValueError(
                "Successful result cannot contain an error"
            )

        if not result.success and not result.error:
            raise ValueError(
                "Failed result must contain an error"
            )

        # Check JSON serialization
        json.dumps(result.to_dict())

        return True

    # ==========================================
    # TASK DISPATCH
    # ==========================================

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

            value = await self.execute_async(
                task_name,
                *task.get("args", []),
                **task.get("kwargs", {})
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

    # ==========================================
    # TASK CANCELLATION
    # ==========================================

    def _task_keys(self, task):

        if not isinstance(task, dict):
            return []

        keys = []

        if task.get("task_id") is not None:
            keys.append(
                ("task", task["task_id"])
            )

        if task.get("assignment_id") is not None:
            keys.append(
                ("assignment", task["assignment_id"])
            )

        return keys

    async def cancel_task(
        self,
        task_id=None,
        assignment_id=None
    ):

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

        logger.info(
            "Worker task cancellation requested",
            extra={
                "task_id": task_id,
                "assignment_id": assignment_id,
            }
        )

        execution.cancel()

        return True

    # ==========================================
    # QUEUE SUBMISSION
    # ==========================================

    async def receive_task(self, task):

        if not self._accepting_tasks:
            raise RuntimeError(
                "Worker is shutting down"
            )

        await self.task_queue.put(task)

        self.metrics["tasks_submitted"] += 1

        logger.debug(
            "Task accepted by worker",
            extra={
                "task_id": (
                    task.get("task_id")
                    if isinstance(task, dict)
                    else None
                ),
                "queue_size": self.task_queue.qsize(),
            }
        )

    # ==========================================
    # RESULT STORAGE
    # ==========================================

    def _store_result(self, result):

        self.results.append(result)

        if result.task_id is not None:
            self.results_by_task_id[
                result.task_id
            ] = result

        if result.assignment_id is not None:
            self.results_by_assignment_id[
                result.assignment_id
            ] = result

    # ==========================================
    # METRICS UPDATE
    # ==========================================

    def _record_execution_result(
        self,
        result,
        duration
    ):

        self.metrics["active_tasks"] -= 1

        self.metrics["total_execution_time"] += duration

        error = result.error or ""

        details = {
            "task_id": result.task_id,
            "assignment_id": result.assignment_id,
            "duration_seconds": duration,
        }

        if result.success:

            self.metrics["tasks_completed"] += 1

            logger.info(
                "Worker task completed",
                extra=details
            )

        elif error == "Task was cancelled":

            self.metrics["tasks_cancelled"] += 1

            logger.warning(
                "Worker task cancelled",
                extra=details
            )

        elif "timed out" in error.lower():

            self.metrics["tasks_timed_out"] += 1

            logger.warning(
                "Worker task timed out",
                extra=details
            )

        else:

            self.metrics["tasks_failed"] += 1

            logger.error(
                "Worker task failed",
                extra={
                    **details,
                    "error": error
                }
            )

    # ==========================================
    # PROCESS ONE TASK
    # ==========================================

    async def process_task(
        self,
        task,
        *,
        semaphore_acquired=False
    ):

        execution = None
        result = None

        started_at = perf_counter()

        keys = self._task_keys(task)

        self.metrics["tasks_started"] += 1
        self.metrics["active_tasks"] += 1

        self.metrics["max_active_tasks"] = max(
            self.metrics["max_active_tasks"],
            self.metrics["active_tasks"]
        )

        try:
            execution = asyncio.create_task(
                self.dispatch(task)
            )

            # Register task and assignment IDs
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

            # Validate before storing
            try:
                self.validate_result(
                    result,
                    task
                )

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

            duration = perf_counter() - started_at

            # Remove active task identifiers
            for key in keys:

                if self._active_tasks.get(key) is execution:
                    self._active_tasks.pop(key, None)

            if result is not None:

                self._record_execution_result(
                    result,
                    duration
                )

            else:

                self.metrics["active_tasks"] -= 1

            self.task_queue.task_done()

            if semaphore_acquired:
                self.semaphore.release()

    # ==========================================
    # WORKER EXECUTION LOOP
    # ==========================================

    async def run(self):

        self._run_task = asyncio.current_task()

        logger.info(
            "Worker execution loop started"
        )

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

            asyncio.create_task(
                self.process_task(
                    task,
                    semaphore_acquired=True
                )
            )

        logger.info(
            "Worker execution loop stopped"
        )

    # ==========================================
    # GRACEFUL SHUTDOWN
    # ==========================================

    async def shutdown(self):

        if self._shutdown_started:

            await self._shutdown_complete.wait()

            return

        self._shutdown_started = True
        self._accepting_tasks = False

        logger.info(
            "Worker shutdown started"
        )

        try:

            # If run() was never started,
            # process accepted tasks directly.
            if (
                self._run_task is None
                or self._run_task.done()
            ):

                while not self.task_queue.empty():

                    task = await self.task_queue.get()

                    if task is self._STOP:
                        self.task_queue.task_done()
                        continue

                    await self.process_task(task)

                self._shutdown_complete.set()

                logger.info(
                    "Worker shutdown completed"
                )

                return

            # Wait for all accepted tasks
            await self.task_queue.join()

            # Send stop signal
            await self.task_queue.put(self._STOP)

            await self.task_queue.join()

            # Wait for run loop to exit
            await self._run_task

            self._shutdown_complete.set()

            logger.info(
                "Worker shutdown completed"
            )

        except BaseException:

            logger.exception(
                "Worker shutdown did not complete"
            )

            raise