
import asyncio
from worker.result import WorkerResult


class Worker:

    def __init__(
        self,
        max_concurrency=2,
        task_timeout=5,
        max_queue_size=10
    ):
        if not isinstance(max_concurrency, int) or isinstance(max_concurrency, bool) or max_concurrency <= 0:
            raise ValueError("max_concurrency must be a positive integer")

        if not isinstance(max_queue_size, int) or isinstance(max_queue_size, bool) or max_queue_size <= 0:
            raise ValueError("max_queue_size must be a positive integer")

        self.handlers = {}

        # Bounded queue: limits the number of waiting tasks
        self.task_queue = asyncio.Queue(maxsize=max_queue_size)

        self.results = []

        # Limits simultaneous task execution
        self.semaphore = asyncio.Semaphore(max_concurrency)

        # Maximum execution time for each task
        self.task_timeout = task_timeout

    def validate_task_name(self, task_name):
        if not isinstance(task_name, str):
            raise TypeError("Task name must be a string")

        if not task_name.strip():
            raise ValueError("Task name cannot be empty")

    def register_handler(self, task_name, function):
        self.validate_task_name(task_name)

        if not callable(function):
            raise TypeError("Handler must be callable")

        self.handlers[task_name] = function

    def execute(self, task_name, *args):
        self.validate_task_name(task_name)

        if task_name not in self.handlers:
            raise ValueError("Handler not found")

        function = self.handlers[task_name]
        return function(*args)

    async def execute_async(self, task_name, *args, **kwargs):
        self.validate_task_name(task_name)

        if task_name not in self.handlers:
            raise ValueError("Handler not found")

        function = self.handlers[task_name]

        async def run_handler():
            if asyncio.iscoroutinefunction(function):
                return await function(*args, **kwargs)

            return function(*args, **kwargs)

        return await asyncio.wait_for(
            run_handler(),
            timeout=self.task_timeout
        )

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
            raise TypeError("Task keyword arguments must be a dictionary")

    async def dispatch(self, task):
        task_name = "unknown"
        task_id = None
        assignment_id = None

        if isinstance(task, dict):
            task_name = task.get("name", task.get("task_name", "unknown"))
            task_id = task.get("task_id")
            assignment_id = task.get("assignment_id")

        try:
            self.validate_task_payload(task)

            args = task.get("args", [])
            kwargs = task.get("kwargs", {})

            result = await self.execute_async(
                task_name,
                *args,
                **kwargs
            )

            return WorkerResult(
                task_name,
                result=result,
                task_id=task_id,
                assignment_id=assignment_id
            )

        except TimeoutError:
            return WorkerResult(
                task_name,
                error=f"Task execution timed out after {self.task_timeout} seconds",
                task_id=task_id,
                assignment_id=assignment_id
            )

        except Exception as e:
            return WorkerResult(
                task_name,
                error=f"{type(e).__name__}: {str(e)}",
                task_id=task_id,
                assignment_id=assignment_id
            )

    async def receive_task(self, task):
        # Waits when the bounded queue is full.
        # The task is not silently discarded.
        await self.task_queue.put(task)

    async def process_task(self, task):
        try:
            result = await self.dispatch(task)
            self.results.append(result)

        finally:
            # Mark this queue item as completed
            self.task_queue.task_done()

            # Release execution capacity for another task
            self.semaphore.release()

    async def run(self):
        while True:
            # Reserve execution capacity before taking another task.
            # This prevents unlimited background tasks from accumulating.
            await self.semaphore.acquire()

            try:
                task = await self.task_queue.get()

            except BaseException:
                # Avoid leaking a semaphore permit if run is cancelled
                # while waiting for a task.
                self.semaphore.release()
                raise

            asyncio.create_task(self.process_task(task))
