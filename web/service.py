
"""Local asynchronous execution service for the MeshWeaver dashboard."""

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from meshweaver.broker import Broker, TaskStatus
from meshweaver.storage.database import Database

from .handlers import HANDLERS


class TaskService:
    """Connect the broker, persistent storage and local task handlers."""

    def __init__(self, database_path: str, max_concurrency: int = 2):
        if isinstance(max_concurrency, bool) or max_concurrency < 1:
            raise ValueError("max_concurrency must be at least 1")

        self.database_path = database_path
        self.max_concurrency = max_concurrency
        self.database = Database(database_path)

        # Broker must be created after database initialization.
        self.broker: Broker | None = None

        self._worker_tasks = []
        self._active = False
        self._running = 0
        self._completed = 0
        self._failed = 0
        self._peak_running = 0
        self._started_at = None

    async def start(self):
        """Initialize storage and start local execution workers."""
        if self._active:
            return

        Path(self.database_path).parent.mkdir(parents=True, exist_ok=True)

        # Initialize database tables before constructing the Broker.
        self.database.initialize()

        if self.broker is None:
            self.broker = Broker(database=self.database)

        self._active = True
        self._started_at = datetime.now(timezone.utc).isoformat()

        self._worker_tasks = [
            asyncio.create_task(
                self._worker_loop(index + 1),
                name=f"meshweaver-dashboard-worker-{index + 1}",
            )
            for index in range(self.max_concurrency)
        ]

    async def stop(self):
        """Stop workers cleanly without discarding queued tasks."""
        self._active = False

        for task in self._worker_tasks:
            task.cancel()

        if self._worker_tasks:
            await asyncio.gather(
                *self._worker_tasks,
                return_exceptions=True,
            )

        self._worker_tasks.clear()

    async def submit(
        self,
        task_name: str,
        args: list,
        kwargs: dict | None = None,
    ):
        """Validate and submit a task to the broker."""
        if not self._active or self.broker is None:
            raise RuntimeError("Task service is not running")

        if task_name not in HANDLERS:
            raise ValueError(f"Unknown task handler: {task_name}")

        if not isinstance(args, list):
            raise ValueError("Task args must be a list")

        if kwargs is None:
            kwargs = {}

        if not isinstance(kwargs, dict):
            raise ValueError("Task kwargs must be an object")

        task = self.broker.register_task(
            task_name,
            args=tuple(args),
            kwargs=kwargs,
            max_attempts=1,
        )

        return task.task_id

    async def _worker_loop(self, worker_number: int):
        """Continuously consume queued tasks and execute them locally."""
        while self._active:
            task = await self.broker.wait_for_task()

            if task is None:
                continue

            await self._execute(task, worker_number)

    async def _execute(self, task, worker_number: int):
        """Execute one task and persist its lifecycle and result."""
        handler_entry = HANDLERS.get(task.name)

        if handler_entry is None:
            self._fail_task(task, f"Unknown handler: {task.name}")
            return

        handler = handler_entry[0]

        try:
            task.transition_to(TaskStatus.ASSIGNING)
            self._persist(task)

            task.transition_to(TaskStatus.ASSIGNED)
            self._persist(task)

            task.transition_to(TaskStatus.RUNNING)
            self._persist(task)

            self._running += 1
            self._peak_running = max(
                self._peak_running,
                self._running,
            )

            if asyncio.iscoroutinefunction(handler):
                result = await handler(*task.args, **task.kwargs)
            else:
                result = await asyncio.to_thread(
                    handler,
                    *task.args,
                    **task.kwargs,
                )

            serialized_result = json.dumps(result, default=str)

            task.transition_to(TaskStatus.COMPLETED)

            self.database.update_task(
                task.task_id,
                task.status.value,
                result=serialized_result,
            )

            self._completed += 1

        except asyncio.CancelledError:
            if task.status == TaskStatus.RUNNING:
                task.transition_to(
                    TaskStatus.FAILED,
                    error="Dashboard service stopped during execution",
                )
                self._persist(task)
                self._failed += 1
            raise

        except Exception as error:
            self._fail_task(task, str(error))

        finally:
            if task.status in (
                TaskStatus.RUNNING,
                TaskStatus.COMPLETED,
                TaskStatus.FAILED,
                TaskStatus.EXPIRED,
            ):
                if self._running > 0:
                    self._running -= 1

    def _fail_task(self, task, message: str):
        """Move a task to FAILED and persist the error."""
        if not task.is_terminal:
            task.transition_to(
                TaskStatus.FAILED,
                error=message,
            )
            self._persist(task)
            self._failed += 1

    def _persist(self, task):
        """Persist the task's current lifecycle state."""
        self.database.update_task(
            task.task_id,
            task.status.value,
            last_error=task.last_error,
        )

    async def task(self, task_id: str):
        """Return one task in the dashboard response format."""
        if self.broker is None:
            return None

        try:
            task = self.broker.get_task(task_id)
        except (KeyError, LookupError):
            return None

        record = self.database.get_task(task_id)
        result = None

        if record and record.get("result"):
            try:
                result = json.loads(record["result"])
            except (TypeError, json.JSONDecodeError):
                result = record["result"]

        data = task.to_dict()

        data.update({
            "submitted_at": data["created_at"],
            "worker_id": (
                "local-worker"
                if task.status in (
                    TaskStatus.ASSIGNED,
                    TaskStatus.RUNNING,
                    TaskStatus.COMPLETED,
                )
                else None
            ),
            "result": result,
            "error": task.last_error or (
                record.get("last_error") if record else None
            ),
            "history": [],
        })

        return data

    async def tasks(self):
        """Return all known tasks, newest first."""
        if self.broker is None:
            return []

        records = self.broker.list_tasks()
        output = []

        for task in reversed(records):
            item = await self.task(task.task_id)

            if item is not None:
                output.append(item)

        return output

    async def stats(self):
        """Return task counts for the dashboard."""
        if self.broker is None:
            all_tasks = []
        else:
            all_tasks = self.broker.list_tasks()

        counts = {
            status.value: 0
            for status in TaskStatus
        }

        for task in all_tasks:
            counts[task.status.value] += 1

        return {
            "total_tasks": len(all_tasks),
            "pending_tasks": counts[TaskStatus.QUEUED.value],
            "running_tasks": counts[TaskStatus.RUNNING.value],
            "completed_tasks": counts[TaskStatus.COMPLETED.value],
            "failed_tasks": counts[TaskStatus.FAILED.value],
            "expired_tasks": counts[TaskStatus.EXPIRED.value],
            "peak_concurrent_running": self._peak_running,
            "max_concurrency": self.max_concurrency,
        }

    async def workers(self):
        """Describe the local workers available to the dashboard."""
        return [
            {
                "peer_id": f"local-worker-{number}",
                "worker_id": f"local-worker-{number}",
                "transport": "local in-process",
                "running": self._running,
                "running_tasks": self._running,
                "max_concurrency": self.max_concurrency,
                "assigned": 0,
                "completed": self._completed,
                "failed": self._failed,
                "peak_concurrent_running": self._peak_running,
                "handlers": sorted(HANDLERS),
                "is_online": self._active,
            }
            for number in range(1, self.max_concurrency + 1)
        ]
