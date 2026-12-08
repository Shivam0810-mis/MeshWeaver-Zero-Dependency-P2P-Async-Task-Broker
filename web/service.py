
"""Adapter between FastAPI and the existing DispatchBroker / Worker / Database."""

import asyncio
import json
import logging

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

from meshweaver.broker import (
    ALLOWED_TRANSITIONS,
    DispatchBroker,
    PeerInfo,
    TaskStatus,
)
from meshweaver.core.errors import StorageError
from meshweaver.models.enums import MessageType
from meshweaver.models.message import Message
from meshweaver.storage.database import Database

from worker.worker import Worker

from . import handlers
from .transport import LocalInProcessTransport


log = logging.getLogger("meshweaver.web")

PEER_ID = "local-worker"

TERMINAL = {"COMPLETED", "FAILED", "EXPIRED"}

PENDING = {"QUEUED", "ASSIGNING", "ASSIGNED", "RETRY_WAIT"}


def now():
    return datetime.now(timezone.utc).isoformat()


# ==========================================================
# WEB BROKER
# ==========================================================

class WebBroker(DispatchBroker):
    """Adds TASK_FAILED handling to the existing DispatchBroker."""

    def fail(self, assignment_id, peer_id, error):
        assignment = self._matches(assignment_id, peer_id)

        if assignment is None:
            return False

        task = self.get_task(assignment.task_id)

        if task.status not in (
            TaskStatus.ASSIGNING,
            TaskStatus.ASSIGNED,
            TaskStatus.RUNNING,
        ):
            return False

        task.transition_to(TaskStatus.FAILED, error=error)

        self._release_reservation(peer_id)
        del self._active[assignment_id]

        return True

    def handle_message(self, message):
        if message.message_type == MessageType.TASK_FAILED:
            return self.fail(
                message.payload.get("assignment_id", ""),
                message.sender_id,
                str(message.payload.get("error", "failed")),
            )

        return super().handle_message(message)


# ==========================================================
# TASK SERVICE
# ==========================================================

class TaskService:
    """Connect the dispatch broker, worker, database and dashboard."""

    def __init__(self, db_path, max_concurrency=2, task_timeout=15):
        if (
            isinstance(max_concurrency, bool)
            or not isinstance(max_concurrency, int)
            or max_concurrency < 1
        ):
            raise ValueError("max_concurrency must be at least 1")

        self.db = Database(db_path)

        self.worker = Worker(
            max_concurrency=max_concurrency,
            task_timeout=task_timeout,
        )

        handlers.register_all(self.worker)

        self.max_concurrency = max_concurrency

        self.broker = WebBroker(node_id="web-broker")
        self.transport = LocalInProcessTransport(self._on_message)

        self._pool = ThreadPoolExecutor(max_workers=1)

        self._lock = asyncio.Lock()
        self._wake = asyncio.Event()

        self._hist = {}
        self._val = {}
        self._err = {}
        self._jobs = set()

        self._running = 0
        self.peak_running = 0

        self._pump_task = None
        self._seen = set()
        self._active = False

    # ======================================================
    # DATABASE EXECUTION
    # ======================================================

    def _io(self, fn, *args, **kwargs):
        return asyncio.get_running_loop().run_in_executor(
            self._pool,
            lambda: fn(*args, **kwargs),
        )

    # ======================================================
    # LIFECYCLE
    # ======================================================

    async def start(self):
        if self._active:
            return

        await self._io(self.db.initialize)

        if await self._io(self.db.get_peer, PEER_ID) is None:
            await self._io(
                self.db.add_peer,
                PEER_ID,
                "in-process",
                0,
                "online",
                now(),
            )

        await self._recover()

        self._active = True
        self._pump_task = asyncio.create_task(self._pump())

    async def stop(self):
        self._active = False

        if self._pump_task:
            self._pump_task.cancel()
            await asyncio.gather(
                self._pump_task,
                return_exceptions=True,
            )
            self._pump_task = None

        for job in list(self._jobs):
            job.cancel()

        if self._jobs:
            await asyncio.gather(
                *list(self._jobs),
                return_exceptions=True,
            )

        self._pool.shutdown(wait=True)

    # ======================================================
    # PERSISTENCE
    # ======================================================

    def _blob(self, task_id, error=None):
        return json.dumps(
            {
                "history": self._hist[task_id],
                "value": self._val.get(task_id),
                "error": error or self._err.get(task_id),
                "success": (
                    True if task_id in self._val
                    else False if self._err.get(task_id)
                    else None
                ),
            },
            default=str,
        )

    async def _record(self, task_id, status, peer=None, note=None):
        self._hist[task_id].append({
            "status": status,
            "at": now(),
            **({"note": note} if note else {}),
        })

        await self._io(
            self.db.update_task,
            task_id=task_id,
            status=status,
            assigned_peer_id=peer,
            result=self._blob(task_id),
            last_error=self._err.get(task_id),
        )

    # ======================================================
    # TASK SUBMISSION
    # ======================================================

    async def submit(self, name, args, kwargs=None):
        if not self._active:
            raise RuntimeError("Task service is not running")

        kwargs = kwargs or {}

        if not isinstance(args, (list, tuple)):
            raise ValueError("Task args must be a list")

        if not isinstance(kwargs, dict):
            raise ValueError("Task kwargs must be an object")

        # Validate positional and keyword arguments.
        handlers.validate(name, args, kwargs)

        async with self._lock:
            task = self.broker.register_task(
                name,
                args=tuple(args),
                kwargs=kwargs,
                max_attempts=1,
            )

            task_id = task.task_id

            self._hist[task_id] = [{
                "status": "QUEUED",
                "at": now(),
            }]

            try:
                await self._io(
                    self.db.add_task,
                    task_id=task_id,
                    task_type=name,
                    payload=json.dumps({
                        "args": list(args),
                        "kwargs": dict(kwargs),
                    }),
                    status="QUEUED",
                    result=self._blob(task_id),
                )

            except Exception as exc:
                task.transition_to(
                    TaskStatus.FAILED,
                    error=str(exc),
                )

                raise StorageError(
                    f"Could not persist task {task_id}: {exc}"
                ) from exc

        self._wake.set()
        return task_id

    # ======================================================
    # TASK DISPATCH
    # ======================================================

    async def _pump(self):
        while True:
            await self._wake.wait()
            self._wake.clear()

            async with self._lock:
                while self.broker.pending_count() > 0:
                    peer = PeerInfo(
                        PEER_ID,
                        0.0,
                        0,
                        self.max_concurrency,
                    )

                    assignment = await self.broker.dispatch_next(
                        [peer],
                        self.transport,
                    )

                    if assignment is None:
                        break

                    await self._record(
                        assignment.task_id,
                        "ASSIGNING",
                        PEER_ID,
                    )

    # ======================================================
    # INCOMING TASK MESSAGE
    # ======================================================

    async def _on_message(self, peer_id, message):
        if message.message_type != MessageType.TASK_SUBMIT:
            return

        assignment_id = message.payload["assignment_id"]

        # Avoid executing the same assignment twice.
        if assignment_id in self._seen:
            return

        self._seen.add(assignment_id)

        job = asyncio.create_task(
            self._execute(peer_id, message)
        )

        self._jobs.add(job)
        job.add_done_callback(self._jobs.discard)

    # ======================================================
    # WORKER EXECUTION
    # ======================================================

    async def _execute(self, peer, message):
        payload = message.payload

        task_id = payload["task_id"]
        assignment_id = payload["assignment_id"]

        def reply(message_type, **extra):
            return Message(
                message_type,
                peer,
                {
                    "assignment_id": assignment_id,
                    **extra,
                },
            )

        try:
            # Tell Broker that Worker accepted the task.
            self.broker.handle_message(
                reply(MessageType.TASK_ACK)
            )

            await self._record(
                task_id,
                "ASSIGNED",
                peer,
            )

            # Apply Worker concurrency limit.
            async with self.worker.semaphore:
                self.broker.handle_message(
                    reply(MessageType.TASK_STARTED)
                )

                await self._record(
                    task_id,
                    "RUNNING",
                    peer,
                )

                self._running += 1
                self.peak_running = max(
                    self.peak_running,
                    self._running,
                )

                try:
                    result = await self.worker.dispatch({
                        "task_name": payload["name"],
                        "args": payload["args"],
                        "kwargs": payload.get("kwargs", {}),
                        "task_id": task_id,
                        "assignment_id": assignment_id,
                    })
                finally:
                    self._running -= 1

            if result.success:
                self._val[task_id] = result.result

                self.broker.handle_message(
                    reply(MessageType.TASK_RESULT)
                )

                await self._record(
                    task_id,
                    "COMPLETED",
                    peer,
                )

            else:
                self._err[task_id] = result.error

                self.broker.handle_message(
                    reply(
                        MessageType.TASK_FAILED,
                        error=result.error,
                    )
                )

                await self._record(
                    task_id,
                    "FAILED",
                    peer,
                )

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            log.exception("Task %s crashed", task_id)

            self._err[task_id] = f"{type(exc).__name__}: {exc}"

            self.broker.handle_message(
                reply(
                    MessageType.TASK_FAILED,
                    error=self._err[task_id],
                )
            )

            await self._record(
                task_id,
                "FAILED",
                peer,
            )

        finally:
            self._wake.set()

    # ======================================================
    # RESTART RECOVERY
    # ======================================================

    async def _recover(self):
        rows = await self._io(self.db.get_all_tasks)

        for row in rows:
            status = row["status"]

            if status in TERMINAL:
                continue

            try:
                current_status = TaskStatus(status)
            except ValueError:
                log.warning(
                    "Task %s has unknown status %r; left untouched",
                    row["task_id"],
                    status,
                )
                continue

            if (
                TaskStatus.FAILED
                not in ALLOWED_TRANSITIONS[current_status]
            ):
                continue

            task_id = row["task_id"]

            parsed_data = json.loads(row["result"] or "{}")
            old_data = (
                parsed_data
                if isinstance(parsed_data, dict)
                else {"value": parsed_data}
            )

            self._hist[task_id] = (
                old_data.get("history")
                or [{
                    "status": status,
                    "at": row["updated_at"],
                }]
            )

            self._err[task_id] = (
                f"Interrupted by server restart while {status}; "
                "the task was not executed again."
            )

            await self._record(
                task_id,
                "FAILED",
                row.get("assigned_peer_id"),
                note=self._err[task_id],
            )

    # ======================================================
    # TASK INFORMATION
    # ======================================================

    @staticmethod
    def _view(row):
        parsed_data = json.loads(row["result"] or "{}")
        blob = (
            parsed_data
            if isinstance(parsed_data, dict)
            else {"value": parsed_data}
        )
        history = blob.get("history") or []
        payload = json.loads(row["payload"])

        worker_id = row.get("assigned_peer_id")

        return {
            "task_id": row["task_id"],
            "name": row["task_type"],
            "args": payload.get("args", []),
            "kwargs": payload.get("kwargs", {}),
            "status": row["status"],
            "worker": worker_id,
            "worker_id": worker_id,
            "submitted_at": (
                history[0]["at"]
                if history
                else row["created_at"]
            ),
            "updated_at": row["updated_at"],
            "result": blob.get("value"),
            "error": blob.get("error") or row.get("last_error"),
            "history": history,
        }

    async def tasks(self):
        rows = await self._io(self.db.get_all_tasks)

        return sorted(
            (self._view(row) for row in rows),
            key=lambda task: task["submitted_at"],
            reverse=True,
        )

    async def task(self, task_id):
        row = await self._io(
            self.db.get_task,
            task_id,
        )

        return self._view(row) if row else None

    # ======================================================
    # DASHBOARD STATISTICS
    # ======================================================

    async def stats(self):
        all_tasks = await self.tasks()

        statuses = [
            task["status"]
            for task in all_tasks
        ]

        return {
            "total_tasks": len(statuses),
            "pending_tasks": sum(
                status in PENDING
                for status in statuses
            ),
            "running_tasks": statuses.count("RUNNING"),
            "completed_tasks": statuses.count("COMPLETED"),
            "failed_tasks": statuses.count("FAILED"),
            "expired_tasks": statuses.count("EXPIRED"),
            "peak_concurrent_running": self.peak_running,
            "max_concurrency": self.max_concurrency,
        }

    # ======================================================
    # WORKER INFORMATION
    # ======================================================

    async def workers(self):
        all_tasks = await self.tasks()

        mine = [
            task
            for task in all_tasks
            if task["worker_id"] == PEER_ID
        ]

        return [{
            "peer_id": PEER_ID,
            "worker_id": PEER_ID,
            "transport": "local in-process (no TCP)",
            "max_concurrency": self.max_concurrency,
            "task_timeout_seconds": self.worker.task_timeout,
            "handlers": sorted(self.worker.handlers),
            "is_online": self._active,

            "running": sum(
                task["status"] == "RUNNING"
                for task in mine
            ),

            "running_tasks": sum(
                task["status"] == "RUNNING"
                for task in mine
            ),

            "assigned": sum(
                task["status"] in ("ASSIGNING", "ASSIGNED")
                for task in mine
            ),

            "completed": sum(
                task["status"] == "COMPLETED"
                for task in mine
            ),

            "failed": sum(
                task["status"] == "FAILED"
                for task in mine
            ),

            "peak_concurrent_running": self.peak_running,
        }]
