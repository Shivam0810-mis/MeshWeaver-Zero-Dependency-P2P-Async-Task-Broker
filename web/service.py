
"""Adapter between FastAPI, DispatchBroker, local workers and TCP workers."""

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
from meshweaver.network.server import TCPServer
from meshweaver.storage.database import Database

from worker.worker import Worker

from . import handlers
from .transport import LocalInProcessTransport, TCPTransport


log = logging.getLogger("meshweaver.web")

PEER_ID = "local-worker"

TERMINAL = {"COMPLETED", "FAILED", "EXPIRED"}
PENDING = {"QUEUED", "ASSIGNING", "ASSIGNED", "RETRY_WAIT"}


def now():
    return datetime.now(timezone.utc).isoformat()


class WebBroker(DispatchBroker):
    """Use the standard DispatchBroker lifecycle and retry handling."""

    pass


class HybridTransport:
    def __init__(self, local_transport, tcp_transport, tcp_server):
        self.local_transport = local_transport
        self.tcp_transport = tcp_transport
        self.tcp_server = tcp_server

    async def send_message(self, peer_id, message):
        if self.tcp_server is not None:
            connected = set(self.tcp_server.connected_peers())

            if peer_id in connected:
                await self.tcp_transport.send_message(peer_id, message)
                return

        if peer_id == PEER_ID:
            await self.local_transport.send_message(peer_id, message)
            return

        raise ConnectionError(f"Worker is not connected: {peer_id}")


class TaskService:
    """Connect broker, workers, TCP networking, database and dashboard."""

    def __init__(
        self,
        db_path,
        max_concurrency=2,
        task_timeout=15,
        tcp_host="0.0.0.0",
        tcp_port=8888,
        enable_tcp=False,
    ):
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
        self.tcp_host = tcp_host
        self.tcp_port = tcp_port
        self.enable_tcp = enable_tcp

        self.broker = WebBroker(node_id="web-broker")

        self.local_transport = LocalInProcessTransport(self._on_message)

        # TCP is optional. It remains disabled by default so that
        # multiple TestClient instances do not compete for port 8888.
        self.tcp_server = None

        if self.enable_tcp:
            self.tcp_server = TCPServer(
                host=tcp_host,
                port=tcp_port,
                on_message=self._on_tcp_message,
            )

        self.tcp_transport = (
            TCPTransport(self.tcp_server)
            if self.tcp_server is not None
            else None
        )

        self.transport = HybridTransport(
            self.local_transport,
            self.tcp_transport,
            self.tcp_server,
        )

        self._pool = ThreadPoolExecutor(max_workers=1)

        self._lock = asyncio.Lock()
        self._wake = asyncio.Event()

        self._hist = {}
        self._val = {}
        self._err = {}
        self._jobs = set()

        self._running = 0
        self.peak_running = 0

        self._remote_running = {}
        self._pump_task = None
        self._seen = set()
        self._active = False

    # ------------------------------------------------------
    # DATABASE EXECUTION
    # ------------------------------------------------------

    def _io(self, fn, *args, **kwargs):
        return asyncio.get_running_loop().run_in_executor(
            self._pool,
            lambda: fn(*args, **kwargs),
        )

    # ------------------------------------------------------
    # RESULT DECODING
    # ------------------------------------------------------

    @staticmethod
    def _decode_result(raw_result, last_error=None):
        if raw_result is None or raw_result == "":
            parsed_result = {}
        else:
            try:
                parsed_result = json.loads(raw_result)
            except (TypeError, json.JSONDecodeError):
                parsed_result = raw_result

        wrapper_keys = {"history", "value", "error", "success"}

        if (
            isinstance(parsed_result, dict)
            and wrapper_keys.issubset(parsed_result.keys())
        ):
            history = parsed_result.get("history") or []

            if not isinstance(history, list):
                history = []

            return {
                "history": history,
                "value": parsed_result.get("value"),
                "error": parsed_result.get("error") or last_error,
                "is_wrapper": True,
            }

        return {
            "history": [],
            "value": parsed_result,
            "error": last_error,
            "is_wrapper": False,
        }

    # ------------------------------------------------------
    # LIFECYCLE
    # ------------------------------------------------------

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

        # Start TCP only when explicitly enabled.
        if self.tcp_server is not None:
            await self.tcp_server.start()

            log.info(
                "MeshWeaver TCP server listening on %s:%s",
                self.tcp_host,
                self.tcp_port,
            )
        else:
            log.info("MeshWeaver TCP server is disabled.")

        self._active = True
        self._pump_task = asyncio.create_task(self._pump())

    async def stop(self):
        self._active = False
        self._wake.set()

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

        try:
            if self.tcp_server is not None:
                await self.tcp_server.stop()
        finally:
            self._pool.shutdown(wait=True)

    # ------------------------------------------------------
    # PERSISTENCE
    # ------------------------------------------------------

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
        self._hist.setdefault(task_id, [])

        self._hist[task_id].append({
            "status": status,
            "at": now(),
            **({"note": note} if note else {}),
        })

        updated = await self._io(
            self.db.update_task,
            task_id=task_id,
            status=status,
            assigned_peer_id=peer,
            result=self._blob(task_id),
            last_error=self._err.get(task_id),
        )

        if not updated:
            raise StorageError(
                f"Could not update task {task_id}: task record not found."
            )

    # ------------------------------------------------------
    # TASK SUBMISSION
    # ------------------------------------------------------

    async def submit(self, name, args, kwargs=None):
        if not self._active:
            raise RuntimeError("Task service is not running")

        kwargs = kwargs or {}

        if not isinstance(args, (list, tuple)):
            raise ValueError("Task args must be a list")

        if not isinstance(kwargs, dict):
            raise ValueError("Task kwargs must be an object")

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

    # ------------------------------------------------------
    # WORKER DISCOVERY
    # ------------------------------------------------------


    def _available_peers(self):
        """Return all currently available local and remote workers."""
        peers = []

        # Always keep the local worker available.
        peers.append(
            PeerInfo(
                PEER_ID,
                0.0,
                self._running,
                self.max_concurrency,
            )
        )

        # Add every connected remote worker.
        connected = (
            self.tcp_server.connected_peers()
            if self.tcp_server is not None
            else []
        )

        for peer_id in connected:
            running = self._remote_running.get(peer_id, 0)

            peers.append(
                PeerInfo(
                    peer_id,
                    0.0,
                    running,
                    self.max_concurrency,
                )
            )

        return peers


    # ------------------------------------------------------
    # TASK DISPATCH
    # ------------------------------------------------------


    async def _pump(self):
        """Continuously dispatch queued tasks without allowing one
        dispatch failure to permanently stop the background pump.
        """
        while self._active:
            try:
                await asyncio.wait_for(
                    self._wake.wait(),
                    timeout=1.0,
                )
            except asyncio.TimeoutError:
                pass

            self._wake.clear()

            try:
                async with self._lock:
                    while self._active and self.broker.pending_count() > 0:
                        peers = self._available_peers()

                        assignment = await self.broker.dispatch_next(
                            peers,
                            self.transport,
                        )

                        if assignment is None:
                            break

                        await self._record(
                            assignment.task_id,
                            "ASSIGNING",
                            assignment.peer_id,
                        )

            except Exception:
                log.exception(
                    "Task dispatch pump iteration failed. "
                    "The pump will remain active and retry."
                )


    # ------------------------------------------------------
    # LOCAL WORKER MESSAGE HANDLING
    # ------------------------------------------------------

    async def _on_message(self, peer_id, message):
        if message.message_type != MessageType.TASK_SUBMIT:
            return

        assignment_id = message.payload["assignment_id"]

        if assignment_id in self._seen:
            return

        self._seen.add(assignment_id)

        job = asyncio.create_task(
            self._execute(peer_id, message)
        )

        self._jobs.add(job)
        job.add_done_callback(self._jobs.discard)

    # ------------------------------------------------------
    # REMOTE TCP MESSAGE HANDLING
    # ------------------------------------------------------

    async def _on_tcp_message(self, peer_id, wire_message):
        """Handle protocol messages received from remote workers."""

        try:
            message_type = MessageType(wire_message.type)
        except (ValueError, AttributeError):
            log.warning("Unknown TCP message from %s", peer_id)
            return

        if message_type not in {
            MessageType.TASK_ACK,
            MessageType.TASK_STARTED,
            MessageType.TASK_RESULT,
            MessageType.TASK_FAILED,
            MessageType.TASK_REJECT,
        }:
            return

        payload = wire_message.payload
        task_id = payload.get("task_id")
        assignment_id = payload.get("assignment_id")

        if not task_id or not assignment_id:
            log.warning(
                "Incomplete worker message from %s: %s",
                peer_id,
                message_type.value,
            )
            return

        message = Message(
            message_type,
            peer_id,
            payload,
        )

        try:
            accepted = self.broker.handle_message(message)

            if not accepted:
                log.warning(
                    "Broker rejected %s for assignment %s from %s",
                    message_type.value,
                    assignment_id,
                    peer_id,
                )
                return

            if message_type == MessageType.TASK_ACK:
                await self._record(task_id, "ASSIGNED", peer_id)

            elif message_type == MessageType.TASK_STARTED:
                self._remote_running[peer_id] = (
                    self._remote_running.get(peer_id, 0) + 1
                )

                await self._record(task_id, "RUNNING", peer_id)

            elif message_type == MessageType.TASK_RESULT:
                self._remote_running[peer_id] = max(
                    0,
                    self._remote_running.get(peer_id, 1) - 1,
                )

                self._val[task_id] = payload.get("result")
                self._err.pop(task_id, None)

                await self._record(task_id, "COMPLETED", peer_id)

            elif message_type in {
                MessageType.TASK_FAILED,
                MessageType.TASK_REJECT,
            }:
                self._remote_running[peer_id] = max(
                    0,
                    self._remote_running.get(peer_id, 1) - 1,
                )

                error = str(payload.get("error", "Remote task failed"))
                self._err[task_id] = error

                task = self.broker.get_task(task_id)
                status = task.status.value

                await self._record(
                    task_id,
                    status,
                    peer_id,
                    note=error,
                )

            self._wake.set()

        except Exception:
            log.exception(
                "Could not process remote worker message from %s",
                peer_id,
            )

    # ------------------------------------------------------
    # LOCAL WORKER EXECUTION
    # ------------------------------------------------------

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
                    "task_id": task_id,
                    **extra,
                },
            )

        try:
            self.broker.handle_message(
                reply(MessageType.TASK_ACK)
            )

            await self._record(task_id, "ASSIGNED", peer)

            async with self.worker.semaphore:
                self.broker.handle_message(
                    reply(MessageType.TASK_STARTED)
                )

                await self._record(task_id, "RUNNING", peer)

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
                self._err.pop(task_id, None)

                self.broker.handle_message(
                    reply(
                        MessageType.TASK_RESULT,
                        result=result.result,
                    )
                )

                await self._record(task_id, "COMPLETED", peer)

            else:
                self._err[task_id] = result.error or "Task failed"

                self.broker.handle_message(
                    reply(
                        MessageType.TASK_FAILED,
                        error=self._err[task_id],
                    )
                )

                task = self.broker.get_task(task_id)

                await self._record(
                    task_id,
                    task.status.value,
                    peer,
                    note=self._err[task_id],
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

            task = self.broker.get_task(task_id)

            await self._record(
                task_id,
                task.status.value,
                peer,
                note=self._err[task_id],
            )

        finally:
            self._wake.set()

    # ------------------------------------------------------
    # RESTART RECOVERY
    # ------------------------------------------------------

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
                    "Task %s has unknown status %r",
                    row["task_id"],
                    status,
                )
                continue

            if TaskStatus.FAILED not in ALLOWED_TRANSITIONS[current_status]:
                continue

            task_id = row["task_id"]

            decoded = self._decode_result(
                row.get("result"),
                row.get("last_error"),
            )

            self._hist[task_id] = (
                decoded["history"]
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

    # ------------------------------------------------------
    # TASK INFORMATION
    # ------------------------------------------------------

    @staticmethod
    def _view(row):
        decoded = TaskService._decode_result(
            row.get("result"),
            row.get("last_error"),
        )

        history = decoded["history"]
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
                history[0]["at"] if history else row["created_at"]
            ),
            "updated_at": row["updated_at"],
            "result": decoded["value"],
            "error": decoded["error"],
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
        row = await self._io(self.db.get_task, task_id)
        return self._view(row) if row else None

    # ------------------------------------------------------
    # DASHBOARD STATISTICS
    # ------------------------------------------------------

    async def stats(self):
        all_tasks = await self.tasks()
        statuses = [task["status"] for task in all_tasks]

        connected_count = (
            len(self.tcp_server.connected_peers())
            if self.tcp_server is not None
            else 0
        )

        return {
            "total_tasks": len(statuses),
            "pending_tasks": sum(s in PENDING for s in statuses),
            "running_tasks": statuses.count("RUNNING"),
            "completed_tasks": statuses.count("COMPLETED"),
            "failed_tasks": statuses.count("FAILED"),
            "completed": statuses.count("COMPLETED"),
            "failed": statuses.count("FAILED"),
            "expired_tasks": statuses.count("EXPIRED"),
            "peak_concurrent_running": self.peak_running,
            "max_concurrency": self.max_concurrency,
            "connected_remote_workers": connected_count,
        }

    # ------------------------------------------------------
    # WORKER INFORMATION
    # ------------------------------------------------------

    async def workers(self):
        all_tasks = await self.tasks()

        connected = (
            set(self.tcp_server.connected_peers())
            if self.tcp_server is not None
            else set()
        )

        result = []

        mine = [
            task for task in all_tasks
            if task["worker_id"] == PEER_ID
        ]

        result.append({
            "peer_id": PEER_ID,
            "worker_id": PEER_ID,
            "transport": "local in-process",
            "max_concurrency": self.max_concurrency,
            "task_timeout_seconds": self.worker.task_timeout,
            "handlers": sorted(self.worker.handlers),
            "is_online": self._active,
            "running": sum(t["status"] == "RUNNING" for t in mine),
            "running_tasks": sum(t["status"] == "RUNNING" for t in mine),
            "assigned": sum(
                t["status"] in ("ASSIGNING", "ASSIGNED") for t in mine
            ),
            "completed": sum(t["status"] == "COMPLETED" for t in mine),
            "failed": sum(t["status"] == "FAILED" for t in mine),
            "peak_concurrent_running": self.peak_running,
        })

        for peer_id in sorted(connected):
            mine = [
                task for task in all_tasks
                if task["worker_id"] == peer_id
            ]

            result.append({
                "peer_id": peer_id,
                "worker_id": peer_id,
                "transport": "TCP",
                "max_concurrency": self.max_concurrency,
                "handlers": sorted(self.worker.handlers),
                "is_online": True,
                "running": sum(
                    t["status"] == "RUNNING" for t in mine
                ),
                "running_tasks": sum(
                    t["status"] == "RUNNING" for t in mine
                ),
                "assigned": sum(
                    t["status"] in ("ASSIGNING", "ASSIGNED")
                    for t in mine
                ),
                "completed": sum(
                    t["status"] == "COMPLETED" for t in mine
                ),
                "failed": sum(
                    t["status"] == "FAILED" for t in mine
                ),
                "peak_concurrent_running": self._remote_running.get(
                    peer_id, 0
                ),
            })

        return result
