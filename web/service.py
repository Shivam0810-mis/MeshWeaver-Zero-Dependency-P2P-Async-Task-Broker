"""Adapter between FastAPI and the existing DispatchBroker / Worker / Database (core code untouched)."""
import asyncio, json, logging
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from meshweaver.broker import ALLOWED_TRANSITIONS, DispatchBroker, PeerInfo, TaskStatus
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
now = lambda: datetime.now(timezone.utc).isoformat()

class WebBroker(DispatchBroker):
    """Adds the failure path DispatchBroker lacks (TASK_FAILED), using only legal transitions."""
    def fail(self, assignment_id, peer_id, error):
        a = self._matches(assignment_id, peer_id)
        if a is None: return False
        task = self.get_task(a.task_id)
        if task.status not in (TaskStatus.ASSIGNING, TaskStatus.ASSIGNED, TaskStatus.RUNNING): return False
        task.transition_to(TaskStatus.FAILED, error=error)
        self._release_reservation(peer_id); del self._active[assignment_id]
        return True
    def handle_message(self, message):
        if message.message_type == MessageType.TASK_FAILED:
            return self.fail(message.payload.get("assignment_id", ""), message.sender_id, str(message.payload.get("error", "failed")))
        return super().handle_message(message)

class TaskService:
    def __init__(self, db_path, max_concurrency=2, task_timeout=15):
        self.db = Database(db_path)
        self.worker = Worker(max_concurrency=max_concurrency, task_timeout=task_timeout)
        handlers.register_all(self.worker)
        self.max_concurrency = max_concurrency
        self.broker = WebBroker(node_id="web-broker")  # persistence is done here, off the event loop
        self.transport = LocalInProcessTransport(self._on_message)
        self._pool = ThreadPoolExecutor(max_workers=1)  # single thread: ordered, non-blocking SQLite writes
        self._lock = asyncio.Lock(); self._wake = asyncio.Event()
        self._hist, self._val, self._err, self._jobs = {}, {}, {}, set()
        self._running = 0; self.peak_running = 0; self._pump_task = None; self._seen = set()

    # ---------- lifecycle ----------
    async def start(self):
        await self._io(self.db.initialize)
        if await self._io(self.db.get_peer, PEER_ID) is None:  # tasks.assigned_peer_id has a FOREIGN KEY to peers
            await self._io(self.db.add_peer, PEER_ID, "in-process", 0, "online", now())
        await self._recover()
        self._pump_task = asyncio.create_task(self._pump())
    async def stop(self):
        if self._pump_task: self._pump_task.cancel()
        for j in list(self._jobs): j.cancel()
        self._pool.shutdown(wait=True)
    def _io(self, fn, *a, **k):
        return asyncio.get_running_loop().run_in_executor(self._pool, lambda: fn(*a, **k))

    # ---------- persistence ----------
    def _blob(self, tid, error=None):
        return json.dumps({"history": self._hist[tid], "value": self._val.get(tid), "error": error or self._err.get(tid),
                           "success": True if tid in self._val else (False if self._err.get(tid) else None)})
    def _record(self, tid, status, peer=None, note=None):
        """Append to history synchronously, then queue the DB write (FIFO keeps order)."""
        self._hist[tid].append({"status": status, "at": now(), **({"note": note} if note else {})})
        return self._io(self.db.update_task, task_id=tid, status=status, assigned_peer_id=peer, result=self._blob(tid))

    async def submit(self, name, args):
        handlers.validate(name, args)
        async with self._lock:
            task = self.broker.register_task(name, args=args, max_attempts=1)
            tid = task.task_id; self._hist[tid] = [{"status": "QUEUED", "at": now()}]
            try:
                await self._io(self.db.add_task, task_id=tid, task_type=name, payload=json.dumps({"args": list(args), "kwargs": {}}),
                               status="QUEUED", result=self._blob(tid))
            except Exception as exc:
                task.transition_to(TaskStatus.FAILED, error=str(exc))  # skipped by the dispatcher (terminal)
                raise StorageError(f"Could not persist task {tid}: {exc}") from exc
        self._wake.set()
        return tid

    # ---------- dispatch (serialized only for assignment; execution is concurrent) ----------
    async def _pump(self):
        while True:
            await self._wake.wait(); self._wake.clear()
            async with self._lock:
                while self.broker.pending_count() > 0:
                    peer = PeerInfo(PEER_ID, 0.0, 0, self.max_concurrency)  # broker adds its own reservations
                    a = await self.broker.dispatch_next([peer], self.transport)
                    if a is None: break
                    await self._record(a.task_id, "ASSIGNING", PEER_ID)

    async def _on_message(self, peer_id, msg):  # transport callback: the "remote peer" is this process
        if msg.message_type != MessageType.TASK_SUBMIT: return
        aid = msg.payload["assignment_id"]
        if aid in self._seen: return  # never execute one assignment twice
        self._seen.add(aid)
        j = asyncio.create_task(self._execute(peer_id, msg)); self._jobs.add(j); j.add_done_callback(self._jobs.discard)

    async def _execute(self, peer, msg):
        p, tid, aid = msg.payload, msg.payload["task_id"], msg.payload["assignment_id"]
        reply = lambda t, **x: Message(t, peer, {"assignment_id": aid, **x})
        try:
            self.broker.handle_message(reply(MessageType.TASK_ACK)); await self._record(tid, "ASSIGNED", peer)
            async with self.worker.semaphore:  # existing Worker concurrency limit
                self.broker.handle_message(reply(MessageType.TASK_STARTED)); await self._record(tid, "RUNNING", peer)
                self._running += 1; self.peak_running = max(self.peak_running, self._running)
                try: res = await self.worker.dispatch({"task_name": p["name"], "args": p["args"]})
                finally: self._running -= 1
            if res.success:
                self._val[tid] = res.result
                self.broker.handle_message(reply(MessageType.TASK_RESULT)); await self._record(tid, "COMPLETED", peer)
            else:
                self._err[tid] = res.error
                self.broker.handle_message(reply(MessageType.TASK_FAILED, error=res.error)); await self._record(tid, "FAILED", peer)
        except Exception as exc:  # unexpected adapter error: fail the task legally rather than leave it stuck
            log.exception("task %s crashed", tid); self._err[tid] = f"{type(exc).__name__}: {exc}"
            self.broker.handle_message(reply(MessageType.TASK_FAILED, error=self._err[tid])); await self._record(tid, "FAILED", peer)
        finally:
            self._wake.set()

    # ---------- restart recovery ----------
    async def _recover(self):
        for row in await self._io(self.db.get_all_tasks):
            st = row["status"]
            if st in TERMINAL: continue
            try: cur = TaskStatus(st)
            except ValueError: log.warning("task %s has unknown status %r; left untouched", row["task_id"], st); continue
            if TaskStatus.FAILED not in ALLOWED_TRANSITIONS[cur]: continue  # respect the state machine
            tid = row["task_id"]; old = json.loads(row["result"] or "{}")
            self._hist[tid] = old.get("history") or [{"status": st, "at": row["updated_at"]}]
            self._err[tid] = f"Interrupted by server restart while {st}; the task was not executed again."
            await self._record(tid, "FAILED", row.get("assigned_peer_id"), note=self._err[tid])

    # ---------- reads (database is the source of truth) ----------
    @staticmethod
    def _view(r):
        b = json.loads(r["result"] or "{}"); h = b.get("history") or []
        return {"task_id": r["task_id"], "name": r["task_type"], "args": json.loads(r["payload"]).get("args", []), "status": r["status"],
                "worker": r["assigned_peer_id"], "submitted_at": h[0]["at"] if h else r["created_at"], "updated_at": r["updated_at"],
                "result": b.get("value"), "error": b.get("error"), "history": h}
    async def tasks(self):
        return sorted((self._view(r) for r in await self._io(self.db.get_all_tasks)), key=lambda t: t["submitted_at"], reverse=True)
    async def task(self, tid):
        r = await self._io(self.db.get_task, tid)
        return self._view(r) if r else None
    async def stats(self):
        s = [t["status"] for t in await self.tasks()]
        return {"total": len(s), "pending": sum(x in PENDING for x in s), "running": s.count("RUNNING"),
                "completed": s.count("COMPLETED"), "failed": s.count("FAILED"), "expired": s.count("EXPIRED")}
    async def workers(self):
        t = await self.tasks(); mine = [x for x in t if x["worker"] == PEER_ID]
        return [{"peer_id": PEER_ID, "transport": "local in-process (no TCP)", "max_concurrency": self.max_concurrency,
                 "task_timeout_seconds": self.worker.task_timeout, "handlers": sorted(self.worker.handlers),
                 "running": sum(x["status"] == "RUNNING" for x in mine), "assigned": sum(x["status"] in ("ASSIGNING", "ASSIGNED") for x in mine),
                 "completed": sum(x["status"] == "COMPLETED" for x in mine), "failed": sum(x["status"] == "FAILED" for x in mine),
                 "peak_concurrent_running": self.peak_running}]
