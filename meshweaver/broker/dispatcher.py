
"""Assignment creation, async dispatch boundary, ACK handling, and retry policy."""

import logging
import math
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from time import monotonic
from typing import Any, Callable, Dict, Iterable, Optional
from uuid import uuid4

from ..core.errors import StorageError
from ..models.enums import MessageType
from ..models.message import Message
from .broker import Broker
from .interfaces import (
    PeerSelectorProtocol,
    TaskQueueProtocol,
    TaskTransportProtocol,
)
from .models import Task, TaskStatus, TaskValidationError
from .peers import PeerInfo
from .scheduler import LeastLoadedScheduler

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Assignment:
    """Immutable record pairing a task attempt with a target worker peer."""

    assignment_id: str
    task_id: str
    peer_id: str
    attempt_number: int = 1
    assigned_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )

    def to_dict(self) -> Dict[str, Any]:
        """Return a JSON-compatible dictionary representation."""
        return {
            "assignment_id": self.assignment_id,
            "task_id": self.task_id,
            "peer_id": self.peer_id,
            "attempt_number": self.attempt_number,
            "assigned_at": self.assigned_at.isoformat(),
        }

    def to_task_submit_message(
        self,
        task: Task,
        *,
        sender_id: str,
    ) -> Message:
        """Build a shared protocol TASK_SUBMIT message."""
        return Message(
            message_type=MessageType.TASK_SUBMIT,
            sender_id=sender_id,
            payload={
                "assignment_id": self.assignment_id,
                "task_id": task.task_id,
                "name": task.name,
                "args": list(task.args),
                "kwargs": dict(task.kwargs),
                "attempt_number": self.attempt_number,
                "max_attempts": task.max_attempts,
                "assigned_at": self.assigned_at.isoformat(),
            },
        )


class DispatchBroker(Broker):
    """Broker extension providing scheduling, dispatch, ACKs, and retries."""

    def __init__(
        self,
        *,
        node_id: str = "broker-local",
        database: Any = None,
        scheduler: Optional[PeerSelectorProtocol] = None,
        queue: Optional[TaskQueueProtocol] = None,
        clock: Optional[Callable[[], datetime]] = None,
        ack_timeout: float = 5.0,
        ack_clock: Callable[[], float] = monotonic,
    ) -> None:
        if (
            isinstance(ack_timeout, bool)
            or not isinstance(ack_timeout, (int, float))
            or not math.isfinite(ack_timeout)
            or ack_timeout <= 0
        ):
            raise TaskValidationError(
                "ACK timeout must be a finite positive number."
            )

        if not callable(ack_clock):
            raise TypeError("ack_clock must be callable.")

        if not isinstance(node_id, str) or not node_id.strip():
            raise TaskValidationError(
                "node_id must be a non-empty string."
            )

        super().__init__(
            database=database,
            queue=queue,
            clock=clock,
        )

        self._node_id = node_id.strip()
        self._scheduler: PeerSelectorProtocol = (
            scheduler if scheduler is not None
            else LeastLoadedScheduler()
        )

        self._reservations: Counter[str] = Counter()
        self._active: Dict[str, Assignment] = {}
        self._active_by_task: Dict[str, str] = {}

        self._ack_timeout = float(ack_timeout)
        self._ack_clock = ack_clock
        self._ack_deadlines: Dict[str, float] = {}

    @property
    def node_id(self) -> str:
        return self._node_id

    @property
    def ack_timeout(self) -> float:
        return self._ack_timeout

    # ---------------------------------------------------------
    # Persistence helpers
    # ---------------------------------------------------------

    @staticmethod
    def _snapshot_task(task: Task) -> tuple:
        """Capture mutable lifecycle fields for rollback."""
        return (
            task.status,
            task.updated_at,
            task.last_error,
        )

    @staticmethod
    def _restore_task(task: Task, snapshot: tuple) -> None:
        """Restore lifecycle fields after a failed persistence operation."""
        (
            task.status,
            task.updated_at,
            task.last_error,
        ) = snapshot

    def _transition_and_persist(
        self,
        task: Task,
        status: str,
        *,
        error: Optional[str] = None,
    ) -> None:
        """Apply a lifecycle transition and persist it atomically in memory."""
        snapshot = self._snapshot_task(task)

        try:
            task.transition_to(status, error=error)
            self._persist_task_status(task)
        except Exception:
            self._restore_task(task, snapshot)
            raise

    # ---------------------------------------------------------
    # Assignment and reservation management
    # ---------------------------------------------------------

    def _release_reservation(self, peer_id: str) -> None:
        count = self._reservations.get(peer_id, 0)

        if count > 1:
            self._reservations[peer_id] = count - 1
        else:
            self._reservations.pop(peer_id, None)

    def _release_assignment(
        self,
        assignment_id: str,
    ) -> Optional[Assignment]:
        """Remove assignment and release its peer reservation."""
        assignment = self._active.pop(assignment_id, None)
        self._ack_deadlines.pop(assignment_id, None)

        if assignment is None:
            return None

        if self._active_by_task.get(assignment.task_id) == assignment_id:
            self._active_by_task.pop(assignment.task_id, None)

        self._release_reservation(assignment.peer_id)
        return assignment

    def _expire_task_if_due(
        self,
        task: Task,
        *,
        now: Optional[datetime] = None,
    ) -> bool:
        expired = super()._expire_task_if_due(task, now=now)

        if expired:
            assignment_id = self._active_by_task.get(task.task_id)

            if assignment_id is not None:
                self._release_assignment(assignment_id)

        return expired

    def _rollback_unconfirmed_assignment(
        self,
        assignment: Assignment,
        *,
        error: Optional[str] = None,
    ) -> None:
        """Return an unconfirmed assignment to the queue."""
        self._release_assignment(assignment.assignment_id)

        task = self.get_task(assignment.task_id)

        if task.status != TaskStatus.ASSIGNING:
            return

        snapshot = self._snapshot_task(task)
        old_attempt_count = task.attempt_count

        try:
            task.transition_to(TaskStatus.QUEUED, error=error)

            if task.attempt_count > 0:
                task.attempt_count -= 1

            self._persist_task_status(task)

        except Exception:
            self._restore_task(task, snapshot)
            task.attempt_count = old_attempt_count

            logger.exception(
                "Could not persist assignment rollback for task %s",
                task.task_id,
            )
            raise

        self.requeue_task(task.task_id, front=True)

    # ---------------------------------------------------------
    # Assignment creation
    # ---------------------------------------------------------

    def assign_next(
        self,
        peers: Iterable[PeerInfo],
    ) -> Optional[Assignment]:
        """Select an eligible peer and assign the next queued task."""
        if self.pending_count() == 0:
            return None

        effective_peers = [
            replace(
                peer,
                running_tasks=(
                    peer.running_tasks
                    + self._reservations.get(peer.peer_id, 0)
                ),
            )
            for peer in peers
        ]

        selected = self._scheduler.select_peer(effective_peers)

        if selected is None:
            return None

        while True:
            task = self.dequeue_task()

            if task is None:
                return None

            if (
                task.is_terminal
                or task.status != TaskStatus.QUEUED
                or task.task_id in self._active_by_task
            ):
                continue

            if self._expire_task_if_due(task):
                continue

            if task.attempt_count >= task.max_attempts:
                snapshot = self._snapshot_task(task)

                try:
                    task.transition_to(
                        TaskStatus.FAILED,
                        error="Attempt limit exhausted before dispatch.",
                    )
                    self._persist_task_status(task)
                except Exception:
                    self._restore_task(task, snapshot)
                    self.requeue_task(task.task_id, front=True)
                    raise

                logger.warning(
                    "Task %s failed: attempt limit exhausted (%d/%d)",
                    task.task_id,
                    task.attempt_count,
                    task.max_attempts,
                )
                continue

            old_attempt_count = task.attempt_count
            snapshot = self._snapshot_task(task)

            try:
                task.transition_to(TaskStatus.ASSIGNING)
                task.attempt_count += 1

                assignment = Assignment(
                    assignment_id=str(uuid4()),
                    task_id=task.task_id,
                    peer_id=selected.peer_id,
                    attempt_number=task.attempt_count,
                )

                self._active[assignment.assignment_id] = assignment
                self._active_by_task[task.task_id] = (
                    assignment.assignment_id
                )

                self._ack_deadlines[assignment.assignment_id] = (
                    self._ack_clock() + self._ack_timeout
                )

                self._reservations[selected.peer_id] += 1

                self._persist_task_status(task)

            except Exception:
                self._restore_task(task, snapshot)
                task.attempt_count = old_attempt_count

                if "assignment" in locals():
                    self._release_assignment(
                        assignment.assignment_id
                    )

                self.requeue_task(task.task_id, front=True)
                raise

            logger.info(
                "Assignment created: id=%s task=%s peer=%s attempt=%d/%d",
                assignment.assignment_id,
                task.task_id,
                assignment.peer_id,
                assignment.attempt_number,
                task.max_attempts,
            )

            return assignment

    # ---------------------------------------------------------
    # Dispatch
    # ---------------------------------------------------------

    async def dispatch_next(
        self,
        peers: Iterable[PeerInfo],
        transport: TaskTransportProtocol,
    ) -> Optional[Assignment]:
        """Assign and send the next task through the transport."""
        assignment = self.assign_next(peers)

        if assignment is None:
            return None

        task = self.get_task(assignment.task_id)

        message = assignment.to_task_submit_message(
            task,
            sender_id=self._node_id,
        )

        try:
            await transport.send_message(
                assignment.peer_id,
                message,
            )

        except Exception as exc:
            logger.warning(
                "Dispatch failed: assignment=%s task=%s peer=%s error=%s",
                assignment.assignment_id,
                assignment.task_id,
                assignment.peer_id,
                exc,
            )

            try:
                self._rollback_unconfirmed_assignment(
                    assignment,
                    error=f"Dispatch failed: {exc}",
                )
            except Exception:
                logger.exception(
                    "Rollback also failed for assignment %s",
                    assignment.assignment_id,
                )

            raise

        return assignment

    # ---------------------------------------------------------
    # Worker message validation
    # ---------------------------------------------------------

    def _matches(
        self,
        assignment_id: str,
        peer_id: str,
    ) -> Optional[Assignment]:
        assignment = self._active.get(assignment_id)

        if assignment is None:
            return None

        if assignment.peer_id != peer_id:
            return None

        return assignment

    # ---------------------------------------------------------
    # ACK handling
    # ---------------------------------------------------------

    def acknowledge(
        self,
        assignment_id: str,
        peer_id: str,
    ) -> bool:
        """Confirm that the worker accepted the assignment."""
        assignment = self._matches(assignment_id, peer_id)

        if assignment is None:
            return False

        task = self.get_task(assignment.task_id)

        if self._expire_task_if_due(task):
            return False

        if task.status == TaskStatus.ASSIGNING:
            deadline = self._ack_deadlines.get(assignment_id)

            if (
                deadline is not None
                and self._ack_clock() >= deadline
            ):
                self.fail_assignment(
                    assignment_id,
                    peer_id,
                    "Assignment acknowledgement timed out.",
                )
                return False

            self._transition_and_persist(
                task,
                TaskStatus.ASSIGNED,
            )

            self._ack_deadlines.pop(assignment_id, None)
            return True

        if task.status in (
            TaskStatus.ASSIGNED,
            TaskStatus.RUNNING,
        ):
            self._ack_deadlines.pop(assignment_id, None)
            return True

        return False

    # ---------------------------------------------------------
    # Execution lifecycle
    # ---------------------------------------------------------

    def mark_running(
        self,
        assignment_id: str,
        peer_id: str,
    ) -> bool:
        """Mark an acknowledged assignment as running."""
        assignment = self._matches(assignment_id, peer_id)

        if assignment is None:
            return False

        task = self.get_task(assignment.task_id)

        if self._expire_task_if_due(task):
            return False

        if task.status == TaskStatus.ASSIGNED:
            self._transition_and_persist(
                task,
                TaskStatus.RUNNING,
            )
            return True

        return task.status == TaskStatus.RUNNING

    def complete(
        self,
        assignment_id: str,
        peer_id: str,
    ) -> bool:
        """Mark an assignment completed and release its reservation."""
        assignment = self._matches(assignment_id, peer_id)

        if assignment is None:
            return False

        task = self.get_task(assignment.task_id)

        if self._expire_task_if_due(task):
            return False

        if task.status not in (
            TaskStatus.ASSIGNED,
            TaskStatus.RUNNING,
        ):
            return False

        # Persist before releasing the active assignment.
        # If persistence fails, the previous task state is restored.
        self._transition_and_persist(
            task,
            TaskStatus.COMPLETED,
        )

        self._release_assignment(assignment_id)

        logger.info(
            "Task completed: task=%s assignment=%s peer=%s",
            task.task_id,
            assignment_id,
            peer_id,
        )

        return True

    # ---------------------------------------------------------
    # Failure and retry handling
    # ---------------------------------------------------------

    def fail_assignment(
        self,
        assignment_id: str,
        peer_id: str,
        error: str,
    ) -> bool:
        """Fail an assignment and retry it when attempts remain."""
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

        if not isinstance(error, str) or not error.strip():
            raise TaskValidationError(
                "Assignment failure reason must be a non-empty string."
            )

        reason = error.strip()

        if self._expire_task_if_due(task):
            return True

        if task.attempt_count >= task.max_attempts:
            self._transition_and_persist(
                task,
                TaskStatus.FAILED,
                error=reason,
            )

            self._release_assignment(assignment_id)

            logger.warning(
                "Task failed permanently: task=%s attempts=%d/%d error=%s",
                task.task_id,
                task.attempt_count,
                task.max_attempts,
                reason,
            )

            return True

        # First persist RETRY_WAIT, then release the old assignment.
        self._transition_and_persist(
            task,
            TaskStatus.RETRY_WAIT,
            error=reason,
        )

        self._release_assignment(assignment_id)

        try:
            self.requeue_retry_task(task.task_id)

        except StorageError:
            # Keep the task available in memory when retry requeue
            # persistence fails. A later dispatch will retry persistence.
            logger.exception(
                "Could not persist retry requeue for task %s; "
                "keeping task queued in memory.",
                task.task_id,
            )

            if task.status == TaskStatus.RETRY_WAIT:
                task.transition_to(TaskStatus.QUEUED)
                self.requeue_task(task.task_id, front=True)

        logger.info(
            "Task scheduled for retry: task=%s attempt=%d/%d",
            task.task_id,
            task.attempt_count,
            task.max_attempts,
        )

        return True

        logger.info(
            "Task scheduled for retry: task=%s attempt=%d/%d",
            task.task_id,
            task.attempt_count,
            task.max_attempts,
        )

        return True

    # ---------------------------------------------------------
    # ACK timeout processing
    # ---------------------------------------------------------

    def process_ack_timeouts(self) -> int:
        """Process assignments that did not receive an acceptance ACK."""
        now = self._ack_clock()
        processed = 0

        for assignment_id, deadline in list(
            self._ack_deadlines.items()
        ):
            if now < deadline:
                continue

            assignment = self._active.get(assignment_id)

            if assignment is None:
                self._ack_deadlines.pop(assignment_id, None)
                continue

            task = self.get_task(assignment.task_id)

            if task.is_terminal:
                self._release_assignment(assignment_id)
                continue

            if task.status != TaskStatus.ASSIGNING:
                self._ack_deadlines.pop(assignment_id, None)
                continue

            logger.warning(
                "ACK timeout: assignment=%s task=%s peer=%s",
                assignment_id,
                assignment.task_id,
                assignment.peer_id,
            )

            handled = self.fail_assignment(
                assignment_id,
                assignment.peer_id,
                "Assignment acknowledgement timed out.",
            )

            if handled:
                processed += 1

        return processed

    # ---------------------------------------------------------
    # Inbound worker lifecycle messages
    # ---------------------------------------------------------

    def handle_message(self, message: Message) -> bool:
        """Handle inbound worker lifecycle messages."""
        if not isinstance(message, Message):
            raise TaskValidationError(
                "message must be an instance of Message."
            )

        assignment_id = message.payload.get("assignment_id")

        if (
            not isinstance(assignment_id, str)
            or not assignment_id.strip()
        ):
            return False

        peer_id = message.sender_id

        if message.message_type == MessageType.TASK_ACK:
            return self.acknowledge(
                assignment_id,
                peer_id,
            )

        if message.message_type == MessageType.TASK_STARTED:
            return self.mark_running(
                assignment_id,
                peer_id,
            )

        if message.message_type == MessageType.TASK_RESULT:
            # Current Task model does not define durable result storage.
            # Complete the lifecycle here; result persistence must be
            # integrated with the model, database, and API separately.
            return self.complete(
                assignment_id,
                peer_id,
            )

        if message.message_type == MessageType.TASK_REJECT:
            assignment = self._matches(
                assignment_id,
                peer_id,
            )

            if assignment is None:
                return False

            task = self.get_task(assignment.task_id)

            if task.status != TaskStatus.ASSIGNING:
                return False

            raw_reason = (
                message.payload.get("reason")
                or message.payload.get("error")
            )

            reason = (
                raw_reason.strip()
                if isinstance(raw_reason, str)
                and raw_reason.strip()
                else "Assignment rejected by peer."
            )

            return self.fail_assignment(
                assignment_id,
                peer_id,
                reason,
            )

        if message.message_type == MessageType.TASK_FAILED:
            raw_error = (
                message.payload.get("error")
                or message.payload.get("reason")
            )

            reason = (
                raw_error.strip()
                if isinstance(raw_error, str)
                and raw_error.strip()
                else "Task execution failed on peer."
            )

            return self.fail_assignment(
                assignment_id,
                peer_id,
                reason,
            )

        return False

    # ---------------------------------------------------------
    # Assignment inspection
    # ---------------------------------------------------------

    def get_active_assignment(
        self,
        assignment_id: str,
    ) -> Optional[Assignment]:
        return self._active.get(assignment_id)

    def has_active_assignment(self, task_id: str) -> bool:
        return task_id in self._active_by_task

    def get_active_assignment_for_task(
        self,
        task_id: str,
    ) -> Optional[Assignment]:
        assignment_id = self._active_by_task.get(task_id)

        if assignment_id is None:
            return None

        return self._active.get(assignment_id)

    def active_assignment_count(self) -> int:
        return len(self._active)

    def pending_ack_count(self) -> int:
        return len(self._ack_deadlines)

    def reservation_count(self, peer_id: str) -> int:
        return self._reservations.get(peer_id, 0)
