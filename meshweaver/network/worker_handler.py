"""Execute broker TASK_SUBMIT messages and stream lifecycle responses."""

from collections.abc import AsyncIterator

from meshweaver.models.message import Message
from meshweaver.models.enums import MessageType


class WorkerMessageHandler:
    def __init__(self, worker, node_id: str):
        if not node_id:
            raise ValueError("node_id must be a non-empty string")
        self.worker = worker
        self.node_id = node_id

    async def handle_message(self, message: Message) -> AsyncIterator[Message]:
        if not isinstance(message, Message):
            return

        if message.message_type != MessageType.TASK_SUBMIT:
            return

        payload = dict(message.payload)
        assignment_id = payload.get("assignment_id")
        task_id = payload.get("task_id")

        if not assignment_id or not task_id:
            yield Message(
                MessageType.TASK_REJECT,
                self.node_id,
                {
                    "assignment_id": assignment_id or "",
                    "reason": "Missing task_id or assignment_id",
                },
            )
            return

        yield Message(
            MessageType.TASK_ACK,
            self.node_id,
            {"assignment_id": assignment_id, "task_id": task_id},
        )
        yield Message(
            MessageType.TASK_STARTED,
            self.node_id,
            {"assignment_id": assignment_id, "task_id": task_id},
        )

        try:
            result = await self.worker.dispatch(payload)

            if result.success:
                yield Message(
                    MessageType.TASK_RESULT,
                    self.node_id,
                    {
                        "assignment_id": assignment_id,
                        "task_id": task_id,
                        "result": result.result,
                    },
                )
            else:
                yield Message(
                    MessageType.TASK_FAILED,
                    self.node_id,
                    {
                        "assignment_id": assignment_id,
                        "task_id": task_id,
                        "error": result.error or "Task execution failed",
                    },
                )
        except Exception as exc:
            yield Message(
                MessageType.TASK_FAILED,
                self.node_id,
                {
                    "assignment_id": assignment_id,
                    "task_id": task_id,
                    "error": f"{type(exc).__name__}: {exc}",
                },
            )
