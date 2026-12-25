
"""Standalone TCP worker agent for MeshWeaver."""

import argparse
import asyncio
import json
import logging

from meshweaver.network.client import TCPClient
from worker.worker import Worker
from web import handlers


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)

log = logging.getLogger("meshweaver.remote_worker")


class RemoteWorkerAgent:
    def __init__(
        self,
        peer_id,
        host="127.0.0.1",
        port=8888,
        max_concurrency=2,
        task_timeout=15,
    ):
        self.peer_id = peer_id
        self.host = host
        self.port = port

        self.worker = Worker(
            max_concurrency=max_concurrency,
            task_timeout=task_timeout,
        )
        handlers.register_all(self.worker)

        self.semaphore = asyncio.Semaphore(max_concurrency)
        self.active_assignments = set()
        self.stopping = False

    async def _execute_task(self, client, payload):
        assignment_id = payload.get("assignment_id")
        task_id = payload.get("task_id")
        task_name = payload.get("name", "unknown")

        if not assignment_id or not task_id:
            log.error("Received task without task_id or assignment_id")
            return

        if assignment_id in self.active_assignments:
            return

        self.active_assignments.add(assignment_id)

        common = {
            "assignment_id": assignment_id,
            "task_id": task_id,
        }

        try:
            await client.send_message("TASK_ACK", common)

            async with self.semaphore:
                await client.send_message("TASK_STARTED", common)

                result = await self.worker.dispatch({
                    "task_name": task_name,
                    "args": payload.get("args", []),
                    "kwargs": payload.get("kwargs", {}),
                    "task_id": task_id,
                    "assignment_id": assignment_id,
                })

            if result.success:
                # Verify that the result can travel over JSON/NDJSON.
                json.dumps(result.result)

                await client.send_message(
                    "TASK_RESULT",
                    {
                        **common,
                        "result": result.result,
                    },
                )
                log.info("Task completed: %s", task_id)

            else:
                await client.send_message(
                    "TASK_FAILED",
                    {
                        **common,
                        "error": result.error or "Task failed",
                    },
                )
                log.warning("Task failed: %s", task_id)

        except asyncio.CancelledError:
            raise

        except Exception as exc:
            log.exception("Remote task execution failed: %s", task_id)

            try:
                await client.send_message(
                    "TASK_FAILED",
                    {
                        **common,
                        "error": f"{type(exc).__name__}: {exc}",
                    },
                )
            except Exception:
                log.exception("Could not report task failure to broker")

        finally:
            self.active_assignments.discard(assignment_id)

    async def _session(self):
        client = TCPClient(self.host, self.port)

        try:
            await client.connect()

            response = await client.register(
                self.peer_id,
                self.host,
                self.port,
            )

            if response.type != "PEER_REGISTERED":
                raise ConnectionError(
                    f"Worker registration rejected: {response}"
                )

            log.info(
                "Worker %s registered with broker at %s:%s",
                self.peer_id,
                self.host,
                self.port,
            )

            jobs = set()

            try:
                while not self.stopping:
                    message = await client.receive_message()

                    if message.type != "TASK_SUBMIT":
                        log.debug("Ignoring message: %s", message.type)
                        continue

                    job = asyncio.create_task(
                        self._execute_task(client, message.payload)
                    )
                    jobs.add(job)
                    job.add_done_callback(jobs.discard)

            finally:
                for job in jobs:
                    job.cancel()

                if jobs:
                    await asyncio.gather(
                        *jobs,
                        return_exceptions=True,
                    )

        finally:
            await client.close()

    async def run(self):
        while not self.stopping:
            try:
                await self._session()

            except asyncio.CancelledError:
                raise

            except Exception as exc:
                log.warning(
                    "Broker connection lost (%s). Reconnecting in 3 seconds.",
                    exc,
                )

                if not self.stopping:
                    await asyncio.sleep(3)

    def stop(self):
        self.stopping = True


async def main():
    parser = argparse.ArgumentParser(
        description="MeshWeaver standalone remote TCP worker"
    )
    parser.add_argument("--id", required=True, help="Unique worker ID")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8888)
    parser.add_argument("--concurrency", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=15)

    args = parser.parse_args()

    if args.concurrency < 1:
        parser.error("--concurrency must be at least 1")

    agent = RemoteWorkerAgent(
        peer_id=args.id,
        host=args.host,
        port=args.port,
        max_concurrency=args.concurrency,
        task_timeout=args.timeout,
    )

    try:
        await agent.run()
    except KeyboardInterrupt:
        agent.stop()


if __name__ == "__main__":
    asyncio.run(main())
