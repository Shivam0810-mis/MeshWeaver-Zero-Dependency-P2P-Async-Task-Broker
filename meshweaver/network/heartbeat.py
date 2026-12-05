import asyncio
from .ndjson import encode_message


class HeartbeatSender:
    def __init__(self, client, interval: float = 5.0):
        self.client = client
        self.interval = interval
        self._task = None

    async def start(self, peer_id: str):
        self._task = asyncio.create_task(self._run(peer_id))

    async def _run(self, peer_id: str):
        while True:
            msg = {"type": "HEARTBEAT", "payload": {"peer_id": peer_id}}
            await self.client.send(encode_message(msg))
            await asyncio.sleep(self.interval)

    async def stop(self):
        if self._task:
            self._task.cancel()