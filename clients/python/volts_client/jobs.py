"""Application queues. Stop on uncertain outcomes and let the caller reconcile."""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Awaitable, Callable
from uuid import uuid4

from .session import Frame, VoltsError, VoltsSession


def _bound(value: int, low: int, high: int) -> int:
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"Expected an integer in [{low}, {high}]")
    return value


def _text(value: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError("Missing queue identifier")
    return value


@dataclass(frozen=True)
class Delivery:
    queue: JobQueue
    job_id: str
    payload: Frame = field(repr=False)
    attempt: int
    lease_token: str = field(repr=False)
    lease_until: int

    async def complete(self, *, result_hash: str | None = None) -> Frame:
        """Call only after committing the handler's own idempotent effects."""
        if result_hash is not None and not 1 <= len(result_hash.encode("utf-8")) <= 128:
            raise ValueError("Invalid result hash")
        return await self.queue._command("COMPLETE", jobId=self.job_id,
                                         leaseToken=self.lease_token, resultHash=result_hash)

    async def release(self, delay_ms: int = 0) -> Frame:
        return await self.queue._command("RELEASE", jobId=self.job_id, leaseToken=self.lease_token,
                                         delayMs=_bound(delay_ms, 0, 300_000))

    async def extend(self, lease_ms: int) -> int:
        reply = await self.queue._command("EXTEND_LEASE", jobId=self.job_id, leaseToken=self.lease_token,
                                          leaseMs=_bound(lease_ms, 1, 300_000))
        return int(reply["leaseUntil"])


@dataclass(frozen=True)
class JobQueue:
    session: VoltsSession
    name: str

    async def _command(self, operation: str, **params) -> Frame:
        if not self.session.supports("dx_queue_v1"):
            raise VoltsError({"op":"ERROR","code":"UNSUPPORTED_CAPABILITY"})
        command = {k:v for k,v in params.items() if v is not None}
        command.update(op=operation, rid=uuid4().hex, queue=_text(self.name))
        reply = await self.session._request(command, "QUEUE_RESULT")
        if reply.get("queue") != self.name or reply.get("achieved") != "DURABLE":
            raise VoltsError({"op":"ERROR","code":"OUTCOME_UNKNOWN"})
        if "jobId" in command and command["jobId"] != reply.get("jobId"):
            raise VoltsError({"op":"ERROR","code":"OUTCOME_UNKNOWN"})
        return reply

    async def enqueue(self, job_id: str, payload: Frame, *, producer_id: str, producer_seq: int) -> Frame:
        if not isinstance(payload, dict):
            raise ValueError("Expected an object payload")
        return await self._command("ENQUEUE", jobId=_text(job_id), payload=payload,
                                   producerId=_text(producer_id),
                                   producerSeq=str(_bound(producer_seq, 1, 2**64-1)),
                                   receipt="local-durable")

    async def claim(self, *, limit: int = 1, lease_ms: int = 30_000) -> list[Delivery]:
        reply = await self._command("CLAIM", max=_bound(limit,1,32), leaseMs=_bound(lease_ms,1,300_000))
        jobs = reply.get("jobs")
        if not isinstance(jobs, list) or len(jobs)>limit:
            raise ValueError("Invalid claim result")
        seen = set()
        claimed = []
        for item in jobs:
            job_id = _text(item["jobId"])
            if job_id in seen or not isinstance(item["payload"],dict):
                raise ValueError("Invalid job")
            seen.add(job_id)
            claimed.append(Delivery(self,job_id,item["payload"],_bound(item["attempt"],1,100),
                                    _text(item["leaseToken"]),int(item["leaseUntil"])))
        return claimed

    async def work(self, handler: Callable[[Delivery], Awaitable[None]], *,
                   stop: asyncio.Event, concurrency: int = 1, lease_ms: int = 30_000,
                   idle_ms: int = 100) -> None:
        """Process up to concurrency jobs. The handler explicitly settles each job.

        Setting stop drains admitted deliveries. Cancellation, a failed handler or
        a missing completion leaves an unsettled lease to expire. Renewal is explicit.
        """
        capacity = _bound(concurrency,1,32)
        idle = _bound(idle_ms,1,60_000)/1000
        while not stop.is_set():
            jobs = await self.claim(limit=capacity,lease_ms=lease_ms)
            if not jobs:
                try:
                    await asyncio.wait_for(stop.wait(), idle)
                except TimeoutError:
                    pass
                continue
            async with asyncio.TaskGroup() as group:
                for job in jobs:
                    group.create_task(handler(job))
