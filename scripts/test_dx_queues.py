"""Loopback-only durable queue contract. Each case owns a fresh data directory."""
import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
import json
import os
from pathlib import Path
import sys
import time
import sqlite3
import unittest
from uuid import uuid4

import websockets

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "clients" / "python"))
from volts_client import VoltsSession
from volts_client.testkit import VoltsTestBroker

BINARY = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")).resolve() / "debug" / (
    "volts-broker.exe" if os.name == "nt" else "volts-broker")


def fixture(max_jobs=5, attempts=3, max_bytes=4096):
    actors = {"publisher":["writer"],"alice":["reader"],"bob":["reader"],"observer":["reader"]}
    principals = [{"id":actor, "roles":roles, "tenant":"desk", "tokens":[uuid4().hex],
                   "topics":["orders" if actor == "observer" else "queue.fills"]}
                  for actor, roles in actors.items()]
    spec = {"name":"fills","tenant":"desk","maxJobs":max_jobs,"maxBytes":max_bytes,
            "maxAttempts":attempts,"maxLeaseMs":5000,"maxIdentities":max_jobs*3}
    broker=VoltsTestBroker(BINARY,journaled=True,work_queues=[spec],principals=principals)
    return broker, {d["id"]:d["tokens"][0] for d in principals}


@asynccontextmanager
async def client(broker,token):
    async with websockets.connect(broker.endpoint,close_timeout=1) as ws:
        async def call(op, **fields):
            rid=uuid4().hex
            req = {"op":op,"rid":rid,**fields}
            if op != "HELLO":
                req.setdefault("queue","fills")
            await ws.send(json.dumps(req))
            async with asyncio.timeout(6):
                while True:
                    response=json.loads(await ws.recv())
                    if response["op"] == "HEARTBEAT":
                        continue
                    if response.get("rid") != rid:
                        raise AssertionError("Request correlation broken")
                    return response
        hello=await call("HELLO",versions=[1],client="queue-it",token=token,
                         capabilities=["dx_extensions_v1","dx_queue_v1"])
        if hello.get("extensions",{}).get("dx_queue_v1",{}).get("version") != 1:
            raise AssertionError(f"Queue negotiation failed: {hello.get('code')}")
        yield call


def enqueue(i=1, **fields):
    return {"producerId":"risk", "producerSeq":str(i), "jobId":f"J{i}", "payload":{"amount":i},
            "receipt":"local-durable", **fields}


async def claim(actor, lease=2000, count=1):
    result = await actor("CLAIM",max=count,leaseMs=lease)
    assert result["op"]=="QUEUE_RESULT",result
    return result["jobs"]


def proof(job):
    return {k:job[k] for k in ("jobId","leaseToken")}


class NamedQueues(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.broker,self.auth = fixture()
        await asyncio.to_thread(self.broker.__enter__)
        self.addAsyncCleanup(asyncio.to_thread,self.broker.close)

    def session(self,who):
        return client(self.broker,self.auth[who])

    async def test_identity_expiry_and_completion(self):
        async with self.session("publisher") as pub,self.session("alice") as first,self.session("bob") as second:
            accepted=await pub("ENQUEUE",**enqueue())
            self.assertEqual(accepted.get("achieved"),"DURABLE",accepted)
            self.assertFalse(accepted["duplicate"])
            self.assertTrue((await pub("ENQUEUE",**enqueue()))["duplicate"])
            self.assertEqual((await pub("ENQUEUE",**enqueue(payload={"amount":2})))["code"],"SEQUENCE_CONFLICT")
            self.assertEqual((await pub("ENQUEUE",**enqueue(jobId="X")))["code"],"SEQUENCE_CONFLICT")
            self.assertEqual((await pub("ENQUEUE",**enqueue(2,receipt="quorum-durable")))["code"],"UNSUPPORTED_RECEIPT")
            self.assertEqual((await pub("ENQUEUE",**enqueue(2,payload={"body":"a"*16384})))["code"],"TOO_LARGE")
            # Durable claim processing and a second round trip must fit inside
            # the first lease, even when the CI host has slow disk writes.
            grant,=await claim(first,2000)
            self.assertEqual(grant["attempt"],1)
            expires = int(grant["leaseUntil"]) / 1000
            self.assertLess(time.time(), expires, "first lease expired before the exclusion check")
            self.assertEqual(await claim(second),[])
            # The server runs on this host. Wait only for the remaining lease.
            await asyncio.sleep(max(0, expires - time.time()) + 0.05)
            retry,=await claim(second)
            self.assertEqual(retry["attempt"],2)
            self.assertNotEqual(grant["leaseToken"],retry["leaseToken"])
            self.assertEqual((await first("COMPLETE",**proof(grant)))["code"],"LEASE_LOST")
            receipt=await second("COMPLETE",**proof(retry),resultHash="posted")
            self.assertEqual(receipt["outcome"],"completed")
            self.assertTrue((await second("COMPLETE",**proof(retry),resultHash="posted"))["duplicate"])
            self.assertEqual((await second("COMPLETE",**proof(retry),resultHash="changed"))["code"],"RESULT_CONFLICT")
            self.assertEqual(await claim(first),[])

    async def test_crash_replays_fences_and_completed_receipts(self):
        async with self.session("publisher") as pub:
            self.assertEqual((await pub("ENQUEUE",**enqueue()))["achieved"],"DURABLE")
        await asyncio.to_thread(self.broker.restart,crash=True)
        async with self.session("alice") as worker:
            first,=await claim(worker,5000)
        await asyncio.to_thread(self.broker.restart,crash=True)
        async with self.session("alice") as worker:
            self.assertEqual((await worker("COMPLETE",**proof(first)))["code"],"LEASE_LOST")
            retry,=await claim(worker,5000)
            self.assertEqual(retry["attempt"],2)
            self.assertNotEqual(retry["leaseToken"],first["leaseToken"])
            self.assertEqual((await worker("COMPLETE",**proof(retry)))["achieved"],"DURABLE")
        await asyncio.to_thread(self.broker.restart,crash=True)
        async with self.session("alice") as worker,self.session("publisher") as pub:
            self.assertTrue((await worker("COMPLETE",**proof(retry)))["duplicate"])
            self.assertTrue((await pub("ENQUEUE",**enqueue()))["duplicate"])
            self.assertEqual(await claim(worker),[])

    async def test_delay_renewal_and_dead_letter(self):
        async with self.session("publisher") as pub,self.session("alice") as worker:
            await pub("ENQUEUE",**enqueue())
            job,=await claim(worker,2000)
            self.assertEqual((await worker("EXTEND_LEASE",jobId="J1",leaseToken="wrong",leaseMs=400))["code"],"LEASE_LOST")
            self.assertEqual((await worker("EXTEND_LEASE",jobId=job["jobId"],leaseToken="stale",leaseMs=500))["code"],"LEASE_LOST")
            self.assertEqual((await worker("EXTEND_LEASE",**proof(job),leaseMs=5001))["code"],"BAD_SCHEMA")
            longer=await worker("EXTEND_LEASE",**proof(job),leaseMs=2500)
            self.assertGreater(int(longer["leaseUntil"]),int(job["leaseUntil"]))
            delay_ms = 1500
            self.assertEqual((await worker("RELEASE",**proof(job),delayMs=delay_ms))["outcome"],"released")
            self.assertEqual(await claim(worker),[])
            await asyncio.sleep(delay_ms / 1000 + 0.05)
            for n in (2,3):
                job,=await claim(worker)
                self.assertEqual(job["attempt"],n)
                release=await worker("RELEASE",**proof(job))
                self.assertEqual(release["outcome"],"released" if n==2 else "dead-lettered")
            self.assertEqual(await claim(worker),[])
        await asyncio.to_thread(self.broker.restart,crash=True)
        async with self.session("bob") as worker:
            self.assertEqual(await claim(worker),[])

    async def test_exclusive_claim_and_tenant_access(self):
        async with self.session("publisher") as pub,self.session("observer") as observer:
            self.assertEqual((await observer("CLAIM",max=1,leaseMs=500))["code"],"NOT_ENTITLED")
            self.assertEqual((await pub("CLAIM",max=1,leaseMs=500))["code"],"NOT_ENTITLED")
            self.assertEqual((await pub("ENQUEUE",**enqueue(queue="undeclared")))["code"],"NOT_ENTITLED")
            await pub("ENQUEUE",**enqueue())
        async with AsyncExitStack() as stack:
            workers=[await stack.enter_async_context(self.session(who)) for who in ("alice","bob")*4]
            attempts=await asyncio.gather(*(claim(w,3000) for w in workers))
            self.assertEqual(sum(map(len,attempts)),1)
            success=next(i for i,rows in enumerate(attempts) if rows)
            owner=workers[success]
            other=workers[success ^ 1]
            lease=proof(attempts[success][0])
            self.assertEqual((await other("COMPLETE",**lease))["code"],"LEASE_LOST")
            self.assertEqual((await other("RELEASE",**lease))["code"],"LEASE_LOST")
            self.assertEqual((await owner("COMPLETE",**lease))["outcome"],"completed")

    async def test_worker_redelivery_and_durable_effect(self):
        db = self.broker.directory / "sink.sqlite"
        def post_once(job):
            # The sink owns both the effect and its unique key in one SQL commit.
            connection = sqlite3.connect(db)
            try:
                with connection:
                    connection.execute("create table if not exists fills (id text primary key, amount integer)")
                    connection.execute("insert into fills values (?,?) on conflict(id) do nothing",
                                       (job.job_id,job.payload["amount"]))
                    return connection.execute("select count(*),sum(amount) from fills").fetchone()
            finally:
                connection.close()

        def session(who):
            return VoltsSession(self.broker.endpoint, dx=True, token=self.auth[who])

        async with session("publisher") as pub:
            queue = pub.queue("fills")
            await queue.enqueue("execution",{"amount":17},producer_id="desk",producer_seq=1)
        async with session("alice") as crashed:
            job,=await crashed.queue("fills").claim(lease_ms=130)
            self.assertEqual(await asyncio.to_thread(post_once,job),(1,17))
            # The first worker exits after the database commit and before COMPLETE.
        await asyncio.sleep(0.19)
        async with session("bob") as survivor:
            queue=survivor.queue("fills")
            stopped=asyncio.Event()
            async def handler(retry):
                self.assertEqual(retry.attempt,2)
                self.assertNotEqual(job.lease_token,retry.lease_token)
                self.assertGreaterEqual(await retry.extend(3000),retry.lease_until)
                self.assertEqual(await asyncio.to_thread(post_once,retry),(1,17))
                self.assertEqual((await retry.complete(result_hash="posted"))["outcome"],"completed")
                stopped.set()
            await asyncio.wait_for(queue.work(handler,stop=stopped,concurrency=2,lease_ms=2000),timeout=5)
            self.assertEqual(await queue.claim(lease_ms=2500),[])
            with self.assertRaises(ValueError):
                await queue.work(handler,stop=stopped,concurrency=33)

    async def test_bounded_queue_full_refuses_without_wal_growth(self):
        async with self.session("publisher") as pub,self.session("bob") as worker:
            for i in range(1,6):
                self.assertEqual((await pub("ENQUEUE",**enqueue(i)))["outcome"],"accepted")
            path,=(self.broker.directory / "data" / "queues-v1").glob("*.wal")
            size=path.stat().st_size
            for i in range(6,106):
                self.assertEqual((await pub("ENQUEUE",**enqueue(i)))["code"],"BUSY")
            self.assertEqual(path.stat().st_size,size)
            jobs=await claim(worker,count=5)
            self.assertEqual([j["jobId"] for j in jobs],[f"J{i}" for i in range(1,6)])
            await worker("COMPLETE",**proof(jobs[0]))
            self.assertEqual((await pub("ENQUEUE",**enqueue(6)))["outcome"],"accepted")


if __name__=="__main__":
    unittest.main()
