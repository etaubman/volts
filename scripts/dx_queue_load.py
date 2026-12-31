"""Measure local durable latency with an owned queue and verify every job."""
import argparse
import asyncio
from contextlib import AsyncExitStack
import json
import math
import platform
from time import perf_counter

from test_dx_queues import fixture, client, enqueue, claim, proof


def percentiles(values):
    ordered = sorted(values)
    return {f"p{p}Ms":round(ordered[math.ceil(len(values)*p/100)-1]*1000,3) for p in (50,95,99,100)}


async def exercise(size, count):
    local, tokens = fixture(max_jobs=size, max_bytes=16 * 1024 * 1024)
    start = perf_counter()
    times = {"enqueue":[], "claim":[], "complete":[]}
    received = set()
    with local:
        async with AsyncExitStack() as stack:
            pub = await stack.enter_async_context(client(local,tokens["publisher"]))
            workers = [await stack.enter_async_context(client(local,tokens["alice"])) for _ in range(count)]
            async def measure(phase, request):
                before = perf_counter()
                response = await request
                times[phase].append(perf_counter()-before)
                return response
            before=perf_counter()
            for i in range(1,size+1):
                reply = await measure("enqueue",pub("ENQUEUE",**enqueue(i)))
                if reply.get("achieved") != "DURABLE" or reply.get("duplicate") is not False:
                    raise AssertionError("Unverified enqueue")
            filled = perf_counter()
            async def consume(worker):
                while True:
                    jobs = await measure("claim",claim(worker,lease=5000))
                    if not jobs:
                        return
                    job,=jobs
                    if job["jobId"] in received or job["attempt"]!=1:
                        raise AssertionError("Unexpected duplicate or redelivery")
                    received.add(job["jobId"])
                    result=await measure("complete",worker("COMPLETE",**proof(job)))
                    if result.get("outcome")!="completed" or result.get("achieved")!="DURABLE":
                        raise AssertionError("Unverified completion")
            async with asyncio.TaskGroup() as group:
                for worker in workers:
                    group.create_task(consume(worker))
            finished=perf_counter()
            if received!={f"J{i}" for i in range(1,size+1)}:
                raise AssertionError("Missing accepted job")
        await asyncio.to_thread(local.restart,crash=True)
        async with client(local,tokens["bob"]) as check:
            if await claim(check,count=32):
                raise AssertionError("Terminal item was reissued")
    return {"jobs":size,"workers":count,"achieved":"DURABLE","client":platform.system(),
            "processSeconds":round(perf_counter()-start,2),
            "enqueuePerSec":round(size/(filled-before),1),"completedPerSec":round(size/(finished-filled),1),
            "verifiedJobs":len(received),"postCrashEmpty":True,
            **{name:percentiles(values) for name,values in times.items()}}


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs",default=10000,type=int)
    parser.add_argument("--workers",nargs="+",choices=[1,10,100],type=int,default=[1,10,100])
    args=parser.parse_args()
    if not 1<=args.jobs<=10000:
        parser.error("Expected between 1 and 10,000 jobs")
    for workers in args.workers:
        print(json.dumps(asyncio.run(exercise(args.jobs,workers))),flush=True)
