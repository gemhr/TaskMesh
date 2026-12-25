import asyncio
import collections
import math
import time
import json
import os
import sys

import site

for folder in os.environ.get('PYTHONPATH', '').split(os.pathsep):
    if folder:
        site.addsitedir(folder)

from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client


async def run():
    phase = sys.argv[1]
    async with streamable_http_client(
        os.environ["WP1_MCP_URL"],
        http_client=__import__("httpx").AsyncClient(
            headers={"Authorization": "Bearer " + (os.getenv("WP1_OTHER_TOKEN") or os.environ["WP1_MCP_TOKEN"]), "X-TaskMesh-Client": os.environ["WP1_CLIENT"]}
        ),
    ) as (read, write, _):
        async with ClientSession(read, write) as session:
            initialized = await session.initialize()
            names = sorted(t.name for t in (await session.list_tools()).tools)
            assert names == ["get_case_results", "get_job_status", "get_submission", "stop_job", "submit_job"]
            submission = {"operation_id": "logical-submit-1", "resource_id": 1,
                          "capability": "mcp-fixture", "version": "rev-1", "cases": ["smoke"]}

            async def call(name, args, state):
                reply = await session.call_tool(name, args)
                body = reply.structuredContent
                assert body and body["state"] == state, (name, body)
                assert reply.isError == (state not in ("OK", "ACCEPTED"))
                return body

            if phase == "isolation":
                await call("get_job_status", {"job_id": int(os.environ["WP1_MCP_JOB"]),
                                             "submission_operation_id": submission["operation_id"]}, "NOT_FOUND")
                await call("submit_job", submission, "FORBIDDEN")
                summary = {"separate_subject": True}
            elif phase == "execute-submit":
                body = await call("submit_job", dict(submission, operation_id="execution-1"), "ACCEPTED")
                summary = {"execution_job": body["data"]["job_id"]}
            elif phase == "execute-read":
                body = await call("get_case_results", {
                    "job_id": int(os.environ["WP1_MCP_JOB"]),
                    "submission_operation_id": "execution-1",
                    "unit_id": int(os.environ["WP1_UNIT"]),
                    "attempt_id": int(os.environ["WP1_ATTEMPT"]),
                }, "OK")
                assert body["data"]["items"][0]["outcome"] == "PASS"
                async def read_one():
                    started = time.perf_counter()
                    reply = await session.call_tool("get_job_status", {
                        "job_id": int(os.environ["WP1_MCP_JOB"]),
                        "submission_operation_id": "execution-1",
                    })
                    return (time.perf_counter()-started)*1000, reply.structuredContent["state"]

                cohorts = []
                for concurrency in (2, 8):
                    samples = []
                    for _ in range(4):
                        samples.extend(await asyncio.gather(*(read_one() for _ in range(concurrency))))
                    times = sorted(item[0] for item in samples)
                    cohorts.append({"calls": len(times), "concurrency": concurrency,
                                    "p_ms": [round(times[math.ceil(p*len(times))-1], 3) for p in (.5,.95,.99)],
                                    "outcomes": dict(collections.Counter(item[1] for item in samples))})
                summary = {"case": "PASS", "read_cohorts": cohorts}

            elif phase == "lost":
                await call("submit_job", submission, "UNKNOWN")
                summary = {"lost": True}
            else:
                known = int(os.environ["WP1_MCP_JOB"])
                await call("get_submission", dict(submission, operation_id="missing"), "NOT_FOUND")
                await call("get_submission", dict(submission, version="different"), "CONFLICT")
                accepted = await call("get_submission", submission, "OK")
                assert accepted["data"]["job_id"] == known
                await call("submit_job", dict(submission, version="different"), "CONFLICT")
                await call("submit_job", dict(submission, resource_id=2), "FORBIDDEN")
                await call("submit_job", dict(submission, priority="HIGH"), "FORBIDDEN")
                args = {"job_id": known, "submission_operation_id": submission["operation_id"]}
                await call("get_job_status", args, "OK")
                await call("get_job_status", dict(args, job_id=known+1), "NOT_FOUND")
                if phase == "other":
                    raise AssertionError("unexpected phase")
                stop = dict(args, operation_id="stop-1", reason="WP1 integration")
                await call("stop_job", stop, "ACCEPTED")
                await call("stop_job", stop, "ACCEPTED")
                summary = {"same_job": known, "stop_repeated": True}
            print(json.dumps({"protocol": initialized.protocolVersion, "tools": names, **summary}))


asyncio.run(run())

