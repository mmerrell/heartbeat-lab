"""The activity: process a batch of work units, heartbeating after each one.

The calls to report() only feed the Heartbeat Lab page. Strip them out and what
remains is an ordinary heartbeating activity.
"""

import asyncio
import os
import random

import httpx
from temporalio import activity

from skin import SKIN

LAB_URL = os.environ.get("LAB_URL", "http://app:8080")
# When set (e.g. http://api:5003, the network proxy), each unit of work is a real
# HTTP call to that service instead of a simulated delay, and "Hang" means the
# proxy stops answering. Unset = standalone mode with simulated work.
UNIT_API = os.environ.get("UNIT_API", "").rstrip("/")
_http: httpx.AsyncClient | None = None
_unit_http: httpx.AsyncClient | None = None


def http() -> httpx.AsyncClient:
    global _http
    if _http is None:
        _http = httpx.AsyncClient(base_url=LAB_URL, timeout=2.0)
    return _http


def unit_http() -> httpx.AsyncClient:
    global _unit_http
    if _unit_http is None:
        # No client-side timeout, on purpose: a stuck downstream then blocks this
        # call indefinitely, and the heartbeat timeout is the only thing that notices.
        _unit_http = httpx.AsyncClient(timeout=None)
    return _unit_http


async def report(run: str, kind: str, **data) -> None:
    """Tell the lab page what the activity is doing. Never fails the activity."""
    try:
        await http().post("/api/events", json={"run": run, "type": kind, **data})
    except Exception:
        pass


async def lab_control(run: str) -> dict:
    try:
        return (await http().get("/api/control", params={"run": run})).json()
    except Exception:
        return {"run": run}


async def do_unit(run: str, attempt: int, index: int, seconds: float) -> None:
    """One unit of work."""
    if UNIT_API:
        # Real work: a call to the batch-unit service through the network proxy.
        # A 5xx (outage or injected failure) raises and fails the attempt; a Hang
        # rule makes this await never return until the proxy releases it.
        resp = await unit_http().post(
            f"{UNIT_API}/api/batch-unit/{run}/{index}",
            params={"attempt": attempt, "ms": int(seconds * 1000)},
        )
        resp.raise_for_status()
        return

    # Standalone mode: simulated work. The lab's Hang button makes it stall forever.
    loop = asyncio.get_running_loop()
    end = loop.time() + seconds
    while (remaining := end - loop.time()) > 0:
        await asyncio.sleep(min(0.25, remaining))
        control = await lab_control(run)
        if control.get("run") == run and control.get("hang_attempt") == attempt:
            await report(run, "hung", attempt=attempt)
            # Stuck on a call that never returns: no progress, so no heartbeats.
            while True:
                await asyncio.sleep(1)
                if (await lab_control(run)).get("run") != run:
                    raise RuntimeError("Abandoned: the lab started a new run")


async def roll_back(req: dict, run: str, attempt: int, index: int, inflight) -> None:
    """Cleanup after a cancel: undo the units this run recorded, newest first.

    Cancellation is a request, not a rollback. It stops the loop; putting things
    back is this code's job. The cleanup keeps heartbeating, because a cancelled
    activity that goes quiet can still hit the heartbeat timeout.
    """
    await report(run, "cancel_received", attempt=attempt, index=index)
    # Let the unit in flight land so the rollback sees it (bounded: a hung call won't).
    if inflight is not None and not inflight.done():
        await asyncio.wait({inflight}, timeout=5)
    cleanup = float(req.get("cleanup") or 0)
    if cleanup <= 0:
        await report(run, "cleanup_done", attempt=attempt, units=0, skipped=True)
        return
    count = index + 1
    await report(run, "cleanup_started", attempt=attempt, units=count)
    per = cleanup / count
    for n, unit in enumerate(range(index, -1, -1), start=1):
        await asyncio.sleep(per)
        if UNIT_API:
            try:
                resp = await unit_http().delete(f"{UNIT_API}/api/batch-unit/{run}/{unit}", timeout=10)
                resp.raise_for_status()
            except Exception as err:
                await report(run, "cleanup_failed", attempt=attempt, unit=unit, message=str(err))
        if req.get("hbOn", True):
            activity.heartbeat(count - n)  # units still to roll back
    await report(run, "cleanup_done", attempt=attempt, units=count)


@activity.defn(name=SKIN["activityType"])
async def process_batch(req: dict) -> int:
    info = activity.info()
    run, attempt, units = req["run"], info.attempt, req["units"]
    heartbeats = req.get("hbOn", True)

    start = 0
    if req.get("resume") and info.heartbeat_details:
        start = int(info.heartbeat_details[0])  # units done by an earlier attempt
    await report(run, "attempt_started", attempt=attempt, start=start)

    i, current = start, None
    try:
        for i in range(start, units):
            seconds = max(0.5, random.gauss(req["unitTime"], req["unitSd"]))
            await report(run, "unit_started", attempt=attempt, index=i, duration=seconds)
            # Shielded so a cancel lets the unit in flight finish before cleanup starts.
            current = asyncio.ensure_future(do_unit(run, attempt, i, seconds))
            await asyncio.shield(current)
            if heartbeats and i + 1 < units:
                activity.heartbeat(i + 1)  # units done so far
                await report(run, "heartbeat", attempt=attempt, done=i + 1)
    except asyncio.CancelledError:
        # The server tells a running activity about a cancel in the response to a
        # heartbeat. No heartbeat, no news. The SDK also sends heartbeats at most
        # once per throttle window, so the news can arrive late.
        # A CancelledError is not always a cancel. The server also delivers one when this
        # attempt timed out (heartbeat or start-to-close) or a newer attempt took over,
        # and the rows in the database may by then belong to that newer attempt. Only a
        # cancel the user asked for is a reason to roll back.
        if (await lab_control(run)).get("cancelled"):
            await roll_back(req, run, attempt, i, current)
        else:
            await report(run, "attempt_ended", attempt=attempt, index=i)
        raise

    await report(run, "completed", attempt=attempt)
    return units
