"""Heartbeat Lab backend.

Serves the lab page, starts workflows on Temporal, stops and starts the activity
worker container, and streams a snapshot of what the server sees (from
DescribeWorkflowExecution) to the page several times a second.
"""

import asyncio
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import docker
import httpx
from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse, StreamingResponse
from temporalio.api.enums.v1 import PendingActivityState, TimeoutType
from temporalio.client import Client, WorkflowExecutionStatus

from skin import SKIN

TEMPORAL_ADDRESS = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
TEMPORAL_UI_URL = os.environ.get("TEMPORAL_UI_URL", "http://localhost:8233").rstrip("/")
WORKER_CONTAINER = os.environ.get("WORKER_CONTAINER", "heartbeat-lab-activity-worker")
# When set (e.g. http://core-api:5002/api/proxy), "Hang" flips the network proxy's
# hang rule for the batch-unit endpoint instead of flagging the activity in-process.
PROXY_CONTROL_URL = os.environ.get("PROXY_CONTROL_URL", "").rstrip("/")
PROXY_ENDPOINT_KEY = os.environ.get("PROXY_ENDPOINT_KEY", "batch-unit")
# When set (e.g. http://core-api:5002/api/batch-units), the app polls it for the rows
# the current run has written, so the page can show units processed more than once.
UNITS_URL = os.environ.get("UNITS_URL", "").rstrip("/")
WORKFLOW_QUEUE = SKIN["workflowQueue"]
PAGE = Path(__file__).parent / "static" / "index.html"
POLL_SECONDS = 0.25

S: dict = {
    "client": None,
    "run": None,  # {"id", "startedAt", "params", "status", "result", "activity"}
    "events": [],
    "seq": 0,
    "hang_attempt": None,
    "cancel_run": None,  # run id the page asked Temporal to cancel
    "worker": "unknown",
    "units": None,  # None = not configured; a list (possibly empty) once UNITS_URL is set
}


# ---------- helpers ----------

def ts(msg, field: str):
    if not msg.HasField(field):
        return None
    t = getattr(msg, field)
    return t.seconds + t.nanos / 1e9


def enum_name(enum, value: int, prefix: str) -> str:
    try:
        return enum.Name(value).removeprefix(prefix)
    except Exception:
        return str(value)


def add_event(kind: str, **data) -> None:
    S["seq"] += 1
    S["events"].append({"seq": S["seq"], "t": time.time(), "type": kind, **data})
    del S["events"][:-300]


def current_attempt() -> int | None:
    for e in reversed(S["events"]):
        if e["type"] == "attempt_started":
            return e.get("attempt")
    run = S["run"]
    return run["activity"]["attempt"] if run and run.get("activity") else None


def activity_view(pa) -> dict:
    failure = None
    if pa.HasField("last_failure"):
        f = pa.last_failure
        ttype = None
        if f.HasField("timeout_failure_info"):
            ttype = enum_name(TimeoutType, f.timeout_failure_info.timeout_type, "TIMEOUT_TYPE_")
        failure = {"type": ttype, "message": f.message}
    details = None
    if pa.HasField("heartbeat_details") and pa.heartbeat_details.payloads:
        try:
            details = json.loads(pa.heartbeat_details.payloads[0].data)
        except Exception:
            details = None
    return {
        "state": enum_name(PendingActivityState, pa.state, "PENDING_ACTIVITY_STATE_"),
        "attempt": pa.attempt,
        "scheduled": ts(pa, "scheduled_time"),
        "lastStarted": ts(pa, "last_started_time"),
        "lastHeartbeat": ts(pa, "last_heartbeat_time"),
        "nextAttempt": ts(pa, "next_attempt_schedule_time"),
        "details": details,
        "lastFailure": failure,
    }


def worker_container():
    return docker.from_env().containers.get(WORKER_CONTAINER)


async def set_proxy_hang(on: bool) -> None:
    """Turn the proxy's hang rule for the batch-unit endpoint on or off.

    The proxy replaces the whole rule on every write, so read it first and change
    only `hang`, leaving any latency/failure settings alone.
    """
    if not PROXY_CONTROL_URL:
        return
    try:
        async with httpx.AsyncClient(timeout=5.0) as http:
            rules = (await http.get(f"{PROXY_CONTROL_URL}/rules")).json()
            rule = {"outage": False, "latency_ms": 0, "failure_pct": 0, **rules.get(PROXY_ENDPOINT_KEY, {})}
            if rule.get("hang") == on:
                return
            rule["hang"] = on
            await http.post(f"{PROXY_CONTROL_URL}/rules/{PROXY_ENDPOINT_KEY}", json=rule)
    except Exception as err:
        print(f"proxy hang={on} failed: {err}", flush=True)


# ---------- background loops ----------

async def connect_loop() -> None:
    while S["client"] is None:
        try:
            S["client"] = await Client.connect(TEMPORAL_ADDRESS)
            print(f"Connected to Temporal at {TEMPORAL_ADDRESS}", flush=True)
        except Exception as err:
            print(f"Waiting for Temporal at {TEMPORAL_ADDRESS}: {err}", flush=True)
            await asyncio.sleep(2)


async def describe_loop() -> None:
    while True:
        await asyncio.sleep(POLL_SECONDS)
        run, client = S["run"], S["client"]
        if not run or not client or run["status"] not in ("RUNNING", "STARTING"):
            continue
        try:
            handle = client.get_workflow_handle(run["id"])
            desc = await handle.describe()
            if S["run"] is not run:
                continue
            pending = list(desc.raw_description.pending_activities)
            run["activity"] = activity_view(pending[0]) if pending else None
            status = desc.status.name if desc.status else "RUNNING"
            if status != "RUNNING":
                if status == "COMPLETED":
                    run["result"] = await handle.result()
                run["status"] = status
            else:
                run["status"] = "RUNNING"
        except Exception as err:
            print(f"describe failed: {err}", flush=True)


async def worker_status_loop() -> None:
    while True:
        try:
            def check():
                c = worker_container()
                c.reload()
                return c.status
            S["worker"] = await asyncio.to_thread(check)
        except Exception as err:
            S["worker"] = "unavailable"
            print(f"worker status failed: {err}", flush=True)
        await asyncio.sleep(1)


async def units_loop() -> None:
    """Mirror the current run's batch-unit rows from the database service."""
    if not UNITS_URL:
        return
    S["units"] = []
    async with httpx.AsyncClient(timeout=3.0) as http:
        while True:
            await asyncio.sleep(0.5)
            run = S["run"]
            if not run:
                S["units"] = []
                continue
            try:
                rows = (await http.get(f"{UNITS_URL}/{run['id']}")).json()
                if S["run"] is run:
                    prev = len(S["units"] or [])
                    if len(rows) < prev:
                        print(f"units rows for {run['id']} dropped from {prev} to {len(rows)}", flush=True)
                    S["units"] = [{"unit": r["unit"], "n": r["timesProcessed"], "attempt": r["lastAttempt"]} for r in rows]
            except Exception as err:
                print(f"units fetch failed: {err}", flush=True)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    tasks = [asyncio.create_task(f()) for f in (connect_loop, describe_loop, worker_status_loop, units_loop)]
    yield
    for t in tasks:
        t.cancel()


app = FastAPI(lifespan=lifespan)


# ---------- page ----------

DEFAULTS_FILE = Path(__file__).parent / "static" / "defaults.json"


@app.get("/api/defaults")
async def defaults() -> JSONResponse:
    """Control defaults and per-stage overrides, read fresh so edits show up on page reload."""
    return JSONResponse(json.loads(DEFAULTS_FILE.read_text(encoding="utf-8")))


@app.get("/", response_class=HTMLResponse)
async def index() -> str:
    body = PAGE.read_text(encoding="utf-8")
    if body.lstrip().lower().startswith("<!doctype"):
        return body
    head = '<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover"></head><body>'
    return head + body + "</body></html>"


@app.get("/api/health")
async def health() -> dict:
    return {"live": True, "temporal": S["client"] is not None, "ui": TEMPORAL_UI_URL, "worker": S["worker"], "units": bool(UNITS_URL)}


@app.get("/api/skin")
async def skin() -> dict:
    """Vocabulary for this instance (title, unit nouns, ...). Defaults when standalone."""
    return {k: SKIN[k] for k in ("title", "intro", "unitSingular", "unitPlural", "unitsPanelTitle")}


# ---------- runs ----------

@app.post("/api/run")
async def start_run(request: Request):
    client = S["client"]
    if client is None:
        return JSONResponse({"error": "Not connected to Temporal yet. Try again in a few seconds."}, status_code=503)
    await terminate_current()
    p = await request.json()
    wf_id = f"{SKIN['workflowIdPrefix']}-{time.strftime('%H%M%S')}-{uuid.uuid4().hex[:4]}"
    req = {
        "run": wf_id,
        "units": int(p["units"]),
        "unitTime": float(p["unitTime"]),
        "unitSd": float(p.get("unitSd", 0)),
        "resume": bool(p.get("resume")),
        "hbOn": bool(p.get("hbOn", True)),
        "cancelType": p.get("cancelType") if p.get("cancelType") in ("TRY_CANCEL", "WAIT_CANCELLATION_COMPLETED", "ABANDON") else "TRY_CANCEL",
        "cleanup": float(p.get("cleanup") or 0),
        "s2c": int(p["s2c"]),
        "hbt": int(p["hbt"]) if p.get("hbtOn") else None,
        "sch2c": int(p["sch2c"]) if p.get("sch2cOn") else None,
        "s2s": int(p["s2s"]) if p.get("s2sOn") else None,
    }
    S["events"].clear()
    S["hang_attempt"] = None
    S["cancel_run"] = None
    if UNITS_URL:
        S["units"] = []
    started = time.time()
    S["run"] = {"id": wf_id, "startedAt": started, "params": req, "status": "STARTING", "result": None, "activity": None}
    add_event("run_started", run=wf_id)
    await client.start_workflow(SKIN["workflowType"], req, id=wf_id, task_queue=WORKFLOW_QUEUE)
    return {"id": wf_id, "startedAt": started, "ui": workflow_url(wf_id)}


def workflow_url(wf_id: str) -> str:
    return f"{TEMPORAL_UI_URL}/namespaces/default/workflows/{wf_id}"


async def terminate_current() -> None:
    run, client = S["run"], S["client"]
    if run and client and run["status"] in ("RUNNING", "STARTING"):
        try:
            await client.get_workflow_handle(run["id"]).terminate("Reset from Heartbeat Lab")
        except Exception as err:
            print(f"terminate failed: {err}", flush=True)
    S["run"] = None
    S["hang_attempt"] = None
    await set_proxy_hang(False)


@app.post("/api/reset")
async def reset() -> dict:
    await terminate_current()
    S["events"].clear()
    return {"ok": True}


# ---------- worker control ----------

@app.post("/api/worker/{action}")
async def worker_action(action: str):
    try:
        c = await asyncio.to_thread(worker_container)
        if action == "crash":
            await asyncio.to_thread(c.kill)
            add_event("worker_crashed", run=S["run"]["id"] if S["run"] else None)
        elif action == "start":
            await asyncio.to_thread(c.start)
            add_event("worker_started", run=S["run"]["id"] if S["run"] else None)
        else:
            return JSONResponse({"error": f"Unknown action {action}"}, status_code=400)
    except Exception as err:
        return JSONResponse({"error": f"Docker call failed: {err}"}, status_code=500)
    return {"ok": True}


@app.post("/api/cancel")
async def cancel():
    """Ask Temporal to cancel the workflow. The activity only hears about it through a heartbeat."""
    run, client = S["run"], S["client"]
    if not run or not client or run["status"] not in ("RUNNING", "STARTING"):
        return JSONResponse({"error": "No running workflow to cancel."}, status_code=409)
    S["cancel_run"] = run["id"]
    await client.get_workflow_handle(run["id"]).cancel()
    add_event("cancel_requested", run=run["id"])
    return {"ok": True}


@app.post("/api/hang")
async def hang() -> dict:
    attempt = current_attempt()
    S["hang_attempt"] = attempt
    await set_proxy_hang(True)
    add_event("hang_requested", run=S["run"]["id"] if S["run"] else None, attempt=attempt)
    return {"attempt": attempt}


# ---------- worker → lab ----------

@app.get("/api/control")
async def control(run: str) -> dict:
    current = S["run"]["id"] if S["run"] else None
    return {"run": current, "hang_attempt": S["hang_attempt"] if current == run else None, "cancelled": S["cancel_run"] == run}


@app.post("/api/events")
async def events(request: Request) -> dict:
    e = await request.json()
    if S["run"] and e.get("run") == S["run"]["id"]:
        # With a real downstream, a hang outlasts the attempt it was aimed at. Once
        # a later attempt starts, un-stick the downstream so the retry can run; the
        # abandoned call is then released too, and Temporal ignores its result.
        if (
            PROXY_CONTROL_URL
            and e.get("type") == "attempt_started"
            and S["hang_attempt"] is not None
            and (e.get("attempt") or 0) > S["hang_attempt"]
        ):
            await set_proxy_hang(False)
            add_event("hang_released", run=e["run"], attempt=S["hang_attempt"], by=e.get("attempt"))
            S["hang_attempt"] = None
        add_event(e.pop("type"), **e)
    return {"ok": True}


# ---------- lab → page ----------

def run_view() -> dict | None:
    run = S["run"]
    if not run:
        return None
    return {k: run[k] for k in ("id", "startedAt", "status", "result", "activity")} | {"ui": workflow_url(run["id"])}


@app.get("/api/stream")
async def stream(request: Request):
    async def gen():
        last = 0
        while not await request.is_disconnected():
            new = [e for e in S["events"] if e["seq"] > last]
            if new:
                last = new[-1]["seq"]
            snap = {"now": time.time(), "worker": S["worker"], "temporal": S["client"] is not None, "run": run_view(), "units": S["units"], "events": new}
            yield f"data: {json.dumps(snap)}\n\n"
            await asyncio.sleep(POLL_SECONDS)

    return StreamingResponse(gen(), media_type="text/event-stream", headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"})
