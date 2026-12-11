# Heartbeat Lab

An interactive teaching page for Temporal activity heartbeats, timeouts and cancellation. Everything on it is real: a Python worker runs against a Temporal dev server, and **Crash worker** really kills the activity worker's container. (An earlier in-browser simulation was removed; the page now needs the backend.)

## Run it

You need Docker Desktop (or Docker Engine with Compose).

```bash
docker compose up --build
```

Then open:

- Lab: http://localhost:8080
- Temporal UI: http://localhost:8233

The first build takes a minute or two. Everything after that starts in seconds.

To stop: `Ctrl-C`, then `docker compose down`. The dev server keeps state in memory, so every `up` starts clean.

## Demo flow

1. Pick a stage, or start at stage 1 and use **Next**.
2. Press **Run**. A real `BatchWorkflow` starts; **Open in Temporal UI** jumps to it.
4. Press **Crash worker**. The page calls `docker kill` on the activity worker. The server only finds out when the heartbeat timeout fires.
5. Press **Start worker** when you're ready. The retry picks up from the last heartbeat details if **Resume from last heartbeat** is on.
6. Flip to the Temporal UI to show the same execution there: the pending activity, attempt count, last heartbeat time and heartbeat details.

The lab runs in real time, so choose timeouts that make the point quickly. Python is the only language shown, because that's what the worker runs.

### Stages

The right-hand panel has a stage drop-down, grouped by theme. Each stage makes one point and shows only the controls and buttons that matter for it; the rest keep the stage's values, listed under the controls as "Fixed for this stage". Use **Prev** / **Next** to walk through them in order, pick any stage from the drop-down to jump, or tick **Show all** (above the controls) for free play with everything visible.

Stages: no-heartbeat, heartbeat, hang, slow-unit, variable, resume, throttle, cancel, cancel-heartbeat, cancel-types, no-worker. The first two start with no heartbeat at all, then add one. Schedule-to-close is unset by default and appears in the slow-unit stage, where it is what ends the retries. The address bar tracks the stage, so `?stage=hang` (add `&all=1` to show all controls) is a link straight to one. Stages are defined in the `STAGES` array in `index.html`: the values, the `show` list, the `buttons`, and the one-line point.

### Cancellation

**Cancel workflow** asks Temporal to cancel the run. What happens next is the lesson:

- The workflow is told immediately. The running activity is not. It hears about a cancel only in the response to a heartbeat that reaches the server, so heartbeat throttling delays it, and an activity that never calls `heartbeat()` never hears at all.
- **Workflow on cancel** is the activity's cancellation type: `TRY_CANCEL` (the workflow ends CANCELED at once), `WAIT_CANCELLATION_COMPLETED` (it waits for the activity's cleanup) or `ABANDON` (the activity is never told, and keeps recording units).
- **Cleanup after cancel** is how long the activity spends rolling back the units it recorded. In the foundation path that is a real `DELETE /api/batch-unit/{run}/{unit}` per unit, so you can watch the database panel empty out. Cleanup keeps heartbeating; a cancelled activity that goes quiet can still hit the heartbeat timeout.
- The unit in flight when the cancel lands is allowed to finish (bounded to 5s), so the rollback sees it.

The cancel stages: Cancel mid-run, Cancel needs a heartbeat (turn off "Activity calls heartbeat()" to see no cancel arrive), and Cancellation types.

## Heartbeat throttling

The Python SDK **throttles heartbeats**: it sends at most one every `0.8 × heartbeat timeout` (a 30s window when no heartbeat timeout is set, capped at 60s), and when several are called inside that window it keeps only the newest. The SDK lane shows this as "holding heartbeat(5)" until the window ends. If the worker crashes while one is held, that heartbeat is lost and the retry resumes behind, redoing work. That's real behavior, and a good lead-in to idempotency.

The page shows what the real SDK does. The **Throttled heartbeats** stage sets it up: 20 units at 1s and a 20s heartbeat timeout (so a 16s window). Crash the worker partway through: the retry resumes from a stale checkpoint and redoes work.

## How it fits together

| Container | What it does |
|---|---|
| `temporal` | `temporal server start-dev`: the Temporal service and Web UI |
| `workflow-worker` | Runs `BatchWorkflow` on the `heartbeat-lab` task queue. Never crashed. |
| `activity-worker` | Runs `process_batch` on `heartbeat-lab-activities`. This is the one the lab kills and starts. |
| `app` | FastAPI. Serves the page, starts workflows, kills and starts the activity worker through the Docker socket, and streams state to the page |

Where the page's state comes from:

- **Activity lane**: events the activity reports to the app (attempt started, unit started, `heartbeat()` called).
- **Worker SDK lane**: heartbeats the activity called that the server hasn't recorded yet.
- **Temporal Service lane and timeout bars**: `DescribeWorkflowExecution`, polled four times a second. Attempt number, last heartbeat time, heartbeat details and the last failure all come straight from the server.

The workflow and activity worker are separate containers so a crash takes out only the activity. That's also what lets schedule-to-start work: the workflow can still schedule the activity while no activity worker is running.

## Files

```
docker-compose.yml
index.html            The lab page. Mounted into the app container, so edits show on refresh.
app/main.py           Lab backend
worker/workflows.py   BatchWorkflow
worker/activities.py  process_batch: the heartbeating activity
worker/worker.py      Starts the workflow or activity worker, chosen by ROLE
worker/skin.py        Per-instance names and vocabulary (also copied into the app image)
```

`activities.py` calls `report()` to tell the page what it's doing. Strip those calls out and what remains is an ordinary heartbeating activity, close to what the page's code panel shows.

## Running inside temporal-demo-foundation

The lab can also run as a "path" alongside the main demo, on its own port, sharing the foundation's Temporal server, Postgres and network proxy. From the foundation repo:

```bash
docker compose -f docker-compose.yml -f paths/heartbeat/compose.yml up -d --build
```

Lab on http://localhost:5010, main demo on :5002. Differences from standalone mode:

- **Real work, real hang.** Each unit is a call to the foundation's `/api/batch-unit` endpoint through the network proxy. **Hang activity** turns on the proxy's Hang rule for that endpoint, so the activity blocks on a call that never returns (the same switch is in the main demo's Network Console). The hang is released when the retry attempt starts.
- **Work recorded in the database.** Every unit writes a row. The panel under the timeout bars shows one cell per unit and marks those processed more than once, which is what a lost heartbeat or a crash mid-unit costs you.
- **Skin.** The lab reads the instance's `instance.json`: title from `ui.pageTitle`, task queues and workflow IDs from `naming`, and an optional `heartbeatLab` block (see `worker/skin.py`) for unit nouns, intro and Temporal type names.

Standalone mode is unchanged: with no `UNIT_API`, `PROXY_CONTROL_URL`, `UNITS_URL` or instance file, the activity simulates the work (a delay per unit) and Hang stalls it in-process, as before.

## Troubleshooting

- **Page says it needs the lab backend**: the page only works when it's served by the app (http://localhost:8080, or :5010 in the foundation). Opening `index.html` directly shows that message. The old published "Heartbeat Lab" artifact is the frozen simulation.
- **Crash worker is disabled or errors**: the app can't reach Docker. Check that `/var/run/docker.sock` is mounted (see `docker-compose.yml`). On Linux the socket may need extra permissions.
- **Run says "Not connected to Temporal yet"**: the dev server is still starting. Wait a few seconds.
- **The `temporal` container exits immediately**: the image tag is `latest`. If a future release changes the entrypoint, pin a known version of `temporalio/temporal`, or replace the command with `["temporal", "server", "start-dev", "--ip", "0.0.0.0"]`.
- **Ports in use**: change the left side of `8080:8080`, `7233:7233` or `8233:8233`. If you move the UI port, update `TEMPORAL_UI_URL` too.

Note: mounting the Docker socket gives the app container control of your Docker daemon. That's fine on a laptop for a demo; don't run this on a shared machine.

## Tuning the defaults

`defaults.json` holds the default value of every control and the overrides each stage applies on top. Edit it and refresh the page; no rebuild needed (it is mounted like `index.html`). Stage captions can use `{hbt}`, `{s2c}`, `{s2s}`, `{sch2c}`, `{unitTime}`, `{unitSd}` and `{window}` (the SDK's throttle window, 0.8 x the heartbeat timeout), so the text follows the numbers. The first time, rebuild the app image (`demo restart` or `--build`) so the new `/api/defaults` endpoint exists.
