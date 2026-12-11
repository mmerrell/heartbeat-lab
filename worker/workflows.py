"""The workflow: call one long-running activity with the timeouts chosen in the lab UI."""

from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ActivityError, TimeoutError as TemporalTimeoutError, is_cancelled_exception
from temporalio.workflow import ActivityCancellationType

with workflow.unsafe.imports_passed_through():
    from skin import SKIN

# Names come from the instance skin (defaults: "heartbeat-lab-activities",
# "BatchWorkflow", "process_batch").
ACTIVITY_QUEUE = SKIN["activityQueue"]


@workflow.defn(name=SKIN["workflowType"])
class BatchWorkflow:
    @workflow.run
    async def run(self, req: dict) -> dict:
        options = {
            "task_queue": ACTIVITY_QUEUE,
            "start_to_close_timeout": timedelta(seconds=req["s2c"]),
        }
        if req.get("hbt"):
            options["heartbeat_timeout"] = timedelta(seconds=req["hbt"])
        if req.get("sch2c"):
            options["schedule_to_close_timeout"] = timedelta(seconds=req["sch2c"])
        if req.get("s2s"):
            options["schedule_to_start_timeout"] = timedelta(seconds=req["s2s"])
        # What the workflow does when it is cancelled while the activity runs:
        # TRY_CANCEL (default), WAIT_CANCELLATION_COMPLETED or ABANDON.
        options["cancellation_type"] = ActivityCancellationType[req.get("cancelType") or "TRY_CANCEL"]

        # No retry_policy: the default policy retries with backoff and no attempt limit.
        try:
            done = await workflow.execute_activity(SKIN["activityType"], req, **options)
            return {"ok": True, "units": done}
        except ActivityError as err:
            if is_cancelled_exception(err):
                raise  # the workflow ends CANCELED instead of reporting a result
            cause = err.cause
            timeout_type = None
            if isinstance(cause, TemporalTimeoutError) and cause.type is not None:
                timeout_type = cause.type.name
            return {"ok": False, "timeoutType": timeout_type, "message": str(cause or err)}
