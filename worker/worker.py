"""Runs either the workflow worker or the activity worker, chosen by ROLE.

They are separate containers so the lab can crash the activity worker without
touching the workflow worker.
"""

import asyncio
import os

from temporalio.client import Client
from temporalio.worker import Worker

from activities import process_batch
from skin import SKIN
from workflows import ACTIVITY_QUEUE, BatchWorkflow

WORKFLOW_QUEUE = SKIN["workflowQueue"]


async def main() -> None:
    address = os.environ.get("TEMPORAL_ADDRESS", "localhost:7233")
    role = os.environ.get("ROLE", "activities")

    while True:
        try:
            client = await Client.connect(address)
            break
        except Exception as err:
            print(f"Waiting for Temporal at {address}: {err}", flush=True)
            await asyncio.sleep(2)

    if role == "workflows":
        worker = Worker(client, task_queue=WORKFLOW_QUEUE, workflows=[BatchWorkflow])
    else:
        worker = Worker(client, task_queue=ACTIVITY_QUEUE, activities=[process_batch])

    print(f"{role} worker polling", flush=True)
    await worker.run()


if __name__ == "__main__":
    asyncio.run(main())
