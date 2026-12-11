"""Per-instance skin for the Heartbeat Lab.

Reads the same instance.json the main demo uses (mounted at INSTANCE_CONFIG_PATH)
and derives the lab's vocabulary and Temporal names from it, so each demo
instance gets its own lab. With no instance file mounted (standalone mode) every
value falls back to the lab's built-in defaults.

Optional `heartbeatLab` block in the instance file (every key optional):

  "heartbeatLab": {
    "title": "Transfer Batch Lab",
    "intro": "One sentence under the title.",
    "unitSingular": "transfer", "unitPlural": "transfers",
    "unitsPanelTitle": "Transfers recorded",
    "workflowType": "TransferBatchWorkflow", "activityType": "settle_transfers"
  }

Everything else comes from the instance's existing `naming` and `ui.pageTitle`.
The main demo's C# loader ignores keys it doesn't know, so this block is safe there.
"""

import json
import os
from pathlib import Path


def _load() -> dict:
    path = os.environ.get("INSTANCE_CONFIG_PATH", "/app/instance.json")
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except Exception:
        data = {}

    hb = data.get("heartbeatLab") or {}
    naming = data.get("naming") or {}
    page_title = (data.get("ui") or {}).get("pageTitle")
    queue, prefix = naming.get("taskQueue"), naming.get("workflowIdPrefix")

    singular = hb.get("unitSingular", "unit")
    plural = hb.get("unitPlural", "units" if "unitSingular" not in hb else singular + "s")

    return {
        "title": hb.get("title") or (f"{page_title} · Heartbeat Lab" if page_title else "Heartbeat Lab"),
        "intro": hb.get("intro"),
        "unitSingular": singular,
        "unitPlural": plural,
        "unitsPanelTitle": hb.get("unitsPanelTitle") or f"{plural.capitalize()} recorded in the database",
        "workflowType": hb.get("workflowType", "BatchWorkflow"),
        "activityType": hb.get("activityType", "process_batch"),
        "workflowQueue": f"{queue}-heartbeat" if queue else "heartbeat-lab",
        "activityQueue": f"{queue}-heartbeat-activities" if queue else "heartbeat-lab-activities",
        "workflowIdPrefix": f"{prefix}-heartbeat" if prefix else "heartbeat-lab",
    }


SKIN = _load()
