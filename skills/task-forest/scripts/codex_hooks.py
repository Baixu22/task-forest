"""Opt-in Codex hooks for a Task Forest checkpoint."""

import json
from pathlib import Path
import sqlite3
import sys
import time

from claim_continuity import encode, writer
from continuation_checkpoint import current_records, wake_input
from task_forest_workflow import ACTIVE, route_for, view


def handle(payload):
    event = payload["hook_event_name"]
    if event not in {"SessionStart", "UserPromptSubmit", "Stop", "Interrupt"}:
        return {}
    cwd = Path(payload["cwd"]).resolve()
    route = route_for(cwd)
    if not route:
        return {}
    session = payload["session_id"]
    if event == "Interrupt":
        with writer(route["state"]) as db:
            for record in current_records(route, session, cwd):
                if record.get("paused"):
                    continue
                record.update(paused=True, updatedAt=time.time(), revision=record["revision"] + 1)
                db.execute("UPDATE claim_checkpoints SET data=? WHERE task=?", (encode(record), record["taskId"]))
                db.execute("INSERT INTO events(at,kind,subject,data) VALUES (?,?,?,?)",
                           (record["updatedAt"], "checkpoint_interrupted", record["taskId"],
                            encode({"sessionId": session, "epoch": record["epoch"], "revision": record["revision"], "driven_by": "agent",
                                    "actor": "codex/" + session})))
        return {}
    records = current_records(route, session, cwd)
    if records and event in {"SessionStart", "UserPromptSubmit"}:
        return {"hookSpecificOutput": {"hookEventName": event, "additionalContext": "\n".join(
            wake_input(record) + ("" if record["paused"] else " Next action: " + record["nextAction"]) for record in records)}}
    if event == "Stop":
        saved_tasks = {record["taskId"] for record in records if not record.get("automatic")}
        missing = {job["taskId"] for job in view(route, session_id=session, limit=0)["jobs"]
                   if job["status"] in ACTIVE and job.get("recipientClaimEpoch", job.get("claimEpoch")) is not None
                   and job["taskId"] not in saved_tasks}
        if missing:
            return {"systemMessage": "Save a Task Forest checkpoint for pending work: " + ", ".join(sorted(missing))}
    # Let the current turn end while the scheduler owns resource waiting.
    return {}


if __name__ == "__main__":
    try:
        print(encode(handle(json.load(sys.stdin))))
    except (OSError, ValueError, KeyError, TypeError, sqlite3.Error) as error:
        print(encode({"systemMessage": "Task checkpoint hook: " + str(error)}))
