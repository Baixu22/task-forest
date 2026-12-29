"""One-shot subscriptions share the existing checkpoint, outbox, turn and receipt protocol."""

import hashlib
import json
import re
import time

from claim_continuity import encode
import continuation_batch as batches
from task_forest_delivery import sharing_contract, shared_result
from workflow_control import forest_snapshot


def revision(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


def node_state(node):
    return {"id": node["id"], "status": node["status"], "updatedAt": node.get("updated_at"),
            "epoch": node.get("claim_epoch"), "planRevision": (node.get("delivery_plan") or {}).get("revision")}


def subscribe(store, batch_id, task, session, epoch, mode, source):
    if (mode not in {"node", "resource", "share"} or not session or not source
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", batch_id)):
        raise ValueError("invalid subscription")
    with store.transaction():
        batches.setup(store)
        record = batches.current_checkpoint(store, task, session, epoch, verify_source=True)
        if record["batch"] != batch_id:
            raise ValueError("checkpoint does not bind this subscription")
        identity = {"taskId": task, "candidate": record["candidate"], "jobs": [],
                    "subscription": {"mode": mode, "source": source}, "claimedAt": record["claimedAt"]}
        if store.db.execute("SELECT 1 FROM continuation_batches WHERE id=?", (batch_id,)).fetchone():
            old = batches.get(store, batch_id)
            if old["identity"] != identity or (old["sealedBy"], old["sealedEpoch"]) != (session, epoch):
                raise ValueError("subscription inputs changed")
            return old
        if store.db.execute("SELECT 1 FROM jobs WHERE json_extract(data,'$.batchId')=?", (batch_id,)).fetchone():
            raise ValueError("a subscription cannot replace a job batch")
        batch = {"id": batch_id, "identity": identity, "sealedBy": session, "sealedEpoch": epoch,
                 "createdAt": time.time(), "wake": None, "driven_by": "agent", "actor": "codex/" + session}
        nodes = forest_snapshot(store.get("workflow"))
        if mode == "node":
            if source == task or source not in nodes:
                raise ValueError("subscribe to another existing node")
            batch["baseline"] = node_state(nodes[source])
        else:
            job = store.job(source)
            if job.get("completionIntent"):
                raise ValueError("completion controls cannot be shared or subscribed")
            batch["commandDigest"] = job["commandDigest"]
            if mode == "resource":
                if job["taskId"] != task or batches.recipient(job) != (session, epoch):
                    raise ValueError("resource job belongs to another claim")
            else:
                batch["contract"] = sharing_contract(store.db, nodes, identity, job)
        store.db.execute("INSERT INTO continuation_batches VALUES (?,?,?)", (batch_id, task, encode(batch)))
        store.event("subscription_created", task, batchId=batch_id, epoch=epoch, mode=mode, source=source)
        return batch


def observation(store, batch):
    identity = batch["identity"]
    sub = identity["subscription"]
    mode, source = sub["mode"], sub["source"]
    if mode == "node":
        state = node_state(forest_snapshot(store.get("workflow"))[source])
        if state != batch["baseline"] or state["status"] in {"done", "deprecated", "archived"}:
            return {"trigger": "node_changed", "observation": state, "receipts": []}
        return None
    job = store.job(source)
    if job["commandDigest"] != batch["commandDigest"]:
        raise ValueError("subscription job changed")
    if mode == "resource":
        if job["taskId"] != identity["taskId"] or batches.recipient(job) != (batch["sealedBy"], batch["sealedEpoch"]):
            raise ValueError("resource job owner changed")
        # A durable reservation is an admission decision. A free-memory sample is not.
        row = store.db.execute("SELECT seq FROM events WHERE subject=? AND kind='reserved' ORDER BY seq LIMIT 1",
                               (source,)).fetchone()
        if row:
            return {"trigger": "resource_admitted", "observation": {"jobId": source, "sequence": row[0]}, "receipts": []}
        settled = batches.terminal_fact(job)
        if settled:
            return {"trigger": "resource_settled", "observation": {"jobId": source}, "receipts": [settled]}
        return None
    settled = batches.terminal_fact(job)
    if settled:
        nodes = forest_snapshot(store.get("workflow"))
        result = shared_result(store.db, nodes, batch, job)
        return {"trigger": "shared_verification", "observation": result, "receipts": [settled]}
    return None


def check_owner(batch, record):
    identity = batch["identity"]
    if (record["batch"] != batch["id"] or identity["candidate"] != record["candidate"]
            or identity["claimedAt"] != record["claimedAt"]
            or (batch["sealedBy"], batch["sealedEpoch"]) != (record["sessionId"], record["epoch"])):
        raise ValueError("subscription owner or checkpoint changed")


def evaluate(store, batch, record):
    check_owner(batch, record)
    event = observation(store, batch)
    if not event:
        return batch
    batches.verify_candidate(record["candidate"], record["worktree"])
    task, epoch = record["taskId"], record["epoch"]
    digest = revision(event)
    wake_id = revision([task, epoch, batch["id"], digest])
    batch["wake"] = dict(event, id=wake_id, revision=digest, status="pending", epoch=epoch)
    batches.save(store, batch)
    store.event("continuation_wake_pending", task, batchId=batch["id"], wakeId=wake_id, epoch=epoch,
                trigger=event["trigger"])
    return batch


def recheck(store, batch, record):
    check_owner(batch, record)
    wake = batch["wake"]
    # A later graph update does not invalidate a historic node-change notification.
    if wake["trigger"] != "node_changed" and revision(observation(store, batch)) != wake["revision"]:
        raise ValueError("subscription evidence changed")
