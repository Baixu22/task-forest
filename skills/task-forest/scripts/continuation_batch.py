"""Seal the exact command set and persist its wake and receipt acknowledgement."""

import hashlib
import json
from pathlib import Path
import re
import subprocess
import time

import psutil

from claim_continuity import checkpoints, claim_is_live, encode, pending
from continuation_checkpoint import check_connection, verify_candidate, wake_input
from task_forest_workflow import execution_fact


MAX_PROVIDER_ATTEMPTS = 3
PROVIDER_RETRY_BACKOFF_SECONDS = (2, 8)
TRANSIENT_PROVIDER_CODES = {"429", "502", "503"}
HTTP_ERRORS = {"httpConnectionFailed", "responseStreamConnectionFailed",
               "responseStreamDisconnected", "responseTooManyFailedAttempts"}


def setup(store):
    store.db.execute("""CREATE TABLE IF NOT EXISTS continuation_batches (
        id TEXT PRIMARY KEY, task TEXT NOT NULL, data TEXT NOT NULL)""")


def get(store, batch_id):
    if not store.db.execute("SELECT 1 FROM sqlite_master WHERE name='continuation_batches'").fetchone():
        raise ValueError("unknown continuation batch: " + batch_id)
    row = store.db.execute("SELECT data FROM continuation_batches WHERE id=?", (batch_id,)).fetchone()
    if row is None:
        raise ValueError("unknown continuation batch: " + batch_id)
    return json.loads(row[0])


def save(store, batch):
    store.db.execute("UPDATE continuation_batches SET data=? WHERE id=?", (encode(batch), batch["id"]))


def link_active_attempt(wake):
    attempts = wake.get("attempts", [])
    active = wake.get("activeAttempt")
    if attempts or active:
        # JSON stores the two views separately. Never copy a stale view over history.
        if not attempts or not active or attempts[-1] != active or active.get("number") != len(attempts):
            raise ValueError("inconsistent active delivery attempt")
        active = wake["activeAttempt"] = attempts[-1]
    return attempts, active


def recipient(job):
    return (job.get("recipientSessionId", job.get("threadId")),
            job.get("recipientClaimEpoch", job.get("claimEpoch")))


def current_checkpoint(store, task_id, session=None, epoch=None, *, verify_source=False):
    from workflow_control import forest_snapshot

    policy = store.get("workflow")
    if not policy or pending(store.db, task_id):
        raise ValueError("continuation claim unavailable or transfer pending")
    node = forest_snapshot(policy).get(task_id, {})
    claim = node.get("claim") or {}
    if (not claim.get("epoch") or claim.get("epoch") != node.get("claim_epoch")
        or node.get("status") in {"done", "archived", "deprecated"}):
        raise ValueError("continuation requires an active versioned claim")
    if not claim_is_live(claim):
        raise ValueError("continuation claim expired")
    owner = (claim["session_id"], claim["epoch"])
    if session is not None and (session, epoch) != owner:
        raise ValueError("continuation owner or epoch changed")
    record = next((entry for entry in checkpoints(store.db) if entry["taskId"] == task_id), None)
    if (not record or record.get("automatic") or record["paused"] or (record["sessionId"], record["epoch"]) != owner
        or record["worktree"] != claim["worktree"]):
        raise ValueError("continuation requires a current, unpaused checkpoint")
    if verify_source:
        verify_candidate(record["candidate"], record["worktree"])
    return record


def bind_job(store, job):
    batch_id = job["batchId"]
    if not isinstance(batch_id, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,119}", batch_id):
        raise ValueError("invalid continuation batch ID")
    record = current_checkpoint(store, job["taskId"], job["threadId"], job.get("claimEpoch"))
    if (record["batch"] != batch_id or job.get("completionIntent")
        or not Path(job["cwd"]).resolve().is_relative_to(Path(record["worktree"]))):
        raise ValueError("job must run in the checkpoint's worktree and batch")
    setup(store)
    if store.db.execute("SELECT 1 FROM continuation_batches WHERE id=?", (batch_id,)).fetchone():
        raise ValueError("sealed batch accepts no additional jobs")
    root = Path(record["worktree"])
    bound = {Path(entry["path"]).resolve(): entry["sha256"] for entry in job["bindings"]}
    for file, expected in record["candidate"]["dirtyFiles"].items():
        if bound.get((root / file).resolve()) != expected:
            raise ValueError("batch job must freeze checkpoint source: " + file)
    return record["candidate"]


def verify_job(store, job, *, verify_source=False):
    if not job.get("batchId"):
        return
    record = current_checkpoint(store, job["taskId"], *recipient(job), verify_source=verify_source)
    if record["batch"] != job["batchId"] or record["candidate"] != job["batchCandidate"]:
        raise ValueError("job no longer binds the active batch candidate")
    batch = get(store, job["batchId"])
    if not any(item["id"] == job["id"] and item["commandDigest"] == job["commandDigest"]
               for item in batch["identity"]["jobs"]):
        raise ValueError("job is missing from the sealed batch")


def seal(store, batch_id, task_id, session, epoch, job_ids, critical_ids):
    if not job_ids or len(set(job_ids)) != len(job_ids) or not set(critical_ids) <= set(job_ids):
        raise ValueError("seal requires a unique job set and critical jobs within that set")
    with store.transaction():
        setup(store)
        record = current_checkpoint(store, task_id, session, epoch)
        if record["batch"] != batch_id:
            raise ValueError("checkpoint does not bind this batch")
        jobs = []
        for job_id in sorted(job_ids):
            job = store.job(job_id)
            if (job.get("taskId") != task_id or recipient(job) != (session, epoch)
                or job.get("batchId") != batch_id or job.get("batchCandidate") != record["candidate"]
                or job.get("completionIntent") or not job["commandDigest"]):
                raise ValueError("batch job does not bind the current task and owner")
            jobs.append({"id": job_id, "commandDigest": job["commandDigest"], "critical": job_id in critical_ids})
        identity = {"taskId": task_id, "candidate": record["candidate"], "jobs": jobs}
        old = store.db.execute("SELECT data FROM continuation_batches WHERE id=?", (batch_id,)).fetchone()
        if old:
            batch = json.loads(old[0])
            if batch["identity"] != identity:
                raise ValueError("sealed batch inputs changed")
            return batch
        verify_candidate(record["candidate"], record["worktree"])
        submitted = {row[0] for row in store.db.execute(
            "SELECT id FROM jobs WHERE json_extract(data,'$.batchId')=?", (batch_id,))}
        if set(job_ids) != submitted:
            raise ValueError("sealed batch must include every submitted job")
        batch = {"id": batch_id, "identity": identity, "sealedBy": session, "sealedEpoch": epoch,
                 "createdAt": time.time(), "wake": None, "driven_by": "agent", "actor": "codex/" + session}
        store.db.execute("INSERT INTO continuation_batches VALUES (?,?,?)", (batch_id, task_id, encode(batch)))
        store.event("continuation_batch_sealed", task_id, batchId=batch_id, epoch=epoch)
        return batch


def terminal_fact(job):
    if job["status"] not in {"completed", "failed", "cancelled", "superseded"}:
        return None
    fact = execution_fact(job)
    control = fact.get("resourceControl") or {}
    if fact["receiptVerified"] and (control.get("verified") or control.get("noExecutionVerified")):
        return {"id": job["id"], "exitCode": fact["exitCode"], "status": fact["status"],
                "receipt": fact["receiptPath"], "sha256": job["receiptSha256"]}
    if job["status"] == "superseded" and job.get("supersededBy") and job.get("startedAt") is None:
        return {"id": job["id"], "status": "superseded", "replacement": job["supersededBy"]}
    return None


def evaluate(store, batch_id, settle_dependents):
    with store.transaction():
        setup(store)
        batch = get(store, batch_id)
        if batch["wake"]:
            return batch
        identity = batch["identity"]
        record = current_checkpoint(store, identity["taskId"])
        if record["batch"] != batch_id or record["candidate"] != identity["candidate"]:
            raise ValueError("sealed batch no longer matches the current checkpoint")
        if identity.get("subscription"):
            from task_forest_coordination import evaluate as evaluate_subscription
            return evaluate_subscription(store, batch, record)
        verified = []
        critical_failure = False
        for item in identity["jobs"]:
            job = store.job(item["id"])
            if job["commandDigest"] != item["commandDigest"] or recipient(job) != (record["sessionId"], record["epoch"]):
                raise ValueError("sealed job identity changed")
            fact = terminal_fact(job)
            if fact:
                verified.append(fact)
                critical_failure |= item["critical"] and fact["status"] != "completed"
        if not critical_failure and len(verified) != len(identity["jobs"]):
            return batch
        if critical_failure:
            settle_dependents(store, store.scheduling_jobs())
            verified = [fact for item in identity["jobs"] if (fact := terminal_fact(store.job(item["id"])))]
        verify_candidate(record["candidate"], record["worktree"])
        revision = hashlib.sha256(encode(verified).encode()).hexdigest()
        epoch = record["epoch"]
        task = identity["taskId"]
        wake_id = hashlib.sha256(encode([task, epoch, batch_id, revision]).encode()).hexdigest()
        batch["wake"] = {"id": wake_id, "revision": revision, "status": "pending", "epoch": epoch,
                         "trigger": "critical_failure" if critical_failure else "batch_settled", "receipts": verified}
        save(store, batch)
        store.event("continuation_wake_pending", task, batchId=batch_id, wakeId=wake_id, epoch=epoch)
        return batch


def consuming_attempt(wake):
    """Only the current, fully correlated turn can acknowledge a sealed wake."""
    _, attempt = link_active_attempt(wake)
    # Pre-attempt records that are already consumed support idempotent reads only.
    if (wake.get("status") == "consumed" and not wake.get("reconcileRequired")
        and not any(k in wake for k in ("attempts", "activeAttempt", "lastSubmissionId",
                                        "consumedAttempt", "consumedSubmissionId"))
        and wake.get("turnId") and wake.get("submissionId") and wake.get("consumedAt")
        and wake.get("consumedBy") == (wake.get("recipient") or {}).get("sessionId")):
        return {"number": 1, "turnId": wake["turnId"], "submissionId": wake["submissionId"]}
    if (wake.get("reconcileRequired") or wake.get("status") not in {"turn_started", "consumed"} or not attempt
        or attempt.get("status") != "turn_started" or not attempt.get("turnId")
        or not attempt.get("submissionId") or wake.get("turnId") != attempt["turnId"]
        or wake.get("lastSubmissionId") != attempt["submissionId"]):
        return None
    return attempt


def receive(store, batch_id, wake_id, session, epoch, turn_id, receipt_hashes):
    """A current owner explicitly consumes the verified artifact snapshot once."""
    with store.transaction():
        batch = get(store, batch_id)
        identity = batch["identity"]
        record = current_checkpoint(store, identity["taskId"], session, epoch)
        wake = batch["wake"] or {}
        target = wake.get("recipient") or {}
        attempt = consuming_attempt(wake)
        if (wake.get("id") != wake_id or not attempt
            or wake.get("turnId") != turn_id or target.get("epoch") != epoch or target.get("sessionId") != session
            or identity["candidate"] != record["candidate"] or record["batch"] != batch_id):
            raise ValueError("wake has no matching current-owner turn")
        if identity.get("subscription"):
            from task_forest_coordination import recheck
            recheck(store, batch, record)
        expected = {item["id"]: item["sha256"] for item in wake["receipts"] if item.get("sha256")}
        if receipt_hashes != expected:
            raise ValueError("consumption receipt hashes do not match the sealed wake")
        for item in wake["receipts"]:
            if terminal_fact(store.job(item["id"])) != item:
                raise ValueError("wake receipt drifted before consumption")
        if wake["status"] == "turn_started":
            verify_candidate(record["candidate"], record["worktree"])
            wake.update(status="consumed", consumedAt=time.time(), consumedBy=session,
                        consumedAttempt=attempt["number"], consumedSubmissionId=attempt["submissionId"])
            save(store, batch)
            store.event("continuation_wake_consumed", identity["taskId"], batchId=batch_id, wakeId=wake_id, epoch=epoch)
        return batch


def delivery_input(record, batch):
    return (wake_input(record) + f" Batch {batch['id']}, wake {batch['wake']['id']}. "
            f"Read it with resource_queue.py batch read {batch['id']}. "
            "Verify the sealed receipts before acknowledging consumption.")


def provider_error_code(turn):
    """Only a protocol HTTP status establishes a retryable provider failure."""
    error = turn.get("error")
    if not isinstance(error, dict) or error.get("misalignment") is not None:
        return None
    info = error.get("codexErrorInfo")
    if not isinstance(info, dict) or len(info) != 1:
        return None
    variant, details = next(iter(info.items()))
    if variant not in HTTP_ERRORS or not isinstance(details, dict):
        return None
    status = details.get("httpStatusCode")
    if type(status) is not int or str(status) not in TRANSIENT_PROVIDER_CODES:
        return None
    if any(key in error and str(error[key]) != str(status) for key in ("code", "statusCode", "status")):
        return None
    return str(status)


def valid_item_times(turn):
    for item in turn["items"]:
        for key in ("startedAtMs", "completedAtMs"):
            value = item.get(key)
            if value is not None and (type(value) is not int or not -(2 ** 63) <= value < 2 ** 63):
                return False
    return True


def turn_has_side_effects(turn):
    """Unknown and partial item histories must never authorize replay."""
    items = turn.get("items")
    if turn.get("itemsView") != "full" or not isinstance(items, list):
        return True
    users = 0
    for item in items:
        if not isinstance(item, dict) or not item.get("id"):
            return True
        fields = set(item) - {"startedAtMs", "completedAtMs"}
        kind = item.get("type")
        if kind == "userMessage":
            users += 1
            content = item.get("content")
            if (fields - {"id", "type", "clientId", "content"} or not item.get("clientId")
                or not isinstance(content, list) or len(content) != 1 or not isinstance(content[0], dict)
                or set(content[0]) - {"type", "text", "text_elements"} or content[0].get("type") != "text"
                or not isinstance(content[0].get("text"), str) or content[0].get("text_elements")):
                return True
        elif kind == "reasoning":
            if fields - {"id", "type", "summary", "content"}:
                return True
            for parts in (item.get("summary", []), item.get("content", [])):
                if not isinstance(parts, list) or any(not isinstance(part, str) for part in parts):
                    return True
        else:
            return True
    return users != 1


def provider_recovery(store, batch, record, attempt, result):
    wake = batch["wake"]
    turn = result.get("turn") or {}
    code = provider_error_code(turn)
    attempt.update(status="failed", turnId=result.get("turnId"), providerErrorCode=code,
                   sideEffectsObserved=bool(attempt.get("sideEffectsObserved")) or turn_has_side_effects(turn),
                   failedAt=time.time())
    model = wake["attempts"][0].get("modelBinding")
    attempt["itemsView"] = turn.get("itemsView")
    observed = next((item for item in wake["attempts"] if item.get("sideEffectsObserved")), None)
    if observed:
        wake.update(status="recovery_blocked", retryStoppedReason="turn_effects_may_have_started")
    elif not code or turn.get("status") != "failed" or not valid_item_times(turn):
        wake.update(status="provider_failed", retryStoppedReason="non_transient_or_unconfirmed_turn_failure")
    elif not model or model != record["execution"].get("modelBinding"):
        wake.update(status="recovery_blocked", retryStoppedReason="model_binding_unavailable")
    elif len(wake["attempts"]) >= MAX_PROVIDER_ATTEMPTS:
        wake.update(status="recovery_exhausted", retryStoppedReason="provider_attempt_limit")
    else:
        retry_number = len(wake["attempts"]) + 1
        delay = PROVIDER_RETRY_BACKOFF_SECONDS[min(retry_number - 2, len(PROVIDER_RETRY_BACKOFF_SECONDS) - 1)]
        wake.update(status="pending", retryAfter=time.time() + delay, retryModelBinding=model,
                    retryStoppedReason=None)
        store.event("continuation_provider_retry_scheduled", batch["identity"]["taskId"],
                    batchId=batch["id"], wakeId=wake["id"], attempt=retry_number,
                    providerErrorCode=code, modelBinding=model, delaySeconds=delay)
        save(store, batch)
        return
    stop_recovery(store, batch, observed or attempt)


def stop_recovery(store, batch, attempt):
    wake = batch["wake"]
    wake.update(retryAfter=None, retryModelBinding=None)
    save(store, batch)
    store.event("continuation_provider_retry_stopped", batch["identity"]["taskId"],
                batchId=batch["id"], wakeId=wake["id"], attempt=attempt["number"],
                reason=wake["retryStoppedReason"], providerErrorCode=attempt["providerErrorCode"],
                sideEffectsObserved=attempt["sideEffectsObserved"])


def check_attempt_model(wake, record, live):
    check_connection(record, live, verify_artifacts=False)
    if live.get("threadId") != record["execution"]["threadId"]:
        raise ValueError("Codex model readback identifies another thread")
    attempts, active = link_active_attempt(wake)
    if not attempts:
        if (not wake.get("recipient") and record["execution"]["mode"] == "headless-managed"
            and not record["execution"].get("modelBinding")):
            raise ValueError("headless delivery requires a complete model binding")
        return
    if len(attempts) == 1 and active.get("legacy") and active["status"] != "failed":
        # A historic delivery has no model evidence. Reconcile only, never replay.
        return
    model = attempts[0].get("modelBinding")
    if (model != record["execution"].get("modelBinding") or model != live.get("modelBinding")
        or any(attempt.get("modelBinding") != model for attempt in attempts)
        or (active["status"] == "failed" and (not model or wake.get("retryModelBinding") != model))):
        raise ValueError("first delivery model binding changed")


def can_reconcile_handoff(wake, record, target):
    previous = wake.get("recipient") or {}
    return (bool(record.get("handoffOperation"))
            and wake.get("status") in {"pending", "delivered", "turn_started"}
            and previous.get("epoch", 0) < target["epoch"]
            and previous.get("threadId") == target["threadId"]
            and previous.get("serverIdentity") == target["serverIdentity"])


def delivery_target(batch, record, live, channel):
    wake = batch["wake"]
    if record["batch"] != batch["id"] or record["candidate"] != batch["identity"]["candidate"]:
        raise ValueError("wake no longer matches the current checkpoint")
    check_attempt_model(wake, record, live)
    target = {"sessionId": record["sessionId"], "epoch": record["epoch"],
              "threadId": record["execution"]["threadId"], "serverIdentity": live["serverIdentity"]}
    if channel is not None and (batch.get("deliveryChannel") != channel
        or any(channel[key] != value for key, value in target.items())):
        raise ValueError("owning-server registration changed before delivery")
    existing = wake.get("recipient")
    if existing and existing != target and not can_reconcile_handoff(wake, record, target):
        raise ValueError("reconcile the original delivery before changing the recipient")
    return target


def retry_due(wake):
    after = wake.get("retryAfter")
    return (wake["status"] == "pending" and not wake.get("retryStoppedReason")
            and type(after) in (int, float) and after <= time.time()
            and all(item.get("itemsView") == "full" and item.get("sideEffectsObserved") is False
                    and item.get("status") == "failed" and item.get("providerErrorCode") in TRANSIENT_PROVIDER_CODES
                    for item in wake["attempts"]))


def remember_effects(store, snapshot, record, observed, turn):
    """Persist a retry veto before reading another page. Only a full scan can grant consumption."""
    if turn.get("itemsView") != "full" and all(
        isinstance(item, dict) and item.get("type") in ("userMessage", "reasoning") for item in turn["items"]
    ):
        return snapshot
    if observed.get("sideEffectsObserved") or not turn_has_side_effects(turn):
        return snapshot
    with store.transaction():
        batch = get(store, snapshot["id"])
        # A progress-only checkpoint refresh cannot erase an observed effect.
        # A different owner, binding or attempt still fences this writer.
        current = current_checkpoint(store, batch["identity"]["taskId"])
        if (batch.get("deliveryChannel") != snapshot.get("deliveryChannel")
            or any(current.get(key) != record.get(key) for key in
                   ("sessionId", "epoch", "worktree", "batch", "candidate", "execution", "handoffOperation"))):
            return batch
        wake = batch["wake"]
        attempts, active = link_active_attempt(wake)
        index = observed["number"] - 1
        if (wake["id"] != snapshot["wake"]["id"] or wake["status"] == "consumed"
            or not 0 <= index < len(attempts)):
            return batch
        attempt = attempts[index]
        if (any(attempt.get(k) != observed.get(k) for k in ("number", "clientUserMessageId", "promptSha256"))
            or (attempt.get("turnId") and attempt["turnId"] != turn["id"])):
            return batch
        if attempt.get("sideEffectsObserved"):
            return batch
        attempt["sideEffectsObserved"] = True
        observed["sideEffectsObserved"] = True
        store.event("continuation_turn_effects_observed", batch["identity"]["taskId"], batchId=batch["id"],
                    wakeId=wake["id"], attempt=attempt["number"], turnId=turn["id"])
        if active["status"] == "failed" and wake["status"] == "pending":
            wake.update(status="recovery_blocked", retryStoppedReason="turn_effects_may_have_started")
            stop_recovery(store, batch, attempt)
            return batch
        if wake["status"] == "turn_started":
            # Fence consumption in the same commit, even if the next page never arrives.
            wake["reconcileRequired"] = True
            snapshot["wake"]["reconcileRequired"] = True
        save(store, batch)
        if current != record or batch != snapshot:
            return batch
    return snapshot


def confirm_failure(turn, attempt):
    if (not attempt.get("turnId") or turn.get("id") != attempt["turnId"] or turn.get("status") != "failed"
        or provider_error_code(turn) != attempt["providerErrorCode"] or not valid_item_times(turn)):
        raise ValueError("previous provider failure is no longer confirmed")


def new_intent(store, batch, record, target):
    wake = batch["wake"]
    attempts, previous = link_active_attempt(wake)
    number = len(attempts) + 1
    message = delivery_input(record, batch)
    client_id = wake["id"]
    if previous:
        message += (f" Recovery attempt {number} of {MAX_PROVIDER_ATTEMPTS}. "
                    f"The previous turn ended with confirmed provider error {previous['providerErrorCode']}. "
                    "Use the same bound model and do not repeat any completed side effect.")
        client_id = hashlib.sha256(encode([wake["id"], number]).encode()).hexdigest()
    message += f" Client message ID: {client_id}."
    attempt = {"number": number, "clientUserMessageId": client_id,
               "promptSha256": hashlib.sha256(message.encode()).hexdigest(),
               "modelBinding": record["execution"].get("modelBinding"),
               "status": "intent", "startedAt": time.time()}
    if not wake.get("recipient"):
        wake.update(recipient=target, deliveryStartedAt=time.time())
    elif wake["recipient"] != target:
        wake.update(previousRecipient=wake["recipient"], recipient=target)
    attempts.append(attempt)
    for key in ("turnId", "turnStartedAt", "lastSubmissionId", "deliveredAt"):
        wake.pop(key, None)
    wake.update(attempts=attempts, activeAttempt=attempt, promptSha256=attempt["promptSha256"],
                retryAfter=None, retryModelBinding=None, status="pending")
    save(store, batch)
    store.event("continuation_delivery_attempt", batch["identity"]["taskId"], wakeId=wake["id"],
                attempt=number, **target)
    return message


def record_delivery_error(store, snapshot, error):
    with store.transaction():
        current = get(store, snapshot["id"])
        wake = current.get("wake") or {}
        if (current.get("deliveryChannel") != snapshot.get("deliveryChannel") or wake != snapshot.get("wake")
            or wake.get("status") not in {"pending", "delivered", "turn_started"}):
            return
        kind = type(error).__name__
        if current.get("deliveryError") != kind or (wake["status"] == "turn_started" and not wake.get("reconcileRequired")):
            if wake["status"] == "turn_started":
                wake["reconcileRequired"] = True
            current["deliveryError"] = kind
            save(store, current)
            store.event("continuation_delivery_wait", current["identity"]["taskId"], batchId=current["id"], error=kind)


def run_delivery(store, batch_id, adapter, channel=None):
    """Read the full native history without holding the queue writer lock."""
    snapshot = get(store, batch_id)
    wake = snapshot.get("wake")
    if not wake or wake["status"] not in {"pending", "delivered", "turn_started"}:
        return snapshot
    try:
        return reconcile_or_send(store, snapshot, adapter, channel)
    except Exception as error:
        # Record against this scan's updated snapshot before the connection
        # layer translates transport exceptions. Preserve the original failure.
        record_delivery_error(store, snapshot, error)
        raise


def undo_unsent_intent(store, batch, prepared, previous):
    """Only the preparing caller can prove it never invoked the send RPC."""
    if batch["wake"] == prepared["wake"]:
        number = batch["wake"]["activeAttempt"]["number"]
        batch["wake"] = previous
        save(store, batch)
        store.event("continuation_delivery_not_sent", batch["identity"]["taskId"],
                    wakeId=previous["id"], attempt=number)


def reconcile_or_send(store, snapshot, adapter, channel):
    batch_id = snapshot["id"]
    task = snapshot["identity"]["taskId"]
    record = current_checkpoint(store, task)
    target = delivery_target(snapshot, record, adapter.connection_facts(), channel)
    if snapshot["identity"].get("subscription"):
        from task_forest_coordination import recheck
        recheck(store, snapshot, record)
        verify_candidate(record["candidate"], record["worktree"])
    wake = snapshot["wake"]
    existing = wake.get("recipient")
    attempts, active = link_active_attempt(wake)
    if not active and existing:
        # Older checkpoints may represent an ambiguous first send without an attempt list.
        active = {"number": 1, "clientUserMessageId": wake["id"], "promptSha256": wake.get("promptSha256"),
                  "submissionId": wake.get("submissionId"), "turnId": wake.get("turnId"),
                  "status": wake.get("status", "intent"), "legacy": True}
        with store.transaction():
            current = get(store, batch_id)
            if current != snapshot or current_checkpoint(store, task) != record:
                return current
            wake.update(attempts=[active], activeAttempt=active)
            save(store, snapshot)
    deliver = not active or active["status"] == "failed"
    thread = target["threadId"]
    if active:
        if deliver and not retry_due(wake):
            return snapshot
        changed = False

        def observe(attempt, turn):
            nonlocal changed
            if remember_effects(store, snapshot, record, attempt, turn) is not snapshot:
                changed = True

        result = adapter.reconcile(thread, wake, active.get("submissionId"), observe=observe) or {}
        if changed:
            return get(store, batch_id)
        if result.get("turn"):
            for previous, turn in zip(wake["attempts"][:-1], result["previousTurns"], strict=True):
                confirm_failure(turn, previous)
    if deliver:
        if len(attempts) >= MAX_PROVIDER_ATTEMPTS:
            raise ValueError("provider attempt limit reached")
        if active:
            if (not active.get("submissionId") or result.get("submissionId") != active["submissionId"]
                or result.get("queued") or not retry_due(wake) or turn_has_side_effects(result.get("turn") or {})):
                raise ValueError("previous provider failure is no longer confirmed")
            confirm_failure(result.get("turn") or {}, active)
            if result["threadBusy"]:
                return snapshot
        elif not adapter.ready(thread):
            return snapshot
        verify_candidate(record["candidate"], record["worktree"])
    live = adapter.connection_facts()
    if deliver:
        with store.transaction():
            current = get(store, batch_id)
            if current != snapshot or current_checkpoint(store, task) != record:
                return current
            delivery_target(current, record, live, channel)
            if current["identity"].get("subscription"):
                from task_forest_coordination import recheck
                recheck(store, current, record)
                verify_candidate(record["candidate"], record["worktree"])
            message = new_intent(store, current, record, target)
            previous = snapshot["wake"]
            snapshot = current
    with store.transaction():
        batch = get(store, batch_id)
        try:
            unchanged = batch == snapshot and current_checkpoint(store, task) == record
            if unchanged:
                delivery_target(batch, record, live, channel)
        except (OSError, ValueError, KeyError, TypeError, psutil.Error):
            if not deliver:
                raise
            unchanged = False
        if not unchanged:
            if deliver:
                undo_unsent_intent(store, batch, snapshot, previous)
            return batch
        if batch["identity"].get("subscription"):
            from task_forest_coordination import recheck
            try:
                recheck(store, batch, record)
                verify_candidate(record["candidate"], record["worktree"])
            except Exception:
                if deliver:
                    undo_unsent_intent(store, batch, snapshot, previous)
                raise
        wake = batch["wake"]
        _, attempt = link_active_attempt(wake)
        turn_was_started = attempt.get("status") == "turn_started"
        if deliver:
            # From this point a lost response is ambiguous. Keep the committed intent.
            result = adapter.deliver(thread, wake["id"], message, client_user_message_id=attempt["clientUserMessageId"])
        if not result:
            return batch
        if result.get("threadId") != target["threadId"] or result.get("wakeId") != wake["id"]:
            raise ValueError("Codex delivery evidence identifies another wake or thread")
        if result.get("clientUserMessageId") != attempt["clientUserMessageId"]:
            raise ValueError("Codex client message identity changed")
        submission = result.get("submissionId") or attempt.get("submissionId")
        turn = result.get("turnId")
        if attempt.get("submissionId") and attempt["submissionId"] != submission:
            raise ValueError("Codex submission identity changed")
        if any((submission and prior.get("submissionId") == submission)
               or (turn and prior.get("turnId") == turn) for prior in wake["attempts"][:-1]):
            raise ValueError("Codex delivery reused an earlier attempt identity")
        if turn and not submission:
            raise ValueError("Codex turn has no reconciled native queue submission identity")
        if not submission and not turn:
            return batch
        if existing and existing != target:
            wake["previousRecipient"] = existing
            wake["recipient"] = target
        if attempt.get("legacy") and submission and turn:
            wake["lastSubmissionId"] = submission
        if submission and not attempt.get("submissionId"):
            attempt.update(submissionId=submission, status="delivered", deliveredAt=time.time())
            if not wake.get("submissionId"):
                wake.update(submissionId=submission)
            wake.update(lastSubmissionId=submission, deliveredAt=time.time())
            store.event("continuation_wake_delivered", batch["identity"]["taskId"],
                        wakeId=wake["id"], submissionId=submission, attempt=attempt["number"])
        if turn:
            if turn_was_started and attempt.get("turnId") != turn:
                raise ValueError("reconciled turn identity changed")
            turn_record = result.get("turn") or {}
            if turn_was_started:
                wake.pop("reconcileRequired", None)
                batch.pop("deliveryError", None)
                if turn_record.get("status") == "failed":
                    provider_recovery(store, batch, record, attempt, result)
                elif batch != snapshot:
                    save(store, batch)
                return batch
            attempt.update(turnId=turn, status="turn_started")
            wake.update(turnId=turn, turnStartedAt=time.time())
            if turn_record.get("status") == "failed":
                provider_recovery(store, batch, record, attempt, result)
                return batch
            wake["status"] = "turn_started"
            store.event("continuation_wake_turn_started", batch["identity"]["taskId"],
                        wakeId=wake["id"], submissionId=submission, turnId=turn,
                        attempt=attempt["number"])
        elif not turn_was_started:
            wake["status"] = "delivered"
        batch.pop("deliveryError", None)
        save(store, batch)
        return batch


def reconcile_batches(store, settle_dependents):
    if not store.db.execute("SELECT 1 FROM sqlite_master WHERE name='continuation_batches'").fetchone():
        return
    unsettled = [row[0] for row in store.db.execute(
        "SELECT id FROM continuation_batches WHERE json_extract(data,'$.wake') IS NULL ORDER BY id")]
    for batch_id in unsettled:
        try:
            evaluate(store, batch_id, settle_dependents)
        except (KeyError, OSError, ValueError, TypeError, subprocess.SubprocessError):
            # An invalidated checkpoint or transfer stays visible for the owning session.
            continue


def bind_delivery(store, batch_id, session, epoch, channel):
    """Register the owning server of a sealed batch without storing its token."""
    with store.transaction():
        batch = get(store, batch_id)
        record = current_checkpoint(store, batch["identity"]["taskId"], session, epoch)
        if batch["identity"].get("subscription"):
            from task_forest_coordination import check_owner
            check_owner(batch, record)
        execution = record.get("execution") or {}
        if (record["batch"] != batch_id or record["candidate"] != batch["identity"]["candidate"]
            or execution.get("mode") != "headless-managed"
            or set(channel) != {"pid", "createdAt", "serverIdentity", "endpoint", "tokenFile"}
            or type(channel["pid"]) is not int or type(channel["createdAt"]) not in {int, float}
            or channel["serverIdentity"] != f"ws/{channel['pid']}/{channel['createdAt']}"
            or channel["serverIdentity"] != execution["serverIdentity"]):
            raise ValueError("delivery channel does not bind the current owning App Server")
        registration = {**channel, "sessionId": session, "epoch": epoch, "threadId": execution["threadId"]}
        if batch.get("deliveryChannel") == registration:
            return batch
        existing = batch.get("deliveryChannel")
        wake = batch.get("wake") or {}
        previous_recipient = wake.get("recipient") or {}
        same_owner = existing and (existing["sessionId"], existing["epoch"]) == (session, epoch)
        if same_owner or (previous_recipient and not can_reconcile_handoff(wake, record, registration)):
            raise ValueError("an existing owning-server registration requires reconciliation")
        batch["deliveryChannel"] = registration
        save(store, batch)
        store.event("continuation_delivery_bound", record["taskId"], batchId=batch_id, epoch=epoch)
        return batch


def dispatch_wakes(store):
    from codex_wake_adapter import deliver_on_loopback

    if not store.db.execute("SELECT 1 FROM sqlite_master WHERE name='continuation_batches'").fetchone():
        return
    rows = store.db.execute("""SELECT data FROM continuation_batches
        WHERE json_extract(data,'$.wake.status') IN ('pending','delivered','turn_started')
          AND json_type(data,'$.deliveryChannel')='object' ORDER BY id""").fetchall()
    for (data,) in rows:
        batch = json.loads(data)
        channel = batch["deliveryChannel"]
        try:
            record = current_checkpoint(store, batch["identity"]["taskId"], channel["sessionId"], channel["epoch"])
            if (record["batch"] != batch["id"] or not record["execution"]
                or record["execution"]["threadId"] != channel["threadId"]):
                raise ValueError("owning thread no longer matches delivery registration")
            deliver_on_loopback(store, batch["id"], record["execution"], channel)
        except (OSError, ValueError, KeyError, TypeError, psutil.Error, subprocess.SubprocessError) as error:
            record_delivery_error(store, batch, error)
