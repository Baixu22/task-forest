"""Attach claim-scoped planning instructions to supervisor decisions without reserving work."""

from collections import Counter
from contextlib import closing
from datetime import datetime, timezone
import os
from pathlib import Path
import re
import sqlite3

from claim_continuity import pending
from task_forest_plan import binding, current
from task_forest_workflow import connection, route_for


def lease_live(claim, now):
    try:
        value = claim.get('lease_expires_at')
        expires = datetime.fromisoformat(value.replace('Z', '+00:00')) if isinstance(value, str) else None
        return bool(expires and expires.tzinfo and expires > now)
    except ValueError:
        return False


def path_key(value):
    return os.path.normcase(os.path.normpath(value)) if isinstance(value, str) and value else None


def requirement(task, node, claim):
    plan = node.get('delivery_plan') or {}
    recorded = bool(plan and claim and plan.get('owner') == binding(claim))
    status = 'recorded' if recorded else 'adopt' if plan else 'missing'
    command = {'recorded': '按已有计划推进', 'adopt': '核实原计划后用 --adopt 接续',
               'missing': '用 --file 登记真实目标、阶段权重和完成条件、Harness、资源预算'}[status]
    try:
        step = current(plan) if recorded else None
    except (KeyError, TypeError, IndexError):
        status, command, step = 'invalid', '先核对计划结构，再按原记录修订', None
    return {'status': status, 'revision': plan.get('revision'), 'claimEpoch': (claim or {}).get('epoch'),
            'stage': step['stage'] if step else None, 'progress': node.get('progress'),
            'instruction': f'领取后先用 task_forest.py {task} --json 核对当前会话、工作树和认领。'
            f'用 task_forest.py plan {task} --worktree <认领路径> 持久化计划，{command}。'
            '认领变化后重新回读，已有计划换人用 --adopt。带当前 --revision 和适用的 --claim-epoch。'
            '按证据补齐已有进度，每阶段用 --advance 提交依据，独立验收用 --review。回读节点确认。'}


def request_id(task, claim):
    # Heartbeats and new runs within one lease do not create new reminders.
    stamp = re.sub(r'\D', '', claim['claimed_at'])
    return f"tfplan-{task}-{claim['session_id']}-{claim.get('epoch') or 0}-{stamp}"


def target(row, claim, threads, supervisor, messages):
    session = claim.get('session_id')
    path, branch = claim.get('worktree'), claim.get('branch')
    if not (session and path and branch and claim.get('claimed_at')):
        return 'incomplete_claim'
    matches = [state for state in threads.values() if state.get('nativeSession') == session]
    if len(matches) != 1:
        return 'owner_unverified'
    state = matches[0]
    thread = state['thread']
    thread_id = state['threadId']
    row.update(threadId=thread_id, runId=state.get('runId'))
    parent = (thread.get('lineage') or {}).get('parentThreadId')
    if parent or thread.get('delegatedFrom'):
        row['parentThreadId'] = parent
        return 'via_parent'
    if thread.get('snoozedAt') or thread.get('settledAt'):
        return 'thread_paused'
    key = supervisor.worktree_key
    if thread.get('worktreePath') and (key(thread['worktreePath']) != key(path) or thread.get('branch') != branch):
        return 'thread_tree_conflict'
    if supervisor.git_worktree_identity(path) != (key(path), branch):
        return 'git_mismatch'
    request = request_id(row['taskId'], claim)
    suffix = ':thread-send:' + request
    receipt = messages.execute('SELECT message_id,run_id FROM orchestration_v2_projection_messages '
                               "WHERE thread_id=? AND role='user' AND substr(message_id, -length(?))=? LIMIT 1",
                               (thread_id, suffix, suffix)).fetchone()
    if receipt:
        row.update(messageId=receipt[0], notifiedRunId=receipt[1])
        return 'awaiting_plan' if state.get('busy') else 'reconcile_delivery'
    if state.get('busy'):
        if state.get('status') != 'running' or not state.get('ownRunActive'):
            return 'busy'
        mode = 'steer'
    elif state.get('status') in ('completed', 'idle', 'failed', 'interrupted', 'cancelled'):
        mode = 'auto'
    else:
        return 'check_run'
    row.update(mode=mode, clientRequestId=request)
    return 'notify'


def check_owner(row, node, claim, threads, supervisor, messages, paused, closing_tasks, transfers, fresh):
    task = row['taskId']
    if not node or binding(node.get('claim') or {}) != binding(claim) or node.get('claim_epoch') != claim.get('epoch'):
        return 'snapshot_changed'
    if task in transfers:
        return 'transfer_pending'
    lease = datetime.fromisoformat(claim['lease_expires_at'].replace('Z', '+00:00'))
    if lease <= datetime.now(timezone.utc):
        return 'expired'
    if row['status'] in ('recorded', 'invalid'):
        return row['status']
    if task in paused or '【用户暂缓】' in (node.get('summary') or '') or (
            node.get('acceptance_deferral') or {}).get('status') == 'deferred':
        return 'paused'
    if task in closing_tasks:
        return 'completion_pending'
    if not fresh:
        return 'recheck_snapshot'
    return target(row, claim, threads, supervisor, messages)


def coverage(snapshot, supervisor, messages, paused, transfers):
    work, claims, _, nodes, queue, *_ = snapshot
    threads = snapshot[6]
    by_id = {n['id']: n for n in nodes}
    closing_tasks = {j.get('taskId') for j in queue['jobs'] if j.get('completionIntent')
                     and j.get('status') in supervisor.PENDING_JOBS}
    fresh = work.get('monitorFresh') and queue.get('fresh') and queue['monitor']['alive']
    rows = []
    for claim in claims:
        if claim.get('expired'):
            continue
        task = claim['id']
        node = by_id.get(task, {})
        row = dict(taskId=task, owner=binding(claim))
        try:
            row.update(requirement(task, node, claim))
            action = check_owner(row, node, claim, threads, supervisor, messages, paused, closing_tasks, transfers, fresh)
        except (ValueError, TypeError, KeyError, IndexError, AttributeError):
            action = 'check_metadata'
        row['action'] = action
        if action != 'notify':
            row.pop('instruction', None)
        rows.append(row)
    counts = Counter(r['action'] for r in rows)
    return {'claimed': len(rows), 'recorded': counts['recorded'], 'pending': len(rows) - counts['recorded'],
            'byAction': dict(counts), 'rows': rows}


def recovery_queue(snapshot, transfers=(), continuations=(), now=None):
    """Project durable handoffs and resource blockers for the supervisor's next action."""
    work, _, _, nodes, queue, *_ = snapshot
    now = now or datetime.now(timezone.utc)
    monitor = queue.get('monitor') or {}
    fresh = (work.get('monitorFresh') is True and queue.get('fresh') is True
             and monitor.get('alive') is True)
    counts = {'pendingTransfers': 0, 'attentionJobs': 0, 'failedRunSettlements': 0,
              'queuedJobs': 0, 'queuedTasksWithClaimMismatch': 0,
              'inFlightIdentityPreserved': 0, 'blockedTasks': 0,
              'checkpointsRequiringReconciliation': 0}
    result = {'schemaVersion': 1, 'status': 'ready' if fresh else 'stale', 'available': fresh,
              'observedAt': queue.get('observedAtISO') or queue.get('observedAt'),
              'counts': counts, 'items': [], 'waitGroups': [], 'continuations': [],
              'actionOrder': ['核验 attention 作业及资源回收', '完成待对账的认领交接',
                              '处理旧认领下的排队作业', '消费已核验回执并恢复检查点', '再派发新节点']}
    if not fresh:
        result['reason'] = 'resource_or_task_forest_snapshot_stale'
        result['actionOrder'] = []
        return result

    by_id = {node.get('id'): node for node in nodes if node.get('id')}
    transfer_tasks = set()
    for transfer in transfers:
        request = transfer.get('request') if isinstance(transfer, dict) else None
        if not isinstance(request, dict):
            request = transfer if isinstance(transfer, dict) else {}
        task = request.get('taskId')
        if task:
            transfer_tasks.add(task)
        result['items'].append({'kind': 'claim_transfer', 'taskId': task,
            'operationId': request.get('operationId'), 'oldOwner': request.get('old'),
            'newOwner': request.get('new'), 'action': 'reconcile_claim_transfer'})
    counts['pendingTransfers'] = len(result['items'])

    queued = []
    mismatches = {}
    group_map = {}
    for job in queue.get('jobs') or []:
        if not isinstance(job, dict):
            continue
        status = job.get('status')
        task = job.get('taskId')
        job_id = job.get('id')
        if status == 'attention':
            reason = job.get('attentionReason')
            failed_run = reason == 'supervisor_exited_without_receipt'
            result['items'].append({'kind': 'attention_job', 'taskId': task, 'jobId': job_id,
                'reason': reason, 'settlementError': job.get('settlementError'),
                'executionSessionId': job.get('executionSessionId') or job.get('threadId'),
                'executionClaimEpoch': job.get('executionClaimEpoch', job.get('claimEpoch')),
                'receiptPath': job.get('receiptPath'),
                'action': 'verify_failure_receipt_and_resource_reclamation' if failed_run
                          else 'reconcile_attention_evidence'})
            counts['attentionJobs'] += 1
            counts['failedRunSettlements'] += int(failed_run)
        if status == 'queued':
            queued.append(job)
        if status == 'running':
            execution_session = job.get('executionSessionId') or job.get('threadId')
            recipient_session = job.get('recipientSessionId') or job.get('threadId')
            execution_epoch = job.get('executionClaimEpoch', job.get('claimEpoch'))
            recipient_epoch = job.get('recipientClaimEpoch', job.get('claimEpoch'))
            if execution_session != recipient_session or execution_epoch != recipient_epoch:
                result['items'].append({'kind': 'in_flight_job', 'taskId': task, 'jobId': job_id,
                    'execution': {'sessionId': execution_session, 'claimEpoch': execution_epoch,
                                  'worktree': job.get('claimWorktree') or job.get('cwd')},
                    'recipient': {'sessionId': recipient_session, 'claimEpoch': recipient_epoch,
                                  'worktree': job.get('recipientClaimWorktree') or job.get('claimWorktree') or job.get('cwd')},
                    'action': 'preserve_execution_identity_and_route_result_to_recipient'})
                counts['inFlightIdentityPreserved'] += 1

    counts['queuedJobs'] = len(queued)
    for job in queued:
        task = job.get('taskId')
        if not task:
            continue
        node = by_id.get(task) or {}
        claim = node.get('claim') or {}
        issues = []
        if not claim:
            issues.append('claim_missing')
        else:
            if not lease_live(claim, now):
                issues.append('claim_expired')
            if node.get('claim_epoch') is not None and claim.get('epoch') != node.get('claim_epoch'):
                issues.append('forest_claim_epoch_mismatch')
            recipient = job.get('recipientSessionId') or job.get('threadId')
            if recipient != claim.get('session_id'):
                issues.append('claim_owner_mismatch')
            recipient_tree = job.get('recipientClaimWorktree') or job.get('claimWorktree') or job.get('cwd')
            if path_key(recipient_tree) != path_key(claim.get('worktree')):
                issues.append('claim_worktree_mismatch')
            recipient_epoch = job.get('recipientClaimEpoch', job.get('claimEpoch'))
            if recipient_epoch != claim.get('epoch'):
                issues.append('claim_epoch_mismatch')
        if issues:
            mismatches[job.get('id')] = issues

        reasons = [reason for reason in (job.get('waitReasons') or [])
                   if isinstance(reason, dict) and isinstance(reason.get('code'), str)]
        reason_codes = {reason['code'] for reason in reasons}
        for reason in reasons:
            code = reason['code']
            blockers = ()
            reason_details = {}
            if code == 'heavy_slot':
                blockers = tuple(sorted(reason.get('activeJobs') or []))
            if code == 'dependency_unfinished':
                blockers = (reason['jobId'],) if isinstance(reason.get('jobId'), str) else ()
                reason_details['dependencyStatus'] = reason.get('status')
            elif code in {'physical_memory', 'commit_headroom', 'disk_space', 'cpu_overload'}:
                reason_details = {field: reason[field] for field in ('volume', 'availableMiB', 'requiredMiB')
                                  if field in reason}
            details_key = tuple((field, repr(value)) for field, value in sorted(reason_details.items()))
            key = (code, blockers, details_key)
            group = group_map.setdefault(key, {'reasonCode': code, 'blockerJobIds': list(blockers),
                'reasonDetails': reason_details,
                'jobIds': set(), 'taskIds': set(), 'claimMismatchCodes': set(), 'claimMismatchJobs': set()})
            job_id = job.get('id')
            if job_id:
                group['jobIds'].add(job_id)
            group['taskIds'].add(task)
            if issues:
                group['claimMismatchCodes'].update(issues)
                if job.get('id'):
                    group['claimMismatchJobs'].add(job['id'])
        for code in issues:
            if code in reason_codes:
                continue
            key = (code, (), ())
            group = group_map.setdefault(key, {'reasonCode': code, 'blockerJobIds': [], 'reasonDetails': {},
                'jobIds': set(), 'taskIds': set(), 'claimMismatchCodes': set(), 'claimMismatchJobs': set()})
            if job.get('id'):
                group['jobIds'].add(job['id'])
                group['claimMismatchJobs'].add(job['id'])
            group['taskIds'].add(task)
            group['claimMismatchCodes'].add(code)

    counts['queuedTasksWithClaimMismatch'] = len({job.get('taskId') for job in queued
        if job.get('id') in mismatches and job.get('taskId')})
    for group in group_map.values():
        group['jobIds'] = sorted(group['jobIds'])
        group['taskIds'] = sorted(group['taskIds'])
        group['claimMismatchCodes'] = sorted(group['claimMismatchCodes'])
        group['claimMismatchJobs'] = sorted(group['claimMismatchJobs'])
        group.update(count=len(group['jobIds']) or len(group['taskIds']),
                     claimMismatchCount=len(group['claimMismatchJobs']),
                     action=('reconcile_blocking_job_before_new_admission' if group['reasonCode'] == 'heavy_slot'
                             else 'verify_claim_then_reassign_or_supersede' if group['reasonCode'].startswith('claim_')
                                  or group['reasonCode'] == 'forest_claim_epoch_mismatch'
                             else 'settle_dependency_or_wait' if group['reasonCode'] == 'dependency_unfinished'
                             else 'resolve_wait_reason'))
        result['waitGroups'].append(group)
    result['waitGroups'].sort(key=lambda group: (-group['count'], group['reasonCode'], group['blockerJobIds']))

    for task, node in by_id.items():
        if node.get('status') == 'blocked':
            plan = node.get('delivery_plan') or {}
            result['items'].append({'kind': 'blocked_task', 'taskId': task, 'title': node.get('title'),
                'blocker': plan.get('blocker') or node.get('blocker') or node.get('summary'),
                'action': 'verify_blocker_and_existing_jobs_before_resume_or_reassignment'})
            counts['blockedTasks'] += 1

    for record in continuations:
        if not isinstance(record, dict) or not record.get('taskId'):
            continue
        task = record['taskId']
        node = by_id.get(task) or {}
        claim = node.get('claim') or {}
        claim_matches = (bool(claim) and record.get('sessionId') == claim.get('session_id')
                         and path_key(record.get('worktree')) == path_key(claim.get('worktree'))
                         and record.get('epoch') == claim.get('epoch')
                         and (node.get('claim_epoch') is None or node.get('claim_epoch') == claim.get('epoch'))
                         and lease_live(claim, now))
        # A normal, current checkpoint is useful even when there is no recovery action.
        if claim_matches and task not in transfer_tasks:
            result['continuations'].append({key: record.get(key) for key in (
                'taskId', 'sessionId', 'epoch', 'automatic', 'revision', 'planRevision', 'cursor',
                'completedSteps', 'remainingSteps', 'pendingGates', 'nextAction', 'planNextAction',
                'paused', 'blocker', 'needsAdoption', 'activeJobs', 'updatedAt')})
        reasons = []
        if task in transfer_tasks:
            reasons.append('claim_transfer_pending')
        if not claim_matches:
            reasons.append('checkpoint_owner_mismatch')
        if record.get('needsAdoption'):
            reasons.append('plan_adoption_required')
        if record.get('paused'):
            reasons.append('explicit_pause')
        receipts = record.get('unconsumedReceipts') or []
        if receipts:
            reasons.append('unconsumed_receipts')
        if not reasons:
            continue
        result['items'].append({'kind': 'continuation_checkpoint', 'taskId': task,
            'sessionId': record.get('sessionId'), 'claimEpoch': record.get('epoch'),
            'automatic': bool(record.get('automatic')), 'revision': record.get('revision'),
            'cursor': record.get('cursor'), 'nextAction': record.get('nextAction'),
            'pendingGates': record.get('pendingGates') or [], 'paused': bool(record.get('paused')),
            'unconsumedReceipts': [{'jobId': receipt.get('jobId'), 'status': receipt.get('status')}
                                   for receipt in receipts if isinstance(receipt, dict)],
            'reasons': reasons,
            'action': ('consume_verified_receipts' if reasons == ['unconsumed_receipts']
                       else 'reconcile_checkpoint_before_resume')})
        counts['checkpointsRequiringReconciliation'] += 1
    return result


def load_recovery_queue(snapshot, supervisor):
    work, _, _, _, queue, *_ = snapshot
    if not (work.get('monitorFresh') is True and queue.get('fresh') is True
            and (queue.get('monitor') or {}).get('alive') is True):
        return recovery_queue(snapshot)
    route = route_for(supervisor.WORKSPACE)
    if not route:
        result = recovery_queue(snapshot)
        result.update(status='unavailable', available=False, reason='resource_queue_route_missing', actionOrder=[])
        return result
    try:
        from claim_continuity import checkpoints, pending
        from continuation_checkpoint import summaries
        with closing(connection(route['state'])) as db:
            db.execute('BEGIN')
            transfers = pending(db)
            records = checkpoints(db)
            continuations = summaries(db, records)
        return recovery_queue(snapshot, transfers, continuations)
    except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as error:
        result = recovery_queue(snapshot)
        result.update(status='unavailable', available=False, reason=type(error).__name__, actionOrder=[])
        return result


def work_evidence(snapshot, supervisor, now=None):
    """Keep claim-scoped evidence separate from plan coverage and scheduling decisions."""
    from task_forest_activity import project_claims
    now = now or datetime.now(timezone.utc)
    nodes = {n['id']: n for n in snapshot[3]}
    owners, facts, rows = {}, {}, []
    for claim in snapshot[1]:
        task = claim['id']
        if claim.get('expired') or not lease_live(claim, now):
            continue
        node = nodes.get(task) or {}
        if binding(node.get('claim') or {}) == binding(claim) and claim.get('session_id'):
            owners[task] = claim['session_id']
            facts[task] = {'blockedBy': []}
        else:
            facts[task] = {'reason': 'snapshot_changed', 'evidence': {'status': 'unknown', 'started': None}}
    result = project_claims(Path(supervisor.WORKSPACE), nodes, facts, owners, now, t3=supervisor.T3)
    for task, fact in facts.items():
        rows.append({'taskId': task, 'reason': fact.get('reason'), **fact['evidence']})
    return {'observedAt': result['observedAt'], 'warnings': result['warnings'], 'rows': rows,
            'byStatus': dict(Counter(row['status'] for row in rows))}


def attach(output, snapshot, supervisor, ledger):
    """Run after the supervisor's existing arbitration, for plan and successful reserve only."""
    if output.get('result') == 'permitted' or output.get('candidates'):
        claims = {c['id']: c for c in snapshot[1] if not c.get('expired')}
        nodes = {n['id']: n for n in snapshot[3]}
        for item in [output] if output.get('result') == 'permitted' else output['candidates']:
            task = item['taskId']
            item['deliveryPlan'] = requirement(task, nodes[task], claims.get(task))
    if 'candidates' not in output:
        return
    output['recoveryQueue'] = load_recovery_queue(snapshot, supervisor)
    try:
        output['workEvidence'] = work_evidence(snapshot, supervisor)
    except (sqlite3.Error, OSError, ValueError, TypeError, KeyError, AttributeError) as error:
        output['workEvidence'] = {'error': type(error).__name__, 'rows': []}
    try:
        paused = {r[0] for r in ledger.execute('SELECT task FROM explicit_pauses WHERE workspace=? '
                                               'AND cleared_at IS NULL', (str(supervisor.WORKSPACE),))}
        route = route_for(supervisor.WORKSPACE)
        if not route:
            raise ValueError('resource_queue_route_missing')
        with closing(connection(route['state'])) as db:
            transfers = {r['request']['taskId'] for r in pending(db)}
        with closing(sqlite3.connect(supervisor.T3.as_uri() + '?mode=ro', uri=True, timeout=1)) as messages:
            output['planCoverage'] = coverage(snapshot, supervisor, messages, paused, transfers)
    except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as error:
        output['planCoverage'] = {'error': type(error).__name__, 'rows': []}
