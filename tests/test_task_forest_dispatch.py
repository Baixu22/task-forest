"""Regression tests for the plan metadata on the existing scheduler's outputs."""

from copy import deepcopy
from datetime import datetime, timezone
from types import SimpleNamespace
import sqlite3
import unittest
from unittest.mock import patch

import task_forest_dispatch as dispatch


class PlanDispatchTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(':memory:')
        self.addCleanup(self.db.close)
        self.db.execute('CREATE TABLE orchestration_v2_projection_messages '
                        '(message_id TEXT, run_id TEXT, thread_id TEXT, role TEXT)')
        self.claim = dict(id='TF-1', session_id='session', worktree='tree', branch='branch', epoch=2,
                          claimed_at='2026-12-13T00:00:01Z', lease_expires_at='2099-01-01T00:00:00Z')
        self.node = dict(id='TF-1', claim=self.claim.copy(), claim_epoch=2, progress=85)
        self.thread = dict(threadId='one', thread={}, nativeSession='session', runId='run', busy=True,
                           ownRunActive=True, status='running')
        self.queue = dict(fresh=True, jobs=[], monitor=dict(alive=True))
        self.threads = {'one': self.thread}
        self.data = (dict(monitorFresh=True), [self.claim], [], [self.node], self.queue, '', self.threads, ())
        self.sv = SimpleNamespace(worktree_key=str.lower, git_worktree_identity=lambda path: ('tree', 'branch'),
                                  PENDING_JOBS={'queued', 'running'}, WORKSPACE='workspace')

    def row(self, paused=(), transfers=()):
        return dispatch.coverage(self.data, self.sv, self.db, paused, transfers)['rows'][0]

    def test_notifications_cover_busy_and_waiting_owners_without_reserving_work(self):
        self.queue['jobs'].append(dict(taskId='TF-1', status='queued'))
        before = deepcopy(self.data)
        row = self.row()
        self.assertEqual((row['action'], row['mode'], row['progress']), ('notify', 'steer', 85))
        self.assertEqual(before, self.data)
        self.thread.update(busy=False, status='completed')
        self.assertEqual(self.row()['mode'], 'auto')
        self.queue['jobs'][0]['completionIntent'] = {'proposalId': 'p'}
        self.assertEqual(self.row()['action'], 'completion_pending')

    def test_exact_message_receipt_deduplicates_until_handoff(self):
        request = self.row()['clientRequestId']
        insert = 'INSERT INTO orchestration_v2_projection_messages VALUES (?,?,?,?)'
        message = 'message:controller:thread-send:' + request
        self.db.execute(insert, (message, 'run', 'another', 'user'))
        self.assertEqual(self.row()['action'], 'notify')
        self.db.execute(insert, (message, 'run', 'one', 'user'))
        self.claim.update(heartbeat_at='later')
        self.thread['runId'] = 'next'
        row = self.row()
        self.assertEqual(row['action'], 'awaiting_plan')
        self.assertNotIn('mode', row)
        self.thread.update(busy=False, status='failed')
        self.assertEqual(self.row()['action'], 'reconcile_delivery')
        self.claim['epoch'] = 3
        self.assertEqual(self.row()['action'], 'snapshot_changed')
        self.node.update(claim_epoch=3, claim=self.claim.copy())
        self.assertNotEqual(request, self.row()['clientRequestId'])

    def test_replacement_owner_must_adopt(self):
        self.node['delivery_plan'] = dict(owner=dispatch.binding(self.claim), cursor=0,
                                          steps=[dict(stage='自检')], revision=7)
        row = self.row()
        self.assertEqual((row['action'], row['stage'], row['revision']), ('recorded', '自检', 7))
        self.node['delivery_plan']['owner']['claimed_at'] = 'previous'
        row = self.row()
        self.assertEqual((row['status'], row['stage']), ('adopt', None))
        self.assertIn('--adopt', row['instruction'])

    def test_pauses_transfers_and_stale_metadata(self):
        self.assertEqual(self.row(paused={'TF-1'})['action'], 'paused')
        self.assertEqual(self.row(transfers={'TF-1'})['action'], 'transfer_pending')
        self.node['summary'] = '【用户暂缓】'
        self.assertEqual(self.row()['action'], 'paused')
        self.node['summary'] = ''
        self.queue['fresh'] = False
        self.assertEqual(self.row()['action'], 'recheck_snapshot')
        self.claim['lease_expires_at'] = '2000-01-01T00:00:00Z'
        self.assertEqual(self.row()['action'], 'expired')
        self.claim['expired'] = True
        self.assertFalse(dispatch.coverage(self.data, self.sv, self.db, (), ())['rows'])

    def test_child_busy_or_unverified_owner_is_never_sent_a_new_turn(self):
        self.threads['duplicate'] = self.thread.copy()
        self.assertEqual(self.row()['action'], 'owner_unverified')
        del self.threads['duplicate']
        self.thread['thread'] = dict(lineage=dict(parentThreadId='parent'))
        self.assertEqual(self.row()['action'], 'via_parent')
        self.thread['thread'] = dict(worktreePath='another')
        self.assertEqual(self.row()['action'], 'thread_tree_conflict')
        self.thread.update(thread={}, status='waiting')
        self.assertEqual(self.row()['action'], 'busy')
        self.sv.git_worktree_identity = lambda path: None
        self.assertEqual(self.row()['action'], 'git_mismatch')

    def test_reservations_keep_identity_and_instructions_for_retry(self):
        for action in ['start', 'resume', 'failover', 'launch_retry']:
            result = dict(result='permitted', action=action, taskId='TF-1', clientRequestId='original')
            dispatch.attach(result, self.data, self.sv, None)
            self.assertEqual('original', result['clientRequestId'])
            self.assertIn('--file', result['deliveryPlan']['instruction'])
            self.assertEqual(result['deliveryPlan']['claimEpoch'], 2)
        stopped = {'result': 'stop'}
        dispatch.attach(stopped, self.data, self.sv, None)
        self.assertEqual(stopped, {'result': 'stop'})

    def test_recovery_queue_groups_waiters_behind_a_shared_blocker(self):
        now = datetime(2026, 12, 14, tzinfo=timezone.utc)
        jobs = []
        nodes = []
        for number in (1, 2):
            task = f'TF-{number}'
            claim = dict(session_id='old-owner', worktree='tree', branch='branch', epoch=1,
                         claimed_at='2026-12-12T00:00:00Z', lease_expires_at='2026-12-13T00:00:00Z')
            nodes.append(dict(id=task, status='in_progress', claim=claim, claim_epoch=1))
            jobs.append(dict(id=f'job-{number}', taskId=task, status='queued', threadId='old-owner',
                claimWorktree='tree', claimEpoch=1,
                waitReasons=[{'code': 'claim_expired', 'taskId': task},
                             {'code': 'heavy_slot', 'activeJobs': ['blocked-job']}]))
        data = (dict(monitorFresh=True), [], [], nodes,
                dict(fresh=True, monitor=dict(alive=True), jobs=jobs), '', {}, ())

        result = dispatch.recovery_queue(data, now=now)

        self.assertEqual(result['status'], 'ready')
        self.assertEqual(result['counts']['queuedJobs'], 2)
        self.assertEqual(result['counts']['queuedTasksWithClaimMismatch'], 2)
        heavy = next(group for group in result['waitGroups'] if group['reasonCode'] == 'heavy_slot')
        self.assertEqual(heavy['blockerJobIds'], ['blocked-job'])
        self.assertEqual(heavy['taskIds'], ['TF-1', 'TF-2'])
        self.assertEqual(heavy['claimMismatchCount'], 2)

    def test_recovery_queue_preserves_inflight_identity_and_surfaces_reconciliation(self):
        current = self.claim.copy()
        current.update(session_id='new-owner', epoch=2, claimed_at='2026-12-14T00:00:00Z')
        node = dict(id='TF-1', title='handoff', status='blocked', summary='resource wait',
                    claim=current.copy(), claim_epoch=2)
        queue = dict(fresh=True, monitor=dict(alive=True), jobs=[
            dict(id='failed-job', taskId='TF-2', status='attention', threadId='worker', claimEpoch=1,
                 attentionReason='supervisor_exited_without_receipt', receiptPath='/tmp/failed.json'),
            dict(id='running-job', taskId='TF-1', status='running', threadId='old-owner', claimEpoch=1,
                 recipientSessionId='new-owner', recipientClaimEpoch=2, claimWorktree='tree',
                 recipientClaimWorktree='tree')])
        data = (dict(monitorFresh=True), [], [], [node], queue, '', {}, ())
        transfers = [{'request': {'taskId': 'TF-1', 'operationId': 'transfer-1',
                                  'old': ['old-owner', 'tree', 1], 'new': ['new-owner', 'tree', 2]}}]
        continuation = {'taskId': 'TF-1', 'sessionId': 'old-owner', 'worktree': 'tree', 'epoch': 1,
                        'cursor': 4, 'nextAction': 'consume receipt', 'pendingGates': ['review'],
                        'paused': True, 'unconsumedReceipts': [{'jobId': 'running-job', 'status': 'completed'}]}

        result = dispatch.recovery_queue(data, transfers, [continuation], now=datetime(2026, 12, 14, tzinfo=timezone.utc))

        self.assertEqual(result['counts']['pendingTransfers'], 1)
        self.assertEqual(result['counts']['attentionJobs'], 1)
        self.assertEqual(result['counts']['failedRunSettlements'], 1)
        self.assertEqual(result['counts']['inFlightIdentityPreserved'], 1)
        self.assertEqual(result['counts']['blockedTasks'], 1)
        self.assertEqual(result['counts']['checkpointsRequiringReconciliation'], 1)
        running = next(item for item in result['items'] if item['kind'] == 'in_flight_job')
        self.assertEqual(running['execution']['sessionId'], 'old-owner')
        self.assertEqual(running['recipient']['sessionId'], 'new-owner')
        checkpoint = next(item for item in result['items'] if item['kind'] == 'continuation_checkpoint')
        self.assertIn('checkpoint_owner_mismatch', checkpoint['reasons'])
        self.assertEqual(checkpoint['action'], 'reconcile_checkpoint_before_resume')
        self.assertEqual(result['continuations'], [])

    def test_current_automatic_record_is_visible_without_requesting_recovery(self):
        record = dict(taskId='TF-1', sessionId='session', worktree='tree', epoch=2, automatic=True,
                      nextAction='review', completedSteps=['develop'], remainingSteps=['review'], cursor=12)
        result = dispatch.recovery_queue(self.data, continuations=[record])
        self.assertEqual(result['items'], [])
        current = result['continuations'][0]
        self.assertTrue(current['automatic'])
        self.assertEqual(current['completedSteps'], ['develop'])
        self.assertEqual(current['nextAction'], 'review')
        self.assertEqual(current['cursor'], 12)
        changed = dict(record, unconsumedReceipts=[{'jobId': 'one', 'status': 'failed'}])
        self.assertEqual(dispatch.recovery_queue(self.data, continuations=[changed])['items'][0]['action'],
                         'consume_verified_receipts')

    def test_supervisor_evidence_never_inherits_a_changed_claim(self):
        self.sv.T3 = None
        self.node['claim']['epoch'] = 3
        before = deepcopy(self.data)
        proof = dispatch.work_evidence(self.data, self.sv)
        self.assertEqual(proof['byStatus'], {'unknown': 1})
        self.assertIsNone(proof['rows'][0]['started'])
        self.assertEqual(proof['rows'][0]['reason'], 'snapshot_changed')
        self.assertEqual(self.data, before)

    def test_stale_recovery_sources_do_not_publish_actions(self):
        stale = (dict(monitorFresh=False), [], [], [self.node], self.queue, '', self.threads, ())

        result = dispatch.recovery_queue(stale)

        self.assertEqual(result['status'], 'stale')
        self.assertFalse(result['available'])
        self.assertEqual(result['items'], [])
        self.assertEqual(result['actionOrder'], [])

    def test_recovery_queue_is_attached_when_dispatch_has_no_candidates(self):
        output = {'result': 'no_candidates', 'candidates': []}
        recovery = {'status': 'ready', 'counts': {'attentionJobs': 1}}
        with patch.object(dispatch, 'load_recovery_queue', return_value=recovery):
            dispatch.attach(output, self.data, self.sv, self.db)

        self.assertEqual(output['candidates'], [])
        self.assertEqual(output['recoveryQueue'], recovery)


if __name__ == '__main__':
    unittest.main()
