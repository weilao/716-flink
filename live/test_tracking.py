"""Run-scoped projection checks for sampled video and public ship identities."""
import unittest
import threading

from gateway import Situation
from preview_projection import Preview


class TrackingPreviewTest(unittest.TestCase):
    def setUp(self):
        self.preview = Preview(dict(scenarioId='demo', runId='run'))

    def test_live_loss_follows_the_sampled_detector_coast_window(self):
        self.preview = Preview(dict(scenarioId='demo',runId='run',mediaMode='live',bounded=False))
        self.frame(1, 'ok', measured=True)
        self.assertEqual(self.frame(23, 'skipped', active=False)['lostShips'], [])
        self.assertEqual(self.frame(24, 'skipped', active=False)['lostShips'], ['船 #1'])

    def frame(self, index, status, *, measured=False, missed=0, number=1,
              phase='CONFIRMED', expire=False, track_id='track/43', active=True,
              root='entity/71', last_vision=None, last_radar=None):
        stamp = index * 40_000
        track = dict(targetId=track_id, canonicalEntityId=root, eventTimeUs=stamp,
                     lastVisionUs=last_vision, lastRadarUs=last_radar,
                     missedFrames=missed, operatorNumber=number, trackPhase=phase)
        box = dict(box=dict(x1=10, y1=20, x2=50, y2=70), validUntilUs=stamp-int(expire))
        snap = dict(snapshotTimeUs=stamp, coverage=dict(vision=dict(usable=measured)),
                    measuredBox=box if measured else None, predictedBox=box)
        row = dict(scenarioId='demo', runId='run', frameRef='a'*64+'.jpg',
                   clipId='test', frameIndex=index, eventTimeUs=stamp, detectionStatus=status,
                   tracks=[dict(track=track, snapshot=snap)] if active else [])
        return self.preview.frame(row)[0]['frame']

    def test_sampled_frames_do_not_mask_or_cause_real_misses(self):
        rows = [self.frame(1, 'ok', measured=True),
                self.frame(2, 'skipped'),
                self.frame(3, 'ok', missed=1),
                self.frame(4, 'skipped', missed=1),
                self.frame(5, 'cached', measured=True, track_id='track/44')]
        objects = [row['objects'][0] for row in rows]
        self.assertEqual([o['visualState'] for o in objects],
                         ['MEASURED', 'COAST', 'OCCLUDED', 'OCCLUDED', 'MEASURED'])
        self.assertEqual({o['label'] for o in objects}, {'船 #1'})
        self.assertTrue(all(o['confirmed'] for o in objects))
        self.assertEqual([bool(o['predictedBox']) for o in objects], [False, True, True, True, False])

    def test_public_number_never_derived_from_internal_ids(self):
        new = self.frame(1, 'ok', measured=True, phase='TENTATIVE', number=0)['objects'][0]
        self.assertEqual((new['identityState'], new['label']), ('TENTATIVE', '待确认'))
        for index, number in [(2, 0), (3, None)]:
            pending = self.frame(index, 'ok', measured=True, number=number)['objects'][0]
            self.assertEqual((pending['identityState'], pending['label']), ('PENDING', '身份未确认'))
            self.assertEqual(pending['temporaryLabel'], '临时目标 T1')
            self.assertEqual(pending['visualState'], 'MEASURED')
            self.assertFalse(pending['confirmed'])

    def test_unavailable_or_expired_box_does_not_declare_loss(self):
        item = self.frame(1, 'timeout')['objects'][0]
        self.assertEqual(item['visualState'], 'UNAVAILABLE')
        expired = self.frame(2, 'skipped', expire=True)
        self.assertIsNone(expired['objects'][0]['predictedBox'])
        self.assertEqual(expired['events'], [])
        latest = self.frame(3, 'ok', active=False)
        self.assertEqual(latest['objects'], [])
        self.assertEqual(latest['events'], [])
        event = dict(type='track_update', eventId='loss', eventTimeUs=latest['eventTimeUs'],
                     decisionAudit=dict(stage='DORMANT_POOL', outcome='LOST', targetId='track/43'))
        patch = self.preview.event('entities', event)[0]['framePatches']
        self.assertEqual([p['frame'] for p in patch], [3])
        self.assertEqual(patch[0]['changes']['events'][0]['decisionAudit']['outcome'], 'LOST')
        self.assertEqual(self.preview.event('entities', event), [])

    def test_only_published_identity_retained_without_geometry_until_reacquired(self):
        self.frame(1, 'ok', measured=True)
        self.frame(2, 'skipped')
        self.assertEqual(self.frame(21, 'skipped', active=False)['lostShips'], [])
        lost = self.frame(22, 'skipped', active=False)
        self.assertEqual(lost['objects'], [])
        self.assertEqual(lost['lostShips'], ['船 #1'])
        back = self.frame(23, 'ok', measured=True, track_id='track/49')
        self.assertEqual(back['lostShips'], [])
        self.assertEqual(self.frame(274, 'skipped', active=False)['lostShips'], [])

    def test_live_radar_support_prevents_loss_and_does_not_extend_expired_box(self):
        f = self.frame(22, 'skipped', expire=True, last_vision=40_000, last_radar=800_000)
        self.assertNotEqual(f['objects'][0]['visualState'], 'LOST')
        self.assertIsNone(f['objects'][0]['predictedBox'])
        f = self.frame(41, 'skipped', expire=True, last_vision=40_000, last_radar=800_000)
        self.assertEqual(f['objects'][0]['visualState'], 'LOST')

    def test_commit_uses_survivors_public_label_only_in_corrected_history(self):
        self.frame(1, 'ok', measured=True)
        self.frame(22, 'ok', measured=True, track_id='track/49', root='entity/89', number=0)
        self.preview.event('receipts', dict(eventTimeUs=23*40_000, revisionId='v', status='applied',
            identityChange=dict(operation='MERGE_ENTITY', survivorEntityId='entity/71',
                                otherEntityId='entity/89', memberTrackletIds=['track/49'])))
        snapshot = self.preview.frames['test', 22]
        self.assertEqual(snapshot['objects'][0]['label'], '身份未确认')
        self.assertEqual(snapshot['corrected']['objects'][0]['label'], '船 #1')
        self.assertNotIn('temporaryLabel',snapshot['corrected']['objects'][0])
        self.assertEqual(snapshot['corrected']['lostShips'], [])

    def test_gateway_coalesces_history_and_matches_full_projection_after_rollback(self):
        cfg=dict(scenarioId='demo',runId='run',workTopic='work')
        state=Situation(cfg,defer_history=True)
        def accept(source,row):
            self.preview.event(source,row)
            state.accept(dict(topic='slow',journal=source,data=row))
        def frame(index):
            self.frame(index,'ok',measured=True,root='entity/71' if index==1 else 'entity/89',
                       track_id='track/43' if index==1 else 'track/49')
            state.accept(dict(topic='slow',journal='tracks',data=self.preview.input['test',index][0]))
        for index in range(1,91):frame(index)
        accept('receipts',dict(eventTimeUs=76*40_000,revisionId='merge',status='applied',
            identityChange=dict(operation='MERGE_ENTITY',survivorEntityId='entity/71',
                                otherEntityId='entity/89',memberTrackletIds=['track/49'])))
        self.assertEqual(len(state.preview.pending),88)
        self.assertEqual(state.preview.frames['test',90]['objects'],self.preview.frames['test',90]['objects'])
        state.preview.drain_history(budget_ns=0)
        self.assertEqual(len(state.preview.pending),87)
        accept('receipts',dict(eventTimeUs=87*40_000,revisionId='undo',rollbackOf='merge',status='rolled_back'))
        accept('fa_reviews',dict(eventTimeUs=8*40_000,decision='ABSTAIN',vlm=dict(reason='test')))
        self.assertLess(len(state.preview.pending),90)
        frame(91)
        self.assertEqual(state.preview.last,91)
        closing=threading.Event()
        worker=threading.Thread(target=state.patch_history,args=(closing,),daemon=True)
        worker.start()
        try:
            for _ in range(200):
                if not state.history_ready.is_set():break
                closing.wait(.01)
            self.assertFalse(state.history_ready.is_set())
            self.assertFalse(state.preview.pending)
        finally:
            closing.set()
            worker.join(1)
        for key,expected in self.preview.frames.items():
            actual=state.preview.frames[key]
            self.assertEqual({field:actual[field] for field in expected},expected)


if __name__ == '__main__':
    unittest.main()
