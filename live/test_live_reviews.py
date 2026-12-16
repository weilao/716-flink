import json
import unittest

from gateway import Situation


class LiveReviews(unittest.TestCase):
    def setUp(self):
        self.s=Situation(dict(scenarioId='scene',runId='run',workTopic='w'))
        self.work=dict(id='q',kind='WORK',workType='VISUAL',review=dict(
            review_id='r',target_id='t',clip_id='a',reason='occlusion_relink',
            operator_number=3,trigger_frame=12,trigger_us=100))
        self.reply=dict(requestId='q',kind='VISUAL_REPLY',content=json.dumps(
            dict(verdict='support',confidence=.98)))

    def send(self, kind, payload, index=12, topic='w'):
        self.s.preview.last=index
        self.s.accept(dict(topic=topic,journal=kind,data=payload,ts=1000+index))
        return self.s.snapshot()['visualReviews']

    def test_work_reply_proposal_receipt_are_distinct(self):
        self.assertEqual(self.send('',dict(self.work,workType='REPORT')),[])
        first=self.send('',dict(self.work,imageJpegs=['private'],prompt='private'))[0]
        self.assertNotIn('private',json.dumps(first))
        self.assertEqual((first['trigger'],first['number']),(12,3))
        self.assertNotIn('reply',first)
        next_row=self.send('',self.reply,21)[0]
        self.assertEqual(next_row['replySeen'],21)
        self.assertNotIn('status',next_row)
        result=self.send('review_outcome',dict(review_id='r',clip_id='a',executionStatus='PROPOSED',
            decision='RELINK',operation='MERGE_ENTITY'),22,'nav.revision.v1')[0]
        self.assertNotIn('status',result)
        ack=dict(commandId='r',clipId='a',status='applied',eventTimeUs=100)
        final=self.send('receipts',ack,24,'slow')[0]
        self.assertEqual((final['status'],final['receiptSeen']),('applied',24))
        self.send('receipts',dict(ack,status='waiting'),26,'slow')
        self.send('',self.reply,27)
        self.assertEqual(self.s.snapshot()['visualReviews'],[final])
        self.assertEqual(len(self.s.notes),1)

    def test_late_work_and_out_of_order_outcome(self):
        self.assertEqual(self.send('',self.reply,21),[])
        self.send('receipts',dict(commandId='r',clipId='a',status='expired',eventTimeUs=100),23,'slow')
        late=self.send('',self.work,24)[0]
        self.assertEqual((late['status'],late['reply']['verdict']),('expired','support'))
        self.assertEqual(self.send('review_outcome',dict(review_id='r',run_id='another',
                decision='ADVISORY'),25,'nav.revision.v1'),[late])

    def test_scoped_work_and_duplicate_rows(self):
        self.send('receipts',dict(commandId='r',clipId='b',status='applied',eventTimeUs=100),10,'slow')
        self.send('',self.work,15)
        self.send('',self.work,16)
        self.send('receipts',dict(commandId='r',clipId='b',status='applied',eventTimeUs=100),18,'slow')
        row,=self.s.snapshot()['visualReviews']
        self.assertNotIn('status',row)
        self.assertEqual(row['workSeen'],15)
        self.assertEqual(row['reason'],'occlusion_relink')
        self.assertEqual(self.send('receipts',dict(commandId='r',clipId='a',status='applied'),19,'slow')[0]['receiptSeen'],19)
        row=self.send('receipts',dict(commandId='r',clipId='a',status='rolled_back'),23,'slow')[0]
        self.assertEqual((row['appliedSeen'],row['receiptSeen'],row['status']),(19,23,'rolled_back'))

    def test_advisory_is_distinct_from_identity_adoption(self):
        self.work['review'].update(reason='near_50m',attempt_id='one')
        self.send('',self.work)
        self.send('',dict(self.reply,content=json.dumps(dict(verdict='vessel',risk_cue='visible_wake'))))
        result=self.send('review_outcome',dict(review_id='r',clip_id='a',attempt_id='one',
            decision='ADVISORY',executionStatus='NO_COMMAND'),15,'nav.revision.v1')[0]
        self.assertEqual(result['reply']['cue'],'visible_wake')
        self.assertEqual(result['decision'],'ADVISORY')
        self.assertNotIn('status',result)
