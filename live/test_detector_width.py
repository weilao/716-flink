"""No network, jobs or model processes. Exercise the session launch boundary."""
import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest.mock import Mock, patch


def controller():
    # Production imports are restricted to an installed Linux session pool.
    spec=importlib.util.spec_from_file_location('test_session',Path(__file__).with_name('lifecycle.py'))
    module=importlib.util.module_from_spec(spec)
    pool=Path('/home/wyh/716-flink/runs/test-pool')
    with patch.object(Path,'resolve',return_value=pool), patch.object(Path,'is_file',return_value=True):
        spec.loader.exec_module(module)
    return module


class DetectorWidthTest(unittest.TestCase):
    def setUp(self):
        self.life=controller()
        directory=tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.life.ROOT=Path(directory.name)
        self.life.recording_plan=Mock(return_value={})  # Dataset validation is covered by test_replay_catalog.
        self.life.resolve=lambda root: ('v',None,None)
        self.workers=[dict(id='detector-'+n,state='standby',warmState='warm',tasks=[]) for n in ('73','77')]
        self.snapshot=dict(fresh=True,groups=dict(detector=self.workers,decoder=[dict(id='decoder-2',state='standby')]))
        hardware=Mock()
        hardware.poll.return_value=self.snapshot
        self.session=self.life.Lifecycle(hardware)

    def launch(self,**kwargs):
        with patch.object(self.life.threading,'Thread') as thread:
            self.session.action('start',dict(clip='clip030',paceFactor=1,**kwargs))
            thread.return_value.start.assert_called_once()
        return self.session.snap()['opticalParallelism']

    def test_default_and_single(self):
        self.assertEqual(self.session.snap()['opticalParallelism'],2)
        self.assertEqual(self.launch(),2)
        with self.assertRaises(ValueError):self.launch(opticalParallelism=1)
        self.session.update(phase='IDLE')
        self.workers[0]['state']='unregistered'
        self.assertEqual(self.launch(opticalParallelism=1),1)
        self.session.update(phase='IDLE')
        self.assertEqual(self.session.snap()['opticalParallelism'],2)

    def test_bad_width(self):
        for width in (0,3,-1,1.0,True,'2',None):
            with self.subTest(width=width),self.assertRaises(ValueError):self.launch(opticalParallelism=width)
        self.assertEqual(self.session.snap()['phase'],'IDLE')

    def test_insufficient_resources(self):
        self.workers[1]['pending']=True
        self.workers.append(dict(self.workers[0]))
        self.assertEqual(self.life.available_workers(self.snapshot,'detector'),1)
        with self.assertRaisesRegex(ValueError,'等待 detector-77'):self.launch(opticalParallelism=2)
        self.snapshot['fresh']=False
        with self.assertRaises(ValueError):self.launch(opticalParallelism=1)
        self.assertEqual(self.session.snap()['phase'],'IDLE')

    def test_preload_failure_stops_launch_even_with_a_spare_slot(self):
        self.workers[1]['warmState']='failed'
        self.assertEqual(self.life.available_workers(self.snapshot,'detector'),1)
        for width in [1,2]:
            with self.assertRaisesRegex(ValueError,'detector-77 模型预热失败'):
                self.launch(opticalParallelism=width)
            self.assertEqual(self.session.snap()['phase'],'IDLE')
        self.workers[1]['warmState']='warm'
        self.assertEqual(self.launch(),2)

    def test_heartbeat_drives_actual_readiness(self):
        from rejoin import Rejoins
        joins=Rejoins(self.life.ROOT,{'detector-73':'source','detector-77':'manager'})
        self.session.decorate=joins.decorate
        for row in self.workers:
            row.pop('warmState')
        def mark(role,state):
            joins.heartbeat(role,'',self.session.snap(),self.snapshot,state)
        mark('detector-73','warm')
        for state in ('','warming','failed','active'):
            mark('detector-77',state)
            with self.assertRaisesRegex(ValueError,'detector-77'):
                self.launch()
        mark('detector-77','warm')
        self.assertEqual(self.launch(),2)
        mark('detector-77','failed')
        self.assertIn('预热失败',self.life.detector_issue(self.session.inventory()))
