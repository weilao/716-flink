"""Exercise all launch IDs without a broker or a GPU."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from replay_catalog import CATALOG, SELECTIONS, frame_count, label, recording_plan
from test_detector_width import controller


class ReplayCatalogTest(unittest.TestCase):
    def setUp(self):
        d = tempfile.TemporaryDirectory()
        self.addCleanup(d.cleanup)
        self.root = Path(d.name).resolve()

    def test_inventory(self):
        self.assertEqual(len(CATALOG), 12)
        self.assertEqual(len(SELECTIONS), 72)
        totals = [frame_count(f"section{i:02d}") for i in range(1, 13)]
        self.assertEqual(totals, [2525, 7299, 5481, 819, 358, 943, 2393, 22228, 1394, 11067, 2448, 11867])
        self.assertEqual(sum(totals), 68822)
        self.assertEqual(sum(frame_count(k) for k in SELECTIONS if k.startswith("clip")), sum(totals))
        self.assertEqual(frame_count("clip030"), 1517)
        self.assertEqual(label("clip030"), "第 08 航段 · 12_clip030")
        self.assertEqual(label("section06"), "第 06 航段")

    def test_declared_order_and_mixed_roots(self):
        counts = {}
        for section in CATALOG:
            key = "section" + section["directory"][:2]
            for clip in section["clips"]:
                folder = clip["folder"]
                parent = "section06" if key == "section06" else (
                    "clip030" if folder == "12_clip030" else "usvtrack/" + key)
                d = self.root / "datasets" / parent / folder
                (d / "img1").mkdir(parents=True)
                (d / "seqinfo.ini").touch()
                (d / "radar").mkdir()
                (d / "radar" / f"{int(folder[-3:])}.csv").touch()
                counts[d / "img1"] = clip["frames"]
        with patch.object(Path, "glob", lambda p, _: range(counts[p])):
            for key, (_, clips) in SELECTIONS.items():
                plan = recording_plan(self.root, key)
                self.assertEqual(plan["liveClipBoundaries"], len(clips)>1)
                self.assertEqual(plan["liveFrameCount"], frame_count(key))
                self.assertEqual([Path(r["directory"]).name for r in plan["liveRecordings"]],
                                 [c["folder"] for c in clips])
            mix = recording_plan(self.root, "section08")["liveRecordings"]
            self.assertEqual(mix[11]["directory"], "clip030/12_clip030")
            self.assertEqual(mix[12]["directory"], "usvtrack/section08/13_clip031")

    def test_reject_paths_and_missing_files(self):
        for bad in ("clip000", "section13", "../section06", "section1", "/etc", "", None, []):
            with self.assertRaises(ValueError):
                recording_plan(self.root, bad)
        k = "clip075"
        with self.assertRaisesRegex(ValueError, "缺少"):
            recording_plan(self.root, k)
        d = self.root / "datasets/usvtrack/section05/01_clip075"
        (d / "img1").mkdir(parents=True)
        (d / "radar").mkdir()
        (d / "seqinfo.ini").touch()
        (d / "img1/1.0.jpg").touch()
        with self.assertRaisesRegex(ValueError, "不完整"):
            recording_plan(self.root, k)
        (d / "radar/75.csv").touch()
        with self.assertRaisesRegex(ValueError, "不完整"):
            recording_plan(self.root, k)

    def test_feed_exit_ignores_cancelled_or_newer_run(self):
        life = controller()
        life.ROOT = self.root
        service = life.Lifecycle(Mock())
        service.update(phase="RUNNING", runId="new", clip="section11")
        failed = Mock()
        failed.wait.return_value = 1
        service.watch_feed("previous", failed)
        self.assertEqual(service.state["phase"], "RUNNING")
        service.watch_feed("new", failed)
        self.assertEqual(service.state["phase"], "ERROR")
        service.update(phase="STOPPING")
        service.watch_feed("new", failed)
        self.assertEqual(service.state["phase"], "STOPPING")

    def coordinator(self):
        life = controller()
        life.ROOT = self.root
        (self.root / "coordinator-live").mkdir(exist_ok=True)
        (self.root / "coordinator-live/supervise.py").touch()
        self.rid = "live-"+"f"*32
        self.job = dict(state="CANCELED", name="716 desktop visual review cluster-live-demo|"+self.rid)
        self.tm = dict(id="coordinator-189", slotsNumber=1, freeSlots=1, path="previous")
        self.overview = dict(jobs=[self.job])
        life.rest = lambda path: self.tm if path==life.COORDINATOR else self.overview
        life.owned_coordinator_pid = Mock(return_value=77)
        life.os = Mock()
        life.signal = Mock()
        life.os.pidfd_open.return_value = 55
        return life

    def test_recycle_checks_run_busy_tm_other_jobs_and_pid_reuse(self):
        life = self.coordinator()
        reset = lambda: life.recycle_live_coordinator(self.job, self.rid, self.root)
        self.assertIsNone(life.recycle_live_coordinator(self.job, 'different', self.root))
        self.job['state'] = 'RUNNING'
        self.assertIsNone(reset())
        self.job['state'] = 'CANCELED'
        self.tm['freeSlots'] = 0
        self.assertIsNone(reset())
        self.tm['freeSlots'] = 1
        self.overview['jobs'].append(dict(state='RUNNING'))
        self.assertIsNone(reset())
        self.overview['jobs'].pop()
        life.owned_coordinator_pid.side_effect = [77, 79]
        self.assertIsNone(reset())
        life.signal.pidfd_send_signal.assert_not_called()

    def test_wait_for_new_coordinator_registration(self):
        life = self.coordinator()
        ready = life.recycle_live_coordinator(self.job, self.rid, self.root)
        life.signal.pidfd_send_signal.assert_called_once_with(55, life.signal.SIGTERM)
        life.os.close.assert_called_once_with(55)
        self.assertFalse(ready())
        life.owned_coordinator_pid.return_value = 80
        self.assertFalse(ready())
        self.tm['path'] = 'replacement'
        self.assertTrue(ready())
        self.assertEqual(json.loads((self.root / "coordinator-reset.json").read_bytes()),
                         dict(runId=self.rid, oldPid=77, newPid=80))

    def test_unsupervised_pool_has_no_process_control(self):
        life = self.coordinator()
        life.ROOT = self.root / 'no-guard'
        self.assertIsNone(life.recycle_live_coordinator(self.job, self.rid, self.root))
        life.os.pidfd_open.assert_not_called()

    def test_coordinator_requires_exact_process_tree_and_project(self):
        life = controller()
        life.ROOT = self.root
        life.PROC = self.root / "proc"
        folder = self.root / "coordinator-live"
        folder.mkdir()
        script = folder / "supervise.py"
        script.touch()
        (folder/"coordinator.pid").write_text("91")
        (folder/"supervisor.pid").write_text("89")
        def process(pid, parent, *args):
            p = life.PROC / str(pid)
            p.mkdir(parents=True, exist_ok=True)
            (p/"stat").write_text(f"{pid} (test) S {parent}")
            (p/"cmdline").write_bytes(b'\0'.join(life.os.fsencode(a) for a in args)+b'\0')
        cmd = ["python3","-B","-u",script]
        process(89,1,"bwrap","--",*cmd)
        process(90,89,*cmd)
        java = [life.JAVA,"org.apache.flink.runtime.taskexecutor.TaskManagerRunner"]
        process(91,90,*java,self.root/"conf-coordinator")
        (life.PROC/"91/comm").write_text("java")
        with patch.object(life.os,'getuid',create=True,return_value=folder.stat().st_uid):
            self.assertEqual(life.owned_coordinator_pid(),91)
            process(91,90,*java,self.root/"conf-decoder-5")
            self.assertIsNone(life.owned_coordinator_pid())
            process(91,90,*java,self.root/"conf-coordinator")
            (folder/"supervisor.pid").write_text("88")
            self.assertIsNone(life.owned_coordinator_pid())

    def test_eof_matches_current_run_and_final_frame(self):
        life = controller()
        rid = "live-" + "a"*32
        path = self.root / "runs" / rid / "feed-eof.json"
        path.parent.mkdir(parents=True)
        for key in SELECTIONS:
            session = dict(phase="RUNNING", runId=rid, clip=key)
            last = frame_count(key)
            end = dict(runId=rid, clip=key, lastFrameIndex=last, lastSequence=last+300)
            path.write_text(json.dumps(end))
            self.assertEqual(life.clip_ended(session, self.root), end)
            for bad in (dict(lastFrameIndex=last-1), dict(runId="old"), dict(clip="other"), dict(lastSequence=1)):
                path.write_text(json.dumps(dict(end, **bad)))
                self.assertIsNone(life.clip_ended(session, self.root))
