from concurrent.futures import Future, ThreadPoolExecutor
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from threading import Barrier, Event
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch


spec = importlib.util.spec_from_file_location("marine_vllm_progress", Path(__file__).resolve().parents[1] / "marine_vllm_progress.py")
progress = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = progress
spec.loader.exec_module(progress)


def wait_for(check):
    deadline = time.monotonic()+8
    while time.monotonic()<deadline:
        if check():return
        time.sleep(.01)
    raise AssertionError("Timed out waiting for progress publication")


class MockCopies:
    copy_limit = 4

    def __init__(self, defer=False):
        self.defer = defer
        self.calls = []

    def freeze(self, cut, directory, items):
        ready = Future()
        objects = []
        for index,item in enumerate(items):
            filename = f"{index}.kv"
            data = f"{item['key']}:{item['start']}:{item['end']}".encode()
            (directory/filename).write_bytes(data)
            objects.append(dict(key=item["key"],file=filename,metadata=item["metadata"],
                                bytes=len(data),sha256=hashlib.sha256(data).hexdigest()))
        (directory/"ready.json").write_text(json.dumps(dict(objects=objects)))
        self.calls.append((directory,items,ready))
        if not self.defer:
            ready.set_result(None)
        return ready


class MockDecoder:
    def __init__(self,root,count,prompt,*,defer=False):
        self.slots = count
        self.format = "test-layout"
        self.config = dict(qwenProgressDirectory=str(root),modelSha256="f"*64,qwenProgressStorage="files")
        self.snapshotter = MockCopies(defer)
        self.active = {}
        self.events = []
        self.core = SimpleNamespace(scheduler=SimpleNamespace(requests={}))
        for index in range(count):
            key = f"{index:02x}"+"1"*62
            seq = SimpleNamespace(internal=key,stage=key,request_id=key,prompt=[1]*prompt,selected=[],
                                  restore_end=0,prefill_end=16,progress_frozen=0,progress_rebuild=False,
                                  progress_head=None,input_digest="frozen",progress_identity=dict(id=key))
            self.active[key] = seq
            self.core.scheduler.requests[key] = SimpleNamespace(num_computed_tokens=16)

    def _boundary(self,key,selected):
        seq = self.active[key]
        assert json.loads(selected)==seq.selected
        return seq,self.core.scheduler.requests[key].num_computed_tokens if seq.selected else seq.prefill_end

    def metadata(self,key,unused):
        return json.dumps(dict(kvEnd=self._boundary(key,json.dumps(self.active[key].selected))[1]))

    def _event(self,name,**data):
        self.events.append((name,data))


@unittest.skipUnless(importlib.util.find_spec("fcntl"), "POSIX progress store")
class RequestProgressTest(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.store = progress.ProgressStore(self.root)
        self.id = "1" * 64
        self.identity = {"inputSha256": "2" * 64}

    def pending(self, start, end):
        staging = self.root / f"staging-{start}-{end}"
        staging.mkdir()
        meta = dict(start=start, end=end, kvEnd=end, requestId=self.id)
        (staging / "0.kv").write_bytes(b"mock KV segment")
        (staging / "ready.json").write_text(json.dumps(dict(objects=[dict(key=self.id, file="0.kv",
                      bytes=len(b"mock KV segment"), sha256="3" * 64, metadata=meta)])))
        return meta,staging

    def commit(self, store, parent, start, end, selected):
        meta,staging = self.pending(start,end)
        return store.commit(self.id,self.identity,parent,selected,meta,staging)

    def test_publish_order_and_prefix(self):
        first = self.commit(self.store,None,0,16,[])
        second = self.commit(self.store,first,16,20,[11,12])
        self.assertEqual(self.store.read(self.id,self.identity),second)
        self.assertEqual(second["previousVersion"],1)
        self.assertEqual([(p["start"],p["end"]) for p in second["metadata"]["parts"]],[(0,16),(16,20)])
        self.assertEqual(second["selected"],[11,12])
        with self.assertRaisesRegex(ValueError,"different input"):
            self.store.read(self.id,{"inputSha256":"unrelated"})

    def test_data_without_pointer_is_ignored(self):
        first = self.commit(self.store,None,0,16,[])
        original = os.replace

        def publication_failure(source,target):
            if target.name=="latest.json":
                raise OSError("failed just before publication")
            original(source,target)

        with patch.object(progress.os,"replace",publication_failure), self.assertRaises(OSError):
            self.commit(self.store,first,16,20,[11,12])
        replacement = progress.ProgressStore(self.root)
        self.assertEqual(replacement.read(self.id,self.identity),first)
        self.assertEqual(len(list(replacement.directory(self.id).glob("*.kv"))),2)

    def test_late_publisher_is_fenced(self):
        first = self.commit(self.store,None,0,16,[])
        replacement = progress.ProgressStore(self.root)
        second = self.commit(replacement,first,16,20,[11,12])
        with self.assertRaisesRegex(RuntimeError,"superseded"):
            self.commit(self.store,first,16,24,[11,12,13])
        self.assertEqual(replacement.read(self.id,self.identity),second)

    def test_batch_keeps_staging_until_all_eleven_members_commit(self):
        decoder = MockDecoder(self.root,11,32)
        pipeline = progress.IndependentProgress(decoder)
        commit = pipeline.store.commit
        release = Event()
        entered = Event()
        last = list(decoder.active)[-1]

        def hold_last(request,*args,**kwargs):
            if request==last:
                entered.set()
                if not release.wait(8):raise TimeoutError("last member")
            return commit(request,*args,**kwargs)

        with patch.object(pipeline.store,"commit",hold_last):
            try:
                pipeline.after_step()
                directory,items,_ = decoder.snapshotter.calls[0]
                self.assertEqual(len(decoder.snapshotter.calls),1)
                self.assertEqual(len(items),11)
                self.assertTrue(entered.wait(8))
                wait_for(lambda:sum((self.root/k/"latest.json").exists() for k in decoder.active)==10)
                self.assertTrue((directory/"10.kv").is_file())
            finally:
                release.set()
                pipeline.close()
        self.assertFalse(directory.exists())
        self.assertFalse(pipeline.chains)
        for key,seq in decoder.active.items():
            record = pipeline.store.read(key,seq.progress_identity)
            part, = record["metadata"]["parts"]
            self.assertEqual((part["start"],part["end"]),(0,16))
            data = (self.root/key/part["file"]).read_bytes()
            self.assertEqual(data,f"{key}:0:16".encode())
            self.assertEqual(hashlib.sha256(data).hexdigest(),part["sha256"])

    def test_chain_waits_for_predecessors_when_copies_finish_out_of_order(self):
        decoder = MockDecoder(self.root,1,2049,defer=True)
        pipeline = progress.IndependentProgress(decoder)
        key, = decoder.active
        seq = decoder.active[key]
        runtime = decoder.core.scheduler.requests[key]
        seq.prefill_end = 2048
        pipeline.after_step()
        for selected,end in ((4,2052),(8,2056)):
            seq.selected = [100]*selected
            runtime.num_computed_tokens = end
            pipeline.after_step()
        first,second,third = decoder.snapshotter.calls
        try:
            third[2].set_result(None)
            second[2].set_result(None)
            time.sleep(.2)
            self.assertFalse((self.root/key/"latest.json").exists())
            self.assertTrue(all(directory.is_dir() for directory,_,_ in (first,second,third)))
        finally:
            first[2].set_result(None)
            pipeline.close()
        heads = [event[1]["version"] for event in decoder.events if event[0]=="request_progress_committed"]
        self.assertEqual(heads,[1,2,3])
        record = pipeline.store.read(key,seq.progress_identity)
        self.assertEqual(record["previousVersion"],2)
        self.assertEqual([(p["start"],p["end"]) for p in record["metadata"]["parts"]],[(0,2048),(2048,2052),(2052,2056)])
        self.assertFalse(pipeline.stage.exists())

    def test_shared_publishers_fence_exclusive_epoch_takeover(self):
        enter = Barrier(5)
        release = Event()
        takeover_started = Event()
        decoder = MockDecoder(self.root,4,32)
        pipeline = progress.IndependentProgress(decoder)
        predecessor = pipeline.store._check_predecessor

        def pause_after_check(*args):
            predecessor(*args)
            enter.wait(8)
            if not release.wait(8):raise TimeoutError("shared lock release")

        def takeover():
            takeover_started.set()
            return progress.ProgressStore(self.root)

        with patch.object(pipeline.store,"_check_predecessor",pause_after_check), ThreadPoolExecutor(1) as pool:
            try:
                pipeline.after_step()
                enter.wait(8)
                new_store = pool.submit(takeover)
                self.assertTrue(takeover_started.wait(8))
                self.assertFalse(new_store.done())
            finally:
                release.set()
                pipeline.close()
            replacement = new_store.result(timeout=8)
        self.assertEqual(replacement.epoch,pipeline.store.epoch+1)
        before = {key:replacement.read(key,seq.progress_identity) for key,seq in decoder.active.items()}
        with ThreadPoolExecutor(4) as pool:
            jobs = []
            for key,seq in decoder.active.items():
                directory = self.root/('late-'+key)
                directory.mkdir()
                item = dict(key=key,start=16,end=20,metadata=dict(start=16,end=20,kvEnd=20,requestId=key))
                decoder.snapshotter.freeze(1,directory,[item]).result()
                jobs.append(pool.submit(pipeline.store.commit,key,seq.progress_identity,before[key],
                                        [13],item["metadata"],directory))
            for job in jobs:
                with self.assertRaisesRegex(RuntimeError,"superseded"):
                    job.result(timeout=8)
        self.assertEqual(before,{key:replacement.read(key,seq.progress_identity) for key,seq in decoder.active.items()})


@unittest.skipUnless(importlib.util.find_spec("fcntl"), "POSIX progress arena")
class ArenaProgressTest(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.key, self.other = "1"*64,"2"*64
        self.identity = {"inputSha256":"3"*64}

    def open(self):
        store = progress.ArenaProgressStore(self.root,arena_bytes=4096,wal_bytes=4096)
        self.addCleanup(store.close)
        return store

    def member(self,key,start,end,payload,selected=None):
        metadata = dict(start=start,end=end,kvEnd=end,requestId=key)
        return (key,self.identity,selected or [],metadata),dict(key=key,metadata=metadata,bytes=len(payload),
                                  sha256=hashlib.sha256(payload).hexdigest(),payload=payload)

    def save(self, store, cut, *members):
        specs,objects = zip(*members)
        timing = {}
        result = store.commit_batch(cut,specs,objects,self.root,timing)
        self.assertEqual((timing['arenaDataSyncs'],timing['walSyncs']),(1,1))
        return result

    def test_arena_roll_wal_roll_and_mixed_legacy_chain(self):
        old = progress.ProgressStore(self.root)
        legacy, obj = self.member(self.key,0,16,b"legacy")
        (self.root/"0.kv").write_bytes(obj.pop("payload"))
        obj['file'] = "0.kv"
        first = old.commit(*legacy[:2],None,*legacy[2:],self.root,obj=obj)
        store = self.open()
        with patch.object(os,"fdatasync",wraps=os.fdatasync) as sync:
            updates = self.save(store,0,self.member(self.key,16,20,b"a"*200),
                                self.member(self.other,0,4,b"b"*100))
            self.assertEqual([call.args[0] for call in sync.call_args_list],[store.arena_fd,store.wal_fd])
        a,b = [updates[key]["metadata"]["parts"][-1] for key in (self.key,self.other)]
        self.assertEqual((a['file'],b['file'],a['offset'],b['offset']),(a['file'],a['file'],0,200))
        with (self.root/a['file']).open('rb') as stream:
            self.assertEqual(os.pread(stream.fileno(),b['bytes'],b['offset']), b"b"*100)
        spill, item = self.member(self.key,20,24,b"c"*9000,[53,54])
        (self.root/"0.kv").write_bytes(item.pop("payload"))
        item['file'] = "0.kv"
        latest = self.save(store,1,(spill,item))[self.key]
        self.assertEqual(latest['metadata']['parts'][0],first['metadata']['parts'][0])
        self.assertNotEqual(a['file'],latest['metadata']['parts'][-1]['file'])
        self.assertEqual(store.wal_index,2)
        reopened = self.open()
        self.assertEqual(reopened.read(self.key,self.identity),latest)
        self.assertEqual(reopened.read(self.other,self.identity),updates[self.other])
        with self.assertRaisesRegex(ValueError,"Use arena"):
            progress.ProgressStore(self.root)

    def test_torn_tail_and_data_without_wal_preserve_previous_batch(self):
        store = progress.ArenaProgressStore(self.root,arena_bytes=8192,wal_bytes=8192)
        self.addCleanup(store.close)
        old = self.save(store,0,self.member(self.key,0,16,b"durable"),self.member(self.other,0,16,b"durable too"))
        ordered = os.fdatasync

        def interrupted(fd):
            if fd==store.arena_fd:
                raise OSError("power loss before publishing")
            ordered(fd)

        with patch.object(os,"fdatasync",interrupted), self.assertRaisesRegex(OSError,"before publishing"):
            self.save(store,1,self.member(self.key,16,20,b"unpublished"))
        self.assertEqual(os.pread(store.wal_fd,12,store.wal_offset),bytes(12))
        # Even when the last WAL header reached storage, missing payload bytes
        # invalidate the entire frame, including otherwise valid first members.
        torn = progress._wal_frame(store.epoch,1,123,[dict(version=2,requestId=self.key)])
        os.pwrite(store.wal_fd,torn[:20],store.wal_offset)
        os.fdatasync(store.wal_fd)
        replacement = self.open()
        self.assertEqual(replacement.heads,old)
        self.save(replacement,0,self.member(self.key,16,20,b"new"))
        self.assertEqual(self.open().read(self.key,self.identity)['version'],2)

    def test_takeover_fences_old_open_wal_descriptor(self):
        old = self.open()
        replacement = self.open()
        with self.assertRaisesRegex(RuntimeError,"superseded"):
            self.save(old,0,self.member(self.key,0,16,b"orphan"))
        self.assertEqual(os.pread(old.wal_fd,12,0),bytes(12))
        self.assertIsNone(replacement.read(self.key,self.identity))
        self.save(replacement,0,self.member(self.key,0,16,b"new"))
        self.assertEqual(self.open().read(self.key,self.identity)['writerEpoch'],replacement.epoch)

    def test_copy_slots_reopen_while_wal_waits_and_fifo_keeps_predecessor(self):
        decoder = MockDecoder(self.root,1,33)
        decoder.config.update(qwenProgressStorage="arena",qwenProgressArenaMode="m4",
                              qwenProgressArenaBytes=8192,qwenProgressWalBytes=8192)
        ready = []

        def freeze(cut,directory,items,*,keep_in_memory=False):
            self.assertTrue(keep_in_memory)
            self.assertFalse(directory.exists())
            obj, = items
            payload = b"kv"
            exported = {k:obj[k] for k in ('key','metadata')}
            exported.update(file=None,bytes=len(payload),sha256=hashlib.sha256(payload).hexdigest(),
                            payload=payload,sha256Ns=0,readbackBytes=0)
            future = Future()
            future.set_result(dict(objects=[exported],copyQueueNs=0,d2hAndWriteNs=0))
            ready.append(future)
            return future

        decoder.snapshotter = SimpleNamespace(copy_limit=1,snapshot_bytes=lambda items:2,freeze=freeze)
        pipeline = progress.IndependentProgress(decoder)
        entered, release = Event(),Event()
        committer = pipeline.store.commit_batch

        def hold(cut,*args):
            if cut==0:
                entered.set()
                if not release.wait(8):
                    raise TimeoutError("blocked WAL")
            return committer(cut,*args)

        with patch.object(pipeline.store,"commit_batch",hold):
            try:
                pipeline.after_step()
                self.assertTrue(entered.wait(8))
                key, = decoder.active
                decoder.active[key].prefill_end = 32
                decoder.core.scheduler.requests[key].num_computed_tokens = 32
                pipeline.after_step()
                self.assertEqual(len(ready),2)
                self.assertEqual(pipeline.pending_bytes,4)
                self.assertFalse(pipeline.store.heads)
            finally:
                release.set()
                pipeline.close()
        latest = pipeline.store.heads[key]
        self.assertEqual([(p['start'],p['end']) for p in latest['metadata']['parts']],[(0,16),(16,32)])
        self.assertTrue(all('payload' not in f.result()['objects'][0] for f in ready))
        self.assertEqual(pipeline.pending_bytes,0)

    def test_coalesced_sync_orders_dependent_cuts_and_keeps_arena_unallocated(self):
        store = progress.ArenaProgressStore(self.root,arena_bytes=8192,wal_bytes=16384,append_arena=True)
        self.addCleanup(store.close)
        self.assertFalse(list((self.root/'packs').iterdir()))
        timing = {}
        first = self.member(self.key,0,16,b"first")
        second = self.member(self.key,16,20,b"second",[13])
        with patch.object(os,"fdatasync",wraps=os.fdatasync) as sync:
            result = store.commit_group([([first],self.root),([second],self.root)],timing)
        self.assertEqual([c.args[0] for c in sync.call_args_list],[store.arena_fd,store.wal_fd])
        self.assertEqual((timing['arenaDataSyncs'],timing['walSyncs']),(1,1))
        self.assertEqual(os.fstat(store.arena_fd).st_size,len(b'firstsecond'))
        self.assertEqual([r[self.key]['version'] for r in result],[1,2])
        self.assertEqual(self.open().read(self.key,self.identity),result[-1][self.key])

    def test_token_only_replay_and_rebuilt_baseline(self):
        store = progress.ArenaProgressStore(self.root,arena_bytes=8192,wal_bytes=16384,append_arena=True)
        self.addCleanup(store.close)
        member,_ = self.member(self.key,0,32,b'', [13,14])
        meta = member[-1]
        meta.update(tokenOnly=True,selectedTokenSha256=hashlib.sha256(b'[13,14]').hexdigest())
        timing = {}
        with patch.object(os,"fdatasync",wraps=os.fdatasync) as sync:
            saved, = store.commit_group([([(member,None)],self.root)],timing)
        self.assertEqual([call.args[0] for call in sync.call_args_list],[store.wal_fd])
        self.assertEqual(saved[self.key]['metadata']['parts'],[])
        self.assertEqual(self.open().read(self.key,self.identity)['selected'],[13,14])
        replacement = self.open()
        rebuilt = self.save(replacement,0,self.member(self.key,0,36,b'rebuilt',[13,14,15]))
        self.assertEqual(len(rebuilt[self.key]['metadata']['parts']),1)
        self.assertEqual(rebuilt[self.key]['version'],2)

    def test_overflow_coalesces_and_terminal_ack_prunes_queued_payload(self):
        decoder = MockDecoder(self.root,2,64)
        decoder.config.update(qwenProgressStorage='arena',qwenProgressArenaMode='m5',
                              qwenProgressArenaBytes=8192,qwenProgressWalBytes=16384,
                              qwenProgressMaxPendingCommitBytes=8)
        futures = []

        def freeze(cut,directory,items,*,keep_in_memory):
            self.assertTrue(keep_in_memory)
            result = Future()
            futures.append((result,items))
            return result

        decoder.snapshotter = SimpleNamespace(freeze=freeze,copy_limit=4,snapshot_bytes=lambda items:8)
        pipeline = progress.IndependentProgress(decoder)
        keys = list(decoder.active)
        try:
            pipeline.after_step()
            self.assertEqual(len(futures),1)
            self.assertEqual([x['key'] for x in futures[0][1]],[keys[0]])
            first = decoder.active[keys[0]]
            for position in (32,48):
                for key,seq in decoder.active.items():
                    seq.prefill_end = position
                    decoder.core.scheduler.requests[key].num_computed_tokens = position
                pipeline.after_step()
            self.assertEqual(len(futures),1)
            self.assertTrue(all(seq.progress_token_only for seq in decoder.active.values()))
            pipeline.mark_finished(first.request_id)
        finally:
            for future,items in futures:
                item, = items
                obj = dict(key=item['key'],metadata=item['metadata'],payload=b'12345678',bytes=8,
                           sha256=hashlib.sha256(b'12345678').hexdigest(),sha256Ns=0,readbackBytes=0)
                future.set_result(dict(objects=[obj]))
            pipeline.close()
        self.assertFalse(list((self.root/'packs').iterdir()))
        self.assertNotIn(keys[0],pipeline.store.heads)
        self.assertEqual(pipeline.store.heads[keys[1]]['metadata']['kvEnd'],48)
        self.assertEqual(pipeline.store.heads[keys[1]]['version'],2)  # Mixed cut, then the merged newest prefix.
        self.assertEqual(sum(v['prunedBytes'] for name,v in decoder.events if name=='progress_wal_committed'),8)

    def test_m6_wal_can_advance_while_a_kv_prefix_is_still_writing(self):
        import fcntl
        store = progress.ArenaProgressStore(self.root,arena_bytes=8192,wal_bytes=16384,append_arena=True,slice_bytes=3)
        self.addCleanup(store.close)
        self.assertEqual((self.root/'wal-0001-0000.log').read_bytes(),bytes(16384))
        self.assertTrue(fcntl.fcntl(store.wal_fd,fcntl.F_GETFL) & os.O_DSYNC)
        cut = self.member(self.key,0,16,b'abcdef')
        front = []

        def slice_complete():
            if not front:
                front.append(store.commit_tokens([(self.key,self.identity,[13,14])],{})[self.key])
                self.assertEqual(front[-1]['metadata']['parts'],[])

        updates, = store.commit_group([([cut],self.root)],{},slice_complete)
        self.assertTrue(fcntl.fcntl(store.arena_fd,fcntl.F_GETFL) & os.O_DSYNC)
        restored = updates[self.key]
        self.assertEqual((restored['metadata']['kvEnd'],restored['selected']),(16,[13,14]))
        new = store.commit_tokens([(self.key,self.identity,[13,14,15,16])],{})[self.key]
        self.assertEqual(new['metadata'],restored['metadata'])
        self.assertEqual(new,progress.ArenaProgressStore.recover_heads(self.root)[self.key])

    def test_m6_decode_waits_at_four_uncommitted_tokens(self):
        decoder = MockDecoder(self.root,1,32)
        decoder.config.update(qwenProgressStorage='arena',qwenProgressWalBytes=16384)
        pipeline = progress.IndependentProgress(decoder)
        self.addCleanup(pipeline.close)
        seq, = decoder.active.values()
        entered, release = Event(),Event()
        commit = pipeline.store.commit_tokens

        def hold(*args):
            entered.set()
            if not release.wait(8):
                raise TimeoutError('test WAL commit did not resume')
            return commit(*args)

        with patch.object(pipeline.store,'commit_tokens',hold), ThreadPoolExecutor(1) as pool:
            try:
                seq.selected = [1,2,3,4]
                blocked = pool.submit(pipeline.before_step)
                self.assertTrue(entered.wait(8))
                self.assertFalse(blocked.done())
                self.assertFalse(pipeline.store.heads)
            finally:
                release.set()
            blocked.result(8)
        self.assertEqual(pipeline.store.heads[seq.request_id]['selected'],[1,2,3,4])

    def test_m6_does_not_publish_an_abandoned_partial_segment(self):
        store = progress.ArenaProgressStore(self.root,wal_bytes=8192,append_arena=True,slice_bytes=3)
        self.addCleanup(store.close)
        store.commit_tokens([(self.key,self.identity,[13,14])],{})
        finished = set()
        timing = {}
        cut = self.member(self.key,0,16,b'abcdef')
        result, = store.commit_group([([cut],self.root)],timing,lambda:finished.add(self.key),finished.__contains__)
        self.assertEqual(result,{})
        self.assertEqual(timing['arenaWrittenBytes'],3)
        head = progress.ArenaProgressStore.recover_heads(self.root)[self.key]
        self.assertEqual(head['selected'],[13,14])
        self.assertEqual(head['metadata']['parts'],[])

    def test_m7_token_wal_advances_during_an_arena_write_and_recovers_both(self):
        import fcntl
        decoder = MockDecoder(self.root,1,32)
        decoder.config.update(qwenProgressStorage='arena',qwenProgressArenaMode='m7',
                              qwenProgressArenaBytes=8192,qwenProgressWalBytes=16384)
        pipeline = progress.IndependentProgress(decoder)
        seq, = decoder.active.values()
        seq.progress_identity = self.identity
        seq.max_output = 64
        seq.progress_head = dict(selected=[13,14],metadata={})
        self.assertEqual(pipeline._durable_tokens(seq),2)
        seq.progress_head = None
        key = seq.request_id
        cut = self.member(key,0,32,b'prompt KV',[13])
        entered,release = Event(),Event()
        write_members = pipeline.store._write_members

        def pause(*args):
            entered.set()
            if not release.wait(8):
                raise TimeoutError('test arena write did not resume')
            return write_members(*args)

        try:
            with patch.object(pipeline.store,'_write_members',pause), ThreadPoolExecutor(1) as pool:
                baseline = pool.submit(pipeline.store.commit_group,[([cut],self.root)],{})
                try:
                    self.assertTrue(entered.wait(8))
                    self.assertFalse(fcntl.fcntl(pipeline.store.arena_fd,fcntl.F_GETFL) & os.O_DSYNC)
                    self.assertTrue(fcntl.fcntl(pipeline.token_store.wal_fd,fcntl.F_GETFL) & os.O_DSYNC)
                    with self.assertRaises(BlockingIOError):
                        progress.ArenaProgressStore(self.root,owned=True)
                    seq.selected = [13,14,15,16]
                    pipeline.before_step()
                    self.assertEqual(pipeline._durable_tokens(seq),4)
                    self.assertFalse(baseline.done())
                    self.assertTrue(progress.ArenaProgressStore.recover_heads(self.root,live=True)[key]['metadata']['tokenOnly'])
                finally:
                    release.set()
                baseline.result(8)
        finally:
            pipeline.close()
        record = progress.ArenaProgressStore.recover_heads(self.root)[key]
        self.assertEqual(record['selected'],seq.selected)
        self.assertEqual(record['metadata']['kvEnd'],32)
        part, = record['metadata']['parts']
        data = (self.root/part['file']).read_bytes()
        self.assertEqual(data[part['offset']:part['offset']+part['bytes']],b'prompt KV')

    def test_m8_arena_replays_contiguous_nonzero_ranges(self):
        with TemporaryDirectory(dir=self.root) as folder:
            root = Path(folder)
            store = progress.ArenaProgressStore(root,arena_bytes=8192,wal_bytes=16384,owned=True)
            try:
                for cut,(start,end) in enumerate(((32,69),(69,80))):
                    records,obj = self.member(self.key,start,end,b'prompt KV')
                    records[3]['recomputeEnd'] = 32
                    updates = store.commit_batch(cut,[records],[obj],root,{})
                self.assertEqual(updates[self.key]['metadata']['recomputeEnd'],32)
            finally:
                store.close()
            head = progress.ArenaProgressStore.recover_heads(root)[self.key]
            self.assertEqual([(p['start'],p['end']) for p in head['metadata']['parts']],[(32,69),(69,80)])

    def test_m8_token_wal_short_first_segment_and_replay_across_epochs(self):
        arena = SimpleNamespace(root=self.root)
        cfg = dict(qwenProgressArenaMode='m8', qwenProgressWalBytes=16384)
        # A previous writer used the regular capacity for its first segment.
        old = progress._open_token_store(arena,dict(cfg,qwenProgressInitialTokenWalBytes=16384))
        try:
            old.commit_tokens([(self.key,self.identity,[1])],{})
        finally:
            old.close()
        store = progress._open_token_store(arena,dict(cfg,qwenProgressInitialTokenWalBytes=4096))
        try:
            self.assertEqual(store.read(self.key,self.identity)['selected'],[1])
            self.assertEqual(os.fstat(store.wal_fd).st_size,4096)
            store.commit_tokens([(self.key,self.identity,[1,2])],{})
            store.commit_tokens([(self.key,self.identity,[1,2,3])],{})
            self.assertEqual(store.wal_index,2)
            self.assertEqual(os.fstat(store.wal_fd).st_size,16384)
        finally:
            store.close()
        reopened = progress._open_token_store(arena,dict(qwenProgressArenaMode='m8'))
        try:
            self.assertEqual(os.fstat(reopened.wal_fd).st_size,2<<20)
            self.assertEqual(reopened.wal_bytes,16<<20)
            self.assertEqual(reopened.read(self.key,self.identity)['selected'],[1,2,3])
        finally:
            reopened.close()

    def test_m8_direct_wal_has_aligned_frames_and_buffered_fallback(self):
        with TemporaryDirectory(dir=self.root) as folder:
            root = Path(folder)
            store = progress.ArenaProgressStore(root,append_arena=True,owned=True,sync_wal=True,direct_wal=True,wal_bytes=16384)
            try:
                first = {}
                store.commit_tokens([(self.key,self.identity,[1,2])],first)
                self.assertEqual(store.wal_offset,4096)
                if first['walDirect']:
                    self.assertEqual(first['walPhysicalBytes'],4096)
                    pwrite = os.pwrite
                    def reject_direct(fd,data,offset):
                        if store.wal_direct:
                            raise OSError(progress.errno.EINVAL,'direct write unsupported')
                        return pwrite(fd,data,offset)
                    with patch.object(os,'pwrite',reject_direct):
                        second = {}
                        store.commit_tokens([(self.key,self.identity,[1,2,3,4])],second)
                    self.assertFalse(second['walDirect'])
                else:
                    store.commit_tokens([(self.key,self.identity,[1,2,3,4])],{})
                self.assertEqual(store.wal_offset,8192)
            finally:
                store.close()
            self.assertEqual(progress.ArenaProgressStore.recover_heads(root)[self.key]['selected'],[1,2,3,4])

    def test_m8_reserve_adopts_the_same_inode_without_claiming_an_epoch(self):
        cfg = dict(qwenProgressArenaMode="m8", qwenProgressInitialTokenWalBytes=4096)
        reserve = progress.prepare_token_wal(cfg, self.root)
        self.assertFalse((self.root / "token-wal").exists())
        inode = reserve.stat().st_ino
        store = progress._open_token_store(SimpleNamespace(root=self.root), cfg, reserve)
        try:
            self.assertTrue(store.initial_wal_reused)
            self.assertEqual(os.fstat(store.wal_fd).st_ino, inode)
            self.assertFalse(reserve.exists())
            store.commit_tokens([(self.key, self.identity, [10])], {})
        finally:
            store.close()
        self.assertEqual(progress.ArenaProgressStore.recover_heads(store.root)[self.key]["selected"], [10])

    def test_m8_reserve_size_mismatch_falls_back_to_zeroed_wal(self):
        cfg = dict(qwenProgressArenaMode="m8", qwenProgressInitialTokenWalBytes=4096)
        reserve = progress.prepare_token_wal(cfg, self.root)
        store = progress._open_token_store(SimpleNamespace(root=self.root),
                                          dict(cfg, qwenProgressInitialTokenWalBytes=8192), reserve)
        try:
            self.assertFalse(store.initial_wal_reused)
            self.assertEqual(os.fstat(store.wal_fd).st_size, 8192)
            self.assertTrue(reserve.exists())
        finally:
            store.close()

    def test_m8_next_decode_waits_for_the_configured_lag_boundary(self):
        decoder = MockDecoder(self.root, 1, 16)
        seq, = decoder.active.values()
        seq.selected = list(range(40))
        seq.max_output = 64
        pipeline = progress.IndependentProgress.__new__(progress.IndependentProgress)
        pipeline.decoder = decoder
        pipeline.m6 = pipeline.m8 = True
        pipeline.auto_token_lag = False
        pipeline.max_token_lag = 24
        pipeline.arena_sync_token_lag = 0
        pipeline.wait_seconds = 3
        pipeline._durable_tokens = lambda request: 16
        calls = []
        pipeline.token_writer = SimpleNamespace(submit_tokens_batch=lambda items: calls.append(items),
                                                wait_tokens=lambda targets, timeout: calls.append(targets))
        pipeline.before_step()
        self.assertEqual(calls[0][0][2], seq.selected)
        self.assertEqual(calls[1], {seq.request_id: 17})
        self.assertEqual(decoder.events[-1][1]["limit"], 24)
        syncing = Event()
        syncing.set()
        pipeline.store = SimpleNamespace(arena_syncing=syncing)
        pipeline.arena_sync_token_lag = 64
        calls.clear()
        pipeline.before_step()
        self.assertEqual(calls, [])
        seq.selected = list(range(80))
        seq.max_output = 96
        pipeline.before_step()
        self.assertEqual(calls[1], {seq.request_id: 17})
        self.assertEqual(decoder.events[-1][1]["limit"], 64)
        syncing.clear()
        calls.clear()
        pipeline.before_step()
        self.assertEqual(calls[-1], {seq.request_id: 57})
        self.assertEqual(decoder.events[-1][1]["limit"], 24)

    def test_m8_head_snapshot_replays_only_the_suffix_and_retains_active_progress(self):
        config = dict(append_arena=True, owned=True, sync_wal=True, wal_bytes=16384, snapshot_interval=2)
        active = "2" * 64
        store = progress.ArenaProgressStore(self.root, **config)
        try:
            store.commit_tokens([(self.key, self.identity, [1]), (active, self.identity, [3])], {})
            store.retire([self.key])
            store.snapshot_heads()
            store.commit_tokens([(active, self.identity, [3, 4])], {})
        finally:
            store.close()
        second = progress.ArenaProgressStore(self.root, **config)
        try:
            self.assertTrue(second.replay_snapshot)
            self.assertEqual(second.replayed_cuts, 1)
            self.assertIsNone(second.read(self.key, self.identity))
            self.assertEqual(second.read(active, self.identity)["selected"], [3, 4])
            second.commit_tokens([(active, self.identity, [3, 4, 5])], {})
            second.snapshot_heads()
        finally:
            second.close()
        (self.root / progress.HEAD_INDEX).write_text("{}")
        fallback = progress.ArenaProgressStore(self.root, **config)
        try:
            self.assertFalse(fallback.replay_snapshot)
            self.assertEqual(fallback.replayed_cuts, 3)
            self.assertEqual(fallback.read(active, self.identity)["selected"], [3, 4, 5])
        finally:
            fallback.close()

    def test_m8_defers_arena_and_metadata_wal_until_first_write(self):
        store = progress.ArenaProgressStore(self.root, owned=True, wal_bytes=16384, snapshot_interval=256)
        try:
            self.assertIsNone(store.wal_fd)
            self.assertFalse(list(self.root.glob("wal-*")))
            self.assertFalse(list((self.root / "packs").glob("*.kv")))
            store.commit_tokens([(self.key, self.identity, [1])], {})
            self.assertIsNotNone(store.wal_fd)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
