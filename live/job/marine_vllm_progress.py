"""Request-local progress on a POSIX filesystem shared by decoder attempts."""
from collections import Counter, deque
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from dataclasses import dataclass
import errno
import hashlib
import json
import mmap
import os
from pathlib import Path
from queue import Empty, SimpleQueue
import re
import secrets
import shutil
import stat
import struct
from threading import Condition, Event, Lock, Thread
import time
import zlib


WAL_MAGIC = b"QPW1"
WAL_HEADER = struct.Struct("<4sII")
ALIGNMENT = 4096
ARENA_NAME = re.compile(r"packs/arena-(\d{4,})-(\d{4,})\.kv")
WAL_NAME = re.compile(r"wal-(\d{4,})-(\d{4,})\.log")
M7_LAYOUT = "m7-layout.json"
HEAD_INDEX = "active-heads.json"
DIRECT_UNSUPPORTED = (errno.EINVAL, errno.EOPNOTSUPP, errno.ENOSYS)


def _aligned(value):
    return (value + ALIGNMENT - 1) // ALIGNMENT * ALIGNMENT


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


@contextmanager
def prepared_pointer(path, value):
    temp = path.with_name(f".{path.name}-{secrets.token_hex(12)}.part")
    try:
        with temp.open("x", encoding="utf8") as target:
            json.dump(value, target, separators=(",", ":"))
            target.flush()
            os.fsync(target.fileno())
        yield temp
    finally:
        temp.unlink(missing_ok=True)


def publish(path, value):
    with prepared_pointer(path, value) as temp:
        os.replace(temp, path)
    sync_directory(path.parent)


def progress_limit(config, name, default):
    value = config.get(name, default)
    if type(value) is not int or value < 1:
        raise ValueError(f"{name} must be a positive integer")
    return value


def progress_storage(config):
    default = "arena" if config.get("qwenProgressFastPersist",True) else "files"
    storage = config.get("qwenProgressStorage",default)
    if storage not in ("arena", "files"):
        raise ValueError("qwenProgressStorage must be arena or files")
    return storage


def _check_identity(record, identity):
    if record["identity"] != identity:
        raise ValueError("Qwen request progress belongs to a different input or execution configuration")


def _validate_head(head):
    if type(head["version"]) is not int or head["version"] < 1 or head["previousVersion"] != head["version"] - 1:
        raise ValueError("Invalid Qwen progress version")
    first = head["metadata"].get("recomputeEnd", 0)
    if type(first) is not int or first < 0 or first % 16:
        raise ValueError("Invalid Qwen progress recomputeEnd")
    cursor = first
    for part in head["metadata"]["parts"]:
        if (not (re.fullmatch(r"[0-9a-f]{32}\.kv", part["file"]) or ARENA_NAME.fullmatch(part["file"]))
                or part["start"] != cursor or part["end"] <= cursor):
            raise ValueError("Invalid Qwen progress segment chain")
        cursor = part["end"]
    if head["metadata"]["kvEnd"] != cursor or cursor == first:
        raise ValueError("Incomplete Qwen progress segment chain")
    return head


class ProgressDirectory:
    def __init__(self, root):
        requested = Path(root)
        if not requested.is_absolute():
            raise ValueError("qwenProgressDirectory must be an absolute POSIX directory")
        self.root = requested.resolve(strict=True)
        if not self.root.is_dir():
            raise ValueError("qwenProgressDirectory must exist before the job starts")

    @contextmanager
    def locked(self, *, shared=False):
        import fcntl
        with (self.root / ".writer.lock").open("a+b") as lock:
            fcntl.flock(lock, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
            yield

    def directory(self, request):
        if not re.fullmatch(r"[a-f0-9]{64}", request):
            raise ValueError("Invalid Qwen progress requestId")
        return self.root / request

    def _claim_epoch(self):
        path = self.root / "epoch.json"
        self.epoch = (json.loads(path.read_bytes()) if path.exists() else 0) + 1
        publish(path,self.epoch)

    def _check_epoch(self):
        # A fresh pathname lookup is required because takeover replaces the inode.
        if json.loads((self.root / "epoch.json").read_bytes()) != self.epoch:
            raise RuntimeError("Qwen progress writer was superseded")

    def claim_owner(self):
        import fcntl
        fd = os.open(self.root / ".writer.lock", os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BaseException:
            os.close(fd)
            raise
        return fd


class ProgressStore(ProgressDirectory):
    def __init__(self, root, *, fast_persist=True):
        super().__init__(root)
        self.fast_persist = fast_persist
        self.request_locks = tuple(Lock() for _ in range(64))
        with self.locked():
            if any(WAL_NAME.fullmatch(path.name) for path in self.root.glob("wal-*.log")):
                raise ValueError("Arena progress exists. Use arena storage to resume this job.")
            self._claim_epoch()

    def read(self, request, identity):
        directory = self.directory(request)
        head_path = directory / "latest.json"
        try:
            head = json.loads(head_path.read_bytes())
        except FileNotFoundError:
            return None
        _check_identity(head,identity)
        return _validate_head(head)

    def commit(self, request, identity, previous, selected, metadata, directory, *, obj=None, timing=None):
        if obj is None:
            obj, = json.loads((directory / "ready.json").read_bytes())["objects"]
        if (obj["metadata"] != metadata or obj["key"] != request
                or not re.fullmatch(r"[0-9]+\.kv", obj["file"])):
            raise ValueError("Qwen progress export disagrees with the frozen request")
        source = directory / obj["file"]
        if source.stat().st_size != obj["bytes"] or not re.fullmatch(r"[0-9a-f]{64}", obj["sha256"]):
            raise ValueError("Invalid Qwen progress export size or checksum")
        if (metadata["start"] != (previous["metadata"]["kvEnd"] if previous and metadata["start"] else 0)
                or not metadata["start"] < metadata["end"] == metadata["kvEnd"]):
            raise ValueError("Qwen progress export does not extend its predecessor")
        data_start = time.monotonic_ns()
        destination = self.directory(request)
        if not destination.is_dir():
            destination.mkdir(exist_ok=True)
            sync_directory(self.root)
        segment = f"{secrets.token_hex(16)}.kv"
        with source.open("rb") as handle:
            os.fsync(handle.fileno())
        # The immutable segment is durable before publication. A process killed
        # here leaves an orphan that cannot supersede the published progress.
        os.replace(source, destination / segment)
        sync_directory(destination)
        data_end = time.monotonic_ns()
        prefix = previous["metadata"]["parts"] if metadata["start"] else []
        parts = prefix + [dict(file=segment, start=metadata["start"], end=metadata["kvEnd"],
                               sha256=obj["sha256"], bytes=obj["bytes"])]
        prior_version = previous["version"] if previous else 0
        record = dict(version=prior_version+1, previousVersion=prior_version, writerEpoch=self.epoch,
                      identity=identity, selected=selected, metadata=dict(metadata, parts=parts),
                      committedNs=time.time_ns())
        head = destination / "latest.json"
        if self.fast_persist:
            guard = self.request_locks[int(request[:2], 16) % len(self.request_locks)]
            with prepared_pointer(head, record) as temp:
                lock_start = time.monotonic_ns()
                # Shared epoch fencing protects the rename. The striped lock keeps the
                # compare-and-swap atomic even if a caller submits a duplicate request.
                with guard, self.locked(shared=True):
                    lock_acquired = time.monotonic_ns()
                    self._check_predecessor(request, identity, prior_version)
                    os.replace(temp, head)
            sync_directory(destination)
        else:
            lock_start = time.monotonic_ns()
            with self.locked():
                lock_acquired = time.monotonic_ns()
                self._check_predecessor(request, identity, prior_version)
                publish(head, record)
        if timing is not None:
            lock_wait = lock_acquired-lock_start
            timing.update(fsyncDataNs=data_end-data_start, lockWaitNs=lock_wait,
                          publishMetaNs=time.monotonic_ns()-data_end-lock_wait)
        return record

    def _check_predecessor(self, request, identity, version):
        self._check_epoch()
        current = self.read(request, identity)
        if (current["version"] if current else 0) != version:
            raise RuntimeError("Qwen progress predecessor changed during publication")


def _pwrite_all(fd, data, offset):
    remaining = memoryview(data)
    while remaining:
        written = os.pwrite(fd,remaining,offset)
        if not written:
            raise OSError("Short write while saving Qwen progress")
        remaining = remaining[written:]
        offset += written


def _zero_wal(path, capacity):
    fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
    try:
        zeros = bytes(1 << 20)
        for offset in range(0, capacity, len(zeros)):
            _pwrite_all(fd, zeros[:min(len(zeros), capacity - offset)], offset)
        os.fsync(fd)
    except BaseException:
        path.unlink(missing_ok=True)
        raise
    finally:
        os.close(fd)


def prepare_token_wal(config, directory):
    capacity = min(_aligned(progress_limit(config, "qwenProgressWalBytes", 16 << 20)),
                   _aligned(progress_limit(config, "qwenProgressInitialTokenWalBytes", 2 << 20)))
    path = directory / f".token-wal-{os.getpid()}-{secrets.token_hex(8)}.reserve"
    _zero_wal(path, capacity)
    return path


def _adopt_wal(reserve, path, capacity):
    if reserve is None:
        return False
    try:
        info = reserve.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_uid != os.getuid() or info.st_size != capacity:
            return False
        os.link(reserve, path, follow_symlinks=False)
    except OSError as error:
        if error.errno not in (errno.ENOENT, errno.EXDEV, errno.EPERM, errno.EOPNOTSUPP):
            raise
        return False
    reserve.unlink()
    return True


def _wal_frame(epoch,cut,committed,entries):
    payload = json.dumps(dict(writerEpoch=epoch,cut=cut,committedNs=committed,entries=entries),
                         separators=(",", ":")).encode()
    prefix = struct.pack("<4sI",WAL_MAGIC,len(payload))
    return prefix + struct.pack("<I",zlib.crc32(payload,zlib.crc32(prefix))) + payload


def _token_digest(selected):
    return hashlib.sha256(json.dumps(selected,separators=(",", ":")).encode()).hexdigest()


class ArenaProgressStore(ProgressDirectory):
    """One WAL frame publishes every member of a cut after its arena data is durable."""

    def __init__(self, root, *, arena_bytes=1<<30, wal_bytes=64<<20, append_arena=False, slice_bytes=0,
                 owned=False, sync_wal=False, direct_wal=False, initial_wal_bytes=None, prepared_wal=None,
                 snapshot_interval=0):
        super().__init__(root)
        self.arena_bytes, self.wal_bytes = _aligned(arena_bytes), _aligned(wal_bytes)
        self.arena_fd = self.wal_fd = self.owner_fd = None
        self.arena_index = self.wal_index = 0
        self.wal_offset = self.wal_capacity = 0
        self.next_cut = 0
        self.heads = {}
        self.retired = set()
        self.snapshot_interval = snapshot_interval
        self.cursor = None
        self.snapshot_due = False
        self.snapshot_cuts = 0
        self.arena_syncing = Event()
        self.failed = False
        self.append_arena = append_arena
        self.slice_bytes = slice_bytes
        self.sync_wal = sync_wal or bool(slice_bytes)
        self.direct_wal = direct_wal
        self.wal_direct = False
        self.wal_buffer = None
        try:
            if owned:
                self.owner_fd = self.claim_owner()
            with nullcontext() if owned else self.locked():
                if not owned and (self.root / M7_LAYOUT).exists():
                    raise ValueError("M7 progress exists. Use M7 to resume this job.")
                self._claim_epoch()
                if not sync_wal:
                    (self.root / "packs").mkdir(exist_ok=True)
                replay_started = time.monotonic_ns()
                self._replay()
                self.replay_ns = time.monotonic_ns() - replay_started
                if not self.append_arena and not owned:
                    self._roll_arena(0)
                started = time.monotonic_ns()
                self.initial_wal_reused = False
                if not snapshot_interval or self.sync_wal:
                    self.initial_wal_reused = self._roll_wal(0, initial_bytes=initial_wal_bytes, prepared=prepared_wal)
                self.initial_wal_ns = time.monotonic_ns() - started
        except BaseException:
            self.close()
            raise

    def _allocate(self, relative, capacity, *, data_sync=False):
        path = self.root / relative
        access = os.O_RDWR if capacity else os.O_WRONLY
        if data_sync:
            access |= os.O_DSYNC
        fd = os.open(path,os.O_CREAT | os.O_EXCL | access,0o600)
        try:
            if capacity:
                os.posix_fallocate(fd,0,capacity)
                if relative.startswith("packs/"):
                    self._sync_arena(fd)
                else:
                    os.fdatasync(fd)
            sync_directory(path.parent)
        except BaseException:
            os.close(fd)
            raise
        return fd

    def _sync_arena(self, fd):
        self.arena_syncing.set()
        try:
            os.fdatasync(fd)
        finally:
            self.arena_syncing.clear()

    def _roll_arena(self, minimum):
        name = f"packs/arena-{self.epoch:04d}-{self.arena_index:04d}.kv"
        capacity = max(self.arena_bytes,_aligned(minimum))
        fd = self._allocate(name,0 if self.append_arena else capacity,data_sync=bool(self.slice_bytes))
        if self.arena_fd is not None:
            os.close(self.arena_fd)
        self.arena_fd, self.arena_name = fd, name
        self.arena_capacity, self.arena_offset = capacity,0
        self.arena_index += 1

    def _roll_wal(self, minimum, *, initial_bytes=None, prepared=None):
        name = f"wal-{self.epoch:04d}-{self.wal_index:04d}.log"
        target = self.wal_bytes if initial_bytes is None else min(self.wal_bytes, _aligned(initial_bytes))
        capacity = max(target, _aligned(minimum))
        reused = False
        if self.sync_wal:
            path = self.root/name
            reused = _adopt_wal(prepared, path, capacity)
            if not reused:
                _zero_wal(path, capacity)
            sync_directory(path.parent)
            fd, direct = self._open_wal(path)
        else:
            fd = self._allocate(name,capacity)
            direct = False
        if self.wal_fd is not None:
            os.close(self.wal_fd)
        self.wal_fd = fd
        self.wal_name, self.wal_direct = name, direct
        self.wal_capacity, self.wal_offset = capacity,0
        self.wal_index += 1
        return reused

    def _open_wal(self, path):
        flags = os.O_RDWR | os.O_DSYNC | os.O_NOFOLLOW
        if self.direct_wal and hasattr(os,"O_DIRECT"):
            try:
                return os.open(path, flags | os.O_DIRECT), True
            except OSError as error:
                if error.errno not in DIRECT_UNSUPPORTED:
                    raise
        return os.open(path, flags), False

    def _write_wal(self, frames):
        if self.wal_direct:
            size = _aligned(len(frames))
            if self.wal_buffer is None or len(self.wal_buffer)<size:
                if self.wal_buffer is not None:
                    self.wal_buffer.close()
                self.wal_buffer = mmap.mmap(-1, size)
            self.wal_buffer[:len(frames)] = frames
            self.wal_buffer[len(frames):size] = bytes(size-len(frames))
            try:
                with memoryview(self.wal_buffer)[:size] as payload:
                    written = os.pwrite(self.wal_fd, payload, self.wal_offset)
                if written != size:
                    raise OSError(errno.EIO, "Short direct write to Qwen Token WAL")
                return
            except OSError as error:
                if error.errno not in DIRECT_UNSUPPORTED:
                    raise
                # A filesystem can accept open(O_DIRECT) and reject the write.
                buffered = os.open(self.root/self.wal_name, os.O_RDWR | os.O_DSYNC | os.O_NOFOLLOW)
                os.close(self.wal_fd)
                self.wal_fd, self.wal_direct = buffered, False
        _pwrite_all(self.wal_fd,frames,self.wal_offset)

    def close(self):
        try:
            if self.owner_fd is not None and self.arena_fd is not None and not self.failed:
                os.ftruncate(self.arena_fd,self.arena_offset)
        finally:
            if self.wal_buffer is not None:
                self.wal_buffer.close()
                self.wal_buffer = None
            for name in ("arena_fd","wal_fd","owner_fd"):
                fd = getattr(self,name)
                if fd is not None:
                    setattr(self,name,None)
                    os.close(fd)

    def retire(self, requests):
        for key in requests:
            self.retired.add(key)
            self.heads.pop(key, None)

    def snapshot_heads(self):
        if not self.snapshot_interval or self.cursor is None or self.failed:
            return
        snapshot = dict(version=1, root=str(self.root), cursor=self.cursor, heads=self.heads,
                        retired=sorted(self.retired))
        payload = json.dumps(snapshot, separators=(",", ":"))
        try:
            publish(self.root / HEAD_INDEX, dict(data=payload, sha256=hashlib.sha256(payload.encode()).hexdigest()))
        except OSError:
            return  # The retained WAL remains authoritative when the cache cannot be replaced.
        self.snapshot_due = False
        self.snapshot_cuts = 0

    def _load_head_snapshot(self, logs):
        if not self.snapshot_interval:
            return None
        try:
            wrapper = json.loads((self.root / HEAD_INDEX).read_bytes())
            payload = wrapper["data"]
            if hashlib.sha256(payload.encode()).hexdigest() != wrapper["sha256"]:
                return None
            snapshot = json.loads(payload)
            name, offset, cut = snapshot["cursor"]
            wal = next((item[2] for item in logs if item[2].name == name), None)
            if (snapshot["version"] != 1 or snapshot["root"] != str(self.root) or wal is None
                    or type(offset) is not int or not 0 <= offset <= _aligned(wal.stat().st_size) or offset % ALIGNMENT
                    or type(cut) is not int or cut < 0):
                return None
            heads = snapshot["heads"]
            retired = set(snapshot["retired"])
            if not isinstance(heads, dict) or retired.intersection(heads):
                return None
            for key in (*heads, *retired):
                self.directory(key)
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return None
        self.heads.update(heads)
        self.retired = retired
        self.cursor = name, offset, cut
        return self.cursor

    def read(self, request, identity):
        self.directory(request)
        record = self.heads.get(request)
        if record is not None:
            _check_identity(record,identity)
        return record

    @classmethod
    def recover_heads(cls, root, *, live=False):
        """Read the CRC-validated WAL. Live reads are only for fault-test observation."""
        store = cls.__new__(cls)
        ProgressDirectory.__init__(store,root)
        store.heads = {}
        store.retired = set()
        store.snapshot_interval = 0
        store.cursor = None
        with nullcontext() if live else store.locked():
            store._replay()
            layout = store.root / M7_LAYOUT
            if layout.is_file():
                tokens = cls.recover_heads(Path(json.loads(layout.read_bytes())["tokenDirectory"]),live=live)
                for key, record in tokens.items():
                    store.heads[key] = _merge_progress(store.heads.get(key),record,record["identity"])
        return store.heads

    def _records(self, epoch, committed, entries, overlay=None):
        updates = {}
        if not entries:
            raise ValueError("Empty Qwen progress cut")
        for entry in entries:
            request = entry["requestId"]
            self.directory(request)
            previous = overlay.get(request) if overlay is not None else None
            if previous is None:
                previous = self.read(request,entry["identity"])
            else:
                _check_identity(previous,entry["identity"])
            version = previous["version"] if previous is not None else 0
            if request in updates or entry["previousVersion"] != version or entry["version"] != version+1:
                raise ValueError("Invalid Qwen progress batch predecessor")
            meta, part, selected = entry["metadata"],entry["part"],entry["selected"]
            start, end = meta["start"],meta["kvEnd"]
            token_advance = entry.get("tokenAdvance") is True
            if (meta["requestId"] != request or meta["end"] != end
                    or (not token_advance and not 0 <= start < end)
                    or (previous is not None and selected[:len(previous["selected"])] != previous["selected"])):
                raise ValueError("Invalid Qwen progress arena range or prefix")
            if token_advance:
                if (part is not None or start or end or not selected or meta.get("tokenOnly") is not True
                        or meta.get("m6TokenOnly") is not True or meta["selectedTokenSha256"] != _token_digest(selected)):
                    raise ValueError("Invalid Qwen token WAL advance")
                if previous and previous["metadata"]["parts"]:
                    meta = previous["metadata"]
                    parts = meta["parts"]
                else:
                    parts = []
            elif meta.get("tokenOnly") is True:
                if part is not None or start or meta["selectedTokenSha256"] != _token_digest(selected):
                    raise ValueError("Invalid token-only Qwen progress")
                parts = []
            else:
                arena = ARENA_NAME.fullmatch(part["file"]) if part is not None else None
                recompute = meta.get("recomputeEnd", 0)
                prior = previous["metadata"] if previous and previous["metadata"]["parts"] else None
                if (type(recompute) is not int or not 0 <= recompute <= start or recompute % 16
                        or (prior and recompute != prior.get("recomputeEnd",0))):
                    raise ValueError("Invalid Qwen progress recompute boundary")
                if (not arena or int(arena[1]) != epoch or type(part["offset"]) is not int or part["offset"] < 0
                        or type(part["bytes"]) is not int or part["bytes"] <= 0 or (part["start"],part["end"]) != (start,end)
                        or not re.fullmatch(r"[0-9a-f]{64}",part["sha256"])
                        or (start != recompute and (prior is None or prior["kvEnd"] != start))):
                    raise ValueError("Invalid Qwen progress arena part or predecessor")
                parts = (prior["parts"] if start != recompute else []) + [part]
            updates[request] = dict(version=version+1,previousVersion=version,writerEpoch=epoch,
                                    identity=entry["identity"],selected=selected,
                                    metadata=dict(meta,parts=parts),committedNs=committed)
        return updates

    def _replay(self):
        for folder in self.root.iterdir():
            if re.fullmatch(r"[0-9a-f]{64}",folder.name) and (folder/"latest.json").is_file():
                self.heads[folder.name] = _validate_head(json.loads((folder/"latest.json").read_bytes()))
        logs = sorted((int(match[1]),int(match[2]),p) for p in self.root.glob("wal-*.log")
                      if (match:=WAL_NAME.fullmatch(p.name)))
        saved = self._load_head_snapshot(logs)
        self.replay_snapshot = saved is not None
        self.replayed_cuts = 0
        prior_epoch = None
        for epoch, _, path in logs:
            if saved and path.name != saved[0]:
                continue
            if epoch != prior_epoch:
                cut = 0
                prior_epoch = epoch
            with path.open("rb") as wal:
                capacity = os.fstat(wal.fileno()).st_size
                offset = 0
                if saved:
                    _, offset, cut = saved
                    saved = None
                while offset + WAL_HEADER.size <= capacity:
                    wal.seek(offset)
                    header = wal.read(WAL_HEADER.size)
                    if len(header) != WAL_HEADER.size:
                        break
                    magic,length,checksum = WAL_HEADER.unpack(header)
                    if magic != WAL_MAGIC or not 0 < length <= min(64<<20,capacity-offset-WAL_HEADER.size):
                        break  # Preallocated zeros or a torn tail.
                    payload = wal.read(length)
                    if len(payload) != length or zlib.crc32(payload,zlib.crc32(header[:8])) != checksum:
                        break
                    frame = json.loads(payload)
                    if frame["writerEpoch"] != epoch or frame["cut"] != cut:
                        raise ValueError("Invalid Qwen progress WAL cut order")
                    entries = [entry for entry in frame["entries"] if entry["requestId"] not in self.retired]
                    if entries:
                        self.heads.update(self._records(epoch,frame["committedNs"],entries))
                    offset = _aligned(offset+WAL_HEADER.size+length)
                    cut += 1
                    self.replayed_cuts += 1
                self.cursor = path.name, offset, cut
        if self.snapshot_interval and self.replayed_cuts:
            self.snapshot_due = True

    def _write_members(self, objects, directory, cursor, yield_to_tokens=None, finished=None):
        if yield_to_tokens is not None:
            # These Arena descriptors use O_DSYNC. Each slice has reached
            # data-integrity completion before the token mailbox is serviced.
            discarded = set()
            bytes_written = syncs = 0
            for obj in objects:
                size = obj["bytes"]
                key = obj["key"]
                if finished is not None and finished(key):
                    discarded.add(key)
                    cursor += size
                    continue
                with self._payload_slices(obj,directory) as chunks:
                    written = 0
                    for chunk in chunks:
                        if finished is not None and finished(key):
                            discarded.add(key)
                            break
                        _pwrite_all(self.arena_fd,chunk,cursor+written)
                        written += len(chunk)
                        syncs += 1
                        yield_to_tokens()
                    bytes_written += written
                    if key not in discarded and written != size:
                        raise OSError("Short staged KV read while saving Qwen progress")
                cursor += size
            return cursor,discarded,bytes_written,syncs
        small = bytearray()
        for obj in objects:
            payload = obj.get("payload")
            size = obj["bytes"]
            if payload is not None and len(payload) != size:
                raise ValueError("Incorrect in-memory KV segment length")
            if payload is not None and len(small)+size <= 4<<20:
                small.extend(payload)
            else:
                if small:
                    _pwrite_all(self.arena_fd,small,cursor-len(small))
                    small.clear()
                if payload is not None:
                    _pwrite_all(self.arena_fd,payload,cursor)
                else:
                    if not re.fullmatch(r"\d+\.kv",obj["file"]):
                        raise ValueError("Invalid staged KV file")
                    with (directory/obj["file"]).open("rb",buffering=0) as source:
                        if os.fstat(source.fileno()).st_size != size:
                            raise ValueError("Incorrect staged KV segment length")
                        written = 0
                        while data := source.read(1<<20):
                            _pwrite_all(self.arena_fd,data,cursor+written)
                            written += len(data)
                        if written != size:
                            raise OSError("Short staged KV read while saving Qwen progress")
            cursor += size
        if small:
            _pwrite_all(self.arena_fd,small,cursor-len(small))
        return cursor

    @contextmanager
    def _payload_slices(self, obj, directory):
        payload, size = obj.get("payload"), obj["bytes"]
        if payload is not None:
            if len(payload) != size:
                raise ValueError("Incorrect in-memory KV segment length")
            view = memoryview(payload)
            yield (view[i:i+self.slice_bytes] for i in range(0,size,self.slice_bytes))
        else:
            if not re.fullmatch(r"\d+\.kv",obj["file"]):
                raise ValueError("Invalid staged KV file")
            with (directory/obj["file"]).open("rb",buffering=0) as source:
                if os.fstat(source.fileno()).st_size != size:
                    raise ValueError("Incorrect staged KV segment length")
                yield iter(lambda:source.read(self.slice_bytes),b"")

    def commit_batch(self, cut, members, objects, directory, timing):
        if self.failed or cut != self.next_cut or len(members) != len(objects) or not members:
            raise RuntimeError("Invalid Qwen WAL writer state or cut order")
        result, = self.commit_group([(list(zip(members,objects)),directory)],timing)
        return result

    def commit_group(self, cuts, timing, yield_to_tokens=None, finished=None):
        if self.failed or not cuts or any(not members for members,_ in cuts):
            raise RuntimeError("Invalid Qwen WAL writer state or cut group")
        self.failed = True  # An I/O failure ends this writer generation.
        begin = time.monotonic_ns()
        byte_count = sum(obj["bytes"] for members,_ in cuts for _,obj in members if obj is not None)
        if byte_count and (self.arena_fd is None or self.arena_offset+byte_count > self.arena_capacity):
            self._roll_arena(byte_count)
        cursor = end = self.arena_offset if byte_count else 0
        groups = []
        written = syncs = discarded_count = 0
        for members,directory in cuts:
            prepared, objects = [],[]
            for (request,identity,selected,meta),obj in members:
                part = None
                if obj is not None:
                    if obj["key"] != request or obj["metadata"] != meta or meta.get("tokenOnly"):
                        raise ValueError("Qwen progress export disagrees with the frozen request")
                    part = dict(file=self.arena_name,offset=cursor,bytes=obj["bytes"],sha256=obj["sha256"],
                                start=meta["start"],end=meta["kvEnd"])
                    cursor += obj["bytes"]
                    objects.append(obj)
                prepared.append(dict(requestId=request,identity=identity,selected=selected,metadata=meta,part=part))
            if yield_to_tokens is not None:
                end,discarded,actual,count = self._write_members(objects,directory,end,yield_to_tokens,finished)
                written += actual
                syncs += count
                prepared = [entry for entry in prepared if entry["requestId"] not in discarded]
                discarded_count += len(discarded)
            else:
                end = self._write_members(objects,directory,end)
            groups.append(prepared)
        if byte_count and yield_to_tokens is None:
            self._sync_arena(self.arena_fd)
            written,syncs = byte_count,1
        data_end = time.monotonic_ns()
        real_groups = [group for group in groups if group]
        merge_tokens = yield_to_tokens is not None or self.owner_fd is not None
        published = iter(self._publish_groups(real_groups,timing,merge_tokens=merge_tokens) if real_groups else [])
        if byte_count:
            self.arena_offset = _aligned(end)
        self.failed = False
        timing.update(fsyncDataNs=data_end-begin,arenaDataSyncs=syncs)
        if yield_to_tokens is not None:
            timing.update(arenaWrittenBytes=written,discardedMembers=discarded_count)
        return [next(published) if group else {} for group in groups]

    def commit_tokens(self, advances, timing):
        rows = []
        for request,identity,selected in advances:
            if request in self.retired:
                continue
            previous = self.read(request,identity)
            if previous and len(previous["selected"]) >= len(selected):
                if previous["selected"][:len(selected)] != selected:
                    raise ValueError("Conflicting Qwen token WAL prefix")
                continue
            meta = dict(requestId=request,start=0,end=0,kvEnd=0,tokenOnly=True,m6TokenOnly=True,
                        selectedTokenSha256=_token_digest(selected))
            rows.append(dict(requestId=request,identity=identity,selected=selected,metadata=meta,part=None,tokenAdvance=True))
        return self._publish_groups([rows],timing)[0] if rows else {}

    def _publish_groups(self, groups, timing, *, merge_tokens=False):
        overlay, publications = {},[]
        committed = time.time_ns()
        frames = bytearray()
        for index,publication in enumerate(groups):
            for entry in publication:
                request = entry["requestId"]
                previous = overlay.get(request) or self.read(request,entry["identity"])
                version = previous["version"] if previous else 0
                selected = entry["selected"]
                if merge_tokens and previous and len(previous["selected"]) > len(selected):
                    if previous["selected"][:len(selected)] != selected:
                        raise ValueError("KV cut differs from the durable Qwen output prefix")
                    entry["selected"] = previous["selected"]
                entry.update(version=version+1,previousVersion=version)
            updates = self._records(self.epoch,committed,publication,overlay)
            overlay.update(updates)
            publications.append(updates)
            frames.extend(bytes(_aligned(len(frames))-len(frames)))
            frame = _wal_frame(self.epoch,self.next_cut+index,committed,publication)
            if len(frame)-WAL_HEADER.size > 64<<20:
                raise ValueError("Qwen progress WAL frame exceeds the supported size")
            frames.extend(frame)
        lock_started = time.monotonic_ns()
        with nullcontext() if self.owner_fd is not None else self.locked(shared=True):
            lock_acquired = time.monotonic_ns()
            if self.owner_fd is None:
                self._check_epoch()
            if self.wal_fd is None or self.wal_offset+len(frames) > self.wal_capacity:
                self.snapshot_due |= self.wal_fd is not None
                self._roll_wal(len(frames))
            self._write_wal(frames)
            if not self.sync_wal:
                os.fdatasync(self.wal_fd)
            self.heads.update(overlay)
        self.wal_offset = _aligned(self.wal_offset+len(frames))
        self.next_cut += len(groups)
        self.cursor = self.wal_name, self.wal_offset, self.next_cut
        self.snapshot_cuts += len(groups)
        self.snapshot_due |= self.snapshot_cuts >= self.snapshot_interval > 0
        timing.update(lockWaitNs=lock_acquired-lock_started,publishMetaNs=time.monotonic_ns()-lock_acquired,
                      walSyncs=1,walBytes=len(frames))
        if self.direct_wal:
            timing.update(walDirect=self.wal_direct,walPhysicalBytes=_aligned(len(frames)) if self.wal_direct else len(frames))
        return publications


def _merge_progress(baseline, tokens, identity):
    if baseline is None or tokens is None:
        return baseline or tokens
    _check_identity(baseline,identity)
    _check_identity(tokens,identity)
    first, second = baseline["selected"], tokens["selected"]
    count = min(len(first),len(second))
    if first[:count] != second[:count]:
        raise ValueError("Qwen Arena and Token WAL disagree on the saved token prefix")
    return dict(baseline,selected=second if len(second)>len(first) else first,
                version=baseline["version"]+tokens["version"],
                previousVersion=baseline["version"]+tokens["version"]-1,
                committedNs=max(baseline["committedNs"],tokens["committedNs"]))


def _open_token_store(arena, config, prepared_wal=None, *, snapshot_interval=0):
    base = config.get("qwenTokenWalDirectory")
    if base is None:
        directory = arena.root / "token-wal"
    else:
        base = ProgressDirectory(base).root
        directory = base / ("qwen-tokens-" + hashlib.sha256(os.fsencode(arena.root)).hexdigest())
    marker = arena.root / M7_LAYOUT
    layout = dict(version=1,tokenDirectory=str(directory))
    if marker.exists():
        if json.loads(marker.read_bytes()) != layout or not directory.is_dir():
            raise ValueError("M7 Token WAL directory differs from the saved layout")
    else:
        directory.mkdir(mode=0o700,exist_ok=True)
        sync_directory(directory.parent)
        publish(marker,layout)
    if directory.resolve() != directory:
        raise ValueError("M7 Token WAL directory must not be a symlink")
    m8 = config.get("qwenProgressArenaMode") == "m8"
    initial = progress_limit(config,"qwenProgressInitialTokenWalBytes",2<<20) if m8 else None
    return ArenaProgressStore(directory,append_arena=True,owned=True,sync_wal=True,
                              direct_wal=m8,initial_wal_bytes=initial,
                              prepared_wal=prepared_wal if m8 else None,
                              snapshot_interval=snapshot_interval,
                              wal_bytes=progress_limit(config,"qwenProgressWalBytes",16<<20))


@dataclass
class PendingVersion:
    seq: object
    item: dict
    selected: list
    previous: dict | None
    predecessor: Future | None
    result: Future


class BatchStage:
    def __init__(self, directory, members, submitted_ns):
        self.directory = directory
        self.members = members
        self.submitted_ns = submitted_ns
        self.done = Future()
        self.remaining = len(members)
        self.lock = Lock()
        self.error = None
        for member in members:
            member.result.add_done_callback(self._finished)

    def _finished(self, future):
        with self.lock:
            self.error = self.error or future.exception()
            self.remaining -= 1
            if self.remaining:
                return
        try:
            shutil.rmtree(self.directory)
        except OSError as error:
            self.error = self.error or error
        if self.error is None:
            self.done.set_result(None)
        else:
            self.done.set_exception(self.error)


@dataclass
class ArenaCut:
    cut: int
    directory: Path
    members: dict
    kv_keys: tuple
    copy: Future | None
    size: int
    started: int


class ArenaWriter:
    """Drain the ready FIFO without waiting for more cuts to fill a disk write."""

    def __init__(self, store, group_bytes, *, name="qwen-wal"):
        self.store = store
        self.group_bytes = group_bytes
        self.work = deque()
        self.token_mailbox = {}
        self.token_flushing = False
        self.retire_pending = set()
        self.wake = Condition()
        self.completed = SimpleQueue()
        self.pending = Counter()
        self.finished = set()
        self.bytes = self.cuts = 0
        self.error = None
        self.closing = False
        self.bandwidth = None
        self.thread = Thread(target=self._run,name=name,daemon=True)
        self.thread.start()

    def capacity(self):
        with self.wake:
            if self.error is not None:
                raise self.error
            return self.cuts,self.bytes

    def wait_capacity(self, count, size, max_cuts, max_bytes, timeout):
        with self.wake:
            def available():
                return self.error is not None or not self.cuts or (
                    self.cuts+count <= max_cuts and self.bytes+size <= max_bytes)
            if not self.wake.wait_for(available,timeout):
                raise TimeoutError("Qwen WAL queue did not drain")
            if self.error is not None:
                raise self.error

    def submit(self, task):
        with self.wake:
            if self.error is not None:
                raise self.error
            # An adjacent, queued metadata cut can keep the newest prefix per
            # request. Never modify a cut once taken by the writer.
            if not task.copy and self.work and self.work[-1].copy is None:
                previous = self.work[-1]
                self.pending.update(task.members.keys()-previous.members.keys())
                previous.members.update(task.members)
            else:
                self.work.append(task)
                self.pending.update(task.members.keys())
            self.bytes += task.size
            self.cuts += bool(task.copy)
            self.wake.notify_all()
        if task.copy is not None:
            task.copy.add_done_callback(self._ready)

    def _ready(self, unused):
        with self.wake:
            self.wake.notify_all()

    def submit_tokens(self, seq, count):
        self.submit_tokens_batch([(seq.request_id,seq.progress_identity,seq.selected[:count])])

    def tokens_idle(self):
        with self.wake:
            return not self.token_mailbox and not self.token_flushing

    def submit_tokens_batch(self, items):
        if not items:
            return
        now = time.monotonic_ns()
        with self.wake:
            if self.error is not None:
                raise self.error
            for key,identity,selected in items:
                self.token_mailbox[key] = identity,selected,now
            self.wake.notify_all()

    def wait_tokens(self, targets, timeout):
        with self.wake:
            if not self.wake.wait_for(lambda:self.error is not None or all(
                    len(self.store.heads.get(key,{}).get("selected",())) >= count
                    for key,count in targets.items()),timeout):
                raise TimeoutError("Qwen token WAL did not reach the required position")
            if self.error is not None:
                raise self.error

    def _flush_tokens(self):
        with self.wake:
            if not self.token_mailbox:
                return
            pending, self.token_mailbox = self.token_mailbox,{}
            self.token_flushing = True
        try:
            timing = {}
            started = time.monotonic_ns()
            records = self.store.commit_tokens(((key,identity,selected) for key,(identity,selected,_) in pending.items()),timing)
            finished = time.monotonic_ns()
            if records:
                self.completed.put((None,[],dict(channel="tokens",members=len(records),tokenOnlyMembers=len(records),
                                                 durableTokenCounts={key:len(r["selected"]) for key,r in records.items()},
                                                 tokenWaitNs=[finished-pending[key][2] for key in records],
                                                 tokenFlushNs=finished-started,**timing)))
        finally:
            with self.wake:
                self.token_flushing = False
                self.wake.notify_all()

    def _retire(self, key):
        self.pending[key] -= 1
        if self.pending[key] == 0:
            del self.pending[key]
            self.finished.discard(key)

    def mark_finished(self, key):
        with self.wake:
            self.token_mailbox.pop(key,None)
            if self.store.snapshot_interval and key not in self.store.retired:
                self.retire_pending.add(key)
                self.wake.notify_all()
            if key in self.pending:
                self.finished.add(key)
                if self.work and self.work[-1].copy is None and key in self.work[-1].members:
                    del self.work[-1].members[key]
                    self._retire(key)

    def _is_finished(self, key):
        with self.wake:
            return key in self.finished

    def _take(self):
        with self.wake:
            def ready():
                return self.token_mailbox or (self.work and (self.work[0].copy is None or self.work[0].copy.done())) or (
                    self.closing and not self.work)
            while True:
                self.wake.wait_for(lambda: ready() or self.retire_pending)
                if self.retire_pending:
                    self.store.retire(self.retire_pending)
                    self.retire_pending.clear()
                if ready():
                    break
            if self.token_mailbox:
                return None
            tasks, size = [],0
            while self.work:
                task = self.work[0]
                if (task.copy is not None and not task.copy.done()) or (tasks and size+task.size>self.group_bytes):
                    break
                tasks.append(self.work.popleft())
                size += task.size
            return tasks

    def _write(self, tasks):
        cuts, overview = [],[]
        timing = dict(fsyncDataNs=0,lockWaitNs=0,publishMetaNs=0,arenaDataSyncs=0,walSyncs=0,walBytes=0)
        stats = dict(memoryBytes=0,readbackBytes=0,bytes=0,prunedBytes=0,prunedMembers=0,tokenOnlyMembers=0)
        completed = []
        try:
            for task in tasks:
                copied = task.copy.result() if task.copy is not None else {}
                objects = copied.get("objects",[])
                if len(objects)!=len(task.kv_keys):
                    raise ValueError("Unexpected number of Qwen progress exports")
                exported = dict(zip(task.kv_keys,objects))
                rows, report = [],[]
                with self.wake:
                    pruned = (self.finished | self.store.retired).intersection(task.members)
                released = 0
                for key,member in task.members.items():
                    obj = exported.get(key)
                    if key in pruned:
                        stats["prunedMembers"] += 1
                        if obj is not None:
                            released += obj["bytes"]
                            obj.pop("payload",None)
                        continue
                    if obj is not None:
                        stats["bytes"] += obj["bytes"]
                        if "payload" in obj:
                            stats["memoryBytes"] += obj["bytes"]
                        stats["readbackBytes"] += obj["readbackBytes"]
                    else:
                        stats["tokenOnlyMembers"] += 1
                    rows.append(((key,member.seq.progress_identity,member.selected,member.item["metadata"]),obj))
                    report.append((member,dict(copyQueueNs=copied.get("copyQueueNs",0),
                                               d2hAndWriteNs=copied.get("d2hAndWriteNs",0),
                                               sha256Ns=obj.get("sha256Ns",0) if obj is not None else 0,
                                               readbackBytes=obj.get("readbackBytes",0) if obj is not None else 0)))
                if released:
                    with self.wake:
                        task.size -= released
                        self.bytes -= released
                        self.wake.notify_all()
                    stats["prunedBytes"] += released
                if rows:
                    cuts.append((rows,task.directory))
                    overview.append((task.started,report))
            if cuts:
                updates = (self.store.commit_group(cuts,timing,self._flush_tokens,self._is_finished) if self.store.slice_bytes
                           else self.store.commit_group(cuts,timing))
                if self.store.slice_bytes:
                    written = timing.pop("arenaWrittenBytes")
                    stats["prunedBytes"] += stats["bytes"]-written
                    stats["bytes"] = written
                    stats["prunedMembers"] += timing.pop("discardedMembers")
                if stats["bytes"] and self.store.owner_fd is not None:
                    speed = stats["bytes"] * 1e9 / max(timing["fsyncDataNs"], 1)
                    self.bandwidth = speed if self.bandwidth is None else .2*speed + .8*self.bandwidth
                now = time.monotonic_ns()
                for records,(started,report) in zip(updates,overview):
                    completed.extend((m,saved,dict(t,totalCommitNs=now-started,**timing)) for m,t in report
                                     if (saved:=records.get(m.item["key"])) is not None)
        finally:
            self._cleanup(tasks)
        self.completed.put((tasks[-1].cut,completed,dict(stats,**timing,cuts=len(cuts),members=len(completed))))

    def _cleanup(self, tasks):
        for task in tasks:
            if task.copy is not None:
                try:
                    copied = task.copy.result()
                except Exception:
                    pass
                else:
                    for obj in copied.get("objects",[]):
                        obj.pop("payload",None)
            if task.directory.exists():
                shutil.rmtree(task.directory)

    def _run(self):
        try:
            while True:
                tasks = self._take()
                if tasks is None:
                    self._flush_tokens()
                elif not tasks:
                    self.store.snapshot_heads()
                    return
                else:
                    self._write(tasks)
                    with self.wake:
                        for task in tasks:
                            self.cuts -= bool(task.copy)
                            self.bytes -= task.size
                            for key in task.members:
                                self._retire(key)
                        self.wake.notify_all()
                if self.store.snapshot_due:
                    self.store.snapshot_heads()
        except BaseException as error:
            with self.wake:
                self.error = error
                abandoned = list(self.work)
                self.work.clear()
                self.token_mailbox.clear()
                self.wake.notify_all()
            self._cleanup(abandoned)

    def close(self):
        with self.wake:
            self.closing = True
            self.wake.notify_all()
        self.thread.join()


class IndependentProgress:
    def __init__(self, decoder, prepared_token_wal=None):
        self.decoder = decoder
        cfg = decoder.config
        self.arena = progress_storage(cfg) == "arena"
        arena_mode = cfg.get("qwenProgressArenaMode","m6")
        self.m8 = self.arena and arena_mode == "m8"
        self.m7 = self.arena and arena_mode in ("m7","m8")
        self.m6 = self.arena and arena_mode in ("m6","m7","m8")
        self.m5 = self.arena and arena_mode in ("m5","m6","m7","m8")
        self.step_tokens = progress_limit(cfg,"qwenProgressStepTokens",4)
        self.token_store = None
        snapshot_interval = 0
        if self.m8:
            snapshot_interval = cfg.get("qwenProgressWalSnapshotInterval", 256)
            if type(snapshot_interval) is not int or snapshot_interval < 0:
                raise ValueError("qwenProgressWalSnapshotInterval must be a nonnegative integer")
            lag = cfg.get("qwenProgressMaxTokenLag", 4)
            self.auto_token_lag = lag == "auto"
            self.max_token_lag = (progress_limit(cfg, "qwenProgressMaxAutoTokenLag", 24) if self.auto_token_lag
                                  else progress_limit(cfg, "qwenProgressMaxTokenLag", 4))
            if self.auto_token_lag and self.max_token_lag < 4:
                raise ValueError("qwenProgressMaxAutoTokenLag must be at least 4")
            self.token_step_ns = self.token_flush_ns = 0
            self.page = decoder.page_size
            self.recompute = cfg.get("qwenProgressRecomputeTokens","auto")
            if self.recompute != "auto" and (type(self.recompute) is not int or self.recompute < 0 or self.recompute % self.page):
                raise ValueError("qwenProgressRecomputeTokens must be 'auto' or a nonnegative multiple of the KV page size")
            self.sata_floor = progress_limit(cfg,"qwenProgressSataFloorTokens",4096)
            self.nvme_floor = progress_limit(cfg,"qwenProgressNvmeFloorTokens",1024)
            self.kv_step = progress_limit(cfg,"qwenProgressKvStepTokens",256)
            self.terminal_tokens = []
        if self.m7:
            self.kv_policy = cfg.get("qwenProgressKvPolicy","prefill")
            if self.kv_policy not in ("prefill","none"):
                raise ValueError("qwenProgressKvPolicy must be prefill or none")
            self.kv_deadline = progress_limit(cfg,"qwenProgressKvDeadlineMs",12000)/1000
            self.kv_initial_rate = progress_limit(cfg,"qwenProgressInitialWriteMiBs",96)<<20
        if self.arena:
            if arena_mode not in ("m4","m5","m6","m7","m8"):
                raise ValueError("qwenProgressArenaMode must be m4, m5, m6, m7 or m8")
            if self.m6:
                self.token_step = progress_limit(cfg,"qwenProgressTokenStep",2)
                if self.token_step > 4:
                    raise ValueError("qwenProgressTokenStep must be at most 4")
            self.overflow = cfg.get("qwenProgressOverflowPolicy","token_only")
            if self.overflow not in ("token_only","wait"):
                raise ValueError("qwenProgressOverflowPolicy must be token_only or wait")
            group_bytes = progress_limit(cfg,"qwenProgressCoalesceBytes",64<<20)
            self.max_commits = progress_limit(cfg,"qwenProgressMaxPendingCommits",16)
            self.max_commit_bytes = progress_limit(cfg,"qwenProgressMaxPendingCommitBytes",(256 if self.m6 else 1024)<<20)
            self.store = ArenaProgressStore(cfg["qwenProgressDirectory"],
                                            arena_bytes=progress_limit(cfg,"qwenProgressArenaBytes",(512 if self.m7 else 1024)<<20),
                                            wal_bytes=progress_limit(cfg,"qwenProgressWalBytes",(16 if self.m6 else 64)<<20),
                                            append_arena=self.m5 and not self.m7,
                                            slice_bytes=512<<10 if self.m6 and not self.m7 else 0,owned=self.m7,
                                            snapshot_interval=snapshot_interval)
            self.copies, self.commits = deque(),deque()
            self.pending_bytes = 0
            self.commit_tail = None
        else:
            self.max_versions = progress_limit(cfg,"qwenProgressMaxInflightPerRequest",3)
            self.store = ProgressStore(cfg["qwenProgressDirectory"],fast_persist=cfg.get("qwenProgressFastPersist",True))
        fields = ("modelSha256", "samplingMode", "samplingSeed", "vllmDtype", "context", "vllmPrefillTokens")
        self.config_identity = {name: cfg.get(name) for name in fields}
        self.config_identity["format"] = decoder.format
        self.stage = self.store.root / f"staging-{self.store.epoch}"
        try:
            if self.m7:
                self.token_store = _open_token_store(self.store,cfg,prepared_token_wal,
                                                     snapshot_interval=snapshot_interval)
            self.stage.mkdir(mode=0o700)
            if self.m8:
                self.arena_sync_token_lag = cfg.get("qwenProgressArenaSyncMaxTokenLag", 0)
                if type(self.arena_sync_token_lag) is not int or self.arena_sync_token_lag < 0:
                    raise ValueError("qwenProgressArenaSyncMaxTokenLag must be a nonnegative integer")
                if self.store.root.stat().st_dev != self.token_store.root.stat().st_dev:
                    self.arena_sync_token_lag = 0
                decoder._event("progress_replay",arenaCuts=self.store.replayed_cuts,tokensCuts=self.token_store.replayed_cuts,
                               arenaNs=self.store.replay_ns,tokensNs=self.token_store.replay_ns,
                               arenaSnapshot=self.store.replay_snapshot,tokenSnapshot=self.token_store.replay_snapshot,
                               arenaInitialWalNs=self.store.initial_wal_ns,tokenInitialWalNs=self.token_store.initial_wal_ns)
        except BaseException:
            try:
                if self.token_store is not None:
                    self.token_store.close()
            finally:
                if self.arena:
                    self.store.close()
            raise
        if self.m5:
            self.writer = ArenaWriter(self.store,group_bytes,name="qwen-arena" if self.m7 else "qwen-wal")
            self.token_writer = (ArenaWriter(self.token_store,group_bytes,name="qwen-token-wal")
                                 if self.m7 else self.writer)
        else:
            self.io = ThreadPoolExecutor(1 if self.arena else min(decoder.slots,4),
                                         thread_name_prefix="qwen-wal" if self.arena else "qwen-progress")
        self.chains = {}
        self.batches = deque()
        self.batch_freeze = cfg.get("qwenProgressBatchFreeze", True)
        self.next_cut = 0
        self.candidate = None
        self.wait_seconds = float(cfg.get("checkpointPauseTimeoutMs", 120000)) / 1000

    def prepare(self, raw, prefix):
        if prefix != "[]":
            raise ValueError("Independent Qwen recovery expects input-only Flink state")
        if self.candidate is None or self.candidate[0] != raw:
            request = json.loads(raw)["requestId"]
            identity = dict(self.config_identity, inputSha256=hashlib.sha256(raw.encode("utf8")).hexdigest())
            head = self.store.read(request, identity)
            if self.m7:
                head = _merge_progress(head,self.token_store.read(request,identity),identity)
            selected = json.dumps(head["selected"], separators=(",", ":")) if head else prefix
            self.candidate = (raw, identity, head, selected)
        return self.candidate[1:]

    def restore(self, raw, prefix):
        identity, head, selected = self.prepare(raw, prefix)
        self.candidate = None
        if head is None:
            return identity, head, selected, None, None
        metadata = head["metadata"]
        if metadata.get("tokenOnly") is True:
            return identity,head,selected,None,json.dumps(metadata)
        directory = self.store.directory(metadata["requestId"])
        paths = [dict(file=str(self.store.root/p["file"]),offset=p["offset"],bytes=p["bytes"])
                 if "offset" in p else str(directory/p["file"]) for p in metadata["parts"]]
        return identity, head, selected, json.dumps(paths), json.dumps(metadata)

    def _publish_member(self, batch, member, obj, copied, predecessor):
        try:
            previous = predecessor.result()[0] if predecessor is not None else member.previous
            seq = member.seq
            timing = dict(copyQueueNs=copied.get("copyQueueNs", 0), d2hAndWriteNs=copied.get("d2hAndWriteNs", 0),
                          sha256Ns=obj.get("sha256Ns", 0), readbackBytes=obj.get("readbackBytes", 0))
            saved = self.store.commit(seq.request_id, seq.progress_identity, previous, member.selected,
                                      member.item["metadata"], batch.directory, obj=obj, timing=timing)
            timing["totalCommitNs"] = time.monotonic_ns()-batch.submitted_ns
        except BaseException as error:
            member.result.set_exception(error)
        else:
            member.result.set_result((saved,timing))

    def _submit_member(self, batch, member, obj, copied, predecessor):
        # A worker is allocated only after all prerequisites are ready. Waiting on
        # another member inside the pool can starve the commits that unblock it.
        try:
            if predecessor is not None and predecessor.exception() is not None:
                member.result.set_exception(predecessor.exception())
                return
            self.io.submit(self._publish_member,batch,member,obj,copied,predecessor)
        except BaseException as error:
            member.result.set_exception(error)

    def _copy_ready(self, batch, future):
        try:
            future.result()
            error_file = batch.directory / "error.json"
            if error_file.is_file():
                raise OSError(error_file.read_text())
            copied = json.loads((batch.directory / "ready.json").read_bytes())
            objects = copied["objects"]
            if len(objects) != len(batch.members):
                raise ValueError("Unexpected number of Qwen progress exports")
            for index, (member, obj) in enumerate(zip(batch.members,objects)):
                if obj["key"] != member.item["key"] or obj["file"] != f"{index}.kv":
                    raise ValueError("Unexpected member in Qwen progress export")
        except BaseException as error:
            for member in batch.members:
                member.result.set_exception(error)
            return
        for member, obj in zip(batch.members,objects):
            if member.predecessor is None:
                self._submit_member(batch,member,obj,copied,None)
            else:
                member.predecessor.add_done_callback(
                    lambda ready, m=member, o=obj: self._submit_member(batch,m,o,copied,ready))

    def _audit_commit(self, member, saved, timing):
        member.seq.progress_head = saved
        meta = saved["metadata"]
        self.decoder._event("request_progress_committed",key=member.item["key"],version=saved["version"],
                            start=meta["start"],end=meta["kvEnd"],selected=saved["selected"],
                            committedNs=saved["committedNs"],bytes=meta["parts"][-1]["bytes"] if meta["parts"] else 0,
                            tokenOnly=meta.get("tokenOnly",False),**timing)

    def mark_finished(self,key):
        if self.m5:
            self.writer.mark_finished(key)
            if self.m8 and self.token_store.snapshot_interval:
                self.token_writer.mark_finished(key)
            self.decoder._event("progress_terminal_committed",key=key)

    def _durable_tokens(self, seq):
        store = self.token_store if self.m7 else self.store
        head = store.read(seq.request_id,seq.progress_identity)
        saved = len(head["selected"]) if head else 0
        if self.m7 and seq.progress_head and not seq.progress_head["metadata"].get("prefillBaseline"):
            # A restored Arena can already carry a prefix from before the split WAL.
            saved = max(saved,len(seq.progress_head["selected"]))
        return saved

    def _submit_tokens(self, seq, *, force=False):
        selected = len(seq.selected)
        if force and self.m7:
            # An unacknowledged length-limited request must remain decodable.
            selected = min(selected,seq.max_output-1)
        pending = selected-getattr(seq,"progress_tokens_frozen",0)
        if selected and (pending > 0 if force and self.m7 else force or pending >= self.token_step):
            self.token_writer.submit_tokens(seq,selected)
            seq.progress_tokens_frozen = selected

    def before_step(self):
        if not self.m6:
            return
        limit = self.max_token_lag if self.m8 else 4
        if self.m8 and self.auto_token_lag:
            flush, step = self.token_flush_ns, self.token_step_ns
            limit = min(limit, (flush + step - 1) // step + 4) if step and flush else 4
        if self.m8 and self.arena_sync_token_lag and self.store.arena_syncing.is_set():
            limit = max(limit, self.arena_sync_token_lag)
        blocked, batch = {}, []
        for seq in self.decoder.active.values():
            durable = self._durable_tokens(seq)
            if len(seq.selected)-durable >= limit:
                if getattr(seq,"progress_tokens_frozen",0) < len(seq.selected):
                    if self.m8:
                        self._queue_m8_tokens(seq,batch)
                    else:
                        self._submit_tokens(seq,force=True)
                blocked[seq.request_id] = len(seq.selected) - limit + 1
        if blocked:
            if self.m8:
                self.token_writer.submit_tokens_batch(batch)
            start = time.monotonic_ns()
            self.token_writer.wait_tokens(blocked,self.wait_seconds)
            self.decoder._event("progress_token_backpressure",requests=len(blocked),limit=limit,
                                waitNs=time.monotonic_ns()-start)

    def record_terminal(self, seq):
        if self.m6:
            self._sample_output(seq,"terminal")
            if self.m8:
                self._queue_m8_tokens(seq,self.terminal_tokens)
            else:
                self._submit_tokens(seq,force=True)

    def _queue_m8_tokens(self, seq, batch):
        count = min(len(seq.selected),seq.max_output-1)
        if count > getattr(seq,"progress_tokens_frozen",0):
            batch.append((seq.request_id,seq.progress_identity,seq.selected[:count]))
            seq.progress_tokens_frozen = count

    def _sample_output(self, seq, phase):
        if seq.selected:
            self.decoder._event("progress_output_lag",key=seq.request_id,phase=phase,selected=len(seq.selected),
                                durable=self._durable_tokens(seq))

    def poll(self):
        if self.arena:
            while self.copies and self.copies[0].done():
                self.copies.popleft().result()
            if self.m5:
                for writer in ((self.token_writer,self.writer) if self.m7 else (self.writer,)):
                    writer.capacity()  # Surface worker failures on the owner.
                    while True:
                        try:
                            cut,completed,stats = writer.completed.get_nowait()
                        except Empty:
                            break
                        if self.m8 and self.auto_token_lag and stats.get("channel") == "tokens":
                            ns = stats["tokenFlushNs"]
                            self.token_flush_ns = (7 * self.token_flush_ns + ns) // 8 if self.token_flush_ns else ns
                        self.decoder._event("progress_wal_committed",cut=cut,**stats)
                        for member,saved,timing in completed:
                            self._audit_commit(member,saved,timing)
                return
            while self.commits and self.commits[0][1].done():
                size,future,members = self.commits.popleft()
                self.pending_bytes -= size
                updates,timings,cut,stats = future.result()
                self.decoder._event("progress_wal_committed",cut=cut,members=len(members),bytes=size,**stats)
                for member,timing in zip(members,timings):
                    self._audit_commit(member,updates[member.item["key"]],timing)
            return
        for key, chain in tuple(self.chains.items()):
            while chain and chain[0].result.done():
                member = chain.popleft()
                saved,timing = member.result.result()
                self._audit_commit(member,saved,timing)
            if not chain:
                del self.chains[key]
        while self.batches and self.batches[0].done.done():
            self.batches.popleft().done.result()

    def after_step(self, decode_ns=0):
        decoder = self.decoder
        self.poll()
        due = []
        measurements = []
        flush = False
        if self.m8:
            batch, self.terminal_tokens = self.terminal_tokens, []
            if self.auto_token_lag and decode_ns:
                self.token_step_ns = (7 * self.token_step_ns + decode_ns) // 8 if self.token_step_ns else decode_ns
            flush = self.token_writer.tokens_idle()
        for key, seq in decoder.active.items():
            if self.m6:
                self._sample_output(seq,"decode")
                if self.m8:
                    if flush:
                        self._queue_m8_tokens(seq,batch)
                else:
                    self._submit_tokens(seq)
            if seq.restore_end or (self.m8 and seq.hybrid_restore is not None):
                continue
            position = decoder.core.scheduler.requests[seq.internal].num_computed_tokens
            end = position if seq.selected else seq.prefill_end
            if not end or (seq.selected and end != len(seq.prompt) + len(seq.selected) - 1):
                continue  # vLLM has preempted the sequence or has no resident boundary yet.
            since = seq.progress_frozen
            committed = seq.progress_head["metadata"]["kvEnd"] if seq.progress_head else 0
            phase = "prefill" if end <= len(seq.prompt) else "decode"
            measurements.append([key,phase,end,committed])
            if self.m8:
                if self.kv_policy == "none" or getattr(seq,"progress_token_only",False):
                    continue
                recompute = self._m8_recompute(seq)
                if end - max(recompute,since if not seq.progress_rebuild else 0) >= self.kv_step:
                    due.append((key,seq,recompute))
            elif self.m7:
                if (self.kv_policy == "prefill" and seq.selected and not getattr(seq,"progress_token_only",False)
                        and (not since or seq.progress_rebuild) and end >= len(seq.prompt)):
                    due.append((key,seq))
            elif end > since and (since < len(seq.prompt) or end-since >= self.step_tokens):
                due.append((key,seq))
        if measurements:
            decoder._event("progress_lag_samples", samples=measurements)
        if self.m8:
            self.token_writer.submit_tokens_batch(batch)
        groups = (due,) if self.batch_freeze else ([member] for member in due)
        for group in groups:
            if group:
                self._freeze_batch(group)

    def _m8_recompute(self, seq):
        locked = seq.progress_recompute
        if locked is not None:
            return locked
        if seq.progress_head and seq.progress_head["metadata"]["parts"]:
            return seq.progress_head["metadata"].get("recomputeEnd",0)
        if self.recompute == 0:
            return 0
        ranges = (seq.photo or {}).get("visualRanges",())
        visual_end = max((offset+length for offset,length,_ in ranges),default=0)
        floor = self.recompute
        if floor == "auto":
            rate = self.writer.bandwidth or self.kv_initial_rate
            _, queued = self.writer.capacity()
            if queued / rate > self.kv_deadline:
                floor = self.decoder.context
            else:
                floor = self.nvme_floor if rate >= (500<<20) else self.sata_floor
        minimum = max(floor,visual_end)
        return (minimum+self.page-1)//self.page*self.page

    def _freeze_batch(self, due):
        if self.m5:
            self._freeze_m5(due)
            return
        if self.arena:
            self._freeze_arena(due)
            return
        decoder = self.decoder
        waited_same = 0
        waited_global = 0
        for key,_ in due:
            chain = self.chains.get(key, ())
            if len(chain) >= self.max_versions:
                started = time.monotonic_ns()
                chain[0].result.result(timeout=self.wait_seconds)
                waited_same += time.monotonic_ns()-started
                self.poll()
        if len(self.batches) >= decoder.snapshotter.copy_limit:
            started = time.monotonic_ns()
            self.batches[0].done.result(timeout=self.wait_seconds)
            waited_global = time.monotonic_ns()-started
            self.poll()
        members = self._members(due)
        cut = self.next_cut
        self.next_cut += 1
        directory = self.stage / str(cut)
        directory.mkdir()
        started = time.monotonic_ns()
        try:
            copy = decoder.snapshotter.freeze(cut,directory,[m.item for m in members])
        except Exception:
            shutil.rmtree(directory)
            raise
        freeze_ns = time.monotonic_ns()-started
        batch = BatchStage(directory,members,started)
        self.batches.append(batch)
        for member in members:
            key = member.item["key"]
            chain = self.chains.setdefault(key,deque())
            chain.append(member)
            self._audit_frozen(member,cut,len(self.batches),len(chain))
        copy.add_done_callback(lambda result: self._copy_ready(batch,result))
        decoder._event("progress_step_wait",cut=cut,members=len(members),waitSameReqNs=waited_same,
                       waitGlobalBatchNs=waited_global,freezeOwnerNs=freeze_ns)

    def _members(self, due):
        decoder = self.decoder
        members = []
        for key,seq,*range_start in due:
            chain = self.chains.get(key)
            start = 0 if seq.progress_rebuild else seq.progress_frozen
            _, end = decoder._boundary(key, json.dumps(seq.selected))
            meta = json.loads(decoder.metadata(key, ""))
            selected = seq.selected.copy()
            if self.m8:
                recompute, = range_start
                start = max(start,recompute)
                meta["recomputeEnd"] = recompute
            elif self.m7:
                start,end,selected = 0,len(seq.prompt),selected[:1]
                meta.update(kvEnd=end,kvCoveredOutputTokens=0,prefix=_token_digest(seq.prompt),prefillBaseline=True)
            meta.update(start=start, end=end, requestId=seq.request_id, inputSha256=seq.input_digest,
                        modelSha256=decoder.config["modelSha256"], syncKvVersion=2,
                        selectedTokenSha256=hashlib.sha256(json.dumps(selected,separators=(",", ":")).encode()).hexdigest())
            item = dict(key=key,internal=seq.internal,stage=seq.stage or key,
                        ids=seq.prompt+selected,metadata=meta,start=start,end=end)
            members.append(PendingVersion(seq,item,selected,seq.progress_head,chain[-1].result if chain else None,Future()))
        return members

    def _audit_frozen(self, member, cut, queue_depth, request_depth):
        seq,item = member.seq,member.item
        seq.progress_frozen = item["end"]
        seq.progress_rebuild = False
        if self.m8:
            seq.progress_recompute = item["metadata"]["recomputeEnd"]
        self.decoder._event("request_progress_frozen",key=item["key"],calculated=item["end"],start=item["start"],
                            committed=seq.progress_head["metadata"]["kvEnd"] if seq.progress_head else 0,
                            selected=member.selected,queueDepth=queue_depth,requestDepth=request_depth,cut=cut,
                            **({"recomputeEnd":seq.progress_recompute} if self.m8 else {}))

    def _write_cut(self, cut, directory, members, copied_future, predecessor, started):
        objects = ()
        try:
            copied = copied_future.result()
            objects = copied["objects"]
            if predecessor is not None:
                predecessor.result()
            entries = [(m.seq.request_id,m.seq.progress_identity,m.selected,m.item["metadata"]) for m in members]
            timing = {}
            updates = self.store.commit_batch(cut,entries,objects,directory,timing)
            elapsed = time.monotonic_ns()-started
            timings = [dict(copyQueueNs=copied["copyQueueNs"],d2hAndWriteNs=copied["d2hAndWriteNs"],
                            sha256Ns=obj["sha256Ns"],readbackBytes=obj["readbackBytes"],
                            totalCommitNs=elapsed,**timing) for obj in objects]
            return updates,timings,cut,dict(memoryBytes=sum(obj["bytes"] for obj in objects if "payload" in obj),
                                           readbackBytes=sum(obj["readbackBytes"] for obj in objects),**timing)
        finally:
            for obj in objects:
                obj.pop("payload",None)
            if directory.exists():
                shutil.rmtree(directory)

    def _freeze_arena(self, due):
        decoder = self.decoder
        members = self._members(due)
        items = [member.item for member in members]
        size = decoder.snapshotter.snapshot_bytes(items)
        copy_wait = commit_wait = 0
        # Each queue frees its own resources. A single cut larger than the byte
        # quota may run alone, spilling its excess assembly to staging files.
        while len(self.copies) >= decoder.snapshotter.copy_limit:
            started = time.monotonic_ns()
            self.copies[0].result(timeout=self.wait_seconds)
            copy_wait += time.monotonic_ns()-started
            self.poll()
        while self.commits and (len(self.commits) >= self.max_commits or self.pending_bytes+size > self.max_commit_bytes):
            started = time.monotonic_ns()
            self.commits[0][1].result(timeout=self.wait_seconds)
            commit_wait += time.monotonic_ns()-started
            self.poll()
        cut = self.next_cut
        directory = self.stage / str(cut)
        started = time.monotonic_ns()
        copy = decoder.snapshotter.freeze(cut,directory,items,keep_in_memory=True)
        freeze_ns = time.monotonic_ns()-started
        commit = self.io.submit(self._write_cut,cut,directory,members,copy,self.commit_tail,started)
        self.next_cut += 1
        self.commit_tail = commit
        self.copies.append(copy)
        self.commits.append((size,commit,members))
        self.pending_bytes += size
        for member in members:
            depth = sum(any(previous.item["key"]==member.item["key"] for previous in batch)
                        for _,_,batch in self.commits)
            self._audit_frozen(member,cut,len(self.commits),depth)
        decoder._event("progress_step_wait",cut=cut,members=len(members),waitSameReqNs=0,
                       waitGlobalBatchNs=copy_wait+commit_wait,waitD2hNs=copy_wait,waitCommitNs=commit_wait,
                       pendingCommitBytes=self.pending_bytes,freezeOwnerNs=freeze_ns)

    def _freeze_m5(self, due):
        decoder = self.decoder
        depth,pending = self.writer.capacity()
        if self.m6 and (depth>=self.max_commits or len(self.copies)>=decoder.snapshotter.copy_limit
                        or pending>=self.max_commit_bytes):
            return
        members = self._members(due)
        sizes = {m.item["key"]:decoder.snapshotter.snapshot_bytes([m.item]) for m in members
                 if not getattr(m.seq,"progress_token_only",False)}
        size = sum(sizes.values())
        copy_wait = commit_wait = 0
        if self.m6:
            remaining = self.max_commit_bytes-pending
            admitted = []
            # Prefer small extensions so large baselines cannot prevent their progress.
            for member in sorted(members,key=lambda m:sizes[m.item["key"]]):
                amount = sizes[member.item["key"]]
                if self.m7:
                    rate = self.writer.bandwidth or self.kv_initial_rate
                    estimated = (self.max_commit_bytes-remaining+amount)/rate
                    if amount > self.max_commit_bytes or estimated > self.kv_deadline:
                        member.seq.progress_token_only = True
                        decoder._event("m7_kv_baseline_skipped",key=member.item["key"],pendingBytes=pending,
                                       segmentBytes=amount,estimatedMs=estimated*1000)
                        continue
                if amount <= remaining:
                    admitted.append(member)
                    remaining -= amount
            if not admitted:
                return
            members = admitted
            sizes = {m.item["key"]:sizes[m.item["key"]] for m in members}
        elif self.overflow == "wait" and size and depth and (depth>=self.max_commits or pending+size>self.max_commit_bytes):
            started = time.monotonic_ns()
            self.writer.wait_capacity(1,size,self.max_commits,self.max_commit_bytes,self.wait_seconds)
            commit_wait = time.monotonic_ns()-started
            self.poll()
        if not self.m6 and self.overflow == "token_only" and (depth>=self.max_commits or pending+size>self.max_commit_bytes):
            remaining = self.max_commit_bytes-pending if depth<self.max_commits else 0
            # Retain small decode increments with a durable baseline first.
            for member in sorted(members,key=lambda m:(not (m.selected and sizes.get(m.item["key"],0)<=4<<20
                                                             and m.seq.progress_head and m.seq.progress_head["metadata"]["parts"]),
                                                        sizes.get(m.item["key"],0))):
                key = member.item["key"]
                if sizes.get(key,0)>remaining and key in sizes:
                    del sizes[key]
                else:
                    remaining -= sizes.get(key,0)
        for member in members:
            if member.item["key"] not in sizes:
                member.seq.progress_token_only = True
                member.item["metadata"].update(start=0,tokenOnly=True)
        items = [member.item for member in members if member.item["key"] in sizes]
        while items and len(self.copies)>=decoder.snapshotter.copy_limit:
            started = time.monotonic_ns()
            self.copies[0].result(timeout=self.wait_seconds)
            copy_wait += time.monotonic_ns()-started
            self.poll()
        cut = self.next_cut
        directory = self.stage/str(cut)
        started = time.monotonic_ns()
        copy = None
        if items:
            copy = decoder.snapshotter.freeze(cut,directory,items,keep_in_memory=True)
            self.copies.append(copy)
        freeze_ns = time.monotonic_ns()-started
        self.next_cut += 1
        task = ArenaCut(cut,directory,{m.item["key"]:m for m in members},
                        tuple(item["key"] for item in items),copy,sum(sizes.values()),started)
        try:
            self.writer.submit(task)
        except Exception:
            self.writer._cleanup([task])
            raise
        count,bytes_pending = self.writer.capacity()
        for member in members:
            self._audit_frozen(member,cut,count,0)
        decoder._event("progress_step_wait",cut=cut,members=len(members),waitSameReqNs=0,
                       waitGlobalBatchNs=copy_wait+commit_wait,waitD2hNs=copy_wait,waitCommitNs=commit_wait,
                       tokenOnlyMembers=len(members)-len(items),pendingCommitBytes=bytes_pending,freezeOwnerNs=freeze_ns)

    def close(self):
        if self.arena:
            try:
                if self.m5:
                    if self.m7:
                        self.token_writer.close()
                    self.writer.close()
                else:
                    self.io.shutdown(wait=True)
                self.poll()
                self.stage.rmdir()
            finally:
                try:
                    if self.token_store is not None:
                        self.token_store.close()
                finally:
                    self.store.close()
            return
        error = None
        for batch in self.batches:
            try:
                batch.done.result()
            except BaseException as failure:
                error = error or failure
        self.io.shutdown(wait=True)
        if error is not None:
            raise error
        self.poll()
        self.stage.rmdir()
