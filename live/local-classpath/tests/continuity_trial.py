"""Run clip030 on the dedicated live Session. Only stop an active TM of the job started here.

Example: python3 -B continuity_trial.py OUTPUT --project PATH --inject --cases detector
Use --matrix for the longer 3/10/10/5/5/5 series. Run on the Session host.
"""
import argparse
import json
from pathlib import Path
import threading
import time
from urllib.parse import quote
from urllib.request import Request, urlopen

BASE = 'http://127.0.0.1:42634/api/'
JM = 'http://127.0.0.1:17481/jobs/'
STREAM = 'http://127.0.0.1:19754/api/live/stream'
TIMES = {'normal': 3, 'detector': 10, 'decoder': 10, 'both': 5, 'gap': 5, 'pan': 5}
# Gap is a gap in annotations. It does not by itself prove occlusion.
AT = {'normal': [], 'detector': [('detector', 550)], 'decoder': [('decoder', 640)],
      'both': [('detector', 370), ('decoder', 1000)],
      'gap': [('detector', 487)], 'pan': [('detector', 289)]}


def get(url, payload=None, key=None):
    if not url.startswith('http'):
        url = BASE + url
    if payload is not None:
        url = Request(url, data=json.dumps(payload).encode(), headers={
            'Origin': BASE[:-5], 'Content-Type': 'application/json', 'X-Demo-Control': key})
    with urlopen(url, timeout=5) as response:
        return json.load(response)


def ms():
    return time.time_ns() // 1_000_000


def log(*args):
    print(time.strftime('%H:%M:%S'), *args, flush=True)


def emit(path, row):
    with path.open('a', encoding='utf8') as out:
        print(json.dumps(row, ensure_ascii=False), file=out)


def standby(h, lane):
    return sum(c.get('warmState') == 'warm' and c['state'] == 'standby' for c in h['groups'][lane])


def owner(h, lane):
    for c in h['groups'][lane]:
        if c['state'] == 'running':
            for t in c['tasks']:
                if t['status'] == 'RUNNING':
                    return dict(id=c['id'], attempt=t['attempt'], start=t['start'], ready=c['canStop'])


class Collector:
    def __init__(self, folder, run_id):
        self.path = folder
        self.rid = run_id
        self.raw = self.idx = 0
        self.finished = threading.Event()
        self.thread = threading.Thread(target=self.record, daemon=True)

    def record(self):
        while not self.finished.is_set():
            try:
                with urlopen(STREAM, timeout=20) as events:
                    for line in events:
                        if self.finished.is_set():
                            return
                        if not line.startswith(b'data: '):
                            continue
                        ev = json.loads(line[6:])
                        if ev.get('runId', self.rid) != self.rid:
                            return
                        if ev['kind'] == 'model':
                            emit(self.path/'model.jsonl', ev)
                        raw = ev if ev['kind'] == 'raw_frame' else ev.get('latestRaw')
                        if raw:
                            self.raw = max(self.raw, raw['index'])
                        for patch in ev.get('framePatches', []):
                            changes = patch['changes']
                            if any(k in changes for k in ('fastLatencyMs', 'objects', 'review')):
                                emit(self.path/'patches.jsonl', dict(frame=patch['frame'],
                                     fastLatencyMs=changes.get('fastLatencyMs'), review=changes.get('review'),
                                     labels=[o.get('label') for o in changes.get('objects', [])]))
                        for f in ([ev['frame']] if ev['kind'] == 'frame' else ev.get('frames', [])):
                            if f['runId'] != self.rid or f['frame'] <= self.idx:
                                continue
                            row = {k:f.get(k) for k in ('frame','eventTimeUs','backend','status',
                                   'inferenceMs','fastLatencyMs','flow','review')}
                            row['ms'] = ms()
                            row['objects'] = [{k:o.get(k) for k in ('label','canonicalEntityId','trackletId',
                                 'confirmed','visionObserved','measuredBox','predictedBox','missed','visualState',
                                 'identityState','status','modalityState','radarObserved')} for o in f['objects']]
                            emit(self.path/'frames.jsonl', row)
                            self.idx = f['frame']
            except (OSError, ValueError) as error:
                log('observer', str(error)[:100])
            self.finished.wait(.4)


def metrics(job, urls):
    if not urls:
        for v in get(job)['vertices']:
            if any(n in v['name'] for n in ('Live sampling and pairing', 'In-process camera YOLO11n')):
                url = job + '/vertices/' + v['id'] + '/subtasks/0/metrics'
                names = [m['id'] for m in get(url) if m['id'].split('.')[-1].startswith(
                    ('liveFrames','liveBridge','liveQuality','liveMotion'))]
                if names:
                    urls.append(url + '?get=' + quote(','.join(names), safe=','))
        if len(urls) < 2:
            urls.clear()
    return {v['id'].split('.')[-1]:v['value'] for url in urls for v in get(url)}


def active(h):
    return {k:owner(h, k) for k in ('detector','decoder')}


def run(root, folder, case):
    if folder.exists():
        raise FileExistsError(folder)
    for _ in range(170):
        h = get('hardware')
        if h['session']['phase'] != 'IDLE' or h.get('jobId'):
            raise RuntimeError('session not idle')
        if h['fresh'] and standby(h,'detector') >= 2 and standby(h,'decoder') >= (2 if case in ('decoder','both') else 1):
            break
        time.sleep(1)
    else:
        raise TimeoutError('standby not ready')
    if any(v['state'] not in ('CANCELED','FINISHED','FAILED') for v in get(JM+'overview')['jobs']):
        raise RuntimeError('another job')
    key = h['controlKey']
    folder.mkdir(parents=True)
    info = get('job/start', dict(clip='clip030', paceFactor=1), key)
    rid, jid = info['runId'], info['jobId']
    job = JM + jid
    log(case, rid, jid)
    (folder/'run.json').write_text(json.dumps(info))
    watch = Collector(folder, rid)
    plan, faults, urls = list(AT[case]), [], []
    cp = restored = None
    started = False
    last = 0.
    try:
        until = time.monotonic() + 380
        while time.monotonic() < until:
            try:
                h = get('hardware')
                session = h['session']
                if session.get('runId') != rid:
                    break
                if session['phase'] == 'ERROR':
                    raise RuntimeError(session['message'])
                if session['phase'] != 'RUNNING' or h.get('jobId') != jid:
                    time.sleep(.7)
                    continue
                if not started:
                    watch.thread.start()
                    started = True
                if not h['fresh']:
                    time.sleep(.15)
                    continue
                now = ms()
                owners = active(h)
                for fault in faults:
                    card = owners[fault['lane']]
                    if card is None or card['id'] != fault['oldOwner']:
                        fault.setdefault('confirmedMs', now)
                    if card and card['id'] != fault['oldOwner'] and 'runningMs' not in fault:
                        fault.update(newOwner=card['id'], runningMs=now, newAttempt=card['attempt'])
                        log('running',fault)
                        urls.clear()
                if plan and watch.raw >= plan[0][1] and cp and watch.idx and (not faults or 'runningMs' in faults[-1]):
                    lane, target = plan[0]
                    card = owners[lane]
                    if card and card['ready'] and standby(h, lane):
                        plan.pop(0)
                        fault = dict(lane=lane, frame=watch.idx, raw=watch.raw, target=target, checkpoint=cp,
                                     requestedMs=ms(), oldOwner=card['id'], oldAttempt=card['attempt'])
                        faults.append(fault)
                        emit(folder/'requests.jsonl', fault)
                        log('stop', fault)
                        get('hardware/'+card['id']+'/stop',
                            dict(jobId=jid,attempt=card['attempt'],start=card['start']), key)
                        fault['accepted'] = True
                if time.monotonic()-last >= .68:
                    last = time.monotonic()
                    checks = get(job+'/checkpoints')['latest']
                    cp = (checks.get('completed') or {}).get('id')
                    restored = (checks.get('restored') or {}).get('id')
                    mt = metrics(job, urls)
                    counts = get('live/state').get('counts', {})
                    emit(folder/'metrics.jsonl', dict(ms=now, raw=watch.raw, idx=watch.idx, cp=cp,
                         restored=restored, owners=owners, metrics=mt, counts=counts))
            except (OSError, ValueError) as error:
                log('poll', str(error)[:100])
            time.sleep(.08 if plan and abs(watch.raw-plan[0][1]) < 45 else .22)
    finally:
        session = get('hardware')['session']
        if session.get('runId') == rid and session['phase'] not in ('STOPPING','IDLE'):
            get('job/stop', dict(runId=rid), key)
        watch.finished.set()
        if started:
            watch.thread.join(3)
        data = root/'runs'/rid
        for _ in range(180):
            if (data/'cleanup.json').is_file() and get('hardware')['session']['phase']=='IDLE':
                break
            time.sleep(1)
        for name in ('cleanup.json','feed-eof.json'):
            if (data/name).is_file():
                (folder/name).write_bytes((data/name).read_bytes())
        frames = [json.loads(line) for line in (folder/'frames.jsonl').read_bytes().splitlines()] if watch.idx else []
        for fault in faults:
            if fault.get('runningMs') and fault['lane']=='detector':
                # Count a fresh inference beyond the raw camera head at the stop.
                # This excludes both old buffered results and replayed duplicates.
                first = next((f for f in frames if f['ms'] >= fault['runningMs'] and
                              f['frame'] > fault['raw'] and (f['inferenceMs'] or 0)>0), None)
                if first:
                    fault.update(firstDetectionFrame=first['frame'],firstDetectionMs=first['ms'])
            emit(folder/'faults.jsonl',fault)
        log('finished',case,len(frames),faults)
    cleanup = json.loads((folder/'cleanup.json').read_bytes())
    if (cleanup['remainingCheckpointObjects'] or cleanup['remainingProgressFiles'] or len(frames)!=1517
            or plan or not all(e.get('accepted') and e.get('newOwner') for e in faults)):
        raise RuntimeError('incomplete trial, inspect evidence')


if __name__ == '__main__':
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('output',type=Path)
    p.add_argument('--project',type=Path,required=True)
    p.add_argument('--cases',nargs='+',choices=TIMES,default=['normal'])
    p.add_argument('--matrix',action='store_true')
    p.add_argument('--inject', action='store_true', help='allow demo controller to stop the active TM of this trial')
    args = p.parse_args()
    runs = TIMES if args.matrix else dict.fromkeys(args.cases,1)
    if set(runs)-{'normal'} and not args.inject:
        p.error('fault injection requires --inject')
    for case, count in runs.items():
        for trial in range(count):
            run(args.project, args.output/case/str(trial+1),case)
