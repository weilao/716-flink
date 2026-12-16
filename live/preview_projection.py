"""Project live, run-scoped journals into the desktop preview's camera-frame schema."""
import bisect
import collections
import json
import re
import time
from pathlib import Path
from entity_projection import (COAST_US, EntityProjection, normalized, compatible,
                               stable_id, timestamp, ordered_changes, is_track_loss)

MEDIA=re.compile(r'[0-9a-f]{64}\.jpg')
SCOPE_FIELDS=('scenarioId','runId','clipId','frameIndex','eventTimeUs','emittedAtUs')
WINDOW=1800
IDENTITY_HISTORY_US=10_000_000


def inactive_ships(view, history, stamp, coast_us=COAST_US):
    """Keep historical numbers visible without adding stale boxes or active tracks."""
    visible = {obj['label'] for obj in view['objects']}
    excluded = set(view['aliases']) | set(view['tombstones'])
    return sorted({label for root, (label, track, observed) in history.items()
                   if root not in excluded and track not in view['suppressed'] and label not in visible
                   and coast_us < stamp - observed <= IDENTITY_HISTORY_US})

class Preview:
    def __init__(self,cfg):
        self.scope=(cfg['scenarioId'],cfg['runId'])
        live=cfg.get('mediaMode')=='live' and not cfg.get('bounded',True) and cfg.get('liveExtendedRelink',True)
        self.coast_us=900_000 if live else COAST_US
        self.frames=collections.OrderedDict()
        self.input={}
        self.radar=collections.OrderedDict()
        self.radars_sent=set()
        self.changes={}
        self.alerts=collections.defaultdict(dict)
        self.journal={}
        self.event_times=[]
        self.pending=collections.OrderedDict()
        self.seen=collections.OrderedDict()
        self.aliases={}
        self.history={}
        self.temporary={}
        self.last=0

    def scan(self,raw):
        key=f"{raw['clipId']}:{raw['eventTimeUs']}"
        points=raw['points']
        if key in self.radar:return []
        self.radar[key]=points
        while len(self.radar)>2200:
            old,_=self.radar.popitem(last=False);self.radars_sent.discard(old)
        if any(f['radar']==key for f in reversed(self.frames.values())):
            self.radars_sent.add(key)
            return [dict(kind='radar',key=key,points=points)]
        return []

    def build(self,key):
        row,prior=self.input[key];stamp=timestamp(row)
        head={k:row[k] for k in SCOPE_FIELDS if k in row}
        view=EntityProjection({})
        if prior is not None:
            view.frame_events(dict(head,eventTimeUs=prior,emittedAtUs=prior,tracks=[]))
        view.frame_events(row)
        scope=self.scope
        for change in self.changes.values():view.accept(change)
        members=set()
        for observation in row['tracks']:
            track=observation.get('track',observation)
            members.update((track.get('targetId'),track.get('canonicalEntityId')))
        for member in members-{None}:
            for event in self.alerts.get(member,{}).values():view.accept(event)
        # A late revision may touch every retained frame. Locate its own
        # interval directly instead of scanning every journal for every frame.
        start=bisect.bisect_left(self.event_times,((prior+1) if prior is not None else stamp,))
        end=bisect.bisect_left(self.event_times,(stamp+1,))
        nearby=[self.journal[ident] for _,ident in self.event_times[start:end]]
        view.display[scope]=nearby
        labels={root:item[0] for root,item in row['_history'].items()}
        def project(mode):
            projection=view.snapshot(head,mode,prior_labels=labels,coast_us=self.coast_us)
            for obj in projection['objects']:
                if obj.get('identityState')=='PENDING':
                    # A display alias is not a public number or a merge. Keep it
                    # stable across coasts and remove it on a confirmed revision.
                    target=(row['clipId'],obj.get('canonicalEntityId') or obj['trackletId'])
                    n=self.temporary.setdefault(target,len(self.temporary)+1)
                    obj['temporaryLabel']=f'临时目标 T{n}'
            projection['lostShips']=inactive_ships(projection,row['_history'],stamp,self.coast_us)
            return projection
        now=project('as-of')
        visible=head.get('emittedAtUs',stamp)
        future=any(timestamp(change)>stamp or change.get('emittedAtUs',timestamp(change))>visible
                   for change in self.changes.values())
        corrected=project('post-commit') if future else now
        ui={k:now[k] for k in ('events','objects','aliases','suppressed','tombstones','lostShips')}
        for event in nearby:
            if event.get('source')=='fa_reviews':
                vlm=event.get('vlm') or {}
                ui['review']=dict(verdict=vlm.get('verdict'),reason=vlm.get('reason'),confidence=vlm.get('confidence'),decision=event.get('decision'))
        fields=('objects','aliases','suppressed','tombstones','lostShips')
        if corrected is not now and any(now[k]!=corrected[k] for k in fields):
            ui['corrected']={k:corrected[k] for k in fields}
        else:ui['corrected']=None
        self.aliases=corrected['aliases']
        return ui

    def frame(self,raw):
        idx=raw['frameIndex'];clip=raw['clipId'];key=(clip,idx)
        if idx<=self.last or key in self.frames:return []
        if (raw.get('scenarioId'),raw.get('runId'))!=self.scope:return []
        media=Path(raw.get('frameRef','')).name
        if not MEDIA.fullmatch(media):return []
        row=normalized({k:v for k,v in raw.items() if k not in ('radarClusters','shadowRadarClusters','radarBackgroundIndices')})
        stamp=timestamp(row)
        previous=next(reversed(self.frames.values())) if self.frames else None
        prior=previous['eventTimeUs'] if previous and previous['clipId']==clip else None
        # Save the as-of history with the row. Delayed review patches must never
        # introduce a future public number into an earlier frame.
        row['_history']={root:item for root,item in self.history.items()
                         if prior is not None and 0 <= stamp-item[2] <= IDENTITY_HISTORY_US}
        self.input[key]=(row,prior);sw=row.get('radarSweepTimeUs')
        rk=f'{clip}:{sw}' if isinstance(sw,int) and sw>0 else None
        f=dict(runId=self.scope[1],scenarioId=self.scope[0],clip=0,clipId=clip,frame=idx,image=media,eventTimeUs=stamp,radar=rk,
               exact=bool(rk),radarClusters=normalized(raw.get('radarClusters') or []),radarBackgroundIndices=raw.get('radarBackgroundIndices') or [],
               backend=row.get('detectionBackend'),status=row.get('detectionStatus'),inferenceMs=(row.get('inferenceUs') or 0)/1000)
        f.update(self.build(key));self.frames[key]=f;self.last=idx
        self.history=dict(row['_history'])
        for obj in f['objects']:
            if obj['confirmed'] and obj['lastSupportUs'] is not None:
                self.history[obj['canonicalEntityId']]=(obj['label'],obj['trackletId'],obj['lastSupportUs'])
        if len(self.frames)>WINDOW:
            old,_=self.frames.popitem(last=False);del self.input[old]
            self.pending.pop(old,None)
        if idx%64==0 and previous:
            cut=next(iter(self.frames.values()))['eventTimeUs']
            self.journal={k:e for k,e in self.journal.items() if timestamp(e)>=cut}
            self.event_times=[pair for pair in self.event_times if pair[0]>=cut]
            # Completed episodes can be dropped once every retained frame is newer.
            for m,events in list(self.alerts.items()):
                latest={}
                for ident,e in events.items():
                    a=e.get('alert') or {};ep=a.get('riskEpisodeId') or a.get('alertId')
                    if ep and timestamp(e)<cut:
                        pair=(int(a.get('version') or 0),timestamp(e))
                        if ep not in latest or pair>latest[ep][0]:latest[ep]=(pair,ident)
                keep={ident for _,ident in latest.values() if (events[ident].get('alert') or {}).get('active')}
                self.alerts[m]={i:e for i,e in events.items() if i in keep or timestamp(e)>=cut}
                if not self.alerts[m]:del self.alerts[m]
        event=dict(kind='frame',frame=f)
        if rk in self.radar and rk not in self.radars_sent:
            event['radarPoints']=self.radar[rk];self.radars_sent.add(rk)
        return [event]

    def event(self,source,raw,*,defer_history=False):
        row=normalized(raw)
        if (source=='entities' and str(row.get('type','')).lower() in ('track_update','entity_track')
                and not row.get('identityChange') and not is_track_loss(row)):return []
        if (row.get('scenarioId',self.scope[0]),row.get('runId',self.scope[1]))!=self.scope or not compatible(row,self.scope):return []
        row.setdefault('scenarioId',self.scope[0]);row.setdefault('runId',self.scope[1]);row['source']=source
        if source=='receipts' and not row.get('revisionReceipt') and row.get('canonicalEntityIds'):
            root=row['canonicalEntityIds'][0];row.setdefault('canonicalEntityId',root);row.setdefault('entityVersion',(row.get('afterVersions') or {}).get(root,0))
        ident=row.get('eventId') or stable_id(row,source);row['eventId']=ident
        if (source,ident) in self.seen:return []
        self.seen[source,ident]=True
        if len(self.seen)>12000:self.seen.popitem(last=False)
        commit=source!='fa_reviews' and bool(ordered_changes([row]))
        if commit:self.changes[ident]=row
        a=row.get('alert') or {};member=a.get('targetId') or a.get('canonicalEntityId') or row.get('canonicalEntityId')
        if a and member:self.alerts[member][ident]=row
        stamp=timestamp(row)
        if ident in self.journal:
            prev=(timestamp(self.journal[ident]),ident)
            self.event_times.pop(bisect.bisect_left(self.event_times,prev))
        self.journal[ident]=row
        bisect.insort(self.event_times,(stamp,ident))
        if not self.frames:return []
        latest=next(reversed(self.frames))
        keys=[]
        for k,f in self.frames.items():
            p=self.input[k][1]
            within=(p if p is not None else f['eventTimeUs']-1)<stamp<=f['eventTimeUs']
            if commit or within or (a and member and f['eventTimeUs']>=stamp and any(member in (o.get('trackletId'),o.get('canonicalEntityId')) for o in f['objects'])):
                if defer_history and k!=latest and not within:
                    # Collapse revisions by frame. At drain time build() uses
                    # the newest complete journal, never a stale worker result.
                    self.pending[k]=None
                else:
                    self.pending.pop(k,None)
                    keys.append(k)
        return self._patches(keys)

    def drain_history(self, budget_ns=3_000_000):
        """Reproject newest frames first, yielding the gateway lock between slices."""
        deadline=time.monotonic_ns()+budget_ns
        def keys():
            for _ in range(40):
                if not self.pending:return
                yield self.pending.popitem()[0]
                if time.monotonic_ns()>=deadline:return
        return self._patches(keys())

    def _patches(self,keys):
        changed=[]
        for k in keys:
            f=self.frames[k];v=self.build(k)
            delta={k:val for k,val in v.items() if val!=f.get(k)}
            if delta:
                self.frames[k]=dict(f,**delta)
                changed.append(dict(clipId=f['clipId'],frame=f['frame'],eventTimeUs=f['eventTimeUs'],changes=delta))
        return [dict(kind='patch',framePatches=changed[i:i+40],finalAliases=self.aliases) for i in range(0,len(changed),40)]

    def snapshot(self,n):
        recent=list(self.frames.values())[-n:];keys={f['radar'] for f in recent}
        return dict(frames=recent,radar={k:self.radar[k] for k in keys if k in self.radar},finalAliases=self.aliases)
