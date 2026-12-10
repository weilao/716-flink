"""Project live, run-scoped journals into the desktop preview's camera-frame schema."""
import bisect
import collections
import json
import re
from pathlib import Path
from entity_projection import EntityProjection, normalized, compatible, stable_id, timestamp, ordered_changes

MEDIA=re.compile(r'[0-9a-f]{64}\.jpg')
SCOPE_FIELDS=('scenarioId','runId','clipId','frameIndex','eventTimeUs','emittedAtUs')
WINDOW=1800

class Preview:
    def __init__(self,cfg):
        self.scope=(cfg['scenarioId'],cfg['runId'])
        self.frames=collections.OrderedDict()
        self.input={}
        self.radar=collections.OrderedDict()
        self.radars_sent=set()
        self.changes={}
        self.alerts=collections.defaultdict(dict)
        self.journal={}
        self.seen=collections.OrderedDict()
        self.aliases={}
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
        nearby=[e for e in self.journal.values() if (prior if prior is not None else stamp-1)<timestamp(e)<=stamp]
        view.display[scope]=nearby
        now=view.snapshot(head)
        corrected=view.snapshot(head,'post-commit') if self.changes else now
        ui={k:now[k] for k in ('events','objects','aliases','suppressed','tombstones')}
        for event in nearby:
            if event.get('source')=='fa_reviews':
                vlm=event.get('vlm') or {}
                ui['review']=dict(verdict=vlm.get('verdict'),reason=vlm.get('reason'),confidence=vlm.get('confidence'),decision=event.get('decision'))
        if corrected is not now and any(now[k]!=corrected[k] for k in ('objects','aliases','suppressed','tombstones')):
            ui['corrected']={k:corrected[k] for k in ('objects','aliases','suppressed','tombstones')}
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
        self.input[key]=(row,prior);sw=row.get('radarSweepTimeUs')
        rk=f'{clip}:{sw}' if isinstance(sw,int) and sw>0 else None
        f=dict(runId=self.scope[1],scenarioId=self.scope[0],clip=0,clipId=clip,frame=idx,image=media,eventTimeUs=stamp,radar=rk,
               exact=bool(rk),radarClusters=normalized(raw.get('radarClusters') or []),radarBackgroundIndices=raw.get('radarBackgroundIndices') or [],
               backend=row.get('detectionBackend'),status=row.get('detectionStatus'),inferenceMs=(row.get('inferenceUs') or 0)/1000)
        f.update(self.build(key));self.frames[key]=f;self.last=idx
        if len(self.frames)>WINDOW:
            old,_=self.frames.popitem(last=False);del self.input[old]
        if idx%64==0 and previous:
            cut=next(iter(self.frames.values()))['eventTimeUs']
            self.journal={k:e for k,e in self.journal.items() if timestamp(e)>=cut}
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

    def event(self,source,raw):
        if source=='entities' and str(raw.get('type','')).lower() in ('track_update','entity_track') and not raw.get('identityChange'):return []
        row=normalized(raw)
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
        self.journal[ident]=row
        if not self.frames:return []
        stamp=timestamp(row);keys=[]
        for k,f in self.frames.items():
            p=self.input[k][1]
            within=(p if p is not None else f['eventTimeUs']-1)<stamp<=f['eventTimeUs']
            if commit or within or (a and member and f['eventTimeUs']>=stamp and any(member in (o.get('trackletId'),o.get('canonicalEntityId')) for o in f['objects'])):
                keys.append(k)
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
