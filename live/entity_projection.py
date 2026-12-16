"""Run-scoped immutable replay projection, matching Java EntityProjection.

Normalization mirrors KafkaSupport.orderedChanges and Topology preserve the Java
version DAG, member ownership, reverse undo log and alert ownership semantics.
Raw frame journals are adapted to the entity_track/entity_frame sink envelopes.
"""
from collections import defaultdict
from copy import deepcopy
import hashlib
import heapq
import json
import re

DEGRADED_MODALITIES = frozenset({
    'RADAR_SUSTAINED', 'VISION_HOLD_ESTIMATE', 'CROSS_MODAL_CONFLICT',
    'DUAL_COAST_REACHABLE', 'BLIND_DEGRADED', 'SUPPRESSED',
    'VISION_ONLY', 'RADAR_ONLY', 'NEITHER_SUPPORTED',
})

STREAMS = ('tracks', 'fast', 'slow', 'fa_reviews', 'receipts', 'entities')
PRESERVE_KEYS = {'beforeVersions', 'afterVersions', 'expectedEntityVersions',
                 'payload', 'aliases', 'membersByEntity', 'readVersions', 'writeVersions',
                 'observedVersions', 'committedVersions'}
EVENT_FIELDS = ('eventId', 'revisionId', 'canonicalEntityId', 'entityVersion',
                'identityChange', 'revisionReceipt', 'reviewStatus', 'source', 'commit',
                'type', 'decision', 'reason', 'status', 'alert', 'operation', 'rollbackOf',
                'decisionAudit', 'executionStatus', 'trackletIdentity', 'targetInvariant')
OPERATIONS = {'MERGE_ENTITY', 'SPLIT_ENTITY', 'TOMBSTONE', 'REJECT_FALSE_TRACK', 'ROLLBACK'}
COAST_US = 800_000


def normalized(value):
    if isinstance(value, list):
        return [normalized(item) for item in value]
    if not isinstance(value, dict):
        return value
    result = {}
    for key, item in value.items():
        name = re.sub(r'_([a-z])', lambda m: m[1].upper(), key)
        if key != name and name in value:
            continue
        result[name] = deepcopy(item) if name in PRESERVE_KEYS else normalized(item)
    for key, default in [('schemaVersion', 1), ('entityVersion', 0)]:
        if key in result and result[key] is None:
            result[key] = default
    return result


def read_streams(directory):
    result = {}
    for source in STREAMS:
        path = directory / (source + '.jsonl')
        result[source] = ([normalized(json.loads(line)) for line in
                           path.read_text(encoding='utf-8-sig').splitlines() if line.strip()]
                          if path.exists() else [])
    return result


def domain(row):
    return row.get('scenarioId', ''), row.get('runId', '')


def presentation_id(observation):
    """Frame-local display identity. It confers no entity write permissions."""
    track = observation.get('track') or observation
    identity = (observation.get('snapshot') or {}).get('identity') or {}
    return track.get('canonicalEntityId') or identity.get('canonicalEntityId') or track.get('targetId')


def root_of(row):
    return (row.get('canonicalEntityId') or (row.get('track') or {}).get('canonicalEntityId')
            or (row.get('alert') or {}).get('canonicalEntityId')
            or (row.get('identityChange') or {}).get('survivorEntityId'))


def timestamp(row):
    return row.get('eventTimeUs', (row.get('track') or {}).get('eventTimeUs', 0)) or 0


def event_order(row):
    return timestamp(row), row['eventId']


def version(row):
    return row.get('entityVersion', (row.get('track') or {}).get('entityVersion', 0)) or 0


def stable_id(row, source):
    identity = deepcopy(row)
    identity.pop('emittedAtUs', None)
    if isinstance(identity.get('revisionReceipt'), dict):
        identity['revisionReceipt'].pop('emittedAtUs', None)
    return source + ':' + hashlib.sha256(json.dumps(identity, sort_keys=True,
                         separators=(',', ':')).encode('utf-8')).hexdigest()


def compatible(row, scope):
    return all(part.get('scenarioId', scope[0]) == scope[0] and
               part.get('runId', scope[1]) == scope[1]
               for part in [row] + [row[name] for name in
                   ('track', 'alert', 'identityChange', 'revisionReceipt')
                   if isinstance(row.get(name), dict)])


def ordered_changes(events):
    unique = {}
    for event in events:
        body = event
        receipt = body.get('revisionReceipt')
        if not isinstance(receipt, dict):
            receipt = body if 'status' in body else {}
        identity = body.get('identityChange') or body
        operation = identity.get('operation')
        status = str(receipt.get('status', '')).strip().lower()
        rollback = receipt.get('rollbackOf') or body.get('rollbackOf') or identity.get('rollbackOf')
        if operation is None and str(body.get('type', '')).upper() == 'TOMBSTONE':
            operation = 'TOMBSTONE'
        if operation is None and rollback and status in ('applied', 'rolled_back'):
            operation = 'ROLLBACK'
        if not operation or (receipt.get('status') is not None and status not in ('applied', 'rolled_back')):
            continue
        operation = operation.upper()
        if operation not in OPERATIONS:
            continue
        survivor = identity.get('survivorEntityId') or root_of(event)
        members = set(identity.get('memberTrackletIds') or [])
        if not members and operation == 'REJECT_FALSE_TRACK':
            target = receipt.get('targetId') or body.get('targetId')
            if target:
                members.add(target)
        before = receipt.get('beforeVersions', body.get('beforeVersions', {}))
        after = receipt.get('afterVersions', body.get('afterVersions', {}))
        before = {k: v for k, v in before.items() if type(v) is int}
        after = {k: v for k, v in after.items() if type(v) is int}
        if not after and survivor and version(event) > 0:
            after[survivor] = version(event)
        identifier = (receipt.get('revisionId') or body.get('revisionId') or identity.get('revisionId')
                      or receipt.get('commandId') or event['eventId'])
        order = (receipt.get('emittedAtUs', body.get('emittedAtUs', timestamp(event))), *event_order(event))
        change = dict(id=identifier, rollback=rollback, operation=operation, survivor=survivor,
                      other=identity.get('otherEntityId'), members=members, before=before,
                      after=after, event=event, order=order)
        if identifier not in unique or order < unique[identifier]['order']:
            unique[identifier] = change
    by_root, incoming, outgoing = defaultdict(list), defaultdict(int), defaultdict(set)

    def link(left, right):
        if left != right and right not in outgoing[left]:
            outgoing[left].add(right)
            incoming[right] += 1

    for change in unique.values():
        for root in change['after']:
            by_root[root].append(change)
        if change['rollback'] in unique:
            link(change['rollback'], change['id'])
    for root, changes in by_root.items():
        changes.sort(key=lambda c: (c['after'][root], c['order']))
        for left, right in zip(changes, changes[1:]):
            link(left['id'], right['id'])
    ready = [(c['order'], c['id']) for c in unique.values() if not incoming[c['id']]]
    heapq.heapify(ready)
    result = []
    while ready:
        _, identifier = heapq.heappop(ready)
        result.append(unique[identifier])
        for dependent in sorted(outgoing[identifier]):
            incoming[dependent] -= 1
            if not incoming[dependent]:
                heapq.heappush(ready, (unique[dependent]['order'], dependent))
    return result


def choose_shortcuts(frames):
    def first(test):
        return next((frame for frame in frames if test(frame)), None)
    def has_event(frame, test):
        return any(test(event) for event in frame.get('events', []))
    rules = [
        ('first', lambda f: bool(f.get('alert'))),
        ('clear', lambda f: not f.get('alert') and has_event(f, lambda e: (e.get('alert') or {}).get('reason') == 'radar_clear')),
        ('relink', lambda f: has_event(f, lambda e: e.get('decision') == 'RELINK' or (e.get('identityChange') or {}).get('operation') == 'MERGE_ENTITY')),
        ('close', lambda f: bool(f.get('alert')) and any(o.get('range') is not None and o['range'] < 8 for o in f.get('objects', []))),
        ('multi', lambda f: sum(o['visionObserved'] for o in f.get('objects', [])) > 1),
    ]
    return [dict(kind=kind, clip=frame['clip'], frame=frame['frame']) for kind, test in rules if (frame := first(test)) is not None]

class Topology:
    def __init__(self, samples):
        self.parents, self.owners, self.versions = {}, {}, {}
        self.removed, self.suppressed = set(), set()
        self.undo, self.samples = {}, samples
        self.transitions = {}

    def resolve(self, root):
        seen = set()
        while root is not None and root in self.parents:
            if root in seen:
                return None
            seen.add(root)
            root = self.parents[root]
        return root

    def owner(self, member, fallback):
        return self.resolve(self.owners.get(member, fallback))

    def prior_root(self, member, change):
        candidates = []
        for event in self.samples.get(member, []):
            root = root_of(event)
            if not root or event['eventId'] == change['event']['eventId']:
                continue
            if root in change['before']:
                eligible = version(event) <= change['before'][root] and timestamp(event) <= timestamp(change['event'])
            else:
                eligible = timestamp(event) < timestamp(change['event'])
            if eligible:
                candidates.append(event)
        return root_of(max(candidates, key=event_order)) if candidates else None

    def apply(self, change):
        if any(k in self.versions and self.versions[k] >= v for k, v in change['after'].items()):
            return
        if any(self.versions.get(k, 0) > v for k, v in change['before'].items()):
            return
        if change['rollback']:
            actions = self.undo.pop(change['rollback'], None)
            if actions is None:
                return
            for action in reversed(actions):
                action()
        else:
            actions = []
            survivor, other = self.resolve(change['survivor']), self.resolve(change['other'])
            operation = change['operation']
            if operation in ('MERGE_ENTITY', 'SPLIT_ENTITY'):
                if not survivor or not other or survivor == other:
                    return
                if operation == 'SPLIT_ENTITY' and not change['members']:
                    return
                for member in sorted(change['members']):
                    prior = self.owners.get(member, self.prior_root(member, change))
                    if operation == 'SPLIT_ENTITY':
                        self.owners[member] = prior or survivor
                        self.put(self.owners, member, other, actions)
                    elif prior is not None and member not in self.owners:
                        self.put(self.owners, member, prior, actions)
                if operation == 'MERGE_ENTITY':
                    self.put(self.parents, other, survivor, actions)
            elif operation == 'REJECT_FALSE_TRACK':
                for member in change['members']:
                    self.add(self.suppressed, member, actions)
            elif operation == 'TOMBSTONE':
                if survivor is None:
                    return
                self.add(self.removed, survivor, actions)
            else:
                return
            self.undo[change['id']] = actions
        self.versions.update(change['after'])
        for root in change['after']:
            self.transitions[root] = change['operation']

    @staticmethod
    def put(mapping, key, value, actions):
        existed, previous = key in mapping, mapping.get(key)
        mapping[key] = value
        def restore():
            if existed:
                mapping[key] = previous
            else:
                mapping.pop(key, None)
        actions.append(restore)

    @staticmethod
    def add(values, value, actions):
        if value not in values:
            values.add(value)
            actions.append(lambda: values.discard(value))


class EntityProjection:
    def __init__(self, streams):
        self.streams = {name: [normalized(row) for row in streams.get(name, [])] for name in STREAMS}
        self.events = defaultdict(dict)
        self.legacy = defaultdict(list)
        self.display = defaultdict(list)
        for source in STREAMS:
            for row in self.streams[source]:
                scope = domain(row)
                if not compatible(row, scope):
                    continue
                if source == 'tracks':
                    self.frame_events(row)
                else:
                    row = deepcopy(row)
                    row['source'] = source
                    if source == 'receipts' and not row.get('revisionReceipt'):
                        roots = row.get('canonicalEntityIds') or []
                        if roots:
                            row.setdefault('canonicalEntityId', roots[0])
                            row.setdefault('entityVersion', (row.get('afterVersions') or {}).get(roots[0], 0))
                    row.setdefault('eventId', stable_id(row, source))
                    self.display[scope].append(row)
                    # Reviews describe proposals. Only committed sink envelopes alter topology.
                    if source != 'fa_reviews':
                        self.accept(row)

    def accept(self, row):
        scope = domain(row)
        if not compatible(row, scope) or version(row) < 0:
            return False
        identifier = row.get('eventId')
        if not identifier:
            return False
        if identifier in self.events[scope]:
            return False
        self.events[scope][identifier] = row
        track = row.get('track') or {}
        if track.get('targetId') and not root_of(row):
            self.legacy[scope].append(row)
        return True

    def frame_events(self, row):
        scope = domain(row)
        members = []
        for observation in row.get('tracks', []):
            track = observation.get('track') or observation
            event = {k: row[k] for k in ('scenarioId', 'runId', 'clipId', 'frameIndex', 'eventTimeUs', 'emittedAtUs') if k in row}
            event.update(type='entity_track', track=track, observation=observation,
                         canonicalEntityId=track.get('canonicalEntityId'), entityVersion=track.get('entityVersion', 0),
                         detectionStatus=row.get('detectionStatus'))
            event['eventId'] = stable_id(event, 'tracks')
            if not compatible(event, scope):
                continue
            if track.get('canonicalEntityId'):
                members.append(track['targetId'])
                self.accept(event)
            elif track.get('targetId'):
                self.legacy[scope].append(event)
        event = {k: row[k] for k in ('scenarioId', 'runId', 'clipId', 'frameIndex', 'eventTimeUs', 'emittedAtUs') if k in row}
        event.update(type='entity_frame', trackletIds=members)
        event['eventId'] = stable_id(event, 'tracks')
        self.accept(event)

    def snapshot(self, row, mode='as-of', *, prior_labels=None, coast_us=COAST_US):
        if mode not in ('as-of', 'post-commit'):
            raise ValueError(f'Unknown identity view: {mode}')
        row = normalized(row)
        scope, through = domain(row), timestamp(row)
        visible_at = row.get('emittedAtUs', through)
        all_events = self.events[scope].values()
        events = [e for e in all_events if timestamp(e) <= through and e.get('emittedAtUs', timestamp(e)) <= visible_at]
        frames = [e for e in events if e.get('type') == 'entity_frame']
        frame = max(frames, key=lambda e: (timestamp(e), e.get('clipId', ''), e['eventId']), default=None)
        active = set(frame.get('trackletIds', [])) if frame else None
        tracks, samples, numbers = {}, defaultdict(list), {}
        for event in events:
            member = (event.get('track') or {}).get('targetId')
            if not member:
                continue
            samples[member].append(event)
            key = root_of(event), member
            if key not in tracks or (version(event), *event_order(event)) > (version(tracks[key]), *event_order(tracks[key])):
                tracks[key] = event
            track = event['track']
            number, owner = track.get('operatorNumber'), track.get('canonicalEntityId') or root_of(event)
            if owner and type(number) is int and number >= 0 and (owner not in numbers or event_order(event) > numbers[owner][0]):
                numbers[owner] = (event_order(event), number)
        topology = Topology(samples)
        for change in ordered_changes(all_events if mode == 'post-commit' else events):
            topology.apply(change)
        latest = {}
        for (_, member), event in tracks.items():
            if member not in latest or event_order(event) > event_order(latest[member]):
                latest[member] = event
        groups = defaultdict(list)
        for member, event in latest.items():
            if active is not None and timestamp(event) <= timestamp(frame) and member not in active:
                continue
            root = topology.owner(member, root_of(event))
            phase = (event.get('track') or {}).get('trackPhase', 'LEGACY')
            if root and root not in topology.removed and member not in topology.suppressed and phase in ('CONFIRMED', 'TENTATIVE'):
                groups[root].append(event)
        alerts = {}
        for event in events + [e for e in self.display[scope] if timestamp(e) <= through
                               and e.get('emittedAtUs', timestamp(e)) <= visible_at]:
            aliases = (event.get('commit') or {}).get('riskAliases', [])
            for alert in [event.get('alert') or {}, *aliases]:
                identifier = alert.get('riskEpisodeId') or alert.get('alertId')
                if identifier and (identifier not in alerts or
                    (alert.get('version', 0), *event_order(event)) >
                    ((alerts[identifier].get('alert') or {}).get('version', 0), *event_order(alerts[identifier]))):
                    alerts[identifier] = dict(event, alert=alert)
        by_root, legacy_alerts = defaultdict(list), defaultdict(list)
        for event in sorted(alerts.values(), key=event_order, reverse=True):
            alert = event['alert']
            if alert.get('targetId') in topology.suppressed:
                continue
            root = topology.owner(alert.get('targetId'), root_of(event))
            if root in groups:
                by_root[root].append(alert)
            elif not root:
                legacy_alerts[alert.get('targetId')].append(alert)
        objects = []
        for root, members in sorted(groups.items()):
            # Confirmed dominates tentative, matching EntityBuilder.phase.
            phase = 'CONFIRMED' if any(e['track'].get('trackPhase') == 'CONFIRMED' for e in members) else 'TENTATIVE'
            representative = max(members, key=lambda e: (any(observed(e, through)), version(e), *event_order(e)))
            entity_version = max([topology.versions.get(root, 0)] + [version(e) if root == root_of(e) else 0 for e in members])
            number = numbers[root][1] if root in numbers else None
            label = f'船 #{number}' if number else None
            if number is None and root != root_of(representative) and prior_labels:
                # A committed merge can point to a survivor absent from this
                # frame. Only use its already-published, as-of public label.
                label = prior_labels.get(root)
            objects.append(render_object(representative, root, entity_version, phase,
                                        by_root[root], topology.transitions.get(root), label=label, through=through,
                                        operator_number=number, coast_us=coast_us))
        legacy = {}
        for event in self.legacy[scope]:
            if timestamp(event) != through:
                continue
            member = event['track']['targetId']
            if member not in legacy or event_order(event) > event_order(legacy[member]):
                legacy[member] = event
        for member, event in sorted(legacy.items()):
            current = latest.get(member)
            if member in topology.suppressed or (current and topology.owner(member, root_of(current)) is not None):
                continue
            if root_of(event) is None:
                observation = event['observation']
                projected = presentation_id(observation)
                if projected != member:
                    objects.append(render_object(event, None, 0, 'TENTATIVE', legacy_alerts[member], None,
                                                 through=through, presentation=topology.resolve(projected), coast_us=coast_us))
                else:
                    objects.append(render_object(event, None, 0, 'LEGACY', legacy_alerts[member], None,
                                                 '待确认', through=through, coast_us=coast_us))
        aliases = {source: topology.resolve(source) for source in sorted(topology.parents)
                   if topology.resolve(source) is not None and topology.resolve(source) not in topology.removed
                   and source != topology.resolve(source)}
        confirmed = sorted(o['key'] for o in objects if o['confirmed'])
        visible_events, seen_events, seen_revisions = [], set(), set()
        # Events between camera frames are delivered at the next camera snapshot.
        prior = max((timestamp(f) for f in frames if timestamp(f) < through), default=-1)
        for event in sorted(self.display[scope], key=event_order):
            if not prior < timestamp(event) <= through:
                continue
            if event.get('source') == 'entities' and not (event.get('operation') or event.get('identityChange')
                                                          or is_track_loss(event)):
                continue
            identifier = event['eventId']
            receipt = event.get('revisionReceipt') or {}
            revision = event.get('revisionId') or receipt.get('revisionId')
            revision_key = (revision, str(receipt.get('status', event.get('status', ''))).lower())
            if identifier in seen_events or (revision and (receipt or event.get('source') == 'receipts')
                                            and revision_key in seen_revisions):
                continue
            seen_events.add(identifier)
            if receipt or event.get('source') == 'receipts':
                seen_revisions.add(revision_key)
            visible_events.append({k: deepcopy(event[k]) for k in EVENT_FIELDS if k in event})
        tentative_count = sum(o['tentative'] for o in objects)
        legacy_count = sum(o['legacy'] for o in objects)
        modality_counts = defaultdict(int)
        for obj in objects:
            modality_counts[obj.get('modalityState', 'UNKNOWN')] += 1
        summary = dict(confirmedEntityCount=len(confirmed), tentativeCount=tentative_count,
                       legacyCount=legacy_count, degradedCount=sum(count for state, count in modality_counts.items()
                           if 'DEGRADED' in state.strip().upper() or state.strip().upper() in DEGRADED_MODALITIES),
                       byModality=dict(sorted(modality_counts.items())))
        return dict(objects=objects, activeEntities=confirmed, confirmedCount=len(confirmed), confirmedEntityCount=len(confirmed),
                    tentativeCount=tentative_count, legacyCount=legacy_count, statusSummary=summary,
                    aliases=aliases, entityAliases=aliases, suppressed=sorted(topology.suppressed),
                    tombstones=sorted(topology.removed), events=visible_events, alert=any(o['alertActive'] for o in objects))


def is_track_loss(event):
    audit = event.get('decisionAudit') or {}
    return audit.get('stage') == 'DORMANT_POOL' and audit.get('outcome') == 'LOST'


def visual_state(event, vision):
    """Keep sensor support independent of whether a public number has been assigned."""
    if vision:
        return 'MEASURED'
    status = event.get('detectionStatus')
    # An intentional skip cannot clear a previous real miss. A failed detector
    # provides no negative evidence and must not be counted as a fresh miss.
    if (event['track'].get('missedFrames') or 0) > 0 or status in ('ok', 'cached'):
        return 'OCCLUDED'
    if status == 'skipped':
        return 'COAST'
    return 'UNAVAILABLE'


def observed(event, through):
    track = event.get('track') or {}
    observation = event.get('observation') or {}
    snapshot = observation.get('snapshot') or event.get('snapshot')
    if snapshot is not None:
        if snapshot.get('snapshotTimeUs') != through:
            return False, False
        coverage = snapshot.get('coverage') or {}
        return tuple((coverage.get(sensor) or {}).get('usable') is True
                     for sensor in ('vision', 'radar'))
    # Historic bbox fields can contain predictions. Only explicit timestamps corroborate a measurement.
    return (track.get('lastVisionUs') == through and track.get('eventTimeUs') == through,
            False)


def box_coordinates(estimate):
    if not isinstance(estimate, dict):
        return None
    coords = [estimate.get(k) for k in ('x1', 'y1', 'x2', 'y2')]
    return coords if all(isinstance(value, (float, int)) for value in coords) else None


def render_object(event, root, entity_version, phase, alerts, transition, label=None, through=None, presentation=None,
                  operator_number=None, coast_us=COAST_US):
    through = timestamp(event) if through is None else through
    track = event.get('track') or {}
    observation = event.get('observation') or {}
    snapshot = observation.get('snapshot') or event.get('snapshot') or {}
    vision, radar = observed(event, through)
    measured = snapshot.get('measuredBox') or {}
    prediction = snapshot.get('predictedBox') or {}
    box = box_coordinates(measured.get('box') if snapshot else observation.get('bbox')) if vision else None
    predicted = (box_coordinates(prediction.get('box'))
                 if not vision and snapshot.get('snapshotTimeUs') == through
                 and through <= prediction.get('validUntilUs', -1) else None)
    # Use the sensor clock, never receipt time or the timestamp of a prediction.
    support = max((stamp for stamp in (track.get('lastVisionUs'), track.get('lastRadarUs'))
                   if type(stamp) is int and 0 <= stamp <= through), default=None)
    if vision or (radar and support is None):
        support = through
    lost = not (vision or radar or predicted) and support is not None and through - support > coast_us
    radar_coverage = (snapshot.get('coverage') or {}).get('radar') or {}
    reused = (not radar and snapshot.get('snapshotTimeUs') == through
              and radar_coverage.get('rejectionReason') == 'reused_sweep')
    cluster = (observation.get('cluster') or event.get('cluster')) if radar or reused else None
    distance = track.get('rangeM') if root is not None else None
    if distance is None:
        distance = (cluster or {}).get('rangeM')
    target_id = track.get('targetId')
    key = 'entity:' + (root or presentation) if root or presentation else 'legacy:' + str(target_id)
    alert = next((a for a in alerts if a.get('active')), alerts[0] if alerts else {})
    snapshot_alert = snapshot.get('alert')
    if not alert and snapshot_alert and snapshot.get('snapshotTimeUs') == through and not transition:
        alert = snapshot_alert
    identity = snapshot.get('identity')
    # A tracklet ID or the numeric suffix of an entity ID is never a public
    # number. In a corrected view, do not borrow a merged fragment's label.
    if operator_number is None and root and root == root_of(event):
        if (identity or {}).get('canonicalEntityId') == root:
            label = (identity or {}).get('publicLabel')
        label = label or track.get('publicLabel')
    published = phase == 'CONFIRMED' and root is not None and bool(label)
    if isinstance(identity, dict) and root is not None:
        identity = dict(identity, canonicalEntityId=root, entityVersion=entity_version,
                        publicLabel=label if published else None)
    identity_state = 'CONFIRMED' if published else 'PENDING' if phase == 'CONFIRMED' else 'TENTATIVE'
    return dict(key=key, canonicalEntityId=root, presentationEntityId=root or presentation, root=root, entityVersion=entity_version,
                trackletId=target_id, trackletIdentity=track.get('trackletIdentity'), legacy=root is None and presentation is None,
                isLegacy=root is None and presentation is None,
                label=label if published else '身份未确认' if identity_state == 'PENDING' else '待确认',
                identityState=identity_state, visualState='LOST' if lost else visual_state(event, vision),
                lastSupportUs=support,
                confirmed=published, tentative=not published and phase != 'LEGACY',
                status=track.get('status', phase), trackPhase='TENTATIVE' if identity_state == 'PENDING' else phase,
                modalityState=track.get('modalityState', 'UNKNOWN'),
                missed=track.get('missedFrames', 0), measuredBox=box, predictedBox=predicted,
                associationExplanation=observation.get('associationExplanation') if timestamp(event) == through else None,
                radarPrediction=observation.get('radarPrediction') if timestamp(event) == through else None,
                radarTargetObservation=observation.get('radarTargetObservation') if timestamp(event) == through else None,
                predictionCovariance=([prediction.get('covarianceX'), prediction.get('covarianceY')] if predicted else None),
                coverage=snapshot.get('coverage'), lifecycle=snapshot.get('lifecycle'), identity=identity,
                observedThisFrame=vision or radar, visionObserved=vision, radarObserved=radar, radarReused=bool(reused and cluster),
                cluster=cluster, range=distance, rangeUncertaintyM=track.get('rangeUncertaintyM'),
                alertActive=bool(alert.get('active')), alertState=alert.get('transition'),
                alertReason=alert.get('reason'), clear=alert.get('transition') == 'CLEARED',
                alertQuality=alert.get('alertQuality', alert.get('quality')), transition=transition)
