"""Rejoin intents and health for the six Session slots. All timestamps used for deadlines are local."""
import json
import secrets
import threading
import time

ABSENT = {'offline', 'unregistered', 'admitting', 'waiting_memory'}

class Rejoins:
    def __init__(self, root, roles):
        self.path = root / 'pool-rejoin-requests.json'
        self.roles = roles
        self.lock = threading.RLock()
        self.down = {}
        self.agents = {}
        self.requests = json.loads(self.path.read_bytes()) if self.path.exists() else {}

    def save(self):
        tmp = self.path.with_suffix('.next')
        tmp.write_text(json.dumps(self.requests))
        tmp.replace(self.path)

    def decorate(self, snapshot, session):
        now = time.monotonic()
        with self.lock:
            changed = False
            for group in snapshot['groups'].values():
                for card in group:
                    role = card['id']
                    down = snapshot['fresh'] and card['state'] in ABSENT
                    if down:
                        since = self.down.setdefault(role, now)
                    else:
                        since = now
                        self.down.pop(role, None)
                    req = self.requests.get(role)
                    if req and ((snapshot['fresh'] and not down) or req['runId'] != session['runId']):
                        del self.requests[role]
                        req = None
                        changed = True
                    agent = self.agents.get(role)
                    alive = bool(agent and now-agent[0]<6)
                    card.update(canRejoin=down and now-since>=5 and session['phase'] in ('IDLE','RUNNING','ERROR'),
                                rejoinRequested=bool(req),agentOnline=alive, warmState=agent[2] if alive and len(agent)>2 and not down else "",
                                rejoinDetail=(agent[1] if alive else '节点控制心跳未到达') if down else '')
            if changed:self.save()
        return snapshot

    def request(self, role, rid, session, snapshot):
        with self.lock:
            if rid != session['runId']:raise ValueError('运行批次已变化，请刷新')
            self.decorate(snapshot, session)
            card=next(c for group in snapshot['groups'].values() for c in group if c['id']==role)
            if not card['canRejoin']:raise ValueError('节点已注册、状态未确认或尚在离线观察期')
            if role not in self.requests:
                self.requests[role]=dict(runId=rid,id=secrets.token_hex(12))
                self.save()
            return dict(queued=True,agentOnline=card['agentOnline'])

    def heartbeat(self, role, message, session, snapshot, warm=""):
        with self.lock:
            self.agents[role]=(time.monotonic(),message[:120],warm if warm in ("warm","warming","active","failed") else "")
            self.decorate(snapshot,session)
            own=next(c for c in snapshot['groups'][role.split('-')[0]] if c['id']==role)
            other=any(c['id']!=role and any(t['status'] in ('DEPLOYING','INITIALIZING','RUNNING') for t in c['tasks'])
                      for c in snapshot['groups'][role.split('-')[0]])
            request=self.requests.get(role)
            return dict(ticket=request['id'] if request else None, fresh=snapshot['fresh'],
                        registered=own['state'] not in ABSENT, takeover=other, phase=session['phase'])
