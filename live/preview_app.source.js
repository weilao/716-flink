
'use strict';

const messages = {
  fast: { 'urgent_alert:close_range': '船只进入近距警戒区，触发警报' },
  slow: {
    'track_update:': '已更新船只跟踪位置',
    'alert_update:evidence_held': '快道证据保持，继续保留目标警报',
    'alert_update:evidence_degraded': '证据减弱，暂缓警报升级',
    'alert_update:observations_restored': '观测恢复，继续融合跟踪',
    'alert_update:relink': '遮挡后重新锁定船只，保留警报',
    'alert_update:missing_evidence': '船只暂时失去可靠回波，保留警报',
    'alert_update:radar_clear': '船只已驶离危险区，警报解除',
  },
  fa_reviews: {
    'MISSING_EVIDENCE:ABSTAIN': '智能研判：暂未获得足够回波，保留当前跟踪状态',
    'MISSING_EVIDENCE:NOTE': '智能研判：暂未获得足够回波，建议继续观察',
    'OCCLUSION_RELINK:RELINK': '智能研判：找到遮挡前后的同一艘船，建议恢复跟踪',
    'OCCLUSION_RELINK:ABSTAIN': '智能研判：暂无法确认遮挡前后是同一艘船，继续观察',
    'LATE_RADAR:ABSTAIN': '智能研判：雷达回波晚到，暂无法据此判断目标',
  },
  receipts: {
    'rejected:target_not_live': '原跟踪目标已退出，未执行建议',
    'rejected:evidence_restored': '已重新获得目标回波，无需执行建议',
    'applied:RELINK_TRACK': '已重新锁定遮挡后的船只',
    'rejected:scope_or_operation_safety_gate': '建议超出允许操作范围，未执行',
    'applied:ALERT_NOTE_MISSING': '已补充回波暂缺提醒，原警报保留',
    'rejected:scope_mismatch': '回执范围与当前目标不一致，未执行建议',
    'rejected:identity_version_conflict': '船只跟踪状态已变化，未执行旧建议',
  },
};

const statusZh = Object.freeze({
  TRACKED: '跟踪中', COASTING: '航迹外推', LOST: '航迹丢失',
  BIMODAL_CONFIRMED: '双模态已确认', RADAR_SUSTAINED: '雷达维持跟踪',
  VISION_HOLD_ESTIMATE: '视觉保持估计', CROSS_MODAL_CONFLICT: '跨模态冲突',
  DUAL_COAST_REACHABLE: '双模态惯性外推可达', BLIND_DEGRADED: '盲区退化',
  VISION_ONLY: '仅视觉支持', RADAR_ONLY: '仅雷达支持',
  RETIRED: '已退出', SUPPRESSED: '已抑制',
  PASSED: '证据通过', WEAK: '证据偏弱', MISSING: '证据缺失', NO_RETURN: '无回波',
  LATE: '证据晚到', PRESENT_CONFLICT: '现有证据冲突',
  ESTIMATED: '估计值', UNVERIFIED: '未核实', ACTIVE: '警报生效', HELD: '警报保持', CLEARED: '警报解除',
  MISSING_EVIDENCE: '证据缺失', LATE_RADAR: '雷达晚到', OCCLUSION_RELINK: '遮挡后重新关联',
  DOMINANT: '主导簇', NEAREST_VALID: '最近有效簇', KINEMATIC_CONSISTENT: '运动学一致簇',
  VISION_ONLY_DEGRADED: '仅视觉退化', RADAR_ONLY_DEGRADED: '仅雷达退化',
  NEITHER_SUPPORTED: '视觉与雷达均不支持', BOTH_SUPPORTED: '视觉与雷达均支持',
  VISION_DEGRADED: '视觉退化', RADAR_DEGRADED: '雷达退化', BOTH_DEGRADED: '视觉与雷达均退化',
  vision_degraded: '视觉退化', radar_degraded: '雷达退化', both_degraded: '视觉与雷达均退化',
  DEGRADED: '模态退化', TOMBSTONE: '实体已注销', conservative: '保守处理',
  NORMAL: '正常', NONE: '无', UNKNOWN: '未知',
  MERGE_ENTITY: '合并实体', SPLIT_ENTITY: '拆分实体', REJECT_FALSE_TRACK: '拒绝虚假跟踪',
  SET_MODALITY_TRUST: '设置模态信任', BLIND_ZONE_ASSESS: '评估盲区', ROLLBACK: '回滚',
  NO_CHANGE: '无需变更', CONTINUE_MONITORING: '继续监视', KEEP: '保留',
  CONFIRMED: '已确认', TENTATIVE: '暂态', LEGACY: '旧轨', PENDING: '待处理', WAITING: '等待中',
  APPLIED: '已应用', REJECTED: '已拒绝', EXPIRED: '已过期', ROLLED_BACK: '已回滚',
  review_started: '研判开始', slow_lane_full: '慢道已满', completed: '已完成', timeout: '已超时',
  routine_review_throttled: '常规复核已节流', verified_relink: '物理及视觉证据支持重关联',
  no_physical_candidate: '无通过物理核验的候选', visual_evidence_unavailable: '视觉比对证据不可用',
  score_below_threshold: '复核分数低于门限', model_abstained_despite_passing_scores: '分数达到门限，模型选择弃权',
  skipped: '已跳过', failed: '失败', first: '首次发现', clear: '解除', sustained: '持续',
  RELINK_TRACK: '重新关联航迹', relink: '重新关联', close: '接近', multi: '多目标', degraded: '模态退化',
  false_track_rejected: '虚假跟踪已拒绝', radar_clear: '雷达已清空',
});
const prefixZh = Object.freeze({
  'merged_into:': '已并入目标', 'split_into:': '已拆分为目标', 'rollback_into:': '已回滚至目标',
  'alert_suppressed:': '已抑制警报',
});

function lookupValue(value) {
  if (typeof value !== 'string') return undefined;
  const key = value.trim(), lower = key.toLowerCase(), upper = key.toUpperCase();
  for (const variant of [key, upper, lower]) {
    if (Object.hasOwn(statusZh, variant)) return statusZh[variant];
  }
  for (const [prefix, label] of Object.entries(prefixZh)) {
    if (lower.startsWith(prefix)) return label;
  }
  if (lower.endsWith('degraded')) return statusZh.DEGRADED;
  return /\p{Script=Han}/u.test(key) && !/[a-z_]/i.test(key) ? key : undefined;
}

function translateValue(value) {
  return lookupValue(value) || '未知';
}

function translate(event = {}, source = event.source || 'tracks') {
  const audit = event.decisionAudit;
  if (audit) {
    const auditText = {
      ambiguous_candidates: '候选有歧义，保留独立航迹',
      no_candidate_in_gate: '时空门内无候选',
      unique_candidate_in_gate: '唯一候选进入复核',
      last_live_fragment_retired: '目标丢失，保留历史身份',
      last_live_fragment_lost: '实体进入休眠', ttl_elapsed: '休眠到期',
      capacity_eviction: '休眠池容量回收', identity_rewrite_applied: '已重连休眠实体',
      scope_mismatch: '作用域不匹配，未执行',
      invariant_conflict: '目标不变式冲突，未执行',
      assessment_write_conflict: '评估写入冲突，未执行'
    };
    if (audit.outcome === 'REBASED_APPLIED') return '版本已重基，回执已应用';
    return auditText[audit.reasonCode] || lookupValue(audit.outcome) || '已记录提交审计';
  }
  if (source === 'fa_reviews' && event.decision === 'ADVISORY') return '智能研判：已核验跨模态观察建议';
  if (source === 'fa_reviews' && event.reason === 'tracklet_pending_binding')
    return '已按航迹片段复核，等待实体绑定';
  const receipt = event.revisionReceipt || (source === 'receipts' ? event : null);
  if (['applied', 'rolled_back'].includes(receipt?.status) && event.identityChange)
    return '已应用身份改写：' + translateValue(event.identityChange.operation);
  if (source === 'fa_reviews' && (event.executionStatus === 'PROPOSED' || event.operation))
    return '复核建议，等待提交回执：' + translateValue(event.operation || event.decision);
  if (source === 'tracks' && event.track) {
    const parts = [lookupValue(event.track.trackPhase || 'LEGACY'), lookupValue(event.track.modalityState || 'UNKNOWN')].filter(Boolean);
    return parts.join(' · ');
  }
  const type = event.type || event.eventType || event.reviewType || '';
  const reason = event.alert?.reason || event.reason || '';
  const operation = event.operation || event.identityChange?.operation || event.revisionReceipt?.operation;
  const status = event.status || event.reviewStatus || event.review_status || event.revisionReceipt?.status;
  const key = source === 'fa_reviews' ? `${type}:${event.decision || ''}`
    : source === 'receipts' ? `${String(status || '').toLowerCase()}:${reason || operation || ''}`
    : `${type}:${reason}`;
  const dictionary = messages[source];
  if (dictionary && Object.hasOwn(dictionary, key)) return dictionary[key];
  if (source === 'entities' && ['entity_track', 'entity_frame'].includes(type)) return '实体流水记录';
  const lifecycle = [status, type].find(value => lookupValue(value));
  const candidates = source === 'fa_reviews' ? [reason, lifecycle, operation, event.decision]
    : [reason, operation, status, type, event.trackPhase, event.modalityState];
  const text = candidates.map(lookupValue).find(Boolean) || (source === 'fa_reviews' && (event.reason === 'slow_lane_full' || event.status === 'conservative') ? '慢道已满' : source === 'fa_reviews' ? '慢道完成中文研判' : '已记录中文事件');
  if (!text) throw new Error(`Untranslated event: ${source}/${key}`);
  return text;
}

const entityId = value => String(value == null ? '' : value).replace(/^ship:/, '');
const phaseOf = object => String(object.trackPhase || '').toUpperCase();
const legacy = object => Boolean(object.isLegacy || phaseOf(object) === 'LEGACY');
const confirmed = object => !legacy(object) && phaseOf(object) === 'CONFIRMED';
const visionText = {
  MEASURED: '本帧视觉实测', COAST: '主动抽帧，沿用航迹',
  OCCLUDED: '实检未匹配', UNAVAILABLE: '视觉观测不可用', LOST: '目标丢失，保留历史身份',
};
function visionState(object, frame) {
  if (object.visualState) return object.visualState;
  // Previously captured live snapshots may not carry a visualState field.
  if (object.visionObserved) return 'MEASURED';
  if (object.missed > 0 || ['ok', 'cached'].includes(frame.status)) return 'OCCLUDED';
  return frame.status === 'skipped' ? 'COAST' : 'UNAVAILABLE';
}
function shipName(object) {
  return object.identityState === 'PENDING' && object.temporaryLabel
    ? object.temporaryLabel+' · 身份未确认' : (object.label || '待确认');
}
function skipReason(frame) {
  if (frame?.backend === 'live-reorder-timeout') return '检测结果等待超时';
  if (frame?.backend === 'live-admission-coast') return '检测入口跳检';
  return '主动抽帧';
}
function visionHint(object, frame) {
  const state = visionState(object, frame);
  if (state === 'COAST') return skipReason(frame) + (object.predictedBox ? '，沿用航迹' : '，无有效预测框');
  if (state === 'OCCLUDED' && object.predictedBox) return '实检未匹配，短时外推';
  return visionText[state] || visionText.UNAVAILABLE;
}
function isLossEvent({decisionAudit: audit}) {
  return audit?.stage === 'DORMANT_POOL' && audit.outcome === 'LOST';
}
function lossCount(frame) {
  const named = (frame.lostShips || []).length + (frame.objects || []).filter(o => o.visualState === 'LOST').length;
  return Math.max(named, (frame.events || []).filter(isLossEvent).length);
}
const degradedModalities = new Set([
  'RADAR_SUSTAINED', 'VISION_HOLD_ESTIMATE', 'CROSS_MODAL_CONFLICT',
  'DUAL_COAST_REACHABLE', 'BLIND_DEGRADED', 'SUPPRESSED',
  'VISION_ONLY', 'RADAR_ONLY', 'NEITHER_SUPPORTED',
]);
const modalityIssue = value => {
  const state = String(value || '').trim().toUpperCase();
  return state.includes('DEGRADED') || degradedModalities.has(state);
};

function createIdentityStore() {
  const store = {
    selectedEntity: null, seenEventIds: new Set(), appliedRevisions: new Set(), entityVersions: new Map(),
    aliases: new Map(), suppressed: new Set(), tombstones: new Set(), objects: [], activeEntities: [],
  };
  const undo = new Map();
  const root = id => {
    let current = entityId(id);
    const visited = new Set();
    while (store.aliases.has(current) && !visited.has(current)) {
      visited.add(current);
      current = store.aliases.get(current);
    }
    return current;
  };
  const selectedRoot = () => store.selectedEntity?.startsWith('ship:') ? root(store.selectedEntity) : '';
  const reconcileSelection = () => {
    const selected = selectedRoot();
    if (selected) store.selectedEntity = store.suppressed.has(selected) || store.tombstones.has(selected)
      ? null : `ship:${selected}`;
    else if (store.suppressed.has(store.selectedEntity) || store.tombstones.has(store.selectedEntity)) store.selectedEntity = null;
  };
  store.apply = (event = {}) => {
    const payload = event.payload || event.identityChange || event.change || event;
    const receipt = event.revisionReceipt || {};
    const eventId = event.eventId;
    const revisionId = event.revisionId || payload.revisionId || receipt.revisionId;
    const status = String(event.status || receipt.status || payload.status || '').toUpperCase();
    const revision = revisionId == null ? null : JSON.stringify([revisionId, status]);
    if (eventId != null && store.seenEventIds.has(eventId)) return false;
    if (eventId != null) store.seenEventIds.add(eventId);
    if (revision && store.appliedRevisions.has(revision)) return false;
    if (revision) store.appliedRevisions.add(revision);
    if (['PENDING', 'WAITING', 'REJECTED', 'EXPIRED'].includes(status)) return true;
    const operation = String(payload.operation || event.operation || event.type || '').toUpperCase();
    const survivor = payload.survivor || payload.survivorEntityId || payload.to || payload.after?.canonicalEntityId;
    const source = payload.sourceEntityId || payload.from || payload.entityId || (payload !== event && payload.source) || event.canonicalEntityId || payload.source;
    const other = payload.other || payload.otherEntityId;
    const members = Array.isArray(payload.members) ? payload.members : [];
    const changes = [];
    const alias = (from, to) => {
      const had = store.aliases.has(from), previous = store.aliases.get(from);
      if (from === to || (had ? previous === to : !to)) return;
      if (to) store.aliases.set(from, to);
      else store.aliases.delete(from);
      changes.push(() => {
        if (store.aliases.get(from) !== (to || undefined)) return;
        if (had) store.aliases.set(from, previous);
        else store.aliases.delete(from);
      });
    };
    const rollbackOf = event.rollbackOf || payload.rollbackOf || payload.rollbackOfRevisionId || receipt.rollbackOf;
    if (operation === 'ROLLBACK' || rollbackOf) {
      const actions = undo.get(rollbackOf) || [];
      for (const action of [...actions].reverse()) action();
      undo.delete(rollbackOf);
      const restore = payload.restore || payload.before || payload;
      for (const [from, to] of Object.entries(restore.aliases || {})) alias(entityId(from), entityId(to));
      for (const item of restore.unsuppressed || []) {
        store.suppressed.delete(entityId(item));
        store.tombstones.delete(entityId(item));
      }
      if (restore.selectedEntity) store.selectedEntity = restore.selectedEntity;
    } else if (operation === 'MERGE_ENTITY' && survivor) {
      const destination = root(survivor);
      const sources = [source, other, ...members].filter(item => item != null).map(entityId);
      if (revisionId != null && store.selectedEntity === `entity:${entityId(source)}`) {
        store.selectedEntity = `entity:${entityId(survivor)}`;
      }
      const roots = sources.map(root);
      for (const item of new Set([...roots, ...sources])) alias(item, destination);
    } else if (operation === 'SPLIT_ENTITY') {
      const branches = payload.branches || payload.newEntities || (other ? [other] : []);
      for (const branch of branches) alias(entityId(branch), '');
      // Alert state belongs to each branch's own projected observation, not its former parent.
    } else if (operation === 'TOMBSTONE' || operation === 'REJECT_FALSE_TRACK') {
      const doomed = [source, other, ...members, ...(payload.tombstones || []), ...(payload.suppressed || [])];
      for (const item of new Set(doomed.filter(Boolean).map(root))) {
        for (const set of [store.suppressed, store.tombstones]) {
          if (set.has(item)) continue;
          set.add(item);
          changes.push(() => set.delete(item));
        }
      }
    }
    if (changes.length && operation !== 'ROLLBACK' && !rollbackOf) {
      for (const id of [revisionId, eventId]) if (id != null) undo.set(id, changes);
    }
    reconcileSelection();
    return true;
  };

  const compare = (a, b) => Number(confirmed(a)) - Number(confirmed(b)) ||
    Number(Boolean(a.observedThisFrame)) - Number(Boolean(b.observedThisFrame)) ||
    (Number.isFinite(a.entityVersion) ? a.entityVersion : -1) - (Number.isFinite(b.entityVersion) ? b.entityVersion : -1);
  store.project = (frame = {}, snapshot = false) => {
    const syncTopology = () => {
      const aliases = frame.aliases || frame.entityAliases;
      if (aliases) {
        store.aliases.clear();
        for (const [from, to] of Object.entries(aliases)) {
          if (to != null && entityId(from) !== entityId(to)) store.aliases.set(entityId(from), entityId(to));
        }
      }
      for (const name of ['suppressed', 'tombstones']) {
        if (!Array.isArray(frame[name])) continue;
        store[name].clear();
        for (const id of frame[name]) store[name].add(entityId(id));
      }
    };
    syncTopology();
    const selection = store.selectedEntity;
    if (!(snapshot && frame.aliases && Array.isArray(frame.suppressed) && Array.isArray(frame.tombstones))) {
      for (const event of [...(frame.events || []), ...(frame.identityEvents || [])]) store.apply(event);
    }
    // Complete replay snapshots already include all changes through this frame.
    if (snapshot) {
      syncTopology();
      if (frame.aliases && Array.isArray(frame.suppressed) && Array.isArray(frame.tombstones)) store.selectedEntity = selection;
    }
    const coalesced = new Map(), versions = new Map();
    for (const object of frame.objects || []) {
      const id = entityId(object.canonicalEntityId || object.presentationEntityId || object.key || object.trackletId);
      if (!id) continue;
      const isLegacy = legacy(object), r = isLegacy ? id : root(id);
      if ([id, r, object.trackletId].some(key => store.suppressed.has(key) || store.tombstones.has(key))) continue;
      const key = isLegacy && !object.presentationEntityId ? object.key : `ship:${r}`;
      const version = object.entityVersion, previous = store.entityVersions.get(r);
      if (!isLegacy && previous != null && (!Number.isFinite(version) || version < previous)) continue;
      if (!isLegacy && Number.isFinite(version)) versions.set(r, Math.max(version, versions.get(r) || version));
      const candidate = { ...object, isLegacy, key, canonicalEntityId: object.canonicalEntityId ? r : null };
      const current = coalesced.get(key);
      const representative = !current || compare(candidate, current) > 0 ? candidate : current;
      // Keep version ranking independent of the highest observed version and OR only within this root.
      coalesced.set(key, { ...representative, alertActive: Boolean(current?.alertActive || candidate.alertActive) });
    }
    for (const [id, version] of versions) store.entityVersions.set(id, version);
    store.objects = [...coalesced.values()];
    store.activeEntities = store.objects.filter(confirmed).map(object => object.key).sort();
    reconcileSelection();
    if (store.selectedEntity && !coalesced.has(store.selectedEntity)) {
      const selectedId = entityId(store.selectedEntity).replace(/^entity:/, '');
      const selectedRoot = root(selectedId);
      if (!coalesced.has(`ship:${selectedRoot}`)) store.selectedEntity = null;
    }
    return store.objects;
  };
  store.seek = (frame, { preserveSelection = true } = {}) => {
    const selection = preserveSelection ? store.selectedEntity : null;
    // Random access must not import aliases, suppression, or version watermarks from future frames.
    for (const name of ['seenEventIds', 'appliedRevisions', 'entityVersions', 'aliases', 'suppressed', 'tombstones']) store[name].clear();
    undo.clear();
    store.selectedEntity = selection;
    return store.project(frame, true);
  };
  store.root = root;
  return store;
}

function fmtNum(value, digits = 1) { return Number.isFinite(value) ? value.toFixed(digits) : '未知'; }
function fmt(value) { return fmtNum(value); }
function formatRange(value) { return Number.isFinite(value) ? `${fmt(value)} 米` : '未知距离'; }
function formatUncertainty(value) { return Number.isFinite(value) ? `（±${fmt(value)} 米）` : ''; }
function selectEntityObjects(frame = {}, store = createIdentityStore()) { return store.project(frame); }
function summarizeEntities(objects = []) {
  return {
    confirmed: objects.filter(confirmed).length,
    tentative: objects.filter(o => !legacy(o) && phaseOf(o) === 'TENTATIVE').length,
    legacy: objects.filter(legacy).length,
    degraded: objects.filter(o => modalityIssue(o.modalityState)).length,
  };
}
function renderEntitySummaryText(objects = []) {
  const summary = summarizeEntities(objects);
  let text = `已确认实体 ${summary.confirmed} 艘`;
  if (summary.tentative) text += ` · 暂态 ${summary.tentative} 艘`;
  if (summary.legacy) text += ` · 历史目标 ${summary.legacy} 条`;
  if (summary.degraded) text += ` · 模态异常 ${summary.degraded} 艘`;
  return text;
}
const advisoryActions = Object.freeze({
  monitor: '持续观察目标与周边回波',
  verify_radar: '复核连续雷达扫频，确认目标距离与回波归属',
  verify_visual: '复核后续实拍画面，确认目标位置和运动',
  increase_watch: '加强瞭望，结合后续雷达与视觉确认态势',
});

function advisoryDisplayText(advisory) {
  if (!advisory) return null;
  if (Object.hasOwn(advisoryActions, advisory.action)) return advisoryActions[advisory.action];
  const text = advisory.advice;
  return typeof text === 'string' && /\p{Script=Han}/u.test(text) && !/[a-z]/i.test(text) ? text : null;
}

function buildResultModel(frame = {}, selectedEntity = null) {
  const objects = frame.objects || [];
  const selected = objects.find(o => o.key === selectedEntity);
  const nearestOf = list => list.filter(o => Number.isFinite(o.range)).reduce((a, b) => !a || b.range < a.range ? b : a, null);
  const located = objects.filter(o => o.visualState !== 'LOST');
  const measured = selected || nearestOf(located.filter(o => o.radarObserved)) || nearestOf(located);
  const nearest = Number.isFinite(measured?.range) ? measured.range : null;
  const alert = selected ? Boolean(selected.alertActive) : objects.some(o => o.alertActive);
  const statusTrack = selected || objects.find(o => o.alertActive);
  const alertEvents = (frame.events || []).map(event => event.alert).filter(event =>
    event && (!selected || event.targetId === selected.trackletId));
  const degraded = !alert && ((selected ? [selected] : objects).some(o => o.alertState === 'DEGRADED') ||
    alertEvents.some(event => event.transition === 'DEGRADED'));
  const clear = !alert && !degraded && (statusTrack?.alertState === 'CLEARED' ||
    alertEvents.some(event => event.transition === 'CLEARED' || event.reason === 'radar_clear'));
  const held = alert && statusTrack?.alertState === 'HELD';
  const status = clear ? '警报解除' : held ? '近距警戒保持' : alert ? '近距警戒' : degraded ? '警戒退化' : '未触发近距警戒';
  const detail = clear ? '有效雷达回波确认目标离开警戒范围' : held ? '当前雷达证据不足，暂时保持警戒' : degraded ? '证据不足，距离风险未知' : alert ? '近距警戒生效' : '当前帧无近距警报';
  const fastLines = objects.map(object => {
    if (object.visualState === 'LOST') return `${shipName(object)} · ${visionText.LOST}`;
    const distance = Number.isFinite(object.range)
      ? `${object.radarObserved ? '雷达支持测距' : '估计距离'} ${fmt(object.range)} 米${formatUncertainty(object.rangeUncertaintyM)}` : '当前帧没有可用目标测距';
    const state = object.visionObserved && object.radarObserved ? '本帧双模态实测'
      : [object.radarObserved && '本帧雷达实测', visionHint(object, frame)].filter(Boolean).join(' · ');
    return `${shipName(object)} · ${distance} · ${state}`;
  });
  for (const label of frame.lostShips || []) fastLines.push(`${label} · ${visionText.LOST}`);
  if (!frame.lostShips?.length && !objects.some(o => o.visualState === 'LOST') && lossCount(frame))
    fastLines.push(visionText.LOST);
  if (!fastLines.length) fastLines.push('当前帧没有可用目标测距');
  const slowEvents = (frame.events || []).filter(event => !isLossEvent(event) && ['slow', 'fa_reviews', 'receipts', 'entities'].includes(event.source)).map(event => translate(event));
  const slowLines = slowEvents.length ? [...new Set(slowEvents)].slice(0, 3) : ['快道持续跟踪 · 暂无视觉复核记录'];
  return { status, clear, alert, detail, nearest, selected, uncertainty: measured?.rangeUncertaintyM,
    advisory: frame.advisory, fastLines, slowLines, events: slowLines, entities: summarizeEntities(objects) };
}

function renderResult(frame, selectedEntity, result) {
  const model = buildResultModel(frame, selectedEntity);
  function tile(cls, heading, lines, small=false) {
    const box=document.createElement('div');box.className=cls;
    const title=document.createElement('strong');title.textContent=heading;box.append(title);
    for(const line of lines){const n=document.createElement(small?'small':'div');n.textContent=line;box.append(n);}
    return box;
  }
  const lines=model.slowLines.slice();
  if(frame.review && frame.review.reason!=='routine_no_model'){
    const names={same:'相同目标',same_target:'相同目标',different:'不同目标',different_target:'不同目标',uninformative:'证据不足',uncertain:'无法确定'};
    const text=names[frame.review.verdict];
    if(text)lines.push('视觉复核：'+text+(Number.isFinite(frame.review.confidence)?' · 置信度 '+frame.review.confidence:''));
  }
  result.replaceChildren(tile('status '+(model.clear?'clear':model.alert?'alert':''),model.status,[model.detail],true),
      tile('distance','快道实时融合',model.fastLines),tile('eventline','慢道复核与融合决策',lines));
  const advisory = advisoryDisplayText(model.advisory);
  if (advisory) {
    const note = result.ownerDocument.createElement('small');
    note.textContent = `智能复核建议：${advisory}`;
    result.querySelector('.eventline').append(note);
  }
  result.dataset.frame = `${frame.clip}:${frame.frame}`;
}

function auditTranslations(dir) {
  const fs = require('node:fs'), path = require('node:path');
  const rows = source => {
    const file = path.join(dir, `${source}.jsonl`);
    return fs.existsSync(file) ? fs.readFileSync(file, 'utf8').replace(/^\uFEFF/, '')
      .split(/\r?\n/).filter(line => line.trim()).map(line => JSON.parse(line)) : [];
  };
  const check = (text, source) => {
    if (!/\p{Script=Han}/u.test(text) || /[a-z_]/i.test(text)) throw new Error(`Untranslated term in ${source}`);
  };
  let count = 0;
  for (const source of ['fast', 'slow', 'fa_reviews', 'receipts', 'entities']) {
    for (const row of rows(source)) {
      for (const event of Array.isArray(row.events) ? row.events : [row]) {
        if (source === 'entities' && ['entity_track', 'entity_frame'].includes(event.type)) continue;
        check(translate(event, source), source);
        // Legacy queue-pressure diagnostics are not actual review events. V2 lifecycle rows are.
        if (!(source === 'fa_reviews' && !event.type && event.reason === 'slow_lane_full' && event.status === 'conservative')) count++;
      }
    }
  }
  for (const row of rows('tracks')) {
    for (const item of Array.isArray(row.tracks) ? row.tracks : [row]) {
      const track = item.track || item;
      check(lookupValue(track.trackPhase || track.track_phase || 'LEGACY'), 'tracks.trackPhase');
      check(lookupValue(track.modalityState || track.modality_state || 'UNKNOWN'), 'tracks.modalityState');
    }
  }
  console.log(`${count}/${count} real events translated; 0 untranslated or English terms`);
  return { count, untranslated: 0 };
}

function independentRadarDiagnostics(enabled, frame, points) {
  if (!enabled) return { clusters: [], legend: '' };
  const associated = new Set(frame.objects.filter(object => object.radarObserved || object.radarReused)
    .map(object => object.cluster?.pointIndices?.toSorted((a, b) => a - b).join(',')));
  const footprints = frame.objects.flatMap(object => {
    const footprint = object.radarTargetObservation;
    return (footprint?.subclusters || []).filter(member => member.status !== 'unresolved')
      .map(member => ({ ...member, radarSweepTimeUs: footprint.radarSweepTimeUs }))
      .filter(member => measuredRadarMembers(member, points, frame).length);
  });
  for (const footprint of footprints) {
    associated.add(footprint.pointIndices.toSorted((a, b) => a - b).join(','));
  }
  const clusters = (frame.radarClusters || []).filter(cluster => cluster.source === 'INDEPENDENT_RADAR' &&
    measuredRadarMembers(cluster, points, frame).length && Number.isFinite(cluster.quality) &&
    !associated.has(cluster.pointIndices.toSorted((a, b) => a - b).join(',')));
  return { clusters, footprints, legend: '橙圈：未关联独立簇' + (footprints.length ? ' · 青点：独占子簇 · 紫点：共享未决' : '') };
}

function measuredRadarMembers(cluster, points, frame) {
  if (!frame.exact || !cluster || !Array.isArray(cluster.pointIndices) || !cluster.pointIndices.length) return [];
  if (cluster.radarSweepTimeUs != null && frame.radar?.split(':').at(-1) !== String(cluster.radarSweepTimeUs)) return [];
  return cluster.pointIndices.filter(Number.isInteger).map(index => points[index]).filter(point =>
    point && Number.isFinite(point[0]) && Number.isFinite(point[1]));
}

const associationReasons = {
  no_radar_sweep: '本帧无配对扫描', no_independent_cluster: '本帧无合格独立簇',
  outside_joint_gate_or_missing_geometry: '雷达簇超出联合门限或几何不足',
  radar_assignment_unavailable_or_cost: '雷达簇已分配给其他航迹或代价过高',
  no_cluster: '本帧无可用簇', coast_candidate: '本帧未采纳雷达候选',
  projection_conflict: '投影与历史航迹不一致', range_jump_conflict: '测距跳变',
};

if (typeof module !== 'undefined' && module.exports) {
  module.exports = { advisoryDisplayText, independentRadarDiagnostics, measuredRadarMembers, messages, statusZh, translate, translateValue, createIdentityStore, fmtNum, fmt, formatRange,
    formatUncertainty, summarizeEntities, buildResultModel, renderResult, selectEntityObjects, renderEntitySummaryText, auditTranslations };
  if (require.main === module && process.argv[2] === '--audit-translations') auditTranslations(process.argv[3]);
}

if (typeof document !== 'undefined') (() => {
  const $ = id => document.getElementById(id);
  const data = JSON.parse($('data').textContent);
  const vision = $('vision'), radar = $('radar');
  const canvasOptions = { willReadFrequently: true };
  const visionContext = vision.getContext('2d', canvasOptions), radarContext = radar.getContext('2d', canvasOptions);
  const byClip = data.clips.map(() => ({ all: [], alert: [], review: [] }));
  for (const frame of data.frames) {
    const lists = byClip[frame.clip];
    lists.all.push(frame);
    if (frame.events.some(event => event.alert)) lists.alert.push(frame);
    if (frame.events.some(event => event.source === 'fa_reviews')) lists.review.push(frame);
  }

  let clip = 0, index = 0, view = 'ppi';
  let list = byClip[0].all, shown = null, shownImage = null, revision = 0;
  let playing = false, timer, playbackRun = 0;
  const imgCache = new Map();
  const store = createIdentityStore();
  const visionHits = [];
  const fmt = value => fmtNum(value);

  function loadImage(frame) {
    const key = frame.image;
    const cached = imgCache.get(key);
    if (cached) {
      imgCache.delete(key);
      imgCache.set(key, cached);
      return cached;
    }
    const image = new Image();
    image.src = `data:image/jpeg;base64,${$(`jpeg-${key}`).textContent}`;
    const ready = image.decode().then(() => {
      if (image.naturalWidth !== 1920 || image.naturalHeight !== 1080) throw new Error('Invalid original JPEG dimensions');
      return image;
    }).catch(error => {
      if (imgCache.get(key) === ready) imgCache.delete(key);
      throw error;
    });
    imgCache.set(key, ready);
    if (imgCache.size > 12) imgCache.delete(imgCache.keys().next().value);
    return ready;
  }

  function drawImage(canvas, context, image) {
    const [w, h] = [canvas.width, canvas.height];
    const scale = Math.min(w / image.naturalWidth, h / image.naturalHeight);
    const x = (w - image.naturalWidth * scale) / 2, y = (h - image.naturalHeight * scale) / 2;
    context.setTransform(1, 0, 0, 1, 0, 0);
    context.fillStyle = '#0b1a22';
    context.fillRect(0, 0, w, h);
    context.drawImage(image, x, y, image.naturalWidth * scale, image.naturalHeight * scale);
    return { x, y, scale };
  }

  function drawVision(frame, image) {
    const { x, y, scale } = drawImage(vision, visionContext, image);
    const context = visionContext;
    context.font = 'bold 36px Microsoft YaHei, sans-serif';
    visionHits.length = 0;
    const boxes = frame.objects.filter(object => object.visualState !== 'LOST' && (object.measuredBox || object.predictedBox));
    const labels = [];
    for (const object of boxes) {
      const measured = Boolean(object.visionObserved && object.measuredBox);
      const geometry = measured ? object.measuredBox : object.predictedBox;
      if (!geometry) continue;
      const [left, top, right, bottom] = geometry.map((value, i) => value * scale + (i % 2 ? y : x));
      const selected = store.selectedEntity === object.key;
      const state = visionState(object, frame);
      const missed = state === 'OCCLUDED';
      const unknown = state === 'UNAVAILABLE';
      context.strokeStyle = missed ? '#ffd34d' : unknown ? '#c4cbd2' : '#38e691';
      context.lineWidth = selected ? 8 : 5;
      context.setLineDash(measured ? [] : [14, 10]);
      context.strokeRect(left, top, right - left, bottom - top);
      context.setLineDash([]);
      const label = shipName(object) + (missed ? ' · 短时外推' : unknown ? ' · 观测不可用' : '');
      visionHits.push({ key: object.key, left, top, right, bottom });
      const width = context.measureText(label).width + 26;
      labels.push({ label, x: Math.max(0, Math.min(left, vision.width - width)), top, bottom, width,
        background: missed ? '#775100' : unknown ? '#445367' : '#006140' });
    }
    const placed = [];
    for (const item of labels.reverse()) {
      const { label, x, top, bottom, width } = item;
      const height = 44, step = height + 3;
      const fit = position => Math.max(y, Math.min(vision.height - y - height, position));
      const attempts = [fit(top - step), fit(bottom + 3)];
      for (let i = 2; i <= labels.length + 1; i++) attempts.push(fit(top - step * i), fit(bottom + 3 + step * (i - 1)));
      const labelY = attempts.find(candidate => placed.every(item =>
        x + width + 3 <= item.x || item.x + item.width + 3 <= x || candidate + step <= item.y || item.y + step <= candidate
      )) || attempts[0];
      placed.push({ x, y: labelY, width });
      context.fillStyle = item.background;
      context.fillRect(x, labelY, width, height);
      context.fillStyle = '#fff';
      context.fillText(label, x + 13, labelY + 34);
    }
  }

  const pointColor = (index, background) => background.has(index) ? '#75848d' : '#69d9fa';
  function drawLegend(context, w, h, frame, visible, projected, diagnostics) {
    context.fillStyle = '#10242de8';
    context.fillRect(8, h - (diagnostics.legend ? 85 : 69), 205, diagnostics.legend ? 77 : 61);
    context.font = '12px Microsoft YaHei, sans-serif';
    context.fillStyle = '#88def7';
    const count = data.radar[frame.radar]?.length || 0;
    context.fillText(projected ? `蓝点：投影回波 ${visible} / ${count}` : `蓝点：雷达原始回波 ${count}`, 16, h - 51);
    context.fillStyle = '#b0b9bd'; context.fillText('灰点：持久背景候选', 16, h - 35);
    context.fillStyle = '#ffd675'; context.fillText('黄框：实测实线 / 沿用虚线', 16, h - 19);
    if (diagnostics.legend) {
      context.fillStyle = '#ffa845'; context.fillText(diagnostics.legend, 16, h - 67);
    }
  }

  function radarTarget(cluster, points, frame) {
    const members = measuredRadarMembers(cluster, points, frame).filter(point => point[1] >= 0);
    if (!members.length) return null;
    const xs = members.map(point => point[0]), zs = members.map(point => point[1]);
    const [x, z] = [xs, zs].map(values => values.reduce((sum, value) => sum + value, 0) / values.length);
    return { x, z, bounds: [Math.min(...xs), Math.min(...zs), Math.max(...xs), Math.max(...zs)], range: cluster.rangeM };
  }

  function drawFootprintDiagnostics(context, diagnostics, points, frame, projected) {
    const rendered = new Set();
    for (const member of diagnostics.footprints || []) {
      if (rendered.has(member.clusterRef)) continue;
      rendered.add(member.clusterRef);
      context.strokeStyle = member.status === 'exclusive' ? '#60eed9' : '#d7a4ff';
      for (const point of measuredRadarMembers(member, points, frame)) {
        const xy = projected(point);
        if (!xy) continue;
        context.strokeRect(xy[0] - 3, xy[1] - 3, 6, 6);
      }
    }
  }

  function drawRadar(frame, image) {
    const context = radarContext, points = data.radar[frame.radar] || [];
    const unit = 3, w = radar.width / unit, h = radar.height / unit;
    const background = new Set(frame.radarBackgroundIndices || []);
    const diagnostics = independentRadarDiagnostics($('radarDiagnostics').checked, frame, points);
    const { clusters } = diagnostics;
    const associated = frame.objects.filter(object => (object.radarObserved || object.radarReused) && object.cluster &&
      measuredRadarMembers(object.cluster, points, frame).length);
    const projectedPoint = ([, , u, v]) => Number.isFinite(u) && Number.isFinite(v) &&
      u >= 0 && v >= 0 && u < image.naturalWidth && v < image.naturalHeight;
    const counts = { measured: 0, reused: 0, independent: 0 };
    if (view === 'projection') {
      const { x, y, scale } = drawImage(radar, context, image);
      let count = 0;
      for (const [index, point] of points.entries()) {
        if (!projectedPoint(point)) continue;
        const [, , u, v] = point;
        context.fillStyle = pointColor(index, background);
        context.beginPath(); context.arc(x + u * scale, y + v * scale, 4, 0, 2 * Math.PI); context.fill(); count++;
      }
      context.setTransform(unit, 0, 0, unit, 0, 0);
      context.strokeStyle = '#ffa845'; context.lineWidth = 1.5;
      for (const cluster of clusters) {
        if (!projectedPoint([0, 0, cluster.u, cluster.v])) continue;
        context.beginPath(); context.arc((x + cluster.u * scale) / unit, (y + cluster.v * scale) / unit, 4, 0, 2 * Math.PI); context.stroke();
        counts.independent++;
      }
      drawFootprintDiagnostics(context, diagnostics, points, frame, point => projectedPoint(point)
        ? [(x + point[2] * scale) / unit, (y + point[3] * scale) / unit] : null);
      for (const object of associated) {
        const cluster = object.cluster;
        const members = measuredRadarMembers(cluster, points, frame).filter(projectedPoint);
        if (!members.length || !projectedPoint([0, 0, cluster.u, cluster.v])) continue;
        const us = members.map(point => (x + point[2] * scale) / unit);
        const vs = members.map(point => (y + point[3] * scale) / unit);
        drawRadarLabel(context, Math.min(...us) - 3, Math.min(...vs) - 3,
          Math.max(...us) - Math.min(...us) + 6, Math.max(...vs) - Math.min(...vs) + 6, object, cluster.rangeM);
        counts[object.radarReused ? 'reused' : 'measured']++;
      }
      drawLegend(context, w, h, frame, count, true, diagnostics);
    } else {
      context.setTransform(unit, 0, 0, unit, 0, 0);
      context.fillStyle = '#0b1a22'; context.fillRect(0, 0, w, h);
      drawPPI(context, w, h - 12, frame, points, background, diagnostics, associated, counts);
    }
    $('radarCaption').textContent = '第 '+frame.frame+' 帧 · '+(frame.exact ? '配对雷达扫描' : '邻近扫描，仅显示原始回波') +
      (diagnostics.legend ? ` · 独立簇 ${counts.independent}` : '') +
      ` · 实测框 ${counts.measured} · 沿用框 ${counts.reused}`;
    radar.dataset.mode = view;
    if (diagnostics.legend) radar.dataset.independentClusters = counts.independent;
    else delete radar.dataset.independentClusters;
    radar.dataset.scan = frame.radar;
    radar.dataset.associationBoxes = counts.measured + counts.reused;
    radar.dataset.measuredBoxes = counts.measured;
    radar.dataset.reusedBoxes = counts.reused;
  }

  function drawRadarLabel(context, left, top, width, height, object, range) {
    const label = `${shipName(object)}${object.radarReused ? ' 沿用' : ''} ${Number.isFinite(range) ? `${fmt(range)}米` : '无测距'} `;
    context.font = 'bold 13px Microsoft YaHei, sans-serif';
    const labelWidth = context.measureText(label).width + 8;
    const x = Math.max(2, Math.min(left, context.canvas.width / 3 - labelWidth - 2));
    const y = Math.max(16, top);
    context.strokeStyle = '#ffe36c'; context.lineWidth = 2;
    context.setLineDash(object.radarReused ? [5, 3] : []);
    context.strokeRect(left, top, width, height);
    context.setLineDash([]);
    context.fillStyle = '#10242dea'; context.fillRect(x, y - 15, labelWidth, 17);
    context.fillStyle = '#fff192'; context.fillText(label, x + 4, y - 2);
  }

  function drawPPI(context, w, h, frame, points, background, diagnostics, associated, counts) {
    const { clusters } = diagnostics;
    const originX = w / 2, originY = h - 22, scale = (h - 34) / 100;
    context.lineWidth = 1;
    for (let bearing = 30; bearing < 180; bearing += 30) {
      const angle = bearing * Math.PI / 180; context.strokeStyle = '#294854'; context.beginPath();
      context.moveTo(originX, originY); context.lineTo(originX + Math.cos(angle) * 100 * scale, originY - Math.sin(angle) * 100 * scale); context.stroke();
    }
    for (const radius of [100, 80, 60, 40, 20]) {
      context.beginPath(); context.ellipse(originX, originY, radius * scale, radius * scale, 0, Math.PI, 2 * Math.PI);
      if (radius === 20) { context.closePath(); context.fillStyle = '#7d302e5e'; context.fill(); }
      context.strokeStyle = radius === 20 ? '#ff726c' : '#4a6b77'; context.lineWidth = radius === 20 ? 2 : 1; context.stroke();
      context.fillStyle = radius === 20 ? '#ff9b8e' : '#b6ccd5'; context.font = '12px Microsoft YaHei, sans-serif';
      if (radius !== 20) context.fillText(`${radius}米`, originX + 8, originY - radius * scale + 13);
    }
    const far = new Map();
    for (const [index, [x, z, , , range]] of points.entries()) {
      if (z < 0) continue; const length = Math.hypot(x, z);
      if (range > 100 || length > 100) { const wedge = Math.round(Math.atan2(z, x) * 12 / Math.PI); if (!far.has(wedge) || far.get(wedge)[4] < range) far.set(wedge, [x, z, index, length, range]); continue; }
      context.fillStyle = pointColor(index, background); context.fillRect(originX + x * scale - 1, originY - z * scale - 1, 2, 2);
    }
    for (const [x, z, index, length, range] of far.values()) { const px = originX + x / length * 99 * scale, py = originY - z / length * 99 * scale; context.fillStyle = pointColor(index, background); context.font = '11px sans-serif'; context.fillText(`${Math.round(range)}米`, Math.max(4, Math.min(px - 18, w - 49)), Math.max(12, py - 3)); }
    for (const cluster of clusters) {
      const target = radarTarget(cluster, points, frame);
      if (!target || Math.hypot(target.x, target.z) > 100) continue;
      context.strokeStyle = '#ffa845'; context.beginPath();
      context.arc(originX + target.x * scale, originY - target.z * scale, 4, 0, 2 * Math.PI); context.stroke();
      counts.independent++;
    }
    for (const object of frame.objects) {
      const prediction = object.radarPrediction;
      if (object.radarObserved || !prediction || prediction.predictionTimeUs !== frame.eventTimeUs ||
          prediction.validUntilUs < frame.eventTimeUs || prediction.rangeM > 100) continue;
      const angle = prediction.bearingDeg * Math.PI / 180;
      const range = prediction.rangeM * scale;
      const radial = Math.max(4, 2 * Math.sqrt(prediction.rangeVarianceM2) * scale);
      context.beginPath(); context.ellipse(originX + Math.sin(angle) * range, originY - Math.cos(angle) * range,
        Math.max(3, range * .035), radial, angle, 0, 2 * Math.PI);
      context.fillStyle = '#a28cff35'; context.fill(); context.strokeStyle = '#c0afff';
      context.setLineDash([3, 3]); context.stroke(); context.setLineDash([]);
    }
    drawFootprintDiagnostics(context, diagnostics, points, frame, ([x, z]) =>
      z >= 0 && Math.hypot(x, z) <= 100 ? [originX + x * scale, originY - z * scale] : null);
    for (const object of associated) {
      const target = radarTarget(object.cluster, points, frame); if (!target) continue;
      counts[object.radarReused ? 'reused' : 'measured']++;
      const radialScale = Math.min(1, 99 / Math.hypot(target.x, target.z));
      const px = originX + target.x * scale * radialScale, py = originY - target.z * scale * radialScale;
      const left = originX + target.bounds[0] * scale * radialScale, top = originY - target.bounds[3] * scale * radialScale;
      const width = Math.max(22, (target.bounds[2] - target.bounds[0]) * scale * radialScale), height = Math.max(18, (target.bounds[3] - target.bounds[1]) * scale * radialScale);
      drawRadarLabel(context, left, top, width, height, object, target.range);
      context.fillStyle = '#ffe36c'; context.beginPath(); context.arc(px, py, 4, 0, Math.PI * 2); context.fill();
    }
    context.fillStyle = '#edf6f6'; context.beginPath(); context.moveTo(originX, originY - 9); context.lineTo(originX - 6, originY + 4); context.lineTo(originX + 6, originY + 4); context.closePath(); context.fill();
    context.font = '12px Microsoft YaHei, sans-serif'; context.fillText('本船', originX - 18, originY + 17); context.fillStyle = '#ff9b8e'; context.fillText('近距警戒区', originX + 24, originY + 17); drawLegend(context, w, h, frame, 0, false, diagnostics);
    if (far.size) context.fillText('远距回波已压缩显示', w - 184, h - 9);
  }


  function redrawSelection() {
    if (!shown || !shownImage) return;
    drawVision(shown, shownImage); drawRadar(shown, shownImage);
    renderResult(shown, store.selectedEntity, $('result'));
    showReviews();
  }

  async function paint() {
    const snapshot = list[index], ticket = ++revision;
    $('scrub').max = list.length - 1;
    $('scrub').value = index;
    $('counter').textContent = `${index + 1} / ${list.length} 帧`;
    const chosenView = $('identityView').value;
    const identityFrame = chosenView === 'post-commit' ? {
      ...snapshot, aliases: data.finalAliases,
      objects: snapshot.objects.map(({ corrected, ...object }) => ({ ...object, ...corrected })),
    } : snapshot;
    let image;
    try {image = await loadImage(snapshot);}
    catch (error) {
      if (ticket === revision) $('detectCaption').textContent = '检测画面读取中';
      return false;
    }
    if (ticket !== revision) return false;
    const objects = store.seek(identityFrame, { preserveSelection: true });
    const frame = { ...identityFrame, objects };
    if (!follow || !rawChannelEnabled) presentPhoto(frame.frame, frame.clipId, image, frame.photoNote);
    drawVision(frame, image);
    drawRadar(frame, image);
    renderResult(frame, store.selectedEntity, $('result'));
    shown = frame;
    shownImage = image;
    showReviews();
    showFlow();
    updateLag();
    const visible = frame.objects.filter(o => o.visionObserved).length;
    const held = frame.objects.filter(o => o.predictedBox && visionState(o, frame) === 'COAST').length;
    const missed = frame.objects.filter(o => o.predictedBox && visionState(o, frame) === 'OCCLUDED').length;
    const lost = lossCount(frame);
    $('detectCaption').textContent = [
      `识别第 ${frame.frame} 帧`, frame.status === 'skipped' ? skipReason(frame) : `实测 ${visible} 艘`,
      held && `沿用 ${held} 艘`, missed && `短时外推 ${missed} 艘`, lost && `丢失 ${lost} 艘`,
    ].filter(Boolean).join(' · ');
    $('frameCaption').textContent = `第 ${frame.frame} 帧`;
    document.body.dataset.identityView = chosenView;
    document.body.dataset.frame = `${clip}:${frame.frame}`;
    vision.dataset.frame = document.body.dataset.frame;
    return true;
  }

  function seek(position) {
    index = Math.max(0, Math.min(position, list.length - 1));
    return paint();
  }


  function stop() {
    playing = false;
    playbackRun++;
    clearTimeout(timer);
    $('play').textContent = '▶ 播放';
  }

  async function tick(run) {
    if (!playing || run !== playbackRun) return;
    const start = performance.now();
    await seek((index + 1) % list.length);
    if (!playing || run !== playbackRun) return;
    const interval = 100 / Number($('speed').value);
    timer = setTimeout(() => tick(run), Math.max(0, interval - (performance.now() - start)));
  }

  function selectClip(i, destination) {
    stop(); clip = i; list = byClip[clip].all;
    for (const [j, button] of Array.from($('clips').children).entries()) button.setAttribute('aria-pressed', j === clip);
    return seek(destination === undefined ? 0 : list.findIndex(frame => frame.frame === destination));
  }

  for (const [i, section] of data.clips.entries()) {
    const button = document.createElement('button');
    button.className = 'tab';
    const label = document.createElement('strong');
    label.textContent = `${section.name} · ${section.count} 帧`;
    button.append(label, section.scenario);
    button.onclick = () => selectClip(i);
    $('clips').append(button);
  }
  $('prev').onclick = () => { stop(); return seek(index - 1); };
  $('next').onclick = () => { stop(); return seek(index + 1); };
  $('play').onclick = () => {
    if (playing) stop();
    else {
      playing = true;
      $('play').textContent = '⏸ 暂停';
      tick(++playbackRun);
    }
  };
  $('scrub').oninput = event => { stop(); return seek(Number(event.target.value)); };
  $('identityView').onchange = () => { stop(); store.selectedEntity = null; return seek(index); };
  $('mode').onclick = () => {
    view = view === 'ppi' ? 'projection' : 'ppi';
    $('mode').textContent = view === 'ppi' ? '雷达俯视图' : '实景雷达点投影';
    if (shown) drawRadar(shown, shownImage);
  };
  $('radarDiagnostics').onchange = () => { if (shown) drawRadar(shown, shownImage); };
  $('theme').onclick = () => {
    const dark = document.body.classList.toggle('dark');
    $('theme').textContent = dark ? '浅色' : '深色';
  };
  $('full').onclick = () => document.fullscreenElement ? document.exitFullscreen() : document.documentElement.requestFullscreen();

  vision.addEventListener('keydown', event => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); zoom('目标识别', vision.toDataURL('image/png')); } });
  function zoom(title, source) {
    $('zoomTitle').textContent = title;
    $('zoom').src = source;
    $('modal').showModal();
  }
  function zoomPhoto() {
    const photo = $('photo');
    if (photo.hasAttribute('src')) zoom('原始实拍 · 第 '+displayedPhoto.index+' 帧', photo.src);
  }
  $('photoWrap').onclick = zoomPhoto;
  vision.onclick = event => { if (!shown) return; const rect = vision.getBoundingClientRect(); const x = (event.clientX - rect.left) * vision.width / rect.width, y = (event.clientY - rect.top) * vision.height / rect.height; const hit = visionHits.find(box => x >= box.left && x <= box.right && y >= box.top && y <= box.bottom); if (hit) { store.selectedEntity = hit.key; redrawSelection(); } else zoom('目标识别', vision.toDataURL('image/png')); };
  vision.addEventListener('mousemove', event => {
    const rect = vision.getBoundingClientRect();
    const x = (event.clientX - rect.left) * vision.width / rect.width;
    const y = (event.clientY - rect.top) * vision.height / rect.height;
    const hit = visionHits.find(box => x >= box.left && x <= box.right && y >= box.top && y <= box.bottom);
    const object = shown?.objects.find(item => item.key === hit?.key);
    const evidence = object?.associationExplanation;
    const reason = associationReasons[evidence?.unmatchedReason];
    vision.title = object ? [object.label, reason, Number.isFinite(evidence?.normalizedCost)
      ? `关联代价 ${fmt(evidence.normalizedCost)}` : null, visionHint(object, shown)]
      .filter(Boolean).join(' · ') : '';
  });
  radar.onclick = () => { if (shown) zoom($('mode').textContent, radar.toDataURL('image/png')); };
  for (const [node, action] of [[$('photoWrap'), zoomPhoto], [vision, vision.onclick], [radar, radar.onclick]]) {
    node.addEventListener('keydown', event => {
      if (event.key === 'Enter' || event.key === ' ') {
        event.preventDefault();
        action();
      }
    });
  }
  $('close').onclick = () => $('modal').close();
  $('modal').onclick = event => { if (event.target === $('modal')) $('modal').close(); };
  // Check actual canvas pixels as well as the frame/scan committed by the drawing code.
  function hasPaint(context) {
    const { width, height } = context.canvas;
    return [0.2, 0.5, 0.8].some(ratio => {
      const { data: pixels } = context.getImageData(width / 2 - 64, Math.floor(height * ratio), 128, 12);
      for (let i = 4; i < pixels.length; i += 4) {
        if (pixels[i + 3] === 255 && (pixels[i] !== pixels[0] || pixels[i + 1] !== pixels[1] ||
            pixels[i + 2] !== pixels[2])) return true;
      }
      return false;
    });
  }

  let auditing = false;
  window.faDemoTest = Object.freeze({
    async drawAll(mode = view) {
      if (!['ppi', 'projection'].includes(mode)) throw new Error(`Unknown radar view: ${mode}`);
      if (auditing) throw new Error('Frame audit already running');
      auditing = true;
      const restore = { clip, frame: list[index].frame, selection: store.selectedEntity, view };
      view = mode;
      store.selectedEntity = null;
      const shell = document.querySelector('.shell');
      shell.inert = true;
      const report = { frames: 0, imagesChecked: 0, visionChecked: 0, radarMapped: 0, radarPainted: 0,
        exact: 0, nearest: 0, resultsChecked: 0, associationBoxes: 0, associationFrames: 0, measuredBoxes: 0, reusedBoxes: 0, measuredFrames: 0, reusedFrames: 0, layoutIssues: [], perClip: [] };
      const result = $('result');
      try {
        for (const [i, section] of byClip.entries()) {
          if (!await selectClip(i)) throw new Error('Frame audit interrupted');
          report.perClip.push(0);
          for (const [position, expected] of section.all.entries()) {
            const key = `${i}:${expected.frame}`;
            if ((position && !await seek(position)) || list[index] !== expected || document.body.dataset.frame !== key ||
                $('photo') !== shownImage || !shownImage.complete || shownImage.naturalWidth !== 1920 ||
                shownImage.naturalHeight !== 1080 || radar.dataset.mode !== view) {
              throw new Error(`Frame did not render: ${key}`);
            }
            report.frames++;
            report.perClip[i]++;
            report.imagesChecked++;
            if (vision.dataset.frame !== key || !hasPaint(visionContext)) throw new Error(`Vision did not paint: ${key}`);
            report.visionChecked++;
            if (!data.radar[expected.radar]?.length || !expected.radar.startsWith(`${i}:`) ||
                radar.dataset.scan !== expected.radar) {
              throw new Error(`Radar scan missing: ${key}`);
            }
            report.radarMapped++;
            if (!hasPaint(radarContext)) throw new Error(`Radar did not paint: ${key}`);
            report.radarPainted++;
            const boxes = Number(radar.dataset.associationBoxes);
            const measured = Number(radar.dataset.measuredBoxes), reused = Number(radar.dataset.reusedBoxes);
            const supports = o => measuredRadarMembers(o.cluster, data.radar[expected.radar], expected).length;
            if (measured > shown.objects.filter(o => o.radarObserved && supports(o)).length ||
                reused > shown.objects.filter(o => o.radarReused && supports(o)).length ||
                boxes !== measured + reused || !expected.exact && boxes)
              throw new Error(`Unbacked radar box: ${key}`);
            report.associationBoxes += boxes;
            report.associationFrames += Number(boxes > 0);
            report.measuredBoxes += measured;
            report.reusedBoxes += reused;
            report.measuredFrames += Number(measured > 0);
            report.reusedFrames += Number(reused > 0);
            report[expected.exact ? 'exact' : 'nearest']++;
            const text = result.textContent;
            const model = buildResultModel(expected);
            const distance = result.querySelector('.distance').textContent;
            if (result.dataset.frame !== key || $('frameCaption').textContent !== `第 ${expected.frame} 帧` ||
                result.querySelector('.status').classList.contains('alert') !== Boolean(model.alert) ||
                result.querySelector('.status small').textContent !== model.detail ||
                !distance.includes(model.nearest === null ? '当前帧没有可用目标测距' : `${fmt(model.nearest)} 米`) ||
                !/\p{Script=Han}/u.test(text) || /undefined|NaN|[a-z]|\?{3}|\uFFFD/i.test(text) ||
                (!Number.isFinite(model.uncertainty) && /±0/.test(text))) {
              throw new Error(`Invalid result text: ${key}`);
            }
            report.resultsChecked++;
            if (result.scrollHeight > result.clientHeight + 1 || result.scrollWidth > result.clientWidth + 1) {
              report.layoutIssues.push(key);
            }
          }
        }
        return report;
      } finally {
        try {
          store.selectedEntity = restore.selection;
          view = restore.view;
          await selectClip(restore.clip, restore.frame);
        }
        finally { shell.inert = false; auditing = false; }
      }
    },
  });
  $('clips').hidden = data.clips.length <= 1;
  selectClip(0);
})();


