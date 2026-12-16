  let follow=true, runId=null, epoch=0, drawing=false, redraw=false;
  let latestRaw=null, displayedPhoto=null, decodingRaw=false, rawRetry, disconnected=false;
  let sendRateExpiry;
  let rawChannelEnabled=false;
  let detectorFailover=false;
  let latestFlow=null;
  function showFlow(){
    const paused=!follow;
    const flow=(paused ? shown?.flow : disconnected ? null : latestFlow) || {};
    const names={detector:'检测',decoder:'Qwen'};
    const switching=(flow.switching||[]).map(k=>names[k]).filter(Boolean);
    const stale=!paused && disconnected;
    const bridge=shown?.backend==='live-bridge-onnx' && shown.status==='ok';
    const state=bridge?'桥接实检':{ok:'本帧实检',skipped:skipReason(shown),cached:'本帧使用缓存',timeout:'本帧检测超时',missing:'本帧缺少检测'}[shown?.status];
    $('flowHeading').textContent=paused?'本帧流控与容错状态':'实时流控与容错状态';
    $('flowPanel').dataset.busy=String(Boolean(switching.length || stale));
    $('flowState').textContent=stale?'数据流已断开':switching.length?switching.join('、')+'接管中':
      !shown?'等待首帧':state||'检测状态未知';
    const stride=flow.baseStride;
    const catching=flow.catchupDropped>0;
    $('flowSampling').textContent=(bridge || flow.bridged>0) && !stale?'稀疏桥接':!Number.isInteger(stride) || stride<1?'—':
      catching && flow.bridgeIntervalUs?'追赶跳帧':
      catching?'追赶 · '+flow.catchupStride+' 抽 1':flow.expired>0?'过期跳帧':
      (flow.catchupDropped===0?'常态':'基础')+' · '+stride+' 抽 1';
    $('samplingDetail').title='取自 Flink 抽帧算子。基础步长 '+(stride||'—')+
      '，最近一次采样间隔内追赶跳过 '+(flow.catchupDropped??'—')+' 帧，过期丢弃 '+(flow.expired??'—')+' 帧。'+
      (flow.bridgeIntervalUs?'桥接目标间隔 '+(flow.bridgeIntervalUs/1000)+' ms，送检 '+flow.bridged+' 帧。':'');
    const latency=shown?.fastLatencyMs;
    $('flowLatency').textContent=!stale && Number.isFinite(latency) && latency>=0 ? Math.round(latency)+' ms' : '—';
    const last=flow.lastTakeover;
    const measured=last && names[last.lane] && Number.isFinite(last.durationMs) && last.durationMs>0;
    $('flowTakeover').textContent=measured?names[last.lane]+' 约 '+(last.durationMs/1000).toFixed(1)+' 秒':
      flow.available?'暂无记录':'—';
    $('takeoverDetail').title=(measured?last.source+' → '+last.target+'。':'')+
      '本场从观察到主节点离开注册表，到同一子任务在备机上运行。约每秒采样一次。';
  }
  const detectorOwners=new Map(), failedSubtasks=new Set(), known=new Map();
  const key=f=>JSON.stringify([f.clipId,f.frame,f.eventTimeUs]);
  const mediaName=/^[a-f0-9]{64}\.jpg$/;
  function updateLag(){
    const badge=$('frameLag');
    const comparable=shown && displayedPhoto && shown.clipId===displayedPhoto.clipId;
    const lag=comparable ? displayedPhoto.index-shown.frame : null;
    badge.hidden=!follow || !latestRaw || !displayedPhoto || (shown ? !(lag>=3 || (detectorFailover && lag>0)) : !detectorFailover);
    badge.dataset.takeover=String(detectorFailover && !badge.hidden);
    if(lag!=null && follow)badge.dataset.frames=String(lag);
    else delete badge.dataset.frames;
    badge.textContent=badge.hidden?'':(detectorFailover?'检测接管中 · ':'')+
      (lag===null?'等待首个检测帧':(detectorFailover?'识别停留在第 ':'当前识别第 ')+shown.frame+' 帧，落后 '+lag+' 帧');
  }
  function presentPhoto(index,clipId,image,note){
    image.id='photo';image.alt='放大原始实拍画面';image.tabIndex=0;
    image.setAttribute('role','button');
    image.dataset.frame=String(index);
    if($('photo')!==image)$('photo').replaceWith(image);
    displayedPhoto={index,clipId,media:image.src};
    window.livePreview.onPhoto?.(index);
    $('photoCaption').textContent='实拍第 '+index+' 帧'+(note?' · '+note:'');
    document.body.dataset.rawFrame=String(index);
    updateLag();
  }
  function clearPhoto(){
    const blank=document.createElement('img');
    blank.id='photo';blank.alt='等待实拍画面';$('photo').replaceWith(blank);
    displayedPhoto=null;delete document.body.dataset.rawFrame;
    $('photoCaption').textContent='等待首帧';updateLag();
  }
  function invalidateRenders(){
    ++epoch;++revision;
    clearTimeout(rawRetry);
    drawing=decodingRaw=redraw=false;
  }
  function drawRaw(){
    if(!follow || disconnected || decodingRaw || !latestRaw)return;
    const input=latestRaw, ticket=epoch;
    if(displayedPhoto?.index===input.index && displayedPhoto.clipId===input.clipId &&
       $('photo').getAttribute('src')==='/api/frames/'+input.media)return;
    clearTimeout(rawRetry);
    decodingRaw=true;
    (async()=>{
      let failed=false;
      try{
        const image=await loadImage({image:input.media});
        if(ticket===epoch && follow)presentPhoto(input.index,input.clipId,image);
      }catch(e){
        if(ticket===epoch){
          failed=true;
          if(!displayedPhoto)$('photoCaption').textContent='实拍读取中';
        }
      }finally{
        if(ticket===epoch){
          decodingRaw=false;
          if(latestRaw!==input)drawRaw();
          else if(failed)rawRetry=setTimeout(drawRaw,600);
        }
      }
    })();
  }
  function showSendRate(rate){
    $('photoSendRate').textContent='发送 '+(Number.isFinite(rate)?rate.toFixed(1):'—')+' 帧/秒';
  }
  function rememberRaw(raw){
    if(!raw || (raw.runId && raw.runId!==runId) || typeof raw.clipId!=='string' ||
       !Number.isSafeInteger(raw.index) || raw.index<0 || !mediaName.test(raw.media))return;
    if(latestRaw && raw.index<=latestRaw.index)return;
    latestRaw=raw;
    clearTimeout(sendRateExpiry);
    showSendRate(raw.sendFps);
    sendRateExpiry=setTimeout(()=>showSendRate(null),3000);
    drawRaw();
  }
  function followMode(value){
    if(follow!==value)invalidateRenders();
    follow=value;$('followLive').setAttribute('aria-pressed',String(value));
    stop();
    if(value){
      $('play').textContent='⏸ 暂停';
      drawRaw();
    }else if(shown && shownImage){
      const current=known.get(key(shown));
      if(current)index=list.indexOf(current);
      presentPhoto(shown.frame,shown.clipId,shownImage,shown.photoNote);
      $('scrub').value=index;
      $('counter').textContent=(index+1)+' / '+list.length+' 帧';
    }else clearPhoto();
    showFlow();updateLag();showReviews();
  }
  function drawLatest(){
    if(!list.length || (follow && disconnected))return;
    redraw=true;
    if(drawing)return;
    drawing=true;
    const ticket=epoch;
    (async()=>{
      try{
        while(ticket===epoch && redraw && list.length){
          redraw=false;
          await seek(follow?list.length-1:index);
        }
      }catch(e){if(ticket===epoch)console.error(e);}
      finally{if(ticket===epoch)drawing=false;}
    })();
  }
  function upsert(f){
    if(!f || (f.runId && f.runId!==runId) || typeof f.clipId!=='string' || !Number.isSafeInteger(f.frame) ||
       !Number.isFinite(f.eventTimeUs) || !mediaName.test(f.image))return;
    const id=key(f), previous=known.get(id);
    if(previous){Object.assign(previous,f);return;}
    const cursor=list[index];
    known.set(id,f);
    if(!list.length || f.frame>=list[list.length-1].frame)list.push(f);
    else list.splice(list.findIndex(row=>row.frame>f.frame),0,f);
    if(list.length>1800){
      // Retain a paused cursor even when a complete replacement window arrives.
      const pos=!follow && list[0]===cursor?1:0;
      const [old]=list.splice(pos,1);known.delete(key(old));
      if(old.radar && !list.some(x=>x.radar===old.radar))delete data.radar[old.radar];
    }
    if(cursor && !follow)index=list.indexOf(cursor);
  }
  function hardware(h){
    detectorFailover=false;
    if(h?.fresh && runId && h.session?.runId===runId && h.session.phase==='RUNNING' &&
       h.jobId===h.session.jobId){
      const cards=h.groups?.detector||[], active=new Set();
      for(const c of cards){
        for(const t of c.tasks||[]){
          if(t.status==='RUNNING' && c.state==='running'){
            active.add(t.subtask);detectorOwners.set(t.subtask,c.id);failedSubtasks.delete(t.subtask);
          }else if(t.status==='FAILED' || (t.status==='RUNNING' && c.state==='offline')){
            failedSubtasks.add(t.subtask);
          }
        }
      }
      for(const t of h.otherPlacements||[]){
        if(t.lane==='detector' && t.status==='RUNNING'){
          active.add(t.subtask);detectorOwners.set(t.subtask,t.resource);failedSubtasks.delete(t.subtask);
        }
      }
      for(const [subtask,owner] of detectorOwners){
        if(active.has(subtask)){failedSubtasks.delete(subtask);continue;}
        if(cards.some(c=>c.id===owner && (c.state==='offline' || c.state==='unregistered')))
          failedSubtasks.add(subtask);
      }
      detectorFailover=[...failedSubtasks].some(subtask=>!active.has(subtask));
    }
    updateLag();
  }
  const replies=new Map(), reviews=new Map();
  const reviewReasons={occlusion_relink:'遮挡后同船比对',near_50m:'首次进入 50 米内',cross_modal_conflict:'视觉与雷达冲突',
    vision_only:'持续仅有视觉观测',radar_only:'持续仅有雷达观测',score:'外观相似度',verdict:'同船比对'};
  const modelLabels={uninformative:'证据不足',uncertain:'无法确定',same:'相同目标',different:'不同目标',
    same_target:'相同目标',different_target:'不同目标',support:'支持同船',contradict:'不支持同船',
    vessel:'可见船舶',non_vessel:'疑似非船目标'};
  const details={motorboat:'机动艇',cargo:'货船',passenger:'客船',fishing:'渔船',bow:'船首',stern:'船尾',
    side:'侧面',oblique:'斜侧面',partial:'部分可见',insufficient:'可见细节不足',occluded:'存在遮挡',visible_wake:'可见尾流'};
  const receiptLabels={applied:'融合已采纳',expired:'已过期，未采纳',rejected:'融合未采纳',waiting:'等待融合校验',
    rolled_back:'修订已回滚',duplicate:'重复回执'};
  let reviewExpiry;
  function modelText(n){
    if(n.error)return '模型回复失败';
    const description=[modelLabels[n.verdict]||'收到模型回复',details[n.vesselType],details[n.aspect],
      details[n.visibility],details[n.cue]].filter(Boolean);
    return [...new Set(description)].join(' · ');
  }
  function rememberReview(item){
    if(!item?.id)return;
    reviews.delete(item.id);reviews.set(item.id,item);
    if(reviews.size>256)reviews.delete(reviews.keys().next().value);
  }
  function reviewSubject(row){
    if(row.number>0)return '船 #'+row.number;
    const trigger=known.get(key({clipId:row.clipId,frame:row.trigger,eventTimeUs:row.triggerUs}));
    const subject=trigger?.objects?.find(o=>o.trackletId===row.targetId);
    return subject?.temporaryLabel||subject?.label||'待辨认目标';
  }
  function showReviews(){
    clearTimeout(reviewExpiry);
    const tile=$('result').querySelector('.eventline');
    if(!shown||!tile)return;
    const now=Date.now(), frame=shown.frame;
    const visible=mark=>follow || (Number.isInteger(mark)&&mark<=frame);
    const calls=[...reviews.values()].filter(r=>(!r.clipId || r.clipId===shown.clipId)
      && r.trigger<=frame && visible(r.workSeen)).map(r=>
        r.status==='rolled_back'&&!visible(r.receiptSeen)&&visible(r.appliedSeen)
          ?{...r,status:'applied',receiptSeen:r.appliedSeen,receiptTs:r.appliedTs}:r);
    const answered=r=>r.reply && visible(r.replySeen);
    const decided=r=>r.decision && visible(r.decisionSeen);
    const otherCandidate=r=>r.historyOnly || (decided(r)&&r.candidate&&r.selectedCandidate&&r.candidate!==r.selectedCandidate);
    const receipt=r=>r.status && visible(r.receiptSeen) && !otherCandidate(r);
    const pending=calls.filter(r=>!answered(r)&&!receipt(r)&&!decided(r)
      && (!follow || now-r.workTs<20000)).sort((a,b)=>b.workTs-a.workTs);
    const completed=calls.filter(r=>!pending.includes(r)&&!otherCandidate(r));
    const stamp=r=>Math.max(r.workTs,answered(r)?r.replyTs:0,receipt(r)?r.receiptTs:0,decided(r)?r.decisionTs:0);
    const last=completed.sort((a,b)=>stamp(b)-stamp(a))[0];
    if(!pending.length&&!last)return;
    const nodes=[tile.querySelector('strong')];
    function line(text,cls=''){
      const p=document.createElement('div');p.textContent=text;p.className=cls;nodes.push(p);
    }
    const reason=r=>reviewReasons[r.reason]||'视觉复核';
    if(pending.length){
      const r=pending[0];
      line('慢道复核进行中'+(pending.length>1?'（'+pending.length+' 项）':'')+' · '+reviewSubject(r)
        +' · 第 '+r.trigger+' 帧 · '+reason(r),'reviewPending');
      if(follow)reviewExpiry=setTimeout(showReviews,Math.max(150,20050-now+pending.at(-1).workTs));
    }
    if(last){
      const r=last, hasReply=answered(r), hasReceipt=receipt(r);
      const observed=hasReceipt?r.receiptSeen:hasReply?r.replySeen:0;
      const age=Math.max(0,frame-observed);
      line('最近复核 · '+reviewSubject(r)+' · '+reason(r)+' · 第 '+r.trigger+' 帧触发'
        +(r.evidence && r.evidence!==r.trigger?'（取图自第 '+r.evidence+' 帧）':''));
      const waiting=follow && now-stamp(r)>=20000;
      let decision=hasReceipt?receiptLabels[r.status]:decided(r)
        ?r.execution==='PROPOSED'?'等待融合回执':r.decision==='ADVISORY'?'仅作视觉参考':'未提交修订'
        :hasReply&&!r.reply.error?'等待复核决策':'暂无采纳记录';
      if(follow&&!hasReceipt&&((hasReply&&!decided(r))||r.execution==='PROPOSED')){
        if(waiting)decision='尚无融合采纳记录';
        else if(!pending.length)reviewExpiry=setTimeout(showReviews,Math.max(150,20050-now+stamp(r)));
      }
      if(hasReceipt&&r.status==='applied'&&decided(r)&&['MERGE_ENTITY','RELINK_TRACK'].includes(r.operation))
        decision='已恢复同船关联';
      const verdict=hasReply?modelText(r.reply):decided(r)||hasReceipt?'未收到模型回复':'等待回复超时';
      line(verdict+' · '+decision+(hasReceipt?' ['+r.status.toUpperCase()+']':''));
      if(observed>=r.trigger && observed<=frame && (hasReply||hasReceipt))
        line('第 '+observed+' 帧观察到'+(hasReceipt?'融合回执':'模型回复')+' · 距今 '+age+' 帧','reviewAge');
    }
    // Preserve any safety advisory that was rendered for this very frame.
    tile.replaceChildren(...nodes,...tile.querySelectorAll('small'));
  }
  function rememberReply(n){
    if(!n || !n.id)return;
    replies.delete(n.id);replies.set(n.id,n);
    if(replies.size>12)replies.delete(replies.keys().next().value);
  }
  function showReplies(){
    const rows=Array.from(replies.values()).reverse().slice(0,5).map(n=>{
      const row=document.createElement('p');
      const status=modelText(n);
      const time=new Date(n.ts).toLocaleTimeString('zh-CN',{hour12:false});
      row.textContent=time+'　'+status+(Number.isFinite(n.confidence)?' · 置信度 '+n.confidence:'');
      row.title='请求 '+n.id;return row;
    });
    $('modelNotes').replaceChildren(...rows);
  }
  function accept(m){
    if(!m || (m.runId && m.runId!==runId))return;
    let dirty=false;
    if(m.kind==='snapshot'){
      if(m.schema!=='desktop-live-v1')return;
      latestFlow=m.flow||null;
      if(follow)showFlow();
      rawChannelEnabled=rawChannelEnabled || m.rawChannel===true || Boolean(m.latestRaw);
      invalidateRenders();
      for(const r of m.visualReviews||[])rememberReview(r);
      for(const n of m.notes||[])rememberReply(n);
      showReplies();
      if(replies.size)$('modelNotes').parentElement.open=true;
      Object.assign(data.radar,m.radar||{});
      for(const f of m.frames||[])upsert(f);
      rememberRaw(m.latestRaw);
      drawRaw();
      dirty=true;
    }else if(m.kind==='flow'){
      latestFlow=m.flow||null;
      if(follow)showFlow();
      return;
    }else if(m.kind==='raw_frame'){
      rawChannelEnabled=true;rememberRaw(m);return;
    }else if(m.kind==='frame'){
      const f=m.frame;
      if(!f || (f.runId && f.runId!==runId))return;
      if(f.radar && m.radarPoints)data.radar[f.radar]=m.radarPoints;
      upsert(f);dirty=follow || !shown;
    }else if(m.kind==='model'){
      const fresh=m.id&&!replies.has(m.id);
      rememberReply(m);showReplies();
      if(fresh)$('modelNotes').parentElement.open=true;
      return;
    }else if(m.kind==='visual_review'){
      rememberReview(m.item);
      if(follow)showReviews();
      return;
    }else if(m.kind==='patch'){
      for(const p of m.framePatches||[]){
        const f=known.get(key(p));
        if(f){Object.assign(f,p.changes);if(f===list[index])dirty=true;}
      }
    }else if(m.kind==='radar'){
      if(list.some(f=>f.radar===m.key))data.radar[m.key]=m.points;
      dirty=list[index]?.radar===m.key;
    }else return;
    if(m.finalAliases)data.finalAliases=m.finalAliases;
    if(list.length){
      $('scrub').max=list.length-1;
      $('subtitle').textContent='真集群实录直播 · 可回看 '+list.length+' 帧';
      if(!follow)$('counter').textContent=(index+1)+' / '+list.length+' 帧';
      if(dirty)drawLatest();
    }
  }
  const archivedPlay=$('play').onclick;
  $('play').onclick=()=>{
    if(follow){
      followMode(false);
      if(list.length && !shown)drawLatest();
    }else if(list.length)archivedPlay();
  };
  for(const id of ['prev','next','scrub']){
    const method=id==='scrub'?'oninput':'onclick',old=$(id)[method];
    $(id)[method]=event=>{
      if(!list.length)return;
      const requested=id==='scrub'?Number(event.target.value):null;
      if(follow)followMode(false);
      if(id==='scrub'){stop();return seek(requested);}
      return old(event);
    };
  }
  $('followLive').onclick=()=>{followMode(true);drawLatest();};
  $('identityView').onchange=()=>{store.selectedEntity=null;drawLatest();};
  window.livePreview={accept,hardware,interruptStream(){
    disconnected=true;invalidateRenders();
    latestFlow=null;showFlow();
    clearTimeout(sendRateExpiry);showSendRate(null);
    if(!follow && list.length)drawLatest();
  },resumeStream(){
    disconnected=false;showFlow();drawRaw();drawLatest();
  },reset(id,label){
    invalidateRenders();stop();follow=true;runId=id;disconnected=false;
    clearTimeout(sendRateExpiry);showSendRate(null);
    latestFlow=null;latestRaw=null;rawChannelEnabled=false;detectorFailover=false;detectorOwners.clear();failedSubtasks.clear();
    list.length=0;known.clear();replies.clear();showReplies();
    clearTimeout(reviewExpiry);reviews.clear();$('modelNotes').parentElement.open=false;
    data.radar={};data.finalAliases={};data.clips[0].name=label||'在线实跑';
    index=0;store=createIdentityStore();imgCache.clear();shown=null;shownImage=null;
    for(const c of [vision,radar]){
      const ctx=c.getContext('2d');ctx.setTransform(1,0,0,1,0,0);ctx.clearRect(0,0,c.width,c.height);
      for(const field of Object.keys(c.dataset))delete c.dataset[field];
    }
    if($('modal').open)$('modal').close();
    clearPhoto();followMode(true);
    $('result').replaceChildren();$('scrub').value=$('scrub').max=0;
    for(const i of ['counter','radarCaption','frameCaption'])$(i).textContent='';
    $('detectCaption').textContent='等待首个检测帧';
    $('subtitle').textContent='真集群在线观测';$('stageTitle').textContent=label||'航段在线观测';
    delete document.body.dataset.frame;delete document.body.dataset.identityView;
  }};
  $('clips').hidden=true;
})();
