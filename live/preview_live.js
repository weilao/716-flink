  let follow=true, runId=null, epoch=0, drawing=false, redraw=false;
  let latestRaw=null, displayedPhoto=null, decodingRaw=false, rawRetry, disconnected=false;
  let rawChannelEnabled=false;
  let detectorFailover=false;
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
  function rememberRaw(raw){
    if(!raw || (raw.runId && raw.runId!==runId) || typeof raw.clipId!=='string' ||
       !Number.isSafeInteger(raw.index) || raw.index<0 || !mediaName.test(raw.media))return;
    if(latestRaw && raw.index<=latestRaw.index)return;
    latestRaw=raw;drawRaw();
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
    updateLag();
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
  const replies=new Map();
  function rememberReply(n){
    if(!n || !n.id)return;
    replies.delete(n.id);replies.set(n.id,n);
    if(replies.size>12)replies.delete(replies.keys().next().value);
  }
  function showReplies(){
    const labels={uninformative:'证据不足',uncertain:'无法确定',same:'相同目标',different:'不同目标',same_target:'相同目标',different_target:'不同目标'};
    const rows=Array.from(replies.values()).reverse().slice(0,5).map(n=>{
      const row=document.createElement('p');
      const status=n.error?'模型回复失败':labels[n.verdict]||'收到模型回复';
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
      rawChannelEnabled=rawChannelEnabled || m.rawChannel===true || Boolean(m.latestRaw);
      invalidateRenders();
      for(const n of m.notes||[])rememberReply(n);
      showReplies();
      Object.assign(data.radar,m.radar||{});
      for(const f of m.frames||[])upsert(f);
      rememberRaw(m.latestRaw);
      drawRaw();
      dirty=true;
    }else if(m.kind==='raw_frame'){
      rawChannelEnabled=true;rememberRaw(m);return;
    }else if(m.kind==='frame'){
      const f=m.frame;
      if(!f || (f.runId && f.runId!==runId))return;
      if(f.radar && m.radarPoints)data.radar[f.radar]=m.radarPoints;
      upsert(f);dirty=follow || !shown;
    }else if(m.kind==='model'){
      rememberReply(m);showReplies();return;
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
    if(!follow && list.length)drawLatest();
  },resumeStream(){
    disconnected=false;drawRaw();drawLatest();
  },reset(id,label){
    invalidateRenders();stop();follow=true;runId=id;disconnected=false;
    latestRaw=null;rawChannelEnabled=false;detectorFailover=false;detectorOwners.clear();failedSubtasks.clear();
    list.length=0;known.clear();replies.clear();showReplies();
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
