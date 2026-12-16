'use strict';
const el=id=>document.getElementById(id);
const clock=ms=>new Date(ms).toLocaleTimeString('zh-CN',{hour12:false});
let stream=null,sessionState=null,access=null;
const sessionStream=new EventSource('/api/job/events');
const catalog=/* USVTRACK_CATALOG */ [];
const selections=new Map();
const sectionSelect=el('sectionSelect'),clipSelect=el('clipSelect');
const numberFormat=new Intl.NumberFormat('zh-CN');
const countText=n=>numberFormat.format(n)+' 帧';
for(const {directory,clips} of catalog){
 const [number,date,time,name]=directory.split('_');
 const section='section'+number;
 const option=new Option('第 '+number+' 航段 · '+name,section);
 option.title=date.slice(0,4)+'-'+date.slice(4,6)+'-'+date.slice(6)+' '+time.slice(0,2)+':'+time.slice(2);
 sectionSelect.add(option);
 const add=(key,items,text)=>{
   const frames=items.reduce((n,c)=>n+c.frames,0);
   const ms=items.reduce((n,c)=>n+c.durationMs,0);
   selections.set(key,{section,number,items,frames,ms,text:text+' · '+countText(frames)});
 };
 add(section,clips,'整段播放（'+clips.length+' 段）');
 for(const clip of clips)add(clip.folder.slice(3),[clip],clip.folder);
}
function clipTitle(key){
 const choice=selections.get(key);
 return choice?'第 '+choice.number+' 航段在线观测':'航段在线观测';
}
function selectReplay(key){
 const choice=selections.get(key);
 if(!choice)return;
 if(sectionSelect.value!==choice.section || clipSelect.options[0]?.value!==choice.section){
   sectionSelect.value=choice.section;
   clipSelect.replaceChildren();
   for(const [id,item] of selections){
     if(item.section===choice.section)clipSelect.add(new Option(item.text,id));
   }
 }
 clipSelect.value=key;
}
function describeReplay(frame){
 const choice=selections.get(clipSelect.value);
 if(!choice)return;
 const seconds=Math.round(choice.ms/1000/Number(el('paceSelect').value));
 const minutes=Math.floor(seconds/60);
 const duration=(minutes?minutes+' 分 ':'')+seconds%60+' 秒';
 let remaining=frame;
 const clip=frame && choice.items.find(c=>{
   if(remaining<=c.frames)return true;
   remaining-=c.frames;
   return false;
 });
 el('rangeDetail').textContent=clip
   ?clip.folder+' · '+numberFormat.format(frame)+' / '+countText(choice.frames)
   :'播放一遍 · 约 '+duration+' · 播完自动停止';
}
selectReplay('clip030');
describeReplay();
window.livePreview.onPhoto=describeReplay;
let editedBeforeStatus=false;
let freeDetectors=null;
let detectorIssue='';
function showDetectorCapacity(){
 const idle=sessionState?.phase==='IDLE',width=Number(el('opticalParallelism').value);
 const spare=freeDetectors-(idle?width:0);
 const short=idle && freeDetectors!==null && spare<0;
 el('detectorCapacity').textContent=idle && detectorIssue?detectorIssue
    :freeDetectors===null || (!idle && sessionState?.phase!=='RUNNING')?''
    :short?'可用检测节点 '+freeDetectors+' 台'+(freeDetectors===1?'，可改选单节点':'，等待注册')
    :spare===0?(idle?'启动后无空闲检测备机':'当前无空闲检测备机')
    :(idle?'启动后保留 ':'当前空闲 ')+spare+' 台检测备机';
 el('deployBtn').disabled=!access||!!sessionState?.releaseError||short||!!detectorIssue||freeDetectors===null;
}
function onIdleSelection(){
 if(!sessionState)editedBeforeStatus=true;
 if(!sessionState || sessionState.phase==='IDLE'){
   el('stageTitle').textContent=clipTitle(clipSelect.value);
   describeReplay();
 }
 showDetectorCapacity();
}
sectionSelect.addEventListener('change',()=>{selectReplay(sectionSelect.value);onIdleSelection()});
clipSelect.addEventListener('change',onIdleSelection);
el('paceSelect').addEventListener('change',onIdleSelection);
el('opticalParallelism').addEventListener('change',onIdleSelection);
function applySession(s){
 const syncControls=s.phase!=='IDLE' || (sessionState ? sessionState.phase!=='IDLE' : !editedBeforeStatus);
 const changed=!sessionState||s.runId!==sessionState.runId;
 if(changed){if(stream)stream.close();stream=null;window.livePreview.reset(s.runId,clipTitle(s.clip));}
 sessionState=s;
 const version=s.jobVersion ? (s.phase==='IDLE'?'待启动版本 ':'本场版本 ')+s.jobVersion.slice(0,12) : '';
 const statusMessage=s.phase==='IDLE' && /播放完毕/.test(s.message||'') ? '上次回放 · '+s.message : s.message;
 el('phaseMessage').textContent=[version,s.releaseError||statusMessage].filter(Boolean).join(' · ');
 el('phaseMessage').title=s.jobVersion||'';
 el('deployBtn').hidden=s.phase!=='IDLE';
 el('stopJobBtn').hidden=s.phase==='IDLE';el('stopJobBtn').disabled=s.phase==='STOPPING'||!access;
 sectionSelect.disabled=clipSelect.disabled=el('paceSelect').disabled=el('opticalParallelism').disabled=s.phase!=='IDLE';
 if(syncControls){
   if(s.clip && clipSelect.value!==s.clip)selectReplay(s.clip);
   if(s.pace)el('paceSelect').value=String(s.pace);
   el('opticalParallelism').value=String(s.opticalParallelism??(s.phase==='IDLE'?2:1));
   if(changed || s.phase==='IDLE')describeReplay();
 }
 showDetectorCapacity();
 if(s.phase==='IDLE')el('stageTitle').textContent=clipTitle(el('clipSelect').value);
 if(s.phase==='RUNNING'&&!stream){
    const current=stream=new EventSource('/api/live/stream');
    current.onmessage=e=>{if(stream===current)window.livePreview.accept(JSON.parse(e.data));};
    current.onopen=()=>{if(stream===current){window.livePreview.resumeStream();el('connection').textContent='直播已连接';}};
    current.onerror=()=>{if(stream===current){window.livePreview.interruptStream();el('connection').textContent='画面重连中';}};
 }else if(s.phase!=='RUNNING'&&stream){stream.close();stream=null;window.livePreview.interruptStream();}
}
sessionStream.addEventListener('orchestrator',e=>applySession(JSON.parse(e.data)));
sessionStream.onopen=()=>el('connection').textContent='● 已连接';
sessionStream.onerror=()=>el('connection').textContent='控制连接重连中';
async function action(name,args){
 const res=await fetch('/api/job/'+name,{method:'POST',headers:{'Content-Type':'application/json','X-Demo-Control':access},body:JSON.stringify(args)});
 const json=await res.json();if(!res.ok)throw Error(json.error||'请求失败');applySession(json)
}
el('deployBtn').onclick=async()=>{
 el('deployBtn').disabled=true;el('actionError').textContent='';
 try{await action('start',{clip:el('clipSelect').value,paceFactor:Number(el('paceSelect').value),opticalParallelism:Number(el('opticalParallelism').value)})}
 catch(e){el('actionError').textContent=e.message;showDetectorCapacity()}
};
el('stopJobBtn').onclick=async()=>{el('stopJobBtn').disabled=true;try{await action('stop',{runId:sessionState.runId})}catch(e){el('actionError').textContent=e.message;el('stopJobBtn').disabled=false}};
const stateName={running:'运行中',initializing:'正在分配 / 初始化',standby:'备用待命',waiting_memory:'候补 · 等待显存',admitting:'候补 · 等待注册',offline:'已离线',unregistered:'未注册',unknown:'状态未知',occupied:'槽位已占用',capacity:'显存不足'};
const returningWorkers=new Set();
let displayedHardwareRun=null;
function poolCardStatus(card,snapshot){
 if(!snapshot.fresh)return stateName.unknown;
 if(card.pending)return '等待离线确认';
 if(card.warmState==='failed')return '模型预热失败';
 if(card.state==='failed')return '子任务失败';
 if(card.state==='ended')return '子任务已结束';
 if(card.state==='restarting')return '正在重试';
 if(card.state==='offline'||card.state==='unregistered'||card.state==='admitting'||card.state==='waiting_memory'){
   if(!card.agentOnline)return '等待节点上线';
   if(card.gpu && !card.gpu.eligible)return '等待可用显存';
   return '自动注册中';
 }
 if(card.state==='standby' || card.state==='capacity'){
   if(card.warmState==='warm')return '热备就绪 · 模型已预载';
   if(card.warmState==='warming')return '备用 · 模型预热中';
   if(card.id.startsWith('detector-'))return '等待模型就绪';
   if(card.state==='capacity' && card.gpu && card.gpu.freeMiB>=card.gpu.requiredMiB)
     return '正在确认热备状态';
 }
 if(card.state==='standby' && snapshot.session.phase==='IDLE')return '待命就绪';
 return stateName[card.state];
}
function node(tag,txt){const x=document.createElement(tag);x.textContent=txt;return x}
async function hardware(){
 const sessionAtRequest=sessionState;
 try{
 const res=await fetch('/api/hardware',{cache:'no-store',signal:AbortSignal.timeout(5000)});if(!res.ok)throw Error('监控接口未连接');
 const h=await res.json();access=h.controlKey;
 if(sessionState===sessionAtRequest || (sessionState?.runId===h.session.runId && sessionState.phase===h.session.phase)){
   detectorIssue=h.detectorIssue||'';
   freeDetectors=h.fresh?h.groups.detector.filter(c=>c.state==='standby'&&c.warmState==='warm'&&!c.pending).length:null;
   applySession(h.session);
 }
 if(sessionState?.runId!==h.session.runId || sessionState.phase!==h.session.phase)return;window.livePreview.hardware(h);el('job').textContent=h.jobState;
 el('hwInfo').textContent=(h.error||((h.jobId?'Job '+h.jobId.slice(0,10):'Session 资源池')+' · '+clock(h.observedAt)))+
 (h.otherPlacements.length?' · 当前池外任务 '+h.otherPlacements.map(t=>t.resource+' #'+t.attempt).join('、'):'');
 if(displayedHardwareRun!==h.session.runId){returningWorkers.clear();displayedHardwareRun=h.session.runId}
 for(const [lane,cards] of Object.entries(h.groups)){
  const entries=cards.map(c=>{const item=node('div','');item.className='card '+c.state;
   if(h.fresh && c.state==='standby' && c.warmState==='warm' && returningWorkers.delete(c.id)){
     el('actionError').textContent=c.title+' 已回到备用待命';
   }
   const status=poolCardStatus(c,h);
   const mem=c.gpu?' · 空闲 '+(c.gpu.freeMiB/1024).toFixed(1)+' GiB'+(c.state==='waiting_memory'?' · 需 '+(c.gpu.requiredMiB/1024).toFixed(1)+' GiB':''):'';
   item.append(node('strong',c.title),node('span',status),node('small',c.id+mem+c.tasks.map(t=>' · 子任务 '+t.subtask+' / attempt #'+t.attempt).join('')));
   if(c.canStop){const b=node('button','停止 TM');b.className='stop';const t=c.tasks.find(x=>x.status==='RUNNING');b.onclick=async()=>{
     if(!confirm('停止本次作业的 '+c.title+' TaskManager？Flink 会重新调度，该节点随后会自动重新注册。'))return;
     b.disabled=true;try{const r=await fetch('/api/hardware/'+c.id+'/stop',{method:'POST',headers:{'Content-Type':'application/json','X-Demo-Control':h.controlKey},body:JSON.stringify({jobId:h.jobId,attempt:t.attempt,start:t.start})});const reply=await r.json();if(r.ok && displayedHardwareRun===h.session.runId)returningWorkers.add(c.id);el('actionError').textContent=r.ok?'已提交停止请求，原节点将自动回到备用池':reply.error}catch{el('actionError').textContent='未收到停止操作回执'}};
     item.append(b)}
   if(c.rejoinDetail)item.append(node('small',c.rejoinDetail));
   return item});el(lane+'Cards').replaceChildren(...entries)}
 el('hwEvents').replaceChildren(...(h.events.length?h.events.map(e=>node('p',clock(e.time)+'　'+e.message)):[node('p','本次观测尚无接管记录')]));
 }catch(e){window.livePreview.hardware(null);el('job').textContent='状态未知';el('hwInfo').textContent='硬件监控连接中断';document.querySelectorAll('.pool .card').forEach(c=>{c.className='card unknown';c.querySelector('span').textContent='状态未知';c.querySelector('button')?.remove()})}
 finally{setTimeout(hardware,1000)}
}
if(document.documentElement.dataset.pool==='console')hardware();
