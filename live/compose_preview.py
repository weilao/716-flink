from pathlib import Path
import re
root=Path(__file__).resolve().parent
src=root/'preview-src'
previous=src/'live.previous'
if not previous.exists(): previous.write_bytes((root/'live.html').read_bytes())
old=previous.read_text()
shell=(root/'preview_shell.source.html').read_text()
app=(root/'preview_app.source.js').read_text()
def replace_once(s,a,b):
    if s.count(a)!=1:raise ValueError('template mismatch: '+a[:80])
    return s.replace(a,b,1)

shell=shell.replace('<html lang="zh-CN">','<html lang="zh-CN" data-pool="console">')
shell=re.sub(r'<title>.*?</title>','<title>航段在线观测 · 实拍与复核</title>',shell)
shell=re.sub(r'(<meta http-equiv="Content-Security-Policy" content=")[^"]+',r"""\g<1>default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data: blob:; connect-src 'self'; base-uri 'none'""",shell)
shell=shell.replace('<h1>12_clip030','<h1 id="stageTitle">航段在线观测').replace('第五轮真集群在线实跑 · 1,517 帧','正在连接真集群')
shell=shell.replace('<button id="theme"','<span id="connection" role="status"></span><button id="theme"')
bar=old[old.index('<div class="bar"'):old.index('<div class="desk"')]
bar=bar.replace('12_clip030 · 实拍交会','第 08 航段 · 12_clip030 · 播放一遍')
bar=re.sub(r'<button id="(?:theme|full)"[^>]*>[^<]+</button>','',bar)
aside=old[old.index('<aside '):old.index('</aside>')+8].replace('</aside>','<section><details><summary>本场最近模型回复</summary><div id="modelNotes" aria-label="本场最近模型回复"></div></details></section></aside>')
shell=shell.replace('<section class="quad"',bar+'<div class="live-layout">'+aside+'<div class="stage"><section class="quad"')
shell=shell.replace('</footer>','</footer></div></div>').replace('<button id="prev"','<button id="followLive" type="button" aria-pressed="true">实时跟随</button><button id="prev"').replace('同步角标以原运行保存的雷达扫描时间为准，缺少记录时按实拍拍摄时间就近匹配。','直播时原始实拍跟随相机，②③④跟随检测。暂停后可逐帧同步回看，点击实时跟随返回直播。')
css="""
.shell{width:min(calc(100% - 28px),1680px)}.bar,.bar label{display:flex;align-items:center;gap:7px;flex-wrap:wrap}.bar{margin:10px 0}.bar span,#connection{color:var(--muted);font-size:12px}.live-layout{display:grid;grid-template-columns:296px minmax(0,1fr);gap:12px;align-items:start}.live-layout aside{display:grid;gap:8px}.live-layout aside section{border:1px solid var(--line);border-radius:11px;background:var(--surface);overflow:hidden}.live-layout aside .head{display:flex;align-items:center;justify-content:space-between;padding:7px 10px;border-bottom:1px solid var(--line)}#hwInfo,#hwEvents,#actionError{padding:5px 10px;font-size:12px;overflow-wrap:anywhere}#actionError:empty{display:none}.pool{padding:4px}.pool .card{display:grid;grid-template-columns:minmax(0,1fr) auto;gap:3px;margin:4px;padding:5px 7px;border-left:3px solid var(--muted);border-radius:4px}.pool .card small{grid-column:1/-1;color:var(--muted)}.pool .card span{font-size:12px}.pool .running{border-left-color:var(--safe);background:var(--green)}.pool .standby{border-left-color:#c38b2d}.pool .offline{border-left-color:var(--red)}.pool button{width:max-content;font-size:12px;grid-column:1/-1}.ledger{max-height:112px;overflow-y:auto}.live-layout details{padding:6px 10px}.live-layout summary{cursor:pointer}.live-layout details p{font-size:12px;margin:3px 0}.stage{min-width:0}.controls{flex-wrap:wrap}.quad .canvas-wrap{min-height:0}.quad .result{display:block}.result>div+div{margin-top:4px}[hidden]{display:none!important}
@media(max-width:1060px){.live-layout{grid-template-columns:226px minmax(0,1fr)}}
@media(max-width:800px){.live-layout{display:flex;flex-direction:column}.stage,.live-layout aside{width:100%}.live-layout aside{grid-template-columns:repeat(2,minmax(0,1fr))}.quad .result{min-height:0}}
"""
shell=shell.replace('</style>',css+'</style>')
app=replace_once(app,"const data = JSON.parse($('data').textContent);","const data={clips:[{name:'在线实跑',count:0,scenario:''}],frames:[],radar:{},finalAliases:{}};")
app=app.replace('const store = createIdentityStore();\n  const visionHits','let store = createIdentityStore();\n  const visionHits')
app=replace_once(app,'image.src = `data:image/jpeg;base64,${$(`jpeg-${key}`).textContent}`;','image.src = "/api/frames/"+encodeURIComponent(key);')
app=replace_once(app,'if (image.naturalWidth !== 1920 || image.naturalHeight !== 1080)','if (!image.naturalWidth || !image.naturalHeight)')
p=app.index('    const identityFrame = chosenView')
app=app[:p]+"""    const identityFrame = chosenView==='post-commit' && snapshot.corrected ? {...snapshot,...snapshot.corrected} : snapshot;
"""+app[app.index('    let image;',p):]
app=app.replace("  function seek(position) {","  function seek(position) {\n    if(!list.length)return;")
app=app.replace("(frame.exact ? '配对雷达扫描' : '邻近扫描，仅显示原始回波')","(frame.radar && Array.isArray(data.radar[frame.radar]) ? '配对雷达扫描 · '+points.length+' 个回波' : '本帧暂无配对扫描')")
app=app.replace("[vision, vision.onclick], ","")
app=app[:app.index('  // Check actual canvas pixels')]+(root/'preview_live.js').read_text()
p=app.index('  const range =',app.index('function renderResult('));q=app.index("  const advisory = advisoryDisplayText",p)
app=app[:p]+"""  function tile(cls, heading, lines, small=false) {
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
      tile('distance','快道实时融合',model.fastLines),tile('eventline','慢道复核与融合决策',lines),tile('advice','当前航行建议',[model.advice]));
"""+app[q:]
control="""'use strict';
const el=id=>document.getElementById(id);
const clock=ms=>new Date(ms).toLocaleTimeString('zh-CN',{hour12:false});
let stream=null,sessionState=null,access=null;
const sessionStream=new EventSource('/api/job/events');
const clipTitle=clip=>clip==='clip030'?'第 08 航段在线观测':clip==='section06'?'第 06 航段在线观测':'航段在线观测';
let editedBeforeStatus=false;
function onIdleSelection(){
 if(!sessionState)editedBeforeStatus=true;
 if(!sessionState || sessionState.phase==='IDLE')el('stageTitle').textContent=clipTitle(el('clipSelect').value);
}
el('clipSelect').addEventListener('change',onIdleSelection);
el('paceSelect').addEventListener('change',onIdleSelection);
function applySession(s){
 const syncControls=s.phase!=='IDLE' || (sessionState ? sessionState.phase!=='IDLE' : !editedBeforeStatus);
 const changed=!sessionState||s.runId!==sessionState.runId;
 if(changed){if(stream)stream.close();stream=null;window.livePreview.reset(s.runId,s.clip==='clip030'?'第 08 航段在线观测':s.clip==='section06'?'第 06 航段在线观测':'航段在线观测');}
 sessionState=s;el('phaseMessage').textContent=s.message;
 el('deployBtn').hidden=s.phase!=='IDLE';el('deployBtn').disabled=!access;
 el('stopJobBtn').hidden=s.phase==='IDLE';el('stopJobBtn').disabled=s.phase==='STOPPING'||!access;
 el('clipSelect').disabled=el('paceSelect').disabled=s.phase!=='IDLE';
 if(syncControls){
   if(s.clip)el('clipSelect').value=s.clip;
   if(s.pace)el('paceSelect').value=String(s.pace);
 }
 if(s.phase==='IDLE')el('stageTitle').textContent=clipTitle(el('clipSelect').value);
 if(s.phase==='RUNNING'&&!stream){
    const current=stream=new EventSource('/api/live/stream');
    current.onmessage=e=>{if(stream===current)window.livePreview.accept(JSON.parse(e.data));};
    current.onopen=()=>{if(stream===current){window.livePreview.resumeStream();el('connection').textContent='直播已连接';}};
    current.onerror=()=>{if(stream===current){window.livePreview.interruptStream();el('connection').textContent='画面重连中';}};
 }else if(s.phase!=='RUNNING'&&stream){stream.close();stream=null;window.livePreview.interruptStream();}
}
"""
control+=old[old.index("sessionStream.addEventListener('orchestrator'"):old.index("el('theme').onclick=")]
control+=old[old.index('const stateName='):old.index('</script>',old.index('const stateName='))].replace("document.querySelectorAll('.card')","document.querySelectorAll('.pool .card')")
control=replace_once(control,"const h=await res.json();access=h.controlKey;applySession(h.session);","const h=await res.json();access=h.controlKey;if(sessionState===sessionAtRequest || (sessionState?.runId===h.session.runId && sessionState.phase===h.session.phase))applySession(h.session);if(sessionState?.runId!==h.session.runId || sessionState.phase!==h.session.phase)return;window.livePreview.hardware(h);")
control=replace_once(control,"async function hardware(){","async function hardware(){\n const sessionAtRequest=sessionState;")
control=replace_once(control,"}catch(e){el('job').textContent='状态未知';","}catch(e){window.livePreview.hardware(null);el('job').textContent='状态未知';")
control=replace_once(control,"setTimeout(hardware,1000)","finally{setTimeout(hardware,1000)}")
control=replace_once(control," if(card.state==='standby' && snapshot.session.phase==='IDLE')return '待命就绪';"," if(card.state==='standby' || card.state==='capacity'){\n   if(card.warmState==='warm')return '热备就绪 · 模型已预载';\n   if(card.warmState==='warming')return '备用 · 模型预热中';\n   if(card.warmState==='failed')return '备用 · 模型预热失败';\n   if(card.state==='capacity' && card.gpu && card.gpu.freeMiB>=card.gpu.requiredMiB)\n     return '正在确认热备状态';\n }\n if(card.state==='standby' && snapshot.session.phase==='IDLE')return '待命就绪';")
shell=shell.replace('第 06 航段 · 943 帧</option>','第 06 航段 · 943 帧 · 播放一遍</option>')
out=shell+"<script>\n"+app+"\n</script><script>\n"+control+"\n</script></html>"
(src/'live.html').write_text(out)
for name,code in [('renderer',app),('panel',control)]: (src/(name+'.js')).write_text(code)
