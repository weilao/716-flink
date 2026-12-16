// Isolated renderer test. All HTTP and SSE inputs are local fixtures.
const {chromium} = require('playwright');
const assert = require('node:assert/strict');
const path = require('node:path');

(async () => {
  const browser = await chromium.launch({channel: 'msedge', headless: true});
  try {
    const page = await browser.newPage({viewport: {width: 1560, height: 940}});
    const errors = [];
    page.on('pageerror', e => errors.push(e.message));
    page.on('console', m => { if (m.type()==='error') errors.push(m.text()); });
    await page.addInitScript(() => {
      window.EventSource = class { addEventListener(){} close(){} };
      window.drawnBoxes = [];
      const context = CanvasRenderingContext2D.prototype;
      const stroke = context.strokeRect;
      context.strokeRect = function (...args) {
        if (this.canvas.id === 'vision') window.drawnBoxes.push([this.strokeStyle, this.getLineDash()]);
        return stroke.apply(this, args);
      };
    });
    const session = {runId:'test', jobId:'job', phase:'RUNNING', clip:'clip030', pace:2, opticalParallelism:2, jobVersion:'ab'.repeat(32)};
    const launches=[];
    await page.route('**/*', route => {
      const url = new URL(route.request().url());
      if (url.pathname==='/') return route.fulfill({path:path.join(__dirname,'live.html')});
      if (url.pathname==='/api/hardware') return route.fulfill({json:{
        session, jobId:'job', jobState:'RUNNING', fresh:true, observedAt:1000,
        groups:{detector:['detector-73','detector-77'].map(id=>({id,title:id,state:'standby',warmState:'warm',tasks:[]})),decoder:[]},
        events:[], otherPlacements:[],controlKey:'fixture'
      }});
      if (url.pathname==='/api/job/start') {
        const args=route.request().postDataJSON();
        launches.push(args);
        Object.assign(session,{runId:'next',phase:'DEPLOYING',clip:args.clip,pace:args.paceFactor,opticalParallelism:args.opticalParallelism});
        return route.fulfill({status:202,json:session});
      }
      if (url.pathname.startsWith('/api/frames/')) return route.fulfill({
        contentType:'image/svg+xml',body:'<svg xmlns="http://www.w3.org/2000/svg" width="1920" height="1080"/>'
      });
      return route.fulfill({status:204});
    });
    await page.goto('http://test.invalid/');
    await page.waitForFunction(() => document.querySelector('#clipSelect').disabled);
    assert.equal(await page.isDisabled('#sectionSelect'),true);
    assert.equal(await page.inputValue('#sectionSelect'),'section08');
    assert.equal(await page.inputValue('#clipSelect'),'clip030');
    assert.equal(await page.inputValue('#opticalParallelism'),'2');
    assert.equal(await page.isDisabled('#opticalParallelism'),true);
    const push = m => page.evaluate(event => window.livePreview.accept(event), m);
    const frame = {clip:0, clipId:'clip030-live', frame:42, eventTimeUs:10, image:'a'.repeat(64)+'.jpg',
      status:'ok', events:[], objects:[], fastLatencyMs:337, advisory:{action:'verify_radar'},
      flow:{available:true,baseStride:5,catchupDropped:0}};
    await push({kind:'snapshot', schema:'desktop-live-v1', frames:[frame], flow:frame.flow});
    await page.waitForSelector('body[data-frame="0:42"]');
    const read = id => page.locator('#'+id).innerText();
    assert.match(await read('phaseMessage'), /本场版本 abababababab/);
    assert.equal(await read('flowLatency'), '337 ms');
    assert.equal(await read('flowSampling'), '常态 · 5 抽 1');
    assert.equal(await read('flowTakeover'), '暂无记录');
    assert.match(await read('result'), /复核连续雷达扫频/);
    assert.doesNotMatch(await read('result'), /当前航行建议|保持当前航向/);
    await push({kind:'flow',flow:{available:true,switching:['detector']}});
    assert.equal(await read('flowState'), '检测接管中');
    await page.click('#play');
    const flow = {available:true,baseStride:3,catchupDropped:7,catchupStride:4,
      lastTakeover:{lane:'detector',source:'detector-77',target:'detector-73',durationMs:4220}};
    await push({kind:'flow',flow});
    await push({kind:'frame',frame:{...frame, frame:43, status:'skipped', fastLatencyMs:460, flow}});
    assert.equal(await read('flowLatency'), '337 ms');
    assert.equal(await read('flowTakeover'), '暂无记录');
    await page.click('#followLive');
    await page.waitForSelector('body[data-frame="0:43"]');
    assert.equal(await read('flowLatency'), '460 ms');
    assert.equal(await read('flowSampling'), '追赶 · 4 抽 1');
    assert.equal(await read('flowTakeover'), '检测 约 4.2 秒');
    await push({kind:'frame',frame:{...frame,frame:44,backend:'live-bridge-onnx'}});
    await page.waitForSelector('body[data-frame="0:44"]');
    assert.equal(await read('flowSampling'), '稀疏桥接');
    assert.equal(await read('flowState'), '桥接实检');
    if(process.env.FLOW_SCREENSHOT)await page.locator('.navigation').screenshot({path:process.env.FLOW_SCREENSHOT});
    const box = [310,270,420,338];
    const ship = {label:'船 #1',canonicalEntityId:'entity/71',trackletId:'track/43',trackPhase:'CONFIRMED',entityVersion:1};
    async function show(index, state, expected, status='ok') {
      const visual = state==='MEASURED' ? {visionObserved:true,measuredBox:box} : {predictedBox:box};
      const objects = [{...ship,visualState:state,...visual}];
      await page.evaluate(()=>{window.drawnBoxes=[];});
      await push({kind:'frame',frame:{...frame,frame:index,objects,status}});
      await page.waitForSelector(`body[data-frame="0:${index}"]`);
      assert.deepEqual(await page.evaluate(()=>window.drawnBoxes.at(-1)),expected);
      assert.match(await read('result'),/船 #1/);
    }
    await show(45,'MEASURED',['#38e691',[]]);
    await show(46,'COAST',['#38e691',[14,10]],'skipped');
    assert.match(await read('detectCaption'),/主动抽帧 · 沿用 1 艘/);
    assert.doesNotMatch(await read('result'),/外推|待核实/);
    await show(47,'OCCLUDED',['#ffd34d',[14,10]]);
    assert.match(await read('result'),/实检未匹配，短时外推/);
    await show(48,'LOST',undefined);
    assert.match(await read('result'),/目标丢失/);
    const pending={id:'job-1',clipId:frame.clipId,workTs:Date.now(),trigger:45,workSeen:48,
      reason:'occlusion_relink',number:1,reviewId:'identity'};
    const update=item=>push({kind:'visual_review',item});
    await update(pending);
    assert.match(await read('result'),/慢道复核进行中.*船 #1.*45 帧.*同船比对/);
    await show(49,'MEASURED',['#38e691',[]]);
    assert.match(await read('result'),/慢道复核进行中/);
    const reply={kind:'model',id:pending.id,verdict:'support',confidence:.96,ts:Date.now()};
    await push(reply);
    const answered={...pending,reply,replyTs:reply.ts,replySeen:49};
    await update(answered);
    assert.match(await read('modelNotes'),/支持同船/);
    assert(await page.locator('#modelNotes').isVisible());
    assert.doesNotMatch(await read('result'),/已采纳|已恢复同船关联|进行中/);
    const proposed={...answered,decision:'RELINK',decisionTs:Date.now(),decisionSeen:49,
      execution:'PROPOSED',operation:'MERGE_ENTITY'};
    await update(proposed);
    assert.match(await read('result'),/等待融合回执/);
    await show(50,'MEASURED',['#38e691',[]]);
    const merged={...proposed,status:'applied',receiptSeen:50,receiptTs:Date.now()};
    await update(merged);
    await show(51,'MEASURED',['#38e691',[]]);
    assert.match(await read('result'),/已恢复同船关联.*APPLIED/);
    assert.match(await read('result'),/第 50 帧观察到融合回执 · 距今 1 帧/);
    await update({...merged,id:'rival',candidate:'other',selectedCandidate:'winner',reply:{verdict:'contradict'},
      replyTs:Date.now()+5});
    assert.match(await read('result'),/支持同船.*已恢复同船关联/);
    assert.doesNotMatch(await read('result'),/不支持同船/);
    await page.click('#play');
    await page.click('#prev');
    await page.waitForSelector('body[data-frame="0:50"]');
    await page.click('#prev');
    await page.waitForSelector('body[data-frame="0:49"]');
    assert.doesNotMatch(await read('result'),/APPLIED/);
    await page.click('#followLive');
    await page.waitForSelector('body[data-frame="0:51"]');
    const second={...pending,id:'job-2',workTs:Date.now(),trigger:51,workSeen:51,reason:'vision_only'};
    await update(second);
    assert.match(await read('result'),/持续仅有视觉观测/);
    assert.match(await read('result'),/APPLIED/);
    if(process.env.REVIEW_SCREENSHOT)await page.locator('.navigation').screenshot({path:process.env.REVIEW_SCREENSHOT});
    await push({kind:'frame',frame:{...frame,frame:52,clipId:'other',objects:[{...ship,identityState:'PENDING',
      label:'身份未确认',temporaryLabel:'临时目标 T3',trackPhase:'TENTATIVE',visionObserved:true,measuredBox:box}]}});
    await page.waitForSelector('body[data-frame="0:52"]');
    assert.doesNotMatch(await read('result'),/APPLIED|复核进行中/);
    assert.match(await read('result'),/临时目标 T3 · 身份未确认/);
    for(const width of [1366,1024,390]){
      await page.setViewportSize({width,height:850});
      assert(await page.locator('#flowPanel').evaluate(el=>el.scrollWidth<=el.clientWidth));
    }
    await page.evaluate(()=>window.livePreview.reset('next','下一场'));
    assert.equal(await read('flowLatency'),'—');
    assert.equal(await read('flowTakeover'),'—');
    await page.evaluate(() => {
      access='fixture';
      freeDetectors=2;
      const idle={phase:'IDLE', runId:null, message:'集群待命', jobVersion:'cd'.repeat(32)};
      detectorIssue='detector-77 模型预热失败';
      applySession(idle);
      if(!el('deployBtn').disabled || !el('detectorCapacity').textContent.includes('预热失败'))
        throw Error('failed warmup allowed a deployment');
      const snapshot={fresh:true,session:idle};
      if(poolCardStatus({state:'initializing',warmState:'failed'},snapshot)!=='模型预热失败' ||
         poolCardStatus({state:'restarting'},snapshot)!=='正在重试' ||
         poolCardStatus({state:'failed'},snapshot)!=='子任务失败')throw Error('wrong task status');
      detectorIssue='';
      applySession(idle);
      if (!el('phaseMessage').textContent.includes('待启动版本 cdcdcdcdcdcd') || el('deployBtn').disabled)
        throw Error('idle release unavailable');
      applySession({...idle, jobVersion:null, releaseError:'缺少作业包'});
      if (!el('deployBtn').disabled || !el('phaseMessage').textContent.includes('缺少作业包'))
        throw Error('invalid release allowed');
      applySession(idle);
      if(el('opticalParallelism').value!=='2' || !el('detectorCapacity').textContent.includes('无空闲检测备机'))
        throw Error('dual default missing');
      freeDetectors=1;applySession(idle);
      if(!el('deployBtn').disabled)throw Error('not enough detectors');
      el('opticalParallelism').value='1';onIdleSelection();applySession(idle);
      if(el('deployBtn').disabled || el('opticalParallelism').value!=='1')throw Error('idle selection lost');
    });
    Object.assign(session,{runId:null,phase:'IDLE',opticalParallelism:2});
    await page.selectOption('#sectionSelect','section11');
    assert.equal(await page.inputValue('#clipSelect'),'section11');
    assert.equal(await page.locator('#sectionSelect option').count(),12);
    assert.equal(await page.locator('#clipSelect option').count(),3);
    await page.evaluate(()=>window.livePreview.onPhoto(992));
    assert.match(await page.textContent('#rangeDetail'),/02_clip065/);
    await page.selectOption('#clipSelect','clip064');
    assert.match(await page.textContent('#rangeDetail'),/自动停止/);
    await page.click('#deployBtn');
    await page.waitForSelector('#opticalParallelism:disabled');
    assert.equal(launches[0].clip,'clip064');
    assert.equal(launches[0].opticalParallelism,1);
    Object.assign(session,{runId:null,phase:'IDLE',opticalParallelism:2});
    await page.waitForSelector('#deployBtn:enabled:visible');
    await page.selectOption('#sectionSelect','section08');
    assert.equal(await page.locator('#clipSelect option').count(),20);
    await page.click('#deployBtn');
    await page.waitForSelector('#opticalParallelism:disabled');
    assert.equal(launches[1].clip,'section08');
    assert.equal(launches[1].opticalParallelism,2);
    assert.deepEqual(errors,[]);
    console.log('Flow panel OK');
  } finally { await browser.close(); }
})().catch(e=>{console.error(e);process.exitCode=1;});
