// Windows-only acceptance harness. Uses an isolated real DSH web host and a disposable browser.
import {spawn,execFileSync} from 'node:child_process'
import {createServer} from 'node:net'
import {createRequire} from 'node:module'
import {join,resolve} from 'node:path'
import {tmpdir} from 'node:os'
import {mkdirSync,readFileSync,writeFileSync,existsSync,mkdtempSync,cpSync} from 'node:fs'
import assert from 'node:assert/strict'
const [outArg,pw,scenario='fresh',archiveBase]=process.argv.slice(2)
const out=resolve(outArg), release=archiveBase?resolve(archiveBase):join(out,'../release')
const {chromium}=createRequire(import.meta.url)(pw)
const root=mkdtempSync(join(out,'隔离-'+scenario+'-')),home=join(root,'dsh'),profile=join(home,'profiles','compat')
const local=join(root,'Local'),user=join(root,'user'),ptr=join(local,'DART/Manager/current.json')
const install=join(process.env.LOCALAPPDATA,'Programs/DeepSeek Harness')
const exe=join(install,'DeepSeek Harness.exe'),cli=join(install,'resources/app.asar/dsh/node_modules/@deepseek-ai/dsh/lib/bin.js')
const app=join(profile,'node_modules/dsh-dart-manager')
console.log(root)
for(const dir of [profile,user,local,join(root,'temp'),join(root,'roaming')])mkdirSync(dir,{recursive:true})
const env={...process.env,DSH_HOME:home,LOCALAPPDATA:local,APPDATA:join(root,'roaming'),USERPROFILE:user,HOME:user,
 CODEX_HOME:join(user,'.codex'),TMP:join(root,'temp'),TEMP:join(root,'temp'),DSH_TELEMETRY_DISABLED:'1',DO_NOT_TRACK:'1',DSH_PERMISSION_MODE:'read-only'}
for(const k of Object.keys(env))if(/TOKEN|PASSWORD|API_KEY|^DSH_(PROFILE|WEB|INSTALL|SESSION|NODE)/i.test(k))delete env[k]
const port=await new Promise(ok=>{let s=createServer().listen(0,'127.0.0.1',()=>{const p=s.address().port;s.close(()=>ok(p))})})
const endpoint=join(home,'endpoint.json')
const json=p=>JSON.parse(readFileSync(p,'utf8'))
const cfg=join(profile,'package.json')
const dormant=scenario==='dormant'
const legacy=scenario==='legacy'||dormant
const external=legacy||['reuse','conflict'].includes(scenario)
const packages=['@deepseek-ai/dsh-base','@deepseek-ai/dsh-web-app']
function extract(tgz,target){
 mkdirSync(target,{recursive:true})
 execFileSync('tar',['-xf',tgz,'-C',target,'--strip-components','1'],{windowsHide:true})
}
const deps={}
function declare(name,tgz){
 const target=join(profile,'node_modules',name)
 extract(tgz,target)
 packages.push(name)
 deps[name]='file:'+tgz.replaceAll('\\','/')
}
if(external){
 for(const name of ['dsh-subagent-bridge-1.2.1','dsh-codex-quota-handoff-1.6.2']){
  if(scenario==='reuse'||legacy){
    if(!legacy||name.includes('bridge'))packages.push(name.slice(0,-6))
    deps[name.slice(0,-6)]='file:'+join(release,'v011/inputs',name+'.tgz').replaceAll('\\','/')
  }else declare(name.slice(0,-6),join(release,'v011/inputs',name+'.tgz'))
 }
 if(scenario==='conflict'){
  const p=join(profile,'node_modules/dsh-subagent-bridge/package.json')
  writeFileSync(p,JSON.stringify({...json(p),bridgeBuildId:'different'}))
 }
}
function save(){writeFileSync(cfg,JSON.stringify({name:'dsh-profile-compat',private:true,dependencies:deps,dsh:{profile:{bundles:packages}}},null,2))}
const patch=join(profile,'cordis.patch.yml')
const text=['subagent-bridge','dart-bridge'].map(id=>'- id: '+id+'\n  config:\n    port: '+port+'\n    dashboard: true\n    endpointFile: '+JSON.stringify(endpoint)+'\n    workersFile: '+JSON.stringify(join(home,'workers.json'))+'\n').join('')
const oldRow=legacy?'- id: codex-quota-handoff\n  name: dsh-codex-quota-handoff\n  config:\n    enabled: true\n    externalBridge: false\n    handoffDir: .legacy-handoff\n  disabled: false\n':''
const legacyPatch=dormant?oldRow:oldRow?'- insert:\n'+oldRow.trimEnd().split('\n').map(l=>'    '+l+'\n').join(''):''
writeFileSync(patch,text+legacyPatch)
const sleep=ms=>new Promise(r=>setTimeout(r,ms))
async function run(test){
 const child=spawn(exe,[cli,'--profile','compat','--host','127.0.0.1','--port','0','--no-open'],{cwd:profile,env:{...env,ELECTRON_RUN_AS_NODE:'1'},windowsHide:true,stdio:['ignore','pipe','pipe']})
 let log='',browser
 child.stdout.on('data',x=>log+=x);child.stderr.on('data',x=>log+=x)
 try{
  for(let i=0;i<100&&!log.includes('?token=')&&child.exitCode===null;i++)await sleep(300)
  const url=log.match(/http:\/\/127\.0\.0\.1:\d+\/\?token=[a-zA-Z0-9_-]+/)?.[0]
  assert(url,'host startup')
  browser=await chromium.launch({executablePath:'C:/Program Files/Google/Chrome/Application/chrome.exe',headless:true})
  const page=await browser.newPage({locale:'en-US',viewport:{width:1500,height:1100}})
  page.setDefaultTimeout(30000)
  page.on('pageerror',e=>console.log('page',e.message.slice(0,180)))
  page.on('console',m=>{if(['warning','error'].includes(m.type()))console.log(m.text().replace(/token=[^ ]+/g,'redacted').slice(0,180))})
  page.on('response',async r=>{if(r.url().endsWith('/api/dart-manager'))console.log('DART',r.status(),r.request().postDataJSON()?.action,(await r.text().catch(()=>'' )).slice(0,400))})
  await page.goto(url,{waitUntil:'domcontentloaded',timeout:60000}).catch(()=>{throw Error('Isolated host navigation failed')})
  await sleep(4400)
  const button=name=>page.getByRole('button',{name,exact:true}).first()
  for(let i=0;i<10;i++){
    if(await button('Close').isVisible()){await button('Close').click();break}
    if(await button('Continue').isVisible()&&await button('Continue').isEnabled())await button('Continue').click()
    await sleep(500)
  }
  try{await test(page,button)}catch(e){console.log((await page.locator('body').innerText()).slice(-1000).replace(/token=[^ ]+/g,'redacted'));await page.screenshot({path:join(root,'failure.png')});throw e}
 }finally{
  await browser?.close()
  if(child.exitCode===null){child.kill();await Promise.race([new Promise(r=>child.once('exit',r)),sleep(3000)])}
  const clean=log.replace(/token=[^\s]+/g,'redacted')
  writeFileSync(join(root,'host.log'),clean)
  console.log(clean.split('\n').filter(x=>/error|fail|dart-|warning/i.test(x)).slice(-7).join('\n').slice(0,720))
 }
}
const pnpm=join(process.env.APPDATA,'npm/node_modules/pnpm/pnpm.exe')
function manage(...args){
 execFileSync(pnpm,[...args,'--offline','--ignore-scripts','--store-dir',join(root,'store')],{cwd:profile,env:{...env,CI:'true'},windowsHide:true,stdio:'inherit'})
}
const candidate=join(out,'dsh-dart-manager-0.1.4.tgz')
const native=scenario==='native'
const upgrade=scenario==='upgrade'
const staleUpgrade=scenario==='refresh-upgrade'
if(native)save()
else if(scenario==='conflict'){declare('dsh-dart-manager',candidate);save()}
else{
 packages.push('dsh-dart-manager')
 save()
 if(legacy){
  manage('add',join(release,'v011/publish/dsh-dart-manager-0.1.1.tgz'))
  assert.equal(json(join(app,'package.json')).version,'0.1.1')
  assert(!existsSync(ptr))
 }
 if(upgrade){
  manage('add',join(release,'publish/dsh-dart-manager-0.1.0.tgz'))
  const seed="import('./node_modules/dsh-dart-manager/install.js').then(m=>m.perform({action:'install',offline:process.argv[1]})).then(console.log)"
  execFileSync(process.execPath,['-e',seed,join(release,'publish/dart-0.1.0-win32-x64.dartpack')],{cwd:profile,env,windowsHide:true,stdio:'inherit'})
  assert(json(ptr).active.startsWith('0.1.0-'))
  writeFileSync(join(local,'DART/Manager/state/retain.txt'),'preserve')
 }
 if(staleUpgrade){
  manage('add',join(release,'v013/publish/dsh-dart-manager-0.1.3.tgz'))
  const seed="import('./node_modules/dsh-dart-manager/install.js').then(m=>m.perform({action:'install',offline:process.argv[1]})).then(()=>console.log(process.pid))"
  const pid=Number(execFileSync(process.execPath,['-e',seed,join(release,'v013/payload/dart-0.1.3-win32-x64.dartpack')],
    {cwd:profile,env,windowsHide:true,encoding:'utf8'}))
  assert(Number.isSafeInteger(pid)&&pid>0&&json(ptr).active.startsWith('0.1.3-'))
  writeFileSync(join(local,'DART/Manager/state/heartbeat.json'),JSON.stringify({stage:'worker',pid,time:1,errors:[]}))
 }
 manage('add',candidate)
}
if(!native)assert.equal(json(join(app,'package.json')).version,'0.1.4')
await run(async(page,button)=>{
 await button('Plugins').click()
 await sleep(650)
 if(await button('Close').isVisible())await button('Close').click()
 if(native){
   await button('Choose how to add a plugin').click()
   await page.getByText('Install a third-party plugin',{exact:true}).first().click()
   await page.getByRole('textbox',{name:'Package name or address'}).fill(candidate)
   await button('Install').click()
   await button('Enable now').click({timeout:120000})
   await sleep(4500)
   assert.equal(json(join(app,'package.json')).version,'0.1.4')
 }
 if(!await page.locator('.dart-view').count())await page.getByText(/DART · Tasks|DART 任务与恢复/).first().click()
 await sleep(1200)
 await page.getByText(/Bridge · 1.2.1/).first().waitFor({timeout:45000})
 await page.locator('.dart-view').first().waitFor()
 await page.screenshot({path:join(root,'settings.png')})
 const panel=page.locator('.dart-view').first(), init=panel.getByRole('button',{name:upgrade||staleUpgrade?'Initialize / upgrade':'Initialize',exact:true})
 assert.match(await page.locator('body').innerText(),/3 total/)
 const ep=json(endpoint)
 assert.equal(ep.port,port)
 const handshake=await fetch('http://127.0.0.1:'+port+'/mcp',{method:'POST',redirect:'error',headers:{'content-type':'application/json',authorization:'Bearer '+ep.token},body:JSON.stringify({id:1,jsonrpc:'2.0',method:'initialize',params:{protocolVersion:'2025-06-18',capabilities:{},clientInfo:{name:'integration',version:'1'}}})})
 assert.equal((await handshake.json()).result.serverInfo.buildId,legacy||scenario==='reuse'?'e0933ceb0d7d':'d78a14dd55ee')
 assert.equal(await button(legacy||scenario==='reuse'?'Collaboration':'DART Projects').count(),1)
 assert.equal(await page.getByText('Codex Advisor',{exact:true}).count(),1)
 const states=(await page.request.post(new URL('/api/dart-manager',page.url()).href,{headers:{'x-dart-panel':'1','x-dart-build':'dart-r7'},data:{action:'companions'}}))
 assert.equal(states.status(),200)
 const entries=(await states.json()).result
 console.log(entries)
 if(scenario==='conflict'){assert(await init.isDisabled());assert.equal(entries[0].state,'incompatible')
 const denied=await page.request.post(new URL('/api/dart-manager',page.url()).href,{headers:{'x-dart-panel':'1','x-dart-build':'dart-r7'},data:{action:'install',confirm:true}})
 assert.equal((await denied.json()).error,'COMPONENT_CONFLICT')
 assert(!existsSync(ptr));return}
 if(legacy)assert.deepEqual(entries.map(c=>c.state),['reused',dormant?'bundled':'reused'])
 if(scenario==='reuse'){assert.deepEqual(entries.map(c=>c.state),['reused','reused']);assert(await init.isEnabled());return}
 assert(entries.every(c=>c.ok))
 if(scenario==='refresh'||staleUpgrade){
   const dir=join(root,'刷新验证'), manager=join(local,'DART/Manager')
   const hb=join(manager,'state','heartbeat.json'), config=join(manager,'config','projects.json')
   const control=name=>panel.getByRole('button',{name,exact:true})
   const ask=async name=>{await control(name).click();await control('Confirm').click()}
   const refresh=async()=>{
     const response=page.waitForResponse(r=>r.url().endsWith('/api/dart-manager')&&r.request().postDataJSON()?.action==='inspect')
     await control('Refresh').click()
     const r=await response
     assert(r.ok())
     const snapshot=(await r.json()).result
     await panel.getByText(snapshot.projectId+' · #'+snapshot.cursor.seq,{exact:true}).waitFor()
     return snapshot
   }
   const current=()=>Object.values(json(config))[0]
   const emit=event=>{
     const folder=join(manager,'versions',json(ptr).active)
     const data={cwd:dir,session_id:'refresh-check',hook_event_name:event,tool_name:'shell',tool_use_id:crypto.randomUUID()}
     execFileSync(join(folder,'python/python.exe'),['-B',join(folder,'receiver.py')],{env,cwd:dir,windowsHide:true,input:JSON.stringify(data)})
   }
   mkdirSync(dir)
   try{
     if(staleUpgrade){
       await panel.getByText('Temporal · Stale heartbeat',{exact:true}).waitFor()
       await panel.getByText(/This runtime needs an upgrade/).waitFor()
       assert.equal(await control('Open DART Projects').count(),0)
       await control('中文').click()
       await panel.getByText(/运行时需要升级/).waitFor()
       await panel.getByText(/旧心跳已过期/).waitFor()
       assert.equal(await control('前往 DART 项目管理').count(),0)
       await page.screenshot({path:join(root,'upgrade-zh.png')})
       await control('English').click()
       console.log('stale 0.1.3 upgrade guidance PASS in both languages')
     }
     await init.click();await control('Confirm').click()
     await Promise.race([
       button('Choose workspace').waitFor({timeout:260000}),
       panel.getByText(/^NOT_READY · /).waitFor({timeout:260000}).then(()=>{
         throw Error('Service startup failed. Check the isolated heartbeat and pg.log.')
       })
     ])
     await page.getByLabel('Project root',{exact:true}).fill(dir)
     if(staleUpgrade)assert(json(ptr).previous.startsWith('0.1.3-')&&json(ptr).active.startsWith('0.1.4-'))
     await ask('Create ledger and continue')
     await panel.getByText('02 Connect Codex').waitFor()
     await control('Workspace').click()
     await panel.getByText('Automatic · Idle').waitFor()
     emit('UserPromptSubmit');emit('PostToolUse')
     for(let i=0;i<45&&!current().active;i++)await sleep(1000)
     const run=current().active.run
     const before=await refresh()
     assert.equal(before.active.run,run)
     const task=panel.getByLabel('Task ID, optional for full export')
     await task.fill('Review')
     emit('PostToolUse')
     await sleep(7000)
     const after=await refresh()
     assert.equal(after.active.run,run)
     assert.equal(after.observations,before.observations+1)
     assert(after.cursor.seq>before.cursor.seq)
     assert.equal(await task.inputValue(),'Review')
     const count=n=>panel.getByText(new RegExp('^Review · .* · '+n+'$'))
     await count(after.observations).waitFor()
     await page.screenshot({path:join(root,'refreshed.png')})
     console.log('same run refresh PASS',before.cursor.seq,after.cursor.seq,before.observations,after.observations)
     emit('PostToolUse')
     await count(after.observations+1).waitFor({timeout:45000})
     console.log('background refresh PASS')
     writeFileSync(join(dir,'progress.md'),'isolated refresh test')
     await ask('Submit candidate')
     const text=panel.getByRole('textbox',{name:'Review comment (required)'})
     await text.fill('retain this draft')
     const pending=await refresh()
     assert(pending.review.candidateId)
     assert.equal(await text.inputValue(),'retain this draft')
     console.log('review draft PASS')
     await button('Plugins').click()
     await sleep(700)
     if(!await page.locator('.dart-view').count())await page.getByText(/DART · Tasks|DART 任务与恢复/).first().click()
     const forward=control('Open DART Projects')
     await forward.waitFor()
     await control('Runtime').click()
     await ask('Stop services')
     for(let i=0;i<65&&json(hb).stage!=='stopped';i++)await sleep(1000)
     const stopped=json(hb)
     assert.equal(stopped.stage,'stopped')
     await control('Refresh').click()
     await panel.getByText('Runtime not ready').waitFor()
     assert.equal(await forward.count(),0)
     try{
       writeFileSync(hb,JSON.stringify({stage:'worker',time:1,pid:stopped.pid}))
       await control('Refresh').click()
       await panel.getByText('Temporal · Stale heartbeat',{exact:true}).waitFor()
       assert.equal(await forward.count(),0)
       await page.screenshot({path:join(root,'stale.png')})
       console.log('stopped and stale guidance PASS')
     }finally{writeFileSync(hb,JSON.stringify(stopped))}
   }finally{
     if(existsSync(ptr)&&(!existsSync(hb)||json(hb).stage!=='stopped'))writeFileSync(join(manager,'state','stop'),'stop')
   }
   return
 }
 if(native){
   const one=join(root,'首个工作区'),two=join(root,'独立工作区')
   for(const d of [one,two,env.CODEX_HOME])mkdirSync(d,{recursive:true})
   const click=async name=>button(name).click()
   const confirm=()=>click('Confirm')
   try{
     await init.click();await confirm()
     await button('Choose workspace').waitFor({timeout:260000})
     await page.screenshot({path:join(root,'projects.png')})
     for(const dir of [one,two]){
       if(dir===two){await click('Workspace');await click('＋ New project')}
       await page.getByLabel('Project root',{exact:true}).fill(dir)
       await click('Create ledger and continue');await confirm()
       await page.getByLabel('Open Codex after setup').uncheck()
       await click('Connect now');await confirm()
       await page.getByText(/Hooks configured\./).first().waitFor()
       await page.screenshot({path:join(root,dir===one?'connect.png':'shared.png')})
     }
     await click('Workspace')
     await page.getByText('Project history',{exact:true}).waitFor()
     await page.screenshot({path:join(root,'history.png')})
     await click('Pause recording');await confirm()
     await click('Resume recording');await confirm()
     await button('Pause recording').waitFor()
     await click('中文')
     await page.getByText('历史项目',{exact:true}).waitFor()
     await page.screenshot({path:join(root,'history-zh.png')})
     const manager=join(local,'DART/Manager')
     const projects=Object.values(json(join(manager,'config/projects.json')))
     assert.deepEqual(projects.map(p=>p.root),[one,two])
     assert(projects.every(p=>p.auto&&existsSync(p.database)))
     const events=json(join(env.CODEX_HOME,'hooks.json')).hooks
     assert.equal(Object.keys(events).length,8)
     assert(Object.values(events).every(groups=>groups.length===1))
     assert(!projects.some(p=>p.paused))
     await click('English')
     await page.getByText('Delete project',{exact:true}).click()
     await page.getByLabel(/Enter project ID to delete/).fill(projects[1].projectId)
     await click('Delete ledger')
     await click('Cancel')
     assert(existsSync(projects[1].database))
     await click('Delete ledger')
     await confirm()
     await panel.getByText(/Ledger deleted.*backups.*sqlite/).first().waitFor()
     await page.screenshot({path:join(root,'removed.png')})
     assert(!existsSync(projects[1].database))
     assert(existsSync(projects[0].database)&&existsSync(two))
     assert.deepEqual(json(join(env.CODEX_HOME,'hooks.json')).hooks,events)
     console.log('GUI first use PASS, pause/resume, cancellation and scoped removal verified')
   }finally{
     if(existsSync(ptr))writeFileSync(join(local,'DART/Manager/state/stop'),'stop')
   }
   return
 }
 await init.click()
 await panel.getByRole('button',{name:'Confirm',exact:true}).click()
 await page.getByText('Project setup',{exact:true}).first().waitFor({timeout:260000})
 await button('Plugins').click()
 await sleep(650)
 if(!await page.locator('.dart-view').count())await page.getByText(/DART · Tasks|DART 任务与恢复/).first().click()
 await button('Runtime').click()
 await button('Stop services').click()
 await button('Confirm').click()
 const stopped=join(local,'DART/Manager/state/heartbeat.json')
 for(let i=0;i<60&&json(stopped).stage!=='stopped';i++)await sleep(1000)
 assert.equal(json(stopped).stage,'stopped')
 await panel.getByText('Verify installation',{exact:true}).waitFor({timeout:90000})
 assert(json(ptr).active.startsWith(json(join(app,'package.json')).dartRuntime+'-'))
 await button('Verify installation').click()
 await panel.getByText(/Python .*Temporal SDK/).waitFor({timeout:60000})
 console.log('runtime OK',json(ptr))
 await panel.getByText('Health & next steps',{exact:true}).waitFor({timeout:10000})
 if(scenario==='fresh'){
  const hb=join(local,'DART/Manager/state/heartbeat.json')
  assert.equal(json(hb).stage,'stopped')
  writeFileSync(hb,JSON.stringify({stage:'failed',error:'TEMPORAL_SDK',detail:'TypeError register_namespace',time:1}))
  await panel.getByRole('button',{name:'Refresh',exact:true}).click()
  await panel.getByText(/TypeError register_namespace/).first().waitFor({timeout:10000})
  await page.screenshot({path:join(root,'health-failure.png')})
  writeFileSync(hb,JSON.stringify({stage:'stopped',time:Date.now()/1000}))
  await panel.getByRole('button',{name:'Refresh',exact:true}).click()
  await panel.getByText(/TypeError register_namespace/).first().waitFor({state:'hidden',timeout:10000})
 }
 if(upgrade){
  assert(json(ptr).previous.startsWith('0.1.0-'))
  await button('Setup').click()
  await button('Roll back').click()
  await button('Confirm').click()
  await panel.getByText(/Active runtime 0.1.0-/).waitFor({timeout:60000})
  assert(json(ptr).active.startsWith('0.1.0-'))
  assert.equal(readFileSync(join(local,'DART/Manager/state/retain.txt'),'utf8'),'preserve')
 }
 await page.screenshot({path:join(root,'installed.png')})
 if(!upgrade){
  await button('Setup').click()
  await button('中文').click()
  await page.screenshot({path:join(root,'zh.png')})
  await panel.getByText('停用运行时',{exact:true}).click()
  await button('确认').click()
  await panel.getByText('运行时尚未安装',{exact:true}).waitFor({timeout:45000})
  assert.equal(json(ptr).active,null)
  assert(json(ptr).previous.startsWith(json(join(app,'package.json')).dartRuntime+'-'))
 }
})
if(scenario==='reuse'||legacy){
 const before=json(cfg)
 const beforeRemoval=readFileSync(patch,'utf8')
 // First-run DSH wraps quoted YAML paths and records its own welcome notice.
 assert(beforeRemoval.replace(/\\\r?\n +/g,'').startsWith(text))
 const ids=['dsh-subagent-bridge','dsh-codex-quota-handoff']
 const original=ids.map(id=>json(join(profile,'node_modules',id,'package.json')))
 manage('remove','dsh-dart-manager')
 assert.equal(readFileSync(patch,'utf8'),beforeRemoval)
 assert(!existsSync(app))
 if(legacy){
   assert(beforeRemoval.includes('.legacy-handoff'))
   assert(json(ptr).previous.startsWith(json(join(app,'package.json')).dartRuntime+'-'))
 }
 for(const [i,id] of ids.entries()){
  assert.equal(json(cfg).dependencies[id],before.dependencies[id])
  assert.deepEqual(json(join(profile,'node_modules',id,'package.json')),original[i])
 }
 console.log('standalone packages and patch retained')
 const updated=json(cfg)
 updated.dsh.profile.bundles=updated.dsh.profile.bundles.filter(n=>n!=='dsh-dart-manager')
 writeFileSync(cfg,JSON.stringify(updated))
 await run(async (page,button)=>{
   await button('Collaboration').waitFor()
   assert.equal(await button('Collaboration').count(),1)
   if(!dormant)await page.getByText('Codex Advisor',{exact:true}).waitFor()
   assert.equal(await page.getByText('Codex Advisor',{exact:true}).count(),dormant?0:1)
   const ep=json(endpoint)
   assert.equal(ep.port,port)
   const res=await fetch('http://127.0.0.1:'+port+'/mcp',{method:'POST',redirect:'error',headers:{'content-type':'application/json',authorization:'Bearer '+ep.token},body:JSON.stringify({id:1,jsonrpc:'2.0',method:'initialize',params:{protocolVersion:'2025-06-18',capabilities:{},clientInfo:{name:'preservation',version:'1'}}})})
   assert.equal((await res.json()).result.serverInfo.buildId,'e0933ceb0d7d')
   console.log('Standalone Bridge handshake after restart, external Advisor active:',!dormant)
 })
}
console.log('PASS',scenario)
