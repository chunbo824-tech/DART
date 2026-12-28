// Windows-only acceptance harness. Uses an isolated real DSH web host and a disposable browser.
import {spawn,execFileSync} from 'node:child_process'
import {createServer} from 'node:net'
import {createRequire} from 'node:module'
import {join,resolve} from 'node:path'
import {tmpdir} from 'node:os'
import {mkdirSync,readFileSync,writeFileSync,existsSync,mkdtempSync,cpSync} from 'node:fs'
import assert from 'node:assert/strict'
const [outArg,pw,scenario='fresh']=process.argv.slice(2)
const out=resolve(outArg), release=join(out,'../release')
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
  page.on('response',async r=>{if(r.url().endsWith('/api/dart-manager'))console.log('DART',r.status(),(await r.text().catch(()=>'' )).slice(0,400))})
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
const candidate=join(out,'dsh-dart-manager-0.1.3.tgz')
const native=scenario==='native'
const upgrade=scenario==='upgrade'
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
 manage('add',candidate)
}
if(!native)assert.equal(json(join(app,'package.json')).version,'0.1.3')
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
   assert.equal(json(join(app,'package.json')).version,'0.1.3')
 }
 if(!await page.locator('.dart-view').count())await page.getByText(/DART · Tasks|DART 任务与恢复/).first().click()
 await sleep(1200)
 await page.getByText(/Bridge · 1.2.1/).first().waitFor({timeout:45000})
 await page.locator('.dart-view').first().waitFor()
 await page.screenshot({path:join(root,'settings.png')})
 const panel=page.locator('.dart-view').first(), init=panel.getByRole('button',{name:upgrade?'Upgrade or verify':'Initialize',exact:true})
 assert.match(await page.locator('body').innerText(),/3 total/)
 const ep=json(endpoint)
 assert.equal(ep.port,port)
 const handshake=await fetch('http://127.0.0.1:'+port+'/mcp',{method:'POST',redirect:'error',headers:{'content-type':'application/json',authorization:'Bearer '+ep.token},body:JSON.stringify({id:1,jsonrpc:'2.0',method:'initialize',params:{protocolVersion:'2025-06-18',capabilities:{},clientInfo:{name:'integration',version:'1'}}})})
 assert.equal((await handshake.json()).result.serverInfo.buildId,'e0933ceb0d7d')
 assert.equal(await button('Collaboration').count(),1)
 assert.equal(await page.getByText('Codex Advisor',{exact:true}).count(),1)
 const states=(await page.request.post(new URL('/api/dart-manager',page.url()).href,{headers:{'x-dart-panel':'1','x-dart-build':'dart-r4'},data:{action:'companions'}}))
 assert.equal(states.status(),200)
 const entries=(await states.json()).result
 console.log(entries)
 if(scenario==='conflict'){assert(await init.isDisabled());assert.equal(entries[0].state,'incompatible')
 const denied=await page.request.post(new URL('/api/dart-manager',page.url()).href,{headers:{'x-dart-panel':'1','x-dart-build':'dart-r4'},data:{action:'install',confirm:true}})
 assert.equal((await denied.json()).error,'COMPONENT_CONFLICT')
 assert(!existsSync(ptr));return}
 if(legacy)assert.deepEqual(entries.map(c=>c.state),['reused',dormant?'bundled':'reused'])
 if(scenario==='reuse'){assert.deepEqual(entries.map(c=>c.state),['reused','reused']);assert(await init.isEnabled());return}
 assert(entries.every(c=>c.ok))
 await init.click()
 await panel.getByRole('button',{name:'Confirm',exact:true}).click()
 await panel.getByText('Verify installation',{exact:true}).waitFor({timeout:90000})
 assert(json(ptr).active.startsWith(json(join(app,'package.json')).dartRuntime+'-'))
 await button('Verify installation').click()
 await panel.getByText(/Python .*Temporal SDK/).waitFor({timeout:60000})
 console.log('runtime OK',json(ptr))
 await panel.getByText('Health & next steps',{exact:true}).waitFor({timeout:10000})
 if(scenario==='fresh'){
  const hb=join(local,'DART/Manager/state/heartbeat.json')
  assert(!existsSync(hb))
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
