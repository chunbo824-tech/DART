import {createHash,createPublicKey,verify,randomUUID} from 'node:crypto'
import {inflateSync} from 'node:zlib'
import {existsSync,readFileSync} from 'node:fs'
import {readFile,writeFile,open,mkdir,rename,lstat,statfs,realpath,unlink,rm} from 'node:fs/promises'
import {join,resolve,isAbsolute,dirname,relative,basename} from 'node:path'
import {fileURLToPath} from 'node:url'
import {spawn} from 'node:child_process'
import {homedir} from 'node:os'
import {openWorkspace} from './desktop.js'

const local=process.env.LOCALAPPDATA || join(homedir(),'AppData','Local')
export const root=join(local,'DART','Manager')
const versions=join(root,'versions')
const pointer=join(root,'current.json')
const dir=dirname(fileURLToPath(import.meta.url))
const signed=readFileSync(join(dir,'release.json'))
const sig=readFileSync(join(dir,'release.sig'),'utf8').trim()
const key=createPublicKey({key:JSON.parse(readFileSync(join(dir,'public.json'))),format:'jwk'})
function requireOk(ok,code){if(!ok)throw Error(code)}
function signCheck(bytes,signature){
  requireOk(key.asymmetricKeyType==='ed25519'&&verify(null,bytes,key,Buffer.from(signature,'base64')),'SIGNATURE')
  const m=JSON.parse(bytes)
  requireOk(m.format===1&&m.platform==='win32-x64'&&/^\d+\.\d+\.\d+$/.test(m.version)
    &&m.name==='dart-'+m.version+'-win32-x64.dartpack'&&/^[a-f0-9]{64}$/.test(m.sha256)
    &&m.bytes>0&&m.bytes<512*1024*1024&&m.expandedBytes<2**31,'MANIFEST')
  return m
}
export const manifest=signCheck(signed,sig)
function sha(data){return createHash('sha256').update(data).digest('hex')}
const label=m=>m.version+'-'+m.sha256.slice(0,16)
async function optional(path){
  try{return JSON.parse(await readFile(path,'utf8'))}catch(e){if(e.code==='ENOENT')return null;throw e}
}
// Windows may hold a newly written directory during indexing or scanning.
export async function publishStage(tmp,dest,signal,move=rename){
  const delays=[100,200,400,800,1200,1800,2500]
  for(let attempt=0;;attempt++){
    signal.throwIfAborted()
    try{return await move(tmp,dest)}
    catch(e){
      if(!['EPERM','EBUSY','EACCES'].includes(e.code)||attempt>=delays.length)throw e
      await new Promise(ok=>setTimeout(ok,delays[attempt]))
    }
  }
}
async function atomic(path,obj){
  const tmp=path+'.tmp-'+randomUUID()
  const f=await open(tmp,'wx')
  try{await f.writeFile(JSON.stringify(obj));await f.sync()}finally{await f.close()}
  await rename(tmp,path)
}
async function plain(path,directory){
  const st=await lstat(path)
  requireOk((directory?st.isDirectory():st.isFile()&&st.nlink===1)&&!st.isSymbolicLink()&&
    relative(resolve(path),await realpath(path))==='','UNSAFE_PATH')
  return st
}
async function init(){
  requireOk(process.platform==='win32'&&process.arch==='x64'&&/^[A-Za-z]:[\\/]/.test(local),'WINDOWS_X64')
  for(const path of [dirname(root),root,versions,join(root,'state'),join(root,'config'),join(root,'cache')]){
    await mkdir(path,{recursive:true})
    await plain(path,true)
  }
}
async function unpack(bytes,out,m,signal,checkOnly=false){
  requireOk(bytes.length===m.bytes&&sha(bytes)===m.sha256&&bytes.subarray(0,8).toString()==='DARTPK01','DIGEST')
  let offset=8,total=0
  const names=new Set()
  while(offset<bytes.length){
    signal?.throwIfAborted()
    const n=bytes.readUInt16LE(offset),size=bytes.readUInt32LE(offset+2),stored=bytes.readUInt32LE(offset+6)
    offset+=10
    requireOk(n>0&&offset+n+stored<=bytes.length&&size<=256*1024*1024,'ARCHIVE')
    const path=new TextDecoder('utf8',{fatal:true}).decode(bytes.subarray(offset,offset+n))
    const parts=path.split('/')
    requireOk(parts.every(p=>p&&!/[<>:"\\|?*\x00-\x1f]|[. ]$/.test(p)&&!/^(con|prn|aux|nul|com\d|lpt\d)(\.|$)/i.test(p))
      && !names.has(path.toLowerCase()),'ARCHIVE_PATH')
    names.add(path.toLowerCase())
    offset+=n
    total+=size
    requireOk(total<=m.expandedBytes,'SIZE')
    const data=inflateSync(bytes.subarray(offset,offset+stored),{maxOutputLength:Math.max(1,size)})
    requireOk(data.length===size,'SIZE')
    const target=join(out,...parts)
    if(checkOnly){
      await plain(target,false)
      requireOk(sha(await readFile(target))===sha(data),'LOCAL_CHANGE')
    }else{
      await mkdir(dirname(target),{recursive:true})
      await writeFile(target,data,{flag:'wx'})
    }
    offset+=stored
  }
  requireOk(names.size===m.files&&total===m.expandedBytes,'INCOMPLETE')
}
const payload=join(dir,'payload',manifest.name)
async function acquire(offline,signal){
  const target=join(root,'cache',manifest.name)
  try{
    if((await plain(target,false)).size===manifest.bytes){
      const data=await readFile(target)
      if(sha(data)===manifest.sha256)return data
    }
  }catch(e){if(e.code!=='ENOENT')throw e}
  let data
  if(!offline&&existsSync(payload)){
    data=await readFile(payload,{signal})
  }else if(offline){
    requireOk(/^[a-z]:[\\/]/i.test(offline)&&basename(offline)===manifest.name,'FILE')
    requireOk((await plain(offline,false)).size===manifest.bytes,'SIZE')
    data=await readFile(offline)
  }else{
    const url='https://github.com/chunbo824-tech/DART/releases/download/v'+manifest.version+'/'+manifest.name
    const response=await fetch(url,{signal:AbortSignal.any([signal,AbortSignal.timeout(600000)])})
    requireOk(response.ok&&new URL(response.url).protocol==='https:','DOWNLOAD')
    data=Buffer.alloc(manifest.bytes)
    let pos=0
    for await(const chunk of response.body){
      requireOk(pos+chunk.length<=data.length,'SIZE')
      data.set(chunk,pos)
      pos+=chunk.length
    }
    requireOk(pos===manifest.bytes,'SIZE')
  }
  requireOk(sha(data)===manifest.sha256,'DIGEST')
  const tmp=target+'.'+randomUUID()
  await writeFile(tmp,data,{flag:'wx'})
  await rename(tmp,target)
  return data
}
function cleanEnv(){
  return Object.fromEntries(Object.entries(process.env).filter(([k])=>/^(systemroot|windir|comspec|temp|tmp|localappdata|appdata|userprofile|username|userdomain|homedrive|homepath|programdata|programfiles|pathext|path|codex_home)$/i.test(k)))
}
function launch(folder,args,detach=false){
  const python=join(folder,'python','python.exe')
  return spawn(python,['-B','-X','utf8',...args],{cwd:folder,windowsHide:true,env:cleanEnv(),
    stdio:detach?'ignore':['pipe','pipe','ignore'],detached:detach})
}
// Only wait when acquisition explicitly failed. A timeout, lost response, or
// unknown result must never cause a command to be sent again.
async function acquireWithWait(attempt,code){
  for(const delay of [0,180,400,800,1400]){
    if(delay)await new Promise(resolve=>setTimeout(resolve,delay))
    try{return await attempt()}
    catch(e){if(e.code!==code)throw e}
  }
  throw Error(code==='EEXIST'?'INSTALL_LOCK':'CONTROL_BUSY')
}
function request(folder,args){
  return readControlReply(basename(folder),args,()=>control(folder,args))
}
export async function readControlReply(build,args,invoke){
  // In this signed control.py, candidate can only return BUSY before
  // acquiring the control lock. A run ID also prevents a stale submission.
  const wait=args.action==='status'||args.action==='inspect'||
    (args.action==='candidate'&&args.run&&build===label(manifest))
  return acquireWithWait(async()=>{
    const obj=await invoke()
    if(obj.error==='BUSY'&&wait&&!('result' in obj))
      throw Object.assign(Error('CONTROL_BUSY'),{code:'DART_CONTROL_LOCK'})
    if(obj.error)throw Error(obj.error)
    return obj.result
  },'DART_CONTROL_LOCK')
}
async function control(folder,args){
  const p=launch(folder,[join(folder,'control.py')])
  const timer=setTimeout(()=>p.kill(),120000)
  try{
    const output=await new Promise((done,fail)=>{
      let size=0,chunks=[]
      p.on('error',fail)
      p.stdout.on('data',c=>{size+=c.length;if(size>2097152)p.kill();else chunks.push(c)})
      p.on('close',code=>code===0?done(Buffer.concat(chunks)):fail(Error('RUNTIME')))
      p.stdin.on('error',()=>{})
      p.stdin.end(JSON.stringify(args))
    })
    return JSON.parse(output)
  }finally{clearTimeout(timer)}
}
const serviceState=async()=>await optional(join(root,'state','heartbeat.json'))
async function descriptor(id){
  requireOk(typeof id==='string'&&/^\d+\.\d+\.\d+-[a-f0-9]{16}$/.test(id),'VERSION')
  const folder=join(versions,id)
  await plain(folder,true)
  const rec=await optional(join(folder,'release-proof.json'))
  const m=signCheck(Buffer.from(rec.manifest,'base64'),rec.sig)
  requireOk(label(m)===id,'VERSION')
  return {folder,m}
}
async function verifyTree(id){
  const {folder,m}=await descriptor(id)
  await unpack(await readFile(join(root,'cache',m.name)),folder,m,null,true)
  return folder
}
const intentFile=join(root,'state','service-intent.json')
export function absentWorker(hb){
  if(!hb||['stopped','failed'].includes(hb.stage))return true
  if(!Number.isInteger(hb.pid)||hb.pid<=0||!Number.isFinite(hb.time)||hb.time>Date.now()/1000+5)return false
  try{process.kill(hb.pid,0);return false}
  catch(e){return e.code==='ESRCH'}
}
async function startService(folder,id){
  const hb=await serviceState()
  requireOk(absentWorker(hb),'BUSY')
  await unlink(join(root,'state','stop')).catch(e=>{if(e.code!=='ENOENT')throw e})
  const p=launch(folder,[join(folder,'service.py')],true)
  await new Promise((ok,fail)=>{p.once('spawn',ok);p.once('error',fail)})
  p.unref()
  await atomic(intentFile,{enabled:true,id})
  return {requested:true}
}
// Rejoin only an installation the owner explicitly started. No task registration,
// OS login task or external supervisor. Re-check after taking the installation lock.
export async function restoreOnHostStart(){
  if(!existsSync(intentFile))return false
  return guard(async()=>{
    const intent=await optional(intentFile)
    const id=(await optional(pointer))?.active
    if(!intent?.enabled||id!==intent.id||id!==label(manifest)||existsSync(join(root,'state','stop')))return false
    const hb=await serviceState()
    if(hb?.stage==='stopped'||!absentWorker(hb))return false
    const folder=await verifyTree(id)
    await startService(folder,id)
    return true
  })
}
async function quiescent(folder){
  const s=await request(folder,{action:'status'})
  const heartbeat=await serviceState()
  requireOk(!s.projects.some(p=>p.active)&&!s.hook&&
    absentWorker(heartbeat),'BUSY')
}
async function guard(fn){
  await init()
  const path=join(root,'state','setup.lock')
  const file=await acquireWithWait(()=>open(path,'wx'),'EEXIST')
  try{
    await file.writeFile(JSON.stringify({pid:process.pid,time:Date.now()}))
    return await fn()
  }finally{await file.close();await unlink(path)}
}
let change=null
export async function perform(args){
  const op=args.action
  if(op==='cancel'){change?.abort();return {cancelRequested:Boolean(change)}}
  const cur=await optional(pointer)
  if(op==='overview'){
    const platform=process.platform+'-'+process.arch
    const info={target:root,embedded:existsSync(payload),version:manifest.version,targetRuntime:label(manifest),platform,bytes:manifest.bytes,
      codex:join(process.env.CODEX_HOME||join(homedir(),'.codex'),'hooks.json'),active:cur?.active,
      previous:cur?.previous,installing:!!change}
    if(cur?.active){
      const {folder}=await descriptor(cur.active)
      return {...info,...await request(folder,{action:'status'}),last:await serviceState(),
        binaries:Object.fromEntries(Object.entries({
          'DART Core':'dart_core/plan.schema.json',Python:'python/python.exe','Node.js':'node/node.exe',
          PostgreSQL:'pg/bin/postgres.exe',Temporal:'temporal/temporal-server.exe'
        }).map(([name,file])=>[name,existsSync(join(folder,file))]))}
    }
    return info
  }
  if(op==='install'||op==='rollback'||op==='uninstall')return guard(async()=>{
    const last=await optional(pointer)
    if(last?.active&&!(op==='install'&&last.active===label(manifest))){
      const {folder}=await descriptor(last.active)
      await quiescent(folder)
    }
    if(op==='uninstall'||op==='rollback')await atomic(intentFile,{enabled:false})
    if(op==='uninstall'){
      await atomic(pointer,{active:null,previous:last?.active??last?.previous})
      return {disabled:true}
    }
    if(op==='rollback'){
      requireOk(last?.previous,'NO_ROLLBACK')
      const path=await verifyTree(last.previous)
      await request(path,{action:'info'})
      await atomic(pointer,{active:last.previous,previous:last.active})
      return {restored:true}
    }
    const pending=join(root,'state','pending.json')
    const journal=await optional(pending)
    if(journal?.temp&&/^stage-[a-f0-9-]{36}$/.test(journal.temp)){
      const stale=join(versions,journal.temp)
      try{await plain(stale,true);await rm(stale,{recursive:true})}catch(e){if(e.code!=='ENOENT')throw e}
    }
    change=new AbortController()
    const {signal}=change
    try{
      const space=await statfs(root)
      requireOk(space.bavail*space.bsize>manifest.bytes+manifest.expandedBytes+134217728,'SPACE')
      const bytes=await acquire(args.offline,signal)
      const id=label(manifest), dest=join(versions,id)
      if(await optional(join(dest,'release-proof.json'))){
        await verifyTree(id)
      }else{
        const name='stage-'+randomUUID(), tmp=join(versions,name)
        await atomic(pending,{temp:name,id})
        await mkdir(tmp)
        await unpack(bytes,tmp,manifest,signal)
        await atomic(join(tmp,'release-proof.json'),{manifest:signed.toString('base64'),sig})
        signal.throwIfAborted()
        await publishStage(tmp,dest,signal)
      }
      const result=await request(dest,{action:'info'})
      signal.throwIfAborted()
      requireOk(result.version===manifest.version,'VERSION')
      await atomic(pointer,{active:id,previous:last?.active===id?last.previous:(last?.active||null)})
      await unlink(pending).catch(()=>{})
      return result
    }finally{change=null}
  })
  return guard(async()=>{
    const id=(await optional(pointer))?.active
    requireOk(id,'INSTALL_FIRST')
    const {folder}=await descriptor(id)
    if(op==='connect'){
      const project=await request(folder,{action:'inspect',id:args.id})
      requireOk(!project.readOnly&&!project.paused,'READ_ONLY')
      const preview=await request(folder,{action:'preview'})
      const result=preview.matches?preview:await request(folder,{action:'enable',token:preview.token})
      const desktop=args.launch===true?await openWorkspace(project.root):{launch:'off'}
      return {...result,projectRoot:project.root,desktop}
    }
    if(op==='verify'){
      await verifyTree(id)
      return request(folder,{action:'info'})
    }
    if(op==='start')return startService(folder,id)
    if(op==='stop'){
      await atomic(intentFile,{enabled:false})
      await writeFile(join(root,'state','stop'),'stop')
      return {requested:true}
    }
    if(op==='diagnostic'){
      const s=await request(folder,{action:'status'})
      const path=join(root,'state','diagnostic.json')
      await atomic(path,{version:id,platform:process.platform,arch:process.arch,
        projectCount:s.projects.length,hook:s.hook,stage:s.service.stage||'off',node:process.versions.node})
      return {path}
    }
    return request(folder,args)
  })
}
