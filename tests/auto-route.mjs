import assert from 'node:assert/strict'
import {mkdtemp, mkdir,writeFile} from 'node:fs/promises'
import {join,resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
import {setTimeout as wait} from 'node:timers/promises'
import {spawnSync} from 'node:child_process'
// Windows x64. Argument 1 is a staged signed plugin with its embedded payload.
// Argument 2 is the parent for a new disposable local sandbox.
const base=await mkdtemp(join(resolve(process.argv[3]),'调度-'))
process.env.LOCALAPPDATA=join(base,'Local')
process.env.CODEX_HOME=join(base,'codex')
const project=join(base,'隔离项目')
for(const d of [process.env.LOCALAPPDATA,process.env.CODEX_HOME,project])await mkdir(d)
const {perform,root}=await import(pathToFileURL(resolve(process.argv[2],'install.js')))
assert.equal(root,join(base,'Local','DART','Manager'))
const call=(action,args={})=>perform({action,...args})
async function until(stage,oldPid){
 for(let i=0;i<100;i++){
  const s=(await call('overview')).service
  if(s.pid!==oldPid&&s.stage==='failed')throw Error(JSON.stringify(s))
  if(s.pid!==oldPid&&s.stage===stage){console.log(stage,s.pid);return s}
  await wait(1500)
 }
 throw Error('Timeout '+stage)
}
console.log(base)
console.log(await call('install'))
const folder=join(root,'versions',(await call('overview')).active)
const b=await call('bind',{root:project,auto:true})
const other=join(base,'第二个项目')
await mkdir(other)
const b2=await call('bind',{root:other,auto:true})
async function event(cwd,session_id,hook_event_name,actual=cwd){
 const proc=spawnSync(join(folder,'python/python.exe'),['-B',join(folder,'receiver.py')],{
  cwd:actual,windowsHide:true,input:JSON.stringify({cwd,hook_event_name,session_id,tool_name:'shell',prompt:'never stored'})})
 assert.equal(proc.status,0)
}
const status=id=>call('inspect',{id})
const p=await call('preview')
assert.equal((await call('enable',{token:p.token})).matches,true)
try{
 await call('start')
 const first=await until('worker')
 await event(project,'a','UserPromptSubmit')
 await event(other,'b','UserPromptSubmit')
 await event(project,'a','PostToolUse',other)
 await wait(9000)
 const task=await status(b.id)
 assert.equal(task.active,null)
 assert.equal(task.sessions.a.state,'observing')
 for(const [cwd,sid] of [[project,'a'],[other,'b'],[project,'c']]){
  await event(cwd,sid,'UserPromptSubmit')
  await event(cwd,sid,'PostToolUse')
 }
 await wait(15000)
 const result=await status(b.id),second=await status(b2.id)
 assert.equal(result.active.session,'a')
 assert.equal(second.active.session,'b')
 assert.equal(result.sessions.c.state,'queued')
 assert.equal(result.observations,3)
 assert.equal(second.observations,3)
 assert.notEqual(result.active.run,second.active.run)
 console.log('route PASS',result.sessions)
 assert(result.cursor.seq>task.cursor.seq)
 assert.deepEqual((await call('overview')).service.errors,[])
 console.log('auto ingest',task.cursor.seq,result.cursor.seq)
 await call('stop')
 await until('stopped')
 await call('start')
 await until('worker',first.pid)
 await wait(7000)
 assert.deepEqual((await call('overview')).service.errors,[])
 assert.equal((await status(b.id)).active.run,result.active.run)
 await writeFile(join(project,'progress.md'),'Isolated local smoke')
 const end=await call('candidate',{id:b.id,run:result.active.run})
 assert.equal(end.checkpoint,'valid')
 assert.equal(end.tasks[0].status,'verifying')
 await call('review',{id:b.id,decision:'approve',candidateId:end.review.candidateId,task:'Review',reason:'isolated fixture'})
 await wait(14000)
 console.log((await status(b.id)).sessions,(await call('overview')).service.errors)
 assert.equal((await status(b.id)).active.session,'c')
 console.log('PASS',end.cursor.seq,end.checkpoint,end.tasks[0].status)
}finally{
 await call('stop')
 await until('stopped')
}
