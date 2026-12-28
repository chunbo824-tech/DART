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
const b=await call('bind',{root:project})
const p=await call('preview')
assert.equal((await call('enable',{token:p.token})).matches,true)
try{
 await call('start')
 const first=await until('worker')
 const task=await call('begin',{id:b.id,task:'Review',session:'isolated'})
 const hook=spawnSync(join(folder,'python/python.exe'),['-B',join(folder,'receiver.py')],{
  cwd:project,windowsHide:true,input:JSON.stringify({cwd:project,hook_event_name:'UserPromptSubmit',session_id:'isolated',prompt:'Local test'})})
 assert.equal(hook.status,0)
 await wait(13000)
 const result=await call('inspect',{id:b.id})
 assert(result.cursor.seq>task.cursor.seq)
 assert.deepEqual((await call('overview')).service.errors,[])
 console.log('auto ingest',task.cursor.seq,result.cursor.seq)
 await call('stop')
 await until('stopped')
 await call('start')
 await until('worker',first.pid)
 await wait(7000)
 assert.deepEqual((await call('overview')).service.errors,[])
 await writeFile(join(project,'progress.md'),'Isolated local smoke')
 const end=await call('candidate',{id:b.id,run:result.active.run})
 assert.equal(end.checkpoint,'valid')
 assert.equal(end.tasks[0].status,'verifying')
 console.log('PASS',end.cursor.seq,end.checkpoint,end.tasks[0].status)
}finally{
 await call('stop')
 await until('stopped')
}
