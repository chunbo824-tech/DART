import assert from 'node:assert/strict'
import {resolve,join} from 'node:path'
import {readFileSync,existsSync,mkdirSync,writeFileSync} from 'node:fs'
import {pathToFileURL} from 'node:url'
import {setTimeout as wait} from 'node:timers/promises'
const [pkg,tmp]=process.argv.slice(2).map(s=>resolve(s))
assert(tmp.endsWith('dart-v014-daily-1229\\test'))
process.env.LOCALAPPDATA=join(tmp,'Local')
process.env.CODEX_HOME=join(tmp,'codex')
mkdirSync(process.env.CODEX_HOME,{recursive:true})
const {root,restoreOnHostStart,perform}=await import(pathToFileURL(join(pkg,'install.js')))
assert.equal(root,join(tmp,'Local/DART/Manager'))
const hb=join(root,'state/heartbeat.json')
const read=()=>JSON.parse(readFileSync(hb))
const op=action=>perform({action})
const until=async stage=>{
 let prev
 for(let i=0;i<120;i++){
  const state=read()
  if(state.stage!==prev){console.log(state);prev=state.stage}
  if(prev==='failed')throw Error(state.error)
  if(prev===stage&&Date.now()/1000-state.time<20)return state
  await wait(1500)
 }
 throw Error('timeout '+stage)
}
assert(!await restoreOnHostStart())
assert(existsSync(join(root,'temporal/db/postmaster.pid')))
console.log('upgrade',await op('install'))
assert((await op('overview')).active.startsWith('0.1.4-'))
await op('verify')
try{
 await op('start')
 const first=await until('worker')
 assert.deepEqual(first.errors,[])
 assert(!await restoreOnHostStart())
 const incidents=JSON.parse(readFileSync(join(root,'state/service-incidents.json')))
 assert(incidents.some(x=>x.pid===first.pid&&x.detail==='PG_RECOVERY'))
 const flag=join(root,'state/stop')
 writeFileSync(flag,'stop')
 await until('stopped')
 const {unlinkSync}=await import('node:fs')
 if(existsSync(flag))unlinkSync(flag)
 writeFileSync(hb,JSON.stringify({...first,time:first.time-1800}))
 assert(await restoreOnHostStart())
 const next=await until('worker')
 assert.notEqual(first.pid,next.pid)
 assert.deepEqual(next.errors,[])
} finally{
 await op('stop')
 await until('stopped')
}
assert(!await restoreOnHostStart())
console.log('PASS stale process, upgrade, WAL recovery, healthy suppression, restore, stop')
