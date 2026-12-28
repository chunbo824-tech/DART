import test from 'node:test'
import assert from 'node:assert/strict'
import {healthOf} from '../dsh/plugin/index.js'

const now=Date.now()/1000
const info={active:'test',platform:'win32-x64',projects:[],hook:false}
for(const [expected,service] of [
  ['stopped',{}],['stopped',{stage:'stopped',time:1,stale:true}],
  ['failed',{stage:'failed',error:'NAMESPACE',time:1}],
  ['starting',{stage:'namespace',time:now}],['running',{stage:'worker',time:now}],
  ['degraded',{stage:'worker',time:now,errors:['RPCError']}],
  ['stale',{stage:'worker',time:1}]
]) test('heartbeat '+expected+' '+(service.stage||'empty'),()=>{
  assert.equal(healthOf({...info,service}).service.state,expected)
})
test('retain old failures without claiming project or Hook readiness',()=>{
  const h=healthOf({...info,last:{stage:'failed',time:1,detail:'TypeError'},binaries:{Temporal:false}})
  assert.equal(h.service.detail,'TypeError')
  assert.equal(h.service.state,'failed')
  assert.equal(h.runtime.state,'incomplete')
  assert.equal(h.projects.count,0)
  assert.equal(h.hook.state,'not_configured')
})
