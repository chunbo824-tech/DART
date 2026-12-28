import {test} from 'node:test'
import assert from 'node:assert/strict'
import {decide,definitions,mount} from '../dsh/plugin/companions.js'
import {publishStage} from '../dsh/plugin/install.js'

for(const [kind,spec] of Object.entries(definitions)){
  const row={...spec,name:spec.pkg,live:true}
  for(const [state,rows] of Object.entries({
    bundled:[],reused:[row],disabled:[{...row,disabled:true}],
    inactive:[{...row,live:false}],duplicate:[row,{...row,id:'another'}],
    collision:[{...row,name:'unknown'}],incompatible:[{...row,version:'0.0.1'}]
  }))test(kind+' '+state,()=>assert.equal(decide(kind,rows),state))
  test(kind+' external row never starts another provider',()=>{
    let calls=0
    const ctx={get:()=>({entries:()=>[{options:row,fiber:{},parent:{tree:{ctx:{}}}}]})}
    mount(ctx,kind,{apply(){calls++}},{})
    assert.equal(calls,0)
  })
}
test('bridge rejects a same-version release with another build',()=>{
 const spec=definitions.bridge
 assert.equal(decide('bridge',[{...spec,name:spec.pkg,build:'other',live:true}]),'incompatible')
})
test('standalone advisor prevents Quota from registering',()=>{
 assert.equal(decide('quota',[{id:'advisor',name:'dsh-codex-advisor'}]),'advisor')
})
test('Windows transient lock retries once after release',async()=>{
 let calls=0
 await publishStage('stage','dest',new AbortController().signal,async()=>{
  if(++calls===1)throw Object.assign(Error('locked'),{code:'EPERM'})
 })
 assert.equal(calls,2)
})
test('unrelated errors and aborted setup must not retry',async()=>{
 let calls=0
 const fail=async()=>{calls++;throw Object.assign(Error('disk'),{code:'ENOSPC'})}
 await assert.rejects(publishStage('stage','dest',new AbortController().signal,fail),/disk/)
 await assert.rejects(publishStage('stage','dest',AbortSignal.abort(),fail),{name:'AbortError'})
 assert.equal(calls,1)
})
