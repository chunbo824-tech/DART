import assert from 'node:assert/strict'
import test from 'node:test'
import {readControlReply,manifest} from '../dsh/plugin/install.js'

const build=manifest.version+'-'+manifest.sha256.slice(0,16)
const submit={action:'candidate',run:'test-run'}

for(const request of [{action:'status'},{action:'inspect'},submit]){
  test(request.action+' waits for a known control lock',async()=>{
    let attempts=0
    const response=await readControlReply(build,request,async()=>
      ++attempts===1?{error:'BUSY'}:{result:'ok'})
    assert.equal(response,'ok')
    assert.equal(attempts,2)
  })
}
test('persistent lock ends in an actionable error',async()=>{
  let attempts=0
  await assert.rejects(readControlReply(build,submit,async()=>{
    attempts++
    return {error:'BUSY'}
  }),/CONTROL_BUSY/)
  assert.equal(attempts,5)
})
test('do not replay a decision, an unbound run, or an ambiguous outcome',async()=>{
  for(const [version,request,result] of [
    ['old',submit,{error:'BUSY'}],
    [build,{action:'candidate'},{error:'BUSY'}],
    [build,{action:'review'},{error:'BUSY'}],
    [build,{action:'remove'},{error:'BUSY'}],
    [build,submit,{error:'BUSY',result:{}}],
    [build,submit,{error:'STALE_ATTEMPT'}],
    [build,submit,new Error('RUNTIME')],
    [build,submit,new SyntaxError('invalid JSON')]
  ]){
    let attempts=0
    await assert.rejects(readControlReply(version,request,async()=>{
      attempts++
      if(result instanceof Error)throw result
      return result
    }))
    assert.equal(attempts,1)
  }
})
