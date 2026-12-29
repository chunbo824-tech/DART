import test from 'node:test'
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import {healthOf,panelMatches} from '../dsh/plugin/index.js'
const source=readFileSync(new URL('../dsh/plugin/client.js',import.meta.url),'utf8')
for(const [lang,button,yes,decision] of [['zh','批准','确认','approve'],['en','Reject','Confirm','reject']]){
 test('manual decision '+lang, async()=>{
  const info={panelBuild:'dart-r7',active:'test',platform:'win32-x64',projects:[],service:{stage:'worker',time:Date.now()/1000}}
  info.health=healthOf(info)
  const selected={id:'isolated',cursor:{seq:20},tasks:[],review:{task:'Review',candidateId:'cand_one',artifacts:[{path:'progress.md',sha256:'a'.repeat(64)}]}}
  const values=[lang,1,info,{},selected]
  let cursor,Panel
  const writes=[]
  const react={createElement:(type,props,...children)=>({type,props,children}),useEffect(){},useRef:current=>({current}),useState(init){
    const i=cursor++
    if(i>=values.length)values[i]=init
    return [values[i],v=>values[i]=v]
  }}
  const ctx={slots:{inject:(k,f)=>f(),register:(spec,component)=>{if(spec.id==='dart-manager')Panel=component}}}
  const window={__ModuleLoader__:{load:m=>m.factory(()=>react).apply(ctx)}}
  const fetch=async(_,opts)=>{
    const req=JSON.parse(opts.body)
    if(req.action==='review')writes.push(req)
    return {ok:true,json:async()=>({result:req.action==='overview'?info:{...selected,review:{...selected.review,decision,reason:req.reason}}})}
  }
  vm.runInNewContext(source,{window,fetch})
  function nodes(){
    cursor=0
    const all=[]
    function visit(x){if(Array.isArray(x))x.forEach(visit);else if(x?.children){all.push(x);visit(x.children)}}
    visit(Panel({}))
    return all
  }
  const find=name=>nodes().find(n=>n.type==='button'&&n.children[0]===name)
  assert(find(button).props.disabled)
  nodes().find(n=>n.type==='textarea').props.onChange({target:{value:' checked '}})
  assert(!find(button).props.disabled)
  find(button).props.onClick()
  assert.equal(writes.length,0)
  assert(JSON.stringify(nodes()).includes('cand_one'))
  const calls=[]
  nodes().find(n=>n.props?.role==='alertdialog').props.ref({scrollIntoView:()=>calls.push('scroll'),focus:()=>calls.push('focus')})
  assert.deepEqual(calls,['scroll','focus'])
  info.panelBuild='old'
  await find(yes).props.onClick()
  assert.equal(writes.length,0)
  assert(JSON.stringify(nodes()).includes('RESTART_DSH'))
  info.panelBuild='dart-r7'
  find(button).props.onClick()
  await find(yes).props.onClick()
  assert.deepEqual(writes,[{action:'review',id:'isolated',task:'Review',candidateId:'cand_one',decision,reason:'checked',confirm:true}])
  assert(!find(button))
 })
}
test('recovery is visible',()=>{
 for(const stage of ['health_retry','reconnecting','recovered'])
   assert.equal(healthOf({active:'test',service:{stage}}).service.state,'recovering')
})

test('backend rejects stale or missing UI build',()=>{
 assert.equal(panelMatches(null),false)
 assert.equal(panelMatches('old'),false)
 assert.equal(panelMatches('dart-r7'),true)
})

test('owner endpoint checks build before writing and preserves confirmation',async()=>{
 const {apply}=await import('../dsh/plugin/index.js')
 let endpoint
 apply({effect:fn=>fn(),connection:{admit:()=>({peer:{id:'test',principal:{kind:'owner'}}}),fetch:{register:r=>{endpoint=r}}}})
 for(const [build,confirm,expected] of [['old',true,'RESTART_DSH'],['dart-r7',false,'CONFIRM'],['dart-r7',true,'REVIEW_FIELDS']]){
  const response=await endpoint.fetch(new Request('http://localhost/api/dart-manager',{
   method:'POST',headers:{host:'localhost','x-dart-panel':'1','x-dart-build':build},
   body:JSON.stringify({action:'review',confirm})
  }))
  assert.equal((await response.json()).error,expected)
 }
})
