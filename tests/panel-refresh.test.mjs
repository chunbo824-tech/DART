import test from 'node:test'
import assert from 'node:assert/strict'
import {readFileSync} from 'node:fs'
import vm from 'node:vm'
import {healthOf} from '../dsh/plugin/index.js'

const source=readFileSync(new URL('../dsh/plugin/client.js',import.meta.url),'utf8')
const target='0.1.4-83e57d83e4f2d4c8'
function overview(extra={}){
  const data={panelBuild:'dart-r7',platform:'win32-x64',targetRuntime:target,active:target,projects:[],
    service:{stage:'worker',time:Date.now()/1000,pid:300},
    companions:['bridge','quota'].map(kind=>({kind,state:'bundled',ok:true})),...extra}
  return {...data,health:healthOf(data)}
}

// Drive the registered panel with the same read-only responses as the host.
function mount({lang='en',info=overview(),project=null,read=async()=>info}={}){
  const state=[lang,project?1:0,info,{},project]
  const refs=[],opened=[],calls=[]
  let i,Panel,poll
  const react={
    createElement:(type,props,...children)=>({type,props,children}),
    useState(initial){
      const key=i++
      if(!(key in state))state[key]=initial
      return [state[key],v=>{state[key]=typeof v==='function'?v(state[key]):v}]
    },
    useRef(value){return refs[i++]??={current:value}},
    useEffect(fn,deps){if(deps.includes(state[4])&&deps.length===4)fn()}
  }
  const ctx={layout:{selectPanel:k=>opened.push(k)},slots:{
    inject:(_,fn)=>fn(),register:({id},fn)=>{if(id==='dart-manager')Panel=fn}
  }}
  const window={dispatchEvent(){},__ModuleLoader__:{load:m=>m.factory(()=>react).apply(ctx)}}
  const fetch=async(_,opt)=>{
    const payload=JSON.parse(opt.body)
    calls.push(payload)
    return {ok:true,json:async()=>({result:await read(payload)})}
  }
  vm.runInNewContext(source,{window,fetch,Event:class{},sessionStorage:{setItem(){}},setInterval(fn){poll=fn}})
  const nodes=()=>{
    const result=[]
    function visit(n){if(Array.isArray(n))n.forEach(visit);else if(n?.children){result.push(n);visit(n.children)}}
    i=0
    visit(Panel({settings:!project}))
    return result
  }
  const button=name=>nodes().find(n=>n.type==='button'&&n.children[0]===name)
  return {nodes,button,calls,opened,tick:()=>{nodes();return poll()},text:()=>JSON.stringify(nodes())}
}

for(const [key,over] of Object.entries({
  'other version':{active:'0.1.3-old'},
  'same version other build':{active:'0.1.4-deadbeef12345678'},
  'missing binary':{binaries:{Temporal:false}},
  'worker stopped':{service:{stage:'stopped'}},
  'worker failed':{service:{stage:'failed',error:'SERVER_EXIT'}},
  'stale':{service:{stage:'worker',pid:12,time:1}},
  'no timestamp':{service:{stage:'worker',pid:12}},
  'degraded':{service:{stage:'worker',pid:12,time:Date.now()/1000,errors:['RPCError']}},
  'starting':{service:{stage:'namespace',time:Date.now()/1000}},
  'recovering':{service:{stage:'health_retry',time:Date.now()/1000}},
  'install in progress':{installing:true},
  'bridge offline':{companions:[{kind:'bridge',ok:false},{kind:'quota',ok:true}]},
  'restart required':{restartRequired:true}
})){
  test('settings hide project action when '+key,()=>{
    const ui=mount({info:overview(over)})
    assert(!ui.button('Open DART Projects'))
    assert.match(ui.text(),/Runtime not ready|Quit DSH/)
  })
}

test('stale old runtime guides upgrade, not project setup',()=>{
  const ui=mount({lang:'zh',info:overview({active:'0.1.3-old',service:{stage:'worker',time:1,pid:12}})})
  assert.match(ui.text(),/运行时需要升级/)
  assert.match(ui.text(),/心跳过期/)
  assert(!ui.button('前往 DART 项目管理'))
})
test('settings recheck a healthy snapshot before navigating',async()=>{
  let current=overview()
  const ui=mount({read:()=>current})
  current=overview({service:{stage:'stopped'}})
  await ui.button('Open DART Projects').props.onClick()
  assert.deepEqual(ui.opened,[])
  assert(!ui.button('Open DART Projects'))
  current=overview()
  await ui.button('Refresh').props.onClick()
  await ui.button('Open DART Projects').props.onClick()
  assert.deepEqual(ui.opened,['dsh-subagent-bridge'])
})
test('failed recheck hides obsolete guidance',async()=>{
  const ui=mount({read:()=>{throw Error('OFFLINE')}})
  await ui.button('Refresh').props.onClick()
  assert(!ui.button('Open DART Projects'))
  assert.match(ui.text(),/Unable to check current status/)
})

const project={id:'one',root:'D:/example',projectId:'example',cursor:{seq:14},observations:5,
  tasks:[],active:{task:'Review',run:'same',deadline:2000000000}}
const fresh={...project,cursor:{seq:22},observations:13}
const info=overview({projects:[project]})
test('manual and periodic reads update details without a run transition',async()=>{
  for(const background of [false,true]){
    const ui=mount({info,project,read:req=>req.action==='overview'?info:fresh})
    if(background)await ui.tick()
    else await ui.button('Refresh').props.onClick()
    assert.match(ui.text(),/example · #22/)
    assert.deepEqual(ui.calls,[{action:'overview'},{action:'inspect',id:project.id}])
  }
})
test('a superseded poll cannot overwrite a manual refresh',async()=>{
  const pending=Promise.withResolvers()
  let first=true
  const ui=mount({info,project,read:req=>{
    if(req.action==='overview')return info
    if(first){first=false;return pending.promise}
    return fresh
  }})
  const poll=ui.tick()
  await new Promise(resolve=>setImmediate(resolve))
  await ui.button('Refresh').props.onClick()
  pending.resolve(project);await poll
  assert.match(ui.text(),/example · #22/)
})
test('a confirmation blocks refresh and late reads',async()=>{
  const pending=Promise.withResolvers()
  const ui=mount({info,project,read:req=>req.action==='overview'?info:pending.promise})
  const poll=ui.tick()
  await new Promise(resolve=>setImmediate(resolve))
  ui.button('Submit candidate').props.onClick()
  assert(ui.button('Refresh').props.disabled)
  pending.resolve(fresh);await poll
  assert.match(ui.text(),/example · #14/)
  assert(ui.button('Confirm'))
})
test('removed binding cannot be refreshed into another ledger',async()=>{
  const ui=mount({info,project,read:()=>overview({projects:[{id:'other',projectId:'different'}]})})
  await ui.button('Refresh').props.onClick()
  assert.deepEqual(ui.calls,[{action:'overview'}])
  assert(!ui.text().includes('example · #14'))
  assert.match(ui.text(),/SELECT_PROJECT/)
})
