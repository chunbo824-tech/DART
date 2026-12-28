import {readFileSync} from 'node:fs'
import {homedir} from 'node:os'
import {join,isAbsolute} from 'node:path'

// Do not send credentials to a discovered endpoint. Only accept a receipt from this host.
function hasEndpoint(config){
  try{
    const file=config?.endpointFile || join(homedir(),'.dsh','bridge','endpoint.json')
    const path=file.replace(/^~[\\/]/,()=>homedir()+'/')
    if(!isAbsolute(path)||path.startsWith('\\\\'))return false
    const receipt=JSON.parse(readFileSync(path,'utf8'))
    return receipt.pid===process.pid&&receipt.port===Number(config?.port||47821)
  }catch{return false}
}
// A row owned by another bundle must never be patched, enabled or removed here.
export const definitions = {
  bridge: {id:'subagent-bridge', pkg:'dsh-subagent-bridge', version:'1.2.1', build:'e0933ceb0d7d'},
  quota: {id:'codex-quota-handoff', pkg:'dsh-codex-quota-handoff', version:'1.6.2'}
}
export function decide(kind, rows) {
  const spec=definitions[kind]
  const external=rows.filter(r=>r.id===spec.id || r.name===spec.pkg)
  if(kind==='quota' && rows.some(r=>r.name==='dsh-codex-advisor'||r.id==='codex-advisor'))
    return 'advisor'
  if(external.length>1)return 'duplicate'
  if(!external.length)return 'bundled'
  const r=external[0]
  if(r.name!==spec.pkg)return 'collision'
  if(r.disabled)return 'disabled'
  if(r.version!==spec.version || (spec.build && r.build!==spec.build))return 'incompatible'
  return r.live?'reused':'inactive'
}
function entries(ctx){
  const loader=ctx.get('loader')
  if(!loader?.entries)throw Error('LOADER_UNAVAILABLE')
  const rows=[]
  for(const entry of loader.entries()){
    const {name,id,disabled,config}=entry.options
    if(!name)continue
    const row={id,name,disabled:!!disabled||config?.enabled===false,live:!!entry.fiber}
    if([definitions.bridge.pkg,'dsh-dart-manager/bridge'].includes(name))row.config=config
    if(Object.values(definitions).some(x=>x.pkg===name)){
      try{
        const meta=ctx.get('pluginPackages')?.packageOf(name,entry.parent.tree.ctx.baseUrl)
        row.version=meta?.version
        row.build=meta?.manifest?.bridgeBuildId
      }catch{}
    }
    rows.push(row)
  }
  return rows
}
const started=new Map()
export function mount(ctx,kind,implementation,config){
  const state=decide(kind,entries(ctx))
  if(state!=='bundled'||config?.enabled===false)return
  if(started.has(kind))throw Error('DUPLICATE_DART_ROW')
  const dispose=implementation.apply(ctx,config)
  started.set(kind,true)
  ctx.effect(()=>()=>started.delete(kind),'DART companion ownership')
  return dispose
}
export function inspect(ctx){
  const rows=entries(ctx)
  return Object.entries(definitions).map(([kind,spec])=>{
    let state=decide(kind,rows)
    const own=rows.filter(r=>r.id==='dart-'+kind && r.name==='dsh-dart-manager/'+kind)
    if(own.length!==1 || own[0].disabled)state='disabled'
    else if(state==='bundled'&&!started.has(kind))state='inactive'
    else if(state!=='bundled'&&started.has(kind))state='duplicate'
    if(kind==='bridge'&&['bundled','reused'].includes(state)){
      const source=state==='bundled'?own[0]:rows.find(r=>r.name===spec.pkg)
      if(!hasEndpoint(source?.config))state='offline'
    }
    return {kind,version:spec.version,state,ok:['bundled','reused'].includes(state)}
  })
}
