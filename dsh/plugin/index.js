import {readFileSync as readPanelFile} from 'node:fs'
import {createHash as panelHash} from 'node:crypto'
const panelBuild='dart-r7'
function diskBuild(){
  try{
    const hash=panelHash('sha256')
    for(const file of ['index.js','client.js','install.js','desktop.js','package.json'])
      hash.update(readPanelFile(new URL(file,import.meta.url)))
    return hash.digest('hex')
  }catch{return null}
}
const loadedBuild=diskBuild()
export function panelMatches(build){
  return build===panelBuild && !!loadedBuild && loadedBuild===diskBuild()
}
import {inspect} from './companions.js'
import { perform, restoreOnHostStart } from './install.js'
export const name='dart-manager'
export const inject=['connection','connection.authentication']
const verbs=new Set(['companions','overview','install','rollback','uninstall','cancel','start','stop','verify',
  'pause','delete','connect','diagnostic','bind','inspect','preview','enable','remove','begin','sync','resume','backup','detach','candidate','expire','review'])
const read=new Set(['overview','companions','inspect','preview','verify','cancel'])
const reply=(data,status=200)=>Response.json(data,{status,headers:{'cache-control':'no-store','x-content-type-options':'nosniff'}})
const STALE_HEARTBEAT_MS=30000
const record=value=>value&&typeof value==='object'&&!Array.isArray(value)?value:null
const phrase=value=>typeof value==='string'?value:''
const nonempty=value=>typeof value==='string'&&value.trim().length>0
const snapshotOf=value=>{
  const snapshot=record(value)
  return snapshot?{...snapshot,review:record(snapshot.review)||null}:value
}
function reviewInput(args){
  if(!nonempty(args.id)||!nonempty(args.task)||!nonempty(args.candidateId))throw Error('REVIEW_FIELDS')
  if(!['approve','reject'].includes(args.decision))throw Error('REVIEW_DECISION')
  if(!nonempty(args.reason))throw Error('REVIEW_REASON_REQUIRED')
  return {action:'review',id:args.id.trim(),task:args.task.trim(),candidateId:args.candidateId.trim(),
    decision:args.decision,reason:args.reason.trim()}
}
function readService(service,last){
  const a=record(service),b=record(last)
  const raw=a&&Object.keys(a).length?a:b&&Object.keys(b).length?b:null
  if(!raw)return {present:false,stage:'',pid:null,time:null,error:'',detail:'',stale:false}
  const time=Number(raw.time),pid=Number(raw.pid)
  return {present:true,stage:phrase(raw.stage).slice(0,80),pid:Number.isInteger(pid)&&pid>0?pid:null,
    time:Number.isFinite(time)&&time>0?time:null,error:phrase(raw.error).slice(0,160),
    errors:Array.isArray(raw.errors)?raw.errors.filter(x=>typeof x==='string'&&/^[A-Za-z_]{1,60}$/.test(x)).slice(0,8):[],
    detail:phrase(raw.detail).slice(0,1000),
    stale:!['stopped','failed'].includes(raw.stage)&&(raw.stale===true||(Number.isFinite(time)&&time>0&&Date.now()-time*1000>STALE_HEARTBEAT_MS))}
}
export function healthOf(info){
  const installed=!!info.active
  const svc=readService(info.service,info.last)
  const state=!installed?'unavailable':(svc.error||['failed','error'].includes(svc.stage))?'failed':
    (!svc.time&&!svc.pid&&!svc.stage&&!svc.stale)?'stopped':svc.stale?'stale':svc.stage==='worker'?(svc.errors.length?'degraded':'running'):
    svc.stage==='stopped'?'stopped':['health_retry','reconnecting','recovered'].includes(svc.stage)?'recovering':'starting'
  const missing=Object.entries(record(info.binaries)||{}).filter(([,ok])=>!ok).map(([name])=>name)
  const projects=Array.isArray(info.projects)?info.projects:[]
  return {
    checkedAt:new Date().toISOString(),
    runtime:{state:!info.platform?'checking':!installed?'missing':missing.length?'incomplete':'installed',
      version:info.active||null,missing},
    service:{...svc,state},
    projects:{state:!installed?'unavailable':Array.isArray(info.projects)?'ready':'unknown',
      count:projects.length,active:projects.filter(p=>!!record(p)?.active).length},
    hook:{state:!installed?'unavailable':info.hook===true?'configured':info.hook===false?'not_configured':'unknown'}
  }
}
export function apply(ctx){
  if(typeof ctx.get==='function'){
    restoreOnHostStart().catch(()=>console.warn('DART: scheduler recovery unavailable. Check Runtime.'))
  }
  ctx.effect(()=>ctx.connection.fetch.register({
    path:'/api/dart-manager',methods:['POST'],requestBody:'buffered',
    async fetch(request){
      const {headers,method,url,signal}=request
      const site=headers.get('sec-fetch-site'),origin=headers.get('origin'),host=headers.get('host')
      if(headers.get('x-dart-panel')!=='1'||method!=='POST'||site==='cross-site'||
          !/^(localhost|127\.0\.0\.1|\[::1\])(:\d+)?$/i.test(host||'')||
          (origin&&origin!=='http://'+host&&origin!=='https://'+host&&origin!=='dsh-app://app'))
        return reply({error:'LOCAL_ONLY'},403)
      try{
        const owner=ctx.connection.admit({headers,method,url,signal})?.peer
        if(owner?.principal?.kind!=='owner'||!owner.id)return reply({error:'OWNER_REQUIRED'},403)
        const raw=await request.text()
        if(raw.length>32768)return reply({error:'SIZE'},413)
        const args=JSON.parse(raw)
        const matches=panelMatches(headers.get('x-dart-build'))
        if(!matches && !['overview','companions','inspect','preview'].includes(args.action))
          return reply({error:'RESTART_DSH'},409)
        if(!verbs.has(args.action)||(!read.has(args.action)&&args.confirm!==true))
          return reply({error:'CONFIRM'},400)
        if(args.action==='companions')return reply({result:inspect(ctx)})
        if(args.action==='inspect')return reply({result:snapshotOf(await perform(args))})
        if(args.action==='review')return reply({result:snapshotOf(await perform(reviewInput(args)))})
        if(args.action==='overview'||args.action==='install'){
          const companions=inspect(ctx)
          if(args.action==='install'&&companions.some(c=>!c.ok))throw Error('COMPONENT_CONFLICT')
          const result=await perform(args)
          // Overview reports state only. It never enables hooks, starts services or changes companion switches.
          return reply({result:{...result,companions,...(args.action==='overview'?{health:healthOf(result),panelBuild,restartRequired:!matches}:{})}})
        }
        return reply({result:await perform(args)})
      }catch(err){
        const message=String(err?.message)
        return reply({error:/^[A-Za-z_0-9]{2,64}$/.test(message)?message:(err?.code||'REQUEST_FAILED')},400)
      }
    }
  }),'DART: owner-only installation and project control')
}
