import {inspect} from './companions.js'
import { perform } from './install.js'
export const name='dart-manager'
export const inject=['connection','connection.authentication']
const verbs=new Set(['companions','overview','install','rollback','uninstall','cancel','start','stop','verify',
  'diagnostic','bind','inspect','preview','enable','remove','begin','sync','resume','backup','detach','candidate','expire'])
const read=new Set(['overview','companions','inspect','preview','verify','cancel'])
const reply=(data,status=200)=>Response.json(data,{status,headers:{'cache-control':'no-store','x-content-type-options':'nosniff'}})
export function apply(ctx){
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
        if(!verbs.has(args.action)||(!read.has(args.action)&&args.confirm!==true))
          return reply({error:'CONFIRM'},400)
        if(args.action==='companions')return reply({result:inspect(ctx)})
        if(args.action==='overview'||args.action==='install'){
          const companions=inspect(ctx)
          if(args.action==='install'&&companions.some(c=>!c.ok))throw Error('COMPONENT_CONFLICT')
          return reply({result:{...await perform(args),companions}})
        }
        return reply({result:await perform(args)})
      }catch(err){
        const message=String(err?.message)
        return reply({error:/^[A-Za-z_0-9]{2,64}$/.test(message)?message:(err?.code||'REQUEST_FAILED')},400)
      }
    }
  }),'DART: owner-only installation and project control')
}
