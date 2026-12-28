import {readFile, mkdir, mkdtemp, copyFile, rm} from 'node:fs/promises'
import {join, resolve} from 'node:path'
import {tmpdir} from 'node:os'
import {generateKeyPairSync, sign} from 'node:crypto'
import {stage} from '../packaging/stage.mjs'
const root = await mkdtemp(join(tmpdir(),'DART 候选 '))
try {
 const dir = resolve(process.argv[2])
 const inventory=JSON.parse(await readFile(new URL('../packaging/candidate.json',import.meta.url),'utf8'))
 const files=inventory.components.map(c=>({name:c.archive,size:c.bytes,sha256:c.sha256}))
 const source=join(root,'source')
 await mkdir(source)
 for(const f of files)await copyFile(join(dir,f.name.startsWith('dsh-subagent-bridge-')?'bridge-artifact':'',f.name),join(source,f.name))
 const {publicKey:key,privateKey}=generateKeyPairSync('ed25519')
 const manifest=Buffer.from(JSON.stringify({format:1,platform:'win32-x64',channel:'internal',version:inventory.release,files}))
 const opts={source,manifest,key,signature:sign(null,manifest,privateKey),expected:{channel:'internal',version:inventory.release,names:files.map(x=>x.name)}}
 const ids=[]
 for(const n of ['one','two']){
  const store=join(root,n)
  await mkdir(store)
  ids.push((await stage({...opts,store})).id)
 }
 if(ids[0]!==ids[1])throw Error('identity mismatch')
 console.log(JSON.stringify({testKey:true,ids,files:files.length,bytes:files.reduce((n,f)=>n+f.size,0)}))
}finally{await rm(root,{recursive:true,force:true})}
