import test from 'node:test'
import assert from 'node:assert/strict'
import {generateKeyPairSync, sign, createHash} from 'node:crypto'
import {mkdtemp, mkdir, writeFile, readFile, readdir, rm} from 'node:fs/promises'
import {tmpdir} from 'node:os'
import {join} from 'node:path'
import {stage} from '../packaging/stage.mjs'
const {privateKey,publicKey:key}=generateKeyPairSync('ed25519')
const bytes=Buffer.from('test component')
const f={name:'bridge.tgz',size:bytes.length,sha256:createHash('sha256').update(bytes).digest('hex')}
const expected={version:'0.1.0',channel:'internal',names:[f.name]}
function signed(files){
 const manifest=Buffer.from(JSON.stringify({format:1,platform:'win32-x64',version:expected.version,channel:'internal',files}))
 return {manifest,signature:sign(null,manifest,privateKey)}
}
test('offline staging',async t=>{
 const root=await mkdtemp(join(tmpdir(),'中文 staging '))
 t.after(()=>rm(root,{recursive:true,force:true}))
 const source=join(root,'source'),store=join(root,'store')
 await mkdir(source); await mkdir(store)
 const opts={source,store,key,expected,...signed([f])}
 const file=join(source,f.name)
 await t.test('missing archive',()=>assert.rejects(stage(opts),/ENOENT/))
 await writeFile(file,Buffer.alloc(f.size))
 await t.test('corrupt archive',()=>assert.rejects(stage(opts),/DIGEST/))
 await writeFile(file,bytes)
 for(const name of ['../file','a:b','nul.zip','a.','X.exe','x\\y']){
   await t.test('unsafe '+name,()=>assert.rejects(stage({...opts,...signed([{...f,name}])}),/INVALID_COMPONENT/))
 }
 await t.test('duplicate',()=>assert.rejects(stage({...opts,...signed([f,f])}),/INVALID_COMPONENT/))
 await t.test('wrong key',()=>assert.rejects(stage({...opts,key:generateKeyPairSync('ed25519').publicKey}),/SIGNATURE/))
 await t.test('missing manifest entry',()=>assert.rejects(stage({...opts,expected:{...expected,names:['bridge.tgz','quota.tgz']}}),/INCOMPLETE/))
 await t.test('cancel',()=>assert.rejects(stage({...opts,signal:AbortSignal.abort()}),/abort/i))
 assert.ok((await readdir(store)).every(x=>x.startsWith('.pending-')))
 const result=await Promise.allSettled([stage(opts),stage(opts)])
 assert.equal(result.filter(x=>x.status==='fulfilled').length,1)
 assert.equal(result.find(x=>x.status==='rejected').reason.code,'EEXIST')
 const {id,reused}=await stage(opts)
 assert.equal(reused,true)
 const installed=join(store,id,f.name)
 assert.deepEqual(await readFile(installed),bytes)
 await writeFile(installed,Buffer.alloc(f.size))
 await t.test('recheck existing',()=>assert.rejects(stage(opts),/DIGEST/))
})
