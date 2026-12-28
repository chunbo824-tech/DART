import {wakeBinding} from '../runtime/binding.mjs'
import {mkdtempSync, mkdirSync, rmSync, writeFileSync, readdirSync, symlinkSync} from 'node:fs'
import {tmpdir} from 'node:os'
import {join,resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
import assert from 'node:assert/strict'
const {dartMode}=await import(pathToFileURL(resolve(process.argv[2],'vendor/dsh-codex-advisor/lib/dart-mode.mjs')))
const tmp=mkdtempSync(join(tmpdir(),'DART 中文 '))
const home=join(tmp,'profile'),workspace=join(tmp,'project'),other=join(tmp,'other')
const opts={home,workspace,approvedRoot:workspace,session:'test',instance:'a'}
try{
 for(const x of [home,workspace,other,join(home,'child')])mkdirSync(x)
 writeFileSync(join(tmp,'file'),'test')
 symlinkSync(other,join(tmp,'alias'),'junction')
 for(const path of [home,join(home,'child'),tmp,join(tmp,'file'),join(tmp,'absent'),'relative',join(tmp,'alias')]){
  assert.throws(()=>wakeBinding({...opts,workspace:path,approvedRoot:path}))
 }
 assert.throws(()=>wakeBinding({...opts,workspace:other}))
 assert.deepEqual(readdirSync(home),['child'])
 const env=wakeBinding(opts)
 const a=dartMode(env)
 try{
  assert.equal(a.set('test',workspace,true).state,'armed')
  assert.equal(a.snapshot('test',other).enabled,false)
  assert.equal(a.snapshot('wrong',workspace).enabled,false)
 }finally{a.close()}
 const b=dartMode(wakeBinding(opts))
 try{
  assert.equal(b.snapshot('test',workspace).enabled,true)
  assert.equal(b.set('test',null,false).enabled,false)
 }finally{b.close()}
 console.log('PASS 8 rejected targets, no invalid writes, arm, mismatch, restart, revoke')
}finally{rmSync(tmp,{recursive:true,force:true})}
