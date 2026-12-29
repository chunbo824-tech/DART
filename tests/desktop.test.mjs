import test from 'node:test'
import assert from 'node:assert/strict'
import {openWorkspace,workspaceUrl} from '../dsh/plugin/desktop.js'

const root="D:\\评估\\首轮 & test's #1"
test('only the native desktop URL opens a directory, including reserved characters',async()=>{
 const calls=[],opened=[]
 const state=await openWorkspace(root,fn=>fn(async(method,params)=>{
   calls.push({method,params})
   return {account:{email:'not returned'}}
 }),async url=>opened.push(url))
 assert.deepEqual(calls,[{method:'account/read',params:{refreshToken:false}}])
 assert.deepEqual(state,{account:'present',launch:'requested'})
 assert.deepEqual(opened,['codex://threads/new?path='+encodeURIComponent(root)])
 const parsed=new URL(opened[0])
 assert.equal(parsed.searchParams.get('path'),root)
 assert.equal(parsed.searchParams.size,1)
})
test('logged out opens the desktop for sign-in without credentials',async()=>{
 let opens=0
 assert.deepEqual(await openWorkspace(root,fn=>fn(async()=>({account:null})),async()=>opens++),
 {account:'login',launch:'requested'})
 assert.equal(opens,1)
})
test('wrong home or missing installation requires manual access',async()=>{
 for(const code of ['CODEX_HOME_CHANGED','DESKTOP_MISSING']){
  let opens=0
  assert.deepEqual(await openWorkspace(root,async()=>{throw Error(code)},async()=>opens++),
    {account:'unknown',launch:'manual'})
  assert.equal(opens,0)
 }
})
test('unavailable API and uncertain open never retry the URL or report a confirmed addition',async()=>{
 let opens=0
 assert.deepEqual(await openWorkspace(root,async()=>{throw Error('DESKTOP_TIMEOUT')},async()=>{opens++;throw Error()}),
 {account:'unknown',launch:'manual'})
 assert.equal(opens,1)
})
test('reject relative and remote directories',()=>{
 for(const path of ['local','D:rel','https://example.org','\\\\server\\share','D:\\bad\n'])assert.throws(()=>workspaceUrl(path),/INVALID_PATH/)
})
