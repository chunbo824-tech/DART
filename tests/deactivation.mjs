// Exercise the packed manager with an isolated service heartbeat and a retained ledger sentinel.
import {mkdtempSync, mkdirSync, writeFileSync, readFileSync} from 'node:fs'
import {join,resolve} from 'node:path'
import {pathToFileURL} from 'node:url'
import {execFileSync} from 'node:child_process'
import assert from 'node:assert/strict'

const out=resolve(process.argv[2])
const root=mkdtempSync(join(out,'隔离-busy-'))
console.log(root)
for(const key of ['LOCALAPPDATA','CODEX_HOME','USERPROFILE','APPDATA','HOME','TMP','TEMP']){
 process.env[key]=join(root,key)
 mkdirSync(process.env[key])
}
execFileSync('tar',['-xf',join(out,'dsh-dart-manager-0.1.3.tgz'),'-C',root])
const manager=await import(pathToFileURL(join(root,'package/install.js')))
assert.equal(manager.root,join(root,'LOCALAPPDATA/DART/Manager'))
await manager.perform({action:'install'})
const state=join(manager.root,'state')
const heartbeat=join(state,'heartbeat.json')
const pointer=join(manager.root,'current.json')
const sentinel=join(state,'retained.test')
writeFileSync(sentinel,'retained')
const before=readFileSync(pointer,'utf8')
writeFileSync(heartbeat,JSON.stringify({time:Date.now()/1000,stage:'running'}))
await assert.rejects(manager.perform({action:'uninstall'}),/BUSY/)
assert.equal(readFileSync(pointer,'utf8'),before)
writeFileSync(heartbeat,JSON.stringify({time:Date.now()/1000,stage:'stopped'}))
await manager.perform({action:'uninstall'})
assert.equal(JSON.parse(readFileSync(pointer)).active,null)
assert.equal(readFileSync(sentinel,'utf8'),'retained')
console.log('PASS busy, unchanged pointer, stopped deactivation, data retained')
