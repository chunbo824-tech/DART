import {readFileSync} from 'node:fs'
import {createPublicKey,verify,createHash} from 'node:crypto'
import {join} from 'node:path'
import {inflateSync} from 'node:zlib'
import assert from 'node:assert/strict'
const file=name=>readFileSync(new URL('../dsh/plugin/'+name,import.meta.url))
const publicKey=createPublicKey({key:JSON.parse(file('public.json')),format:'jwk'})
const signed=file('release.json')
assert(verify(null,signed,publicKey,Buffer.from(file('release.sig').toString().trim(),'base64')))
const m=JSON.parse(signed),meta=JSON.parse(file('package.json'))
assert.equal(meta.name,'dsh-dart-manager')
assert.equal(m.version,meta.dartRuntime ?? meta.version)
assert.equal(m.platform,'win32-x64')
assert.equal(m.name,'dart-'+m.version+'-win32-x64.dartpack')
if(process.env.GITHUB_REF_TYPE==='tag')assert.equal(process.env.GITHUB_REF_NAME,'v'+meta.version)
const digest=data=>createHash('sha256').update(data).digest('hex')
const payload=readFileSync(join(process.argv[2],m.name))
assert.equal(digest(payload),m.sha256)
assert.equal(payload.length,m.bytes)
assert.equal(payload.subarray(0,8).toString(),'DARTPK01')
let offset=8,total=0
const paths=new Map()
while(offset<payload.length){
 const n=payload.readUInt16LE(offset),size=payload.readUInt32LE(offset+2),stored=payload.readUInt32LE(offset+6)
 offset+=10
 const path=payload.subarray(offset,offset+n).toString()
 offset+=n
 assert(!paths.has(path.toLowerCase()))
 assert(path.split('/').every(s=>s&&!/[<>:"\\|?*]|[. ]$/.test(s)&&!/^(con|prn|aux|nul|com\d|lpt\d)(\.|$)/i.test(s)))
 const data=inflateSync(payload.subarray(offset,offset+stored),{maxOutputLength:Math.max(1,size)})
 offset+=stored
 assert.equal(size,data.length)
 paths.set(path.toLowerCase(),digest(data))
 total+=size
}
assert.equal(offset,payload.length)
assert.equal(total,m.expandedBytes)
assert.equal(paths.size,m.files)
for(const name of ['control.py','receiver.py','service.py','python/python.exe','node/node.exe','pg/bin/initdb.exe','pg/bin/postgres.exe','temporal/temporal-server.exe','dart_core/plan.schema.json','example.json','python/lib/site-packages/temporalio/__init__.py'])assert(paths.has(name),name)
console.log('Signed manifest and archive OK',m.version,m.sha256,paths.size)
