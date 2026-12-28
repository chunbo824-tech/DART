import {readFileSync,writeFileSync,existsSync} from 'node:fs'
import {createPrivateKey,createPublicKey,sign,verify} from 'node:crypto'
import {dirname,join} from 'node:path'
const target=process.argv[2], dir=dirname(target)
const privateKey=createPrivateKey({key:Buffer.from(readFileSync(0,'utf8').trim(),'base64'),format:'der',type:'pkcs8'})
const key=createPublicKey(privateKey)
const pub=JSON.stringify(key.export({format:'jwk'}))
const file=join(dir,'public.json')
if(existsSync(file)&&readFileSync(file,'utf8').trim()!==pub)throw Error('KEY_CHANGED')
const bytes=readFileSync(target)
const signature=sign(null,bytes,privateKey)
if(!verify(null,bytes,key,signature))throw Error('SIGNATURE_INVALID')
writeFileSync(file,pub+'\n')
writeFileSync(join(dir,'release.sig'),signature.toString('base64')+'\n')
