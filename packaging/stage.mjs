import { verify, createHash, randomUUID } from 'node:crypto'
import { readFile, mkdir, open, rename, lstat, realpath, statfs, unlink } from 'node:fs/promises'
import { resolve, join } from 'node:path'

const hash = bytes => createHash('sha256').update(bytes).digest('hex')
const safe = s => typeof s === 'string' && /^[a-z0-9][a-z0-9_.-]{0,100}$/.test(s)
  && !/^(con|prn|aux|nul|com[0-9]|lpt[0-9])(\.|$)/i.test(s) && !s.endsWith('.')
async function folder(path) {
  const st = await lstat(path)
  if (!st.isDirectory() || st.isSymbolicLink() || await realpath(path) !== resolve(path))
    throw Error('UNSAFE_ROOT')
}
async function file(path, size) {
  const st = await lstat(path)
  if (!st.isFile() || st.isSymbolicLink() || st.size !== size || st.nlink !== 1)
    throw Error('INVALID_FILE')
  const data = await readFile(path)
  if (data.length !== size) throw Error('SIZE')
  return data
}
async function durable(path, bytes) {
  const fd = await open(path, 'wx')
  try { await fd.writeFile(bytes); await fd.sync() } finally { await fd.close() }
}

// Stage opaque archives only. No execution, extraction, trust edits or network.
// The caller supplies a pinned public key from outside the distribution.
export async function stage({source, store, manifest, signature, key, expected, signal}) {
  if (!Buffer.isBuffer(manifest) || manifest.length > 1048576 ||
      key.type !== 'public' || key.asymmetricKeyType !== 'ed25519' ||
      !verify(null, manifest, key, signature)) throw Error('SIGNATURE')
  const doc = JSON.parse(manifest.toString('utf8'))
  if (!Buffer.from(JSON.stringify(doc)).equals(manifest) || doc.format !== 1 ||
      doc.platform !== 'win32-x64' || doc.version !== expected.version ||
      doc.channel !== expected.channel || !Array.isArray(doc.files) || !doc.files.length)
    throw Error('MANIFEST')
  const names = new Set()
  let bytes = 0
  for (const f of doc.files) {
    if (!safe(f.name) || names.has(f.name) || !Number.isSafeInteger(f.size) ||
        f.size < 1 || f.size > 512*1024*1024 || !/^[a-f0-9]{64}$/.test(f.sha256))
      throw Error('INVALID_COMPONENT')
    names.add(f.name)
    bytes += f.size
  }
  if (names.size !== expected.names.length || expected.names.some(n=>!names.has(n)))
    throw Error('INCOMPLETE')
  await folder(source)
  await folder(store)
  const lock = join(store,'stage.lock')
  const owner = await open(lock,'wx')
  try {
    signal?.throwIfAborted()
    const id = hash(manifest)
    const dest = join(store,id)
    let exists = true
    try { await folder(dest) } catch(e) { if(e.code !== 'ENOENT')throw e; exists=false }
    const space=await statfs(store)
    if(!exists && space.bavail*space.bsize < bytes+1048576)throw Error('SPACE')
    const tmp = join(store,'.pending-'+randomUUID())
    if(!exists)await mkdir(tmp)
    for (const f of doc.files) {
      signal?.throwIfAborted()
      const data = await file(join(exists?dest:source,f.name),f.size)
      if(hash(data)!==f.sha256)throw Error('DIGEST')
      if(!exists)await durable(join(tmp,f.name),data)
    }
    signal?.throwIfAborted()
    if(!exists)await rename(tmp,dest)
    return {id,reused:exists}
  } finally { await owner.close(); await unlink(lock) }
}
