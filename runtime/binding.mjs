import {realpathSync, lstatSync, existsSync} from 'node:fs'
import {resolve, relative, isAbsolute, parse, join, sep} from 'node:path'

function checkedDirectory(input) {
  if(typeof input!=='string'||!isAbsolute(input)||input.startsWith('\\\\')||
     /^[a-z]:[^\\/]/i.test(input)||!input.trim()||input.includes('\0')) throw Error('INVALID_DIRECTORY')
  const canonical=realpathSync.native(input)
  if(relative(resolve(input),canonical)!==''||!lstatSync(input).isDirectory()||
     canonical===parse(canonical).root) throw Error('INVALID_DIRECTORY')
  return canonical
}
function contains(parent,child){
  const path=relative(parent,child)
  return !isAbsolute(path)&&path!=='..'&&!path.startsWith('..'+sep)
}

// Validate a dedicated DSH profile before enabling external wake. No writes.
export function wakeBinding({home,workspace,approvedRoot,session,instance}) {
  if(![session,instance].every(x=>typeof x==='string'&&/^[a-z0-9_-]{1,128}$/i.test(x)))
    throw Error('INVALID_ID')
  const profile=checkedDirectory(home)
  const root=checkedDirectory(workspace)
  if(contains(profile,root)||contains(root,profile)||relative(checkedDirectory(approvedRoot),root)!=='')
    throw Error('INVALID_BINDING')
  for(const suffix of ['','-wal','-shm','-journal']){
    const file=join(profile,'dart-mode.sqlite'+suffix)
    let st
    try {st=lstatSync(file)}catch(err){if(err.code==='ENOENT')continue;throw err}
    if(!st.isFile()||st.nlink!==1||!existsSync(file))throw Error('INVALID_STORE')
  }
  return {DSH_HOME:profile,DART_TARGET_ROOT:root,DART_TARGET_SESSION:session,DART_EXTERNAL_WAKE:instance}
}
