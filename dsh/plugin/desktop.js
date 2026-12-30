import {spawn,execFile} from 'node:child_process'
import {promisify} from 'node:util'
import {createInterface} from 'node:readline'
import {join,win32} from 'node:path'
import {homedir} from 'node:os'

// Only use the current user's registered Windows Store package, never a PATH lookup.
export async function desktopExecutable(){
  const ps=join(process.env.SystemRoot,'System32/WindowsPowerShell/v1.0/powershell.exe')
  const {stdout}=await promisify(execFile)(ps,['-NoProfile','-NonInteractive','-Command',
    "[Console]::OutputEncoding=[Text.Encoding]::UTF8; (Get-AppxPackage -Name OpenAI.Codex | Where-Object { $_.PackageFamilyName -eq 'OpenAI.Codex_2p2nqsd0c76g0' }).InstallLocation"],
    {windowsHide:true,timeout:15000})
  const app=stdout.trim()
  if(!win32.isAbsolute(app)||/[\r\n]/.test(app)||!/^OpenAI\.Codex_[\d.]+_x64__2p2nqsd0c76g0$/i.test(win32.basename(app))) throw Error('DESKTOP_MISSING')
  return join(app,'app','resources','codex.exe')
}

export async function withDesktop(run){
  const exe=await desktopExecutable()
  const home=process.env.CODEX_HOME||join(homedir(),'.codex')
  if(!win32.isAbsolute(home)||win32.resolve(home).toLowerCase()!==win32.resolve(homedir(),'.codex').toLowerCase())throw Error('CODEX_HOME_CHANGED')
  const child=spawn(exe,['app-server','--stdio'],{cwd:win32.dirname(exe),windowsHide:true,
    stdio:['pipe','pipe','ignore'],env:{...process.env,CODEX_HOME:home}})
  const lines=createInterface({input:child.stdout,crlfDelay:Infinity})
  let next=0,active,ended=false
  const end=()=>{ended=true;active?.reject(Error('DESKTOP_CLOSED'))}
  child.on('error',end);child.on('close',end);child.stdin.on('error',end)
  lines.on('line',line=>{
    let r
    try{r=JSON.parse(line)}catch{return}
    if(active&&r.id===active.id){
      if(r.error)active.reject(Error('DESKTOP_RPC_'+r.error.code))
      else active.resolve(r.result)
    }
  })
  async function rpc(method,params){
    if(ended)throw Error('DESKTOP_CLOSED')
    let timer
    try{
      return await new Promise((resolve,reject)=>{
        const id=++next
        active={id,resolve,reject}
        timer=setTimeout(()=>reject(Error('DESKTOP_TIMEOUT')),12000)
        child.stdin.write(JSON.stringify({method,id,params})+'\n')
      })
    }finally{clearTimeout(timer);active=null}
  }
  try{
    await rpc('initialize',{clientInfo:{name:'dart_project_manager',version:'0.1.5'},capabilities:{experimentalApi:true}})
    child.stdin.write('{"method":"initialized","params":{}}\n')
    return await run(rpc)
  }finally{lines.close();child.stdin.end();if(!ended)child.kill()}
}


// The desktop protocol owns project creation. A separate project/create gives
// the same folder a second ID, which does not identify a desktop sidebar item.
export function workspaceUrl(root){
  if(!/^[a-z]:[\\/]/i.test(root)||/[\r\n\0]/.test(root))throw Error('INVALID_PATH')
  return 'codex://threads/new?path='+encodeURIComponent(win32.normalize(root))
}

async function openUrl(url){
  const ps=join(process.env.SystemRoot,'System32/WindowsPowerShell/v1.0/powershell.exe')
  await promisify(execFile)(ps,['-NoProfile','-NonInteractive','-Command',
    "$ErrorActionPreference='Stop'; Start-Process -FilePath $env:DART_CODEX_PROJECT_URI"],
    {windowsHide:true,timeout:15000,env:{...process.env,DART_CODEX_PROJECT_URI:url}})
}

export async function openWorkspace(root,server=withDesktop,launch=openUrl){
  const url=workspaceUrl(root)
  let account
  try{
    account=await server(async rpc=>{
      const result=await rpc('account/read',{refreshToken:false})
      return result.account?'present':result.account===null?'login':'unknown'
    })
  }catch(e){
    if(e.message==='CODEX_HOME_CHANGED'||e.message==='DESKTOP_MISSING')
      return {account:'unknown',launch:'manual'}
    account='unknown'
  }
  try{
    await launch(url)
    return {account,launch:'requested'}
  }catch{
    return {account,launch:'manual'}
  }
}
