"""Stage a private DSH bundle using only pinned companion tarballs and a signed runtime."""
import argparse, hashlib, json, shutil, subprocess, tarfile, tempfile
from pathlib import Path

repo = Path(__file__).resolve().parents[1]

def check(path, expected):
    with path.open('rb') as f:
        if hashlib.file_digest(f,'sha256').hexdigest()!=expected:
            raise ValueError(f'Invalid input digest: {path.name}')

def build(inputs, payload, out):
    out.mkdir(parents=True,exist_ok=True)
    with tempfile.TemporaryDirectory(dir=out) as tmp:
        pkg=Path(tmp)/'package'
        shutil.copytree(repo/'dsh/plugin',pkg)
        manifest=json.loads((pkg/'release.json').read_bytes())
        check(payload,manifest['sha256'])
        subprocess.run(['node',str(repo/'packaging/verify.mjs'),str(payload.parent)],check=True)
        (pkg/'payload').mkdir()
        shutil.copyfile(payload,pkg/'payload'/manifest['name'])
        clients=[]
        names={'dsh-subagent-bridge':'bridge','dsh-codex-quota-handoff':'quota'}
        for item in json.loads((repo/'packaging/candidate.json').read_bytes())['components']:
            if item['name'] not in names: continue
            kind=names.pop(item['name'])
            path=inputs/item['archive']
            check(path,item['sha256'])
            dest=pkg/'vendor'/kind
            with tarfile.open(path) as tar:
                for m in tar:
                    if m.isdir(): continue
                    if not m.isfile() or not m.name.startswith('package/'):raise ValueError(m.name)
                    target=dest/m.name[8:]
                    if not target.resolve().is_relative_to(dest.resolve()):raise ValueError(m.name)
                    target.parent.mkdir(parents=True,exist_ok=True)
                    with target.open('xb') as f:shutil.copyfileobj(tar.extractfile(m),f)
            # Keep the published module factory, without adding a second global registration.
            src=(dest/'client.js').read_text(encoding='utf8').strip().removesuffix(';')
            prefix='window.__ModuleLoader__.load('
            if not src.startswith(prefix) or not src.endswith(')'):raise ValueError(kind)
            clients.append(kind+':'+src[len(prefix):-1])
        if names:raise ValueError(names)
        entry=pkg/'client.js'
        glue="""const modules={"""+',\n'.join(clients)+"""}
      ctx.effect(()=>{
        let disposed=false
        async function loadViews(){
          let list=await bridge({action:'companions'})
          for(let attempt=0;attempt<5&&!disposed&&list.some(c=>['inactive','offline'].includes(c.state));attempt++){
            await new Promise(done=>setTimeout(done,500))
            if(disposed)return
            list=await bridge({action:'companions'})
          }
          if(disposed)return
          for(const {kind,state} of list){
            if(state==='bundled')modules[kind].factory(require).apply(ctx,kind==='bridge'?Panel:undefined)
          }
        }
        loadViews().catch(e=>console.warn('DART companion views:',e.message))
        return ()=>{disposed=true}
      },'DART companion views')"""
        entry.write_bytes(entry.read_text(encoding='utf8').replace('// DART_COMPANION_CLIENTS',glue).encode())
        subprocess.run(['node','--check',str(entry)],check=True)
        subprocess.run([shutil.which('npm.cmd') or 'npm','pack','--silent','--ignore-scripts','--pack-destination',str(out.resolve())],cwd=pkg,check=True)
if __name__=='__main__':
    cli=argparse.ArgumentParser()
    for key in ('inputs','payload','out'):cli.add_argument(key,type=Path)
    args=cli.parse_args()
    build(args.inputs,args.payload,args.out)
