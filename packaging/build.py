"""Build a deterministic, non-executable delivery archive with a signed outer manifest."""
import argparse, json, hashlib, struct, tarfile, zipfile, zlib, email, re, shutil, sys, ast
from pathlib import Path

repo=Path(__file__).resolve().parents[1]
plugin=repo/"dsh/plugin"
metadata=json.loads((plugin/"package.json").read_text(encoding="utf8"))
version=metadata.get("dartRuntime",metadata["version"])
def sha(data):return hashlib.sha256(data).hexdigest()
def emit(path,value):
    path.write_bytes((json.dumps(value,indent=2,sort_keys=True,ensure_ascii=False)+"\n").encode())
def identity(path):
    with path.open("rb") as f:return dict(name=path.name,sha256=hashlib.file_digest(f,"sha256").hexdigest(),bytes=path.stat().st_size)

def build(src,out,freeze):
    out.mkdir(parents=True,exist_ok=True)
    names=set()
    inventory=[]
    inputs=[]
    archive=out/f"dart-{version}-win32-x64.dartpack"
    def component(file,upstream,license):
        obj=dict(**identity(file),source=upstream,license=license)
        inputs.append(obj)
        return file
    def add(path,data):
        path=str(path).replace("\\","/")
        if not path or path.lower() in names or ":" in path or any(s in ("",".","..") for s in path.split("/")):
            raise ValueError(path)
        if path.endswith(".py"):ast.parse(data,filename=path)
        names.add(path.lower())
        block=zlib.compress(data,6)
        label=path.encode()
        writer.write(struct.pack("<HII",len(label),len(data),len(block)))
        writer.write(label)
        writer.write(block)
        inventory.append(dict(path=path,sha256=sha(data),size=len(data)))
    with archive.open("wb") as writer:
        writer.write(b"DARTPK01")
        py=component(src/"python.zip","https://www.python.org/ftp/python/3.13.12/python-3.13.12-embed-amd64.zip","PSF-2.0 and bundled notices")
        with zipfile.ZipFile(py) as z:
            for f in sorted(z.namelist()):
                if f.endswith("/") or f.endswith("._pth"): continue
                add("python/"+f,z.read(f))
        add("python/python313._pth",b"python313.zip\n.\n..\nLib/site-packages\n")
        for file in sorted((src/"wheels").glob("*.whl")):
            with zipfile.ZipFile(file) as z:
                metadata=email.message_from_bytes(z.read(next(n for n in z.namelist() if n.endswith(".dist-info/METADATA"))))
                name,ver=metadata["Name"],metadata["Version"]
                license=(metadata.get("License-Expression") or metadata.get("License") or "See distribution license").splitlines()[0][:110]
                component(file,f"https://pypi.org/project/{name}/{ver}/",license)
                for f in sorted(z.namelist()):
                    if f.endswith("/") or f.endswith(".pyc"): continue
                    if "/" not in f and f.lower().startswith(("license","notice","copying")):
                        add("notices/"+name+"-"+f,z.read(f))
                    else:add("python/Lib/site-packages/"+f,z.read(f))
        with tarfile.open(component(src/"node-win-x64-24.21.0.tgz","https://registry.npmjs.org/node-win-x64/-/node-win-x64-24.21.0.tgz","MIT and bundled notices")) as t:
            add("node/node.exe",t.extractfile("package/bin/node.exe").read())
        pg=component(src/"embedded-postgres-windows-x64-17.12.0-beta.19.tgz","https://registry.npmjs.org/@embedded-postgres/windows-x64/-/windows-x64-17.12.0-beta.19.tgz","PostgreSQL / MIT wrapper / individual DLL notices")
        with tarfile.open(pg) as t:
            add("notices/embedded-postgres.txt",t.extractfile("package/LICENSE.md").read())
            for ent in sorted(t,key=lambda x:x.name):
                if not ent.isfile() or not ent.name.startswith("package/native/"):continue
                f=ent.name[len("package/native/"):]
                if f.startswith(("bin/wx","bin/testplug","bin/libecpg","bin/libpgtypes","bin/libcurl","bin/libxslt","bin/icutu","bin/icuio","lib/llvm","lib/plperl","lib/plpython","lib/pltcl")):continue
                add("pg/"+f,t.extractfile(ent).read())
        for pkg in ("libiconv-1.15","gettext-0.19.8"):
            source=component(src/(pkg+".tar.gz"),"https://ftp.gnu.org/gnu/"+pkg.split("-")[0]+"/"+pkg+".tar.gz","LGPL-2.1-or-later runtime / GPL source utilities")
            add("notices/source/"+source.name,source.read_bytes())
            with tarfile.open(source) as t:
                prefix="/gettext-runtime/intl" if pkg.startswith("gettext") else ""
                add("notices/"+pkg+"-COPYING.LIB",t.extractfile(pkg+prefix+"/COPYING.LIB").read())
        for n in sorted((src/"notices").glob("*.txt")):
            component(n,"upstream notice, see THIRD-PARTY.md","notice")
            add("notices/"+n.name,n.read_bytes())
        with zipfile.ZipFile(component(src/"temporal_1.33.0_windows_amd64.zip","https://github.com/temporalio/temporal/releases/download/v1.33.0/temporal_1.33.0_windows_amd64.zip","MIT")) as z:
            for name in ["temporal-server.exe","temporal-sql-tool.exe"]:
                add("temporal/"+name,z.read(name))
            add("temporal/server.yaml",z.read("config/development-postgres12.yaml"))
        with zipfile.ZipFile(component(src/"source.zip","https://codeload.github.com/temporalio/temporal/zip/refs/tags/v1.33.0","MIT")) as z:
            add("notices/temporal.txt",z.read("temporal-1.33.0/LICENSE"))
            prefix="temporal-1.33.0/schema/postgresql/v12/"
            for f in sorted(z.namelist()):
                if f.startswith(prefix) and "/versioned/" in f and not f.endswith("/"):
                    add("temporal/schema/"+f[len(prefix):],z.read(f))
        baseline=json.loads((repo/"packaging/candidate.json").read_text(encoding="utf-8-sig"))
        for entry in baseline["components"]:
            path=src/entry["archive"]
            if identity(path)["sha256"]!=entry["sha256"]:raise ValueError(path.name)
            if "commit" not in entry:continue
            component(path,entry["repository"]+"/commit/"+entry["commit"],entry["license"])
            add("plugins/"+path.name,path.read_bytes())
            with tarfile.open(path) as t:
                add("notices/"+entry["name"]+".txt",t.extractfile("package/LICENSE").read())
        for f in sorted((repo/"dart-core/dart_core").iterdir()):
            if f.suffix in (".py",".json"):add("dart_core/"+f.name,f.read_bytes())
        for f in sorted((repo/"dart-core/adapter").iterdir()):
            if f.is_file() and ".test." not in f.name:add("adapter/"+f.name,f.read_bytes())
        for f in sorted((repo/"runtime").glob("*.py")):add(f.name,f.read_bytes())
        for file in ["LICENSE","THIRD-PARTY.md"]:add(file,(repo/file).read_bytes())
        add("example.json",(repo/"examples/plan.json").read_bytes())
        add("components.lock.json",json.dumps(inputs,indent=2).encode())
    lock=repo/"packaging/components.lock.json"
    if freeze:emit(lock,inputs)
    if inputs!=json.loads(lock.read_bytes()): raise ValueError("source lock mismatch")
    manifest=dict(format=1,version=version,platform="win32-x64",**identity(archive),expandedBytes=sum(x["size"] for x in inventory),files=len(inventory))
    emit(plugin/"release.json",manifest)
    emit(out/"sbom.json",dict(release=version,components=inputs,files=inventory))
    print(json.dumps(manifest))
if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("inputs",type=Path)
    parser.add_argument("out",type=Path)
    parser.add_argument("--freeze",action="store_true")
    a=parser.parse_args()
    build(a.inputs,a.out,a.freeze)
