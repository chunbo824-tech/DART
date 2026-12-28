"""Assemble an offline kit from the signed runtime and the packed manager."""
import hashlib,json,shutil,sys,tarfile,zipfile
from pathlib import Path
repo=Path(__file__).resolve().parents[1]
plugin=repo/'dsh/plugin'
out=Path(sys.argv[1]).resolve()
manifest=json.loads((plugin/'release.json').read_bytes())
ver=manifest['version']
archive=out/manifest['name']
manager=out/f'dsh-dart-manager-{ver}.tgz'
expected={p.relative_to(plugin).as_posix() for p in plugin.rglob('*') if p.is_file()}
with tarfile.open(manager) as t:
    actual={item.name.removeprefix('package/') for item in t if item.isfile()}
    if actual!=expected:raise ValueError(expected.symmetric_difference(actual))
    for path in actual:
        data=t.extractfile('package/'+path).read()
        if path!='package.json' and data!=(plugin/path).read_bytes():raise ValueError(path)
        if path=='package.json' and json.loads(data)!=json.loads((plugin/path).read_bytes()):raise ValueError(path)
for path in ['public.json','release.json','release.sig']:
    shutil.copyfile(plugin/path,out/path)
for path in ['LICENSE','README.md','THIRD-PARTY.md']:
    shutil.copyfile(repo/path,out/path)
def checksum(file):
    with file.open('rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
if checksum(archive)!=manifest['sha256']:raise ValueError('runtime digest')
kit=out/f'DART-{ver}-windows-x64-offline.zip'
listing=out/'SHA256SUMS.txt'
files=[manager,archive]+[out/n for n in ['LICENSE','README.md','THIRD-PARTY.md','release.json','release.sig','public.json','sbom.json']]
def sums(items):
    return ''.join(checksum(f)+'  '+f.name+'\n' for f in items).encode()
with zipfile.ZipFile(kit,'w',compression=zipfile.ZIP_STORED) as z:
    for path in files:z.write(path,path.name)
    z.writestr('SHA256SUMS.txt',sums(files))
listing.write_bytes(sums(files+[kit]))
print('Manager',manager.name,checksum(manager))
print('Offline kit',kit.name,checksum(kit))
