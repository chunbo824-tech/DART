"""Create an internal candidate inventory, without asserting distribution rights."""
import hashlib
import json
import sys
from pathlib import Path

base = Path(sys.argv[1])
components = []
for item in json.loads((base/'artifacts.json').read_text(encoding='utf-8-sig')):
    receipt=json.loads((base/(item['name']+'-push.json')).read_text(encoding='utf-8-sig'))
    assert receipt['remote'].split()[0]==receipt['commit']==item['sha']
    path=base/('bridge-artifact' if item['name']=='bridge' else '')/item['artifact']
    digest=hashlib.sha256(path.read_bytes()).hexdigest()
    if digest!=item['digest'].lower() or path.stat().st_size!=item['bytes']:
        raise ValueError(path.name)
    components.append(dict(name=receipt['repo'],commit=item['sha'],repository='https://github.com/chunbo824-tech/'+receipt['repo'],
        archive=path.name,bytes=path.stat().st_size,sha256=digest,license='MIT',signature=None,
        distribution='internal',install='isolated-dsh-profile',architecture='win32-x64'))
for name in ['temporal_1.33.0_windows_amd64.zip','source.zip']:
    path=base/name
    digest=hashlib.sha256(path.read_bytes()).hexdigest()
    if name!='source.zip' and digest!='5eb465b263e45678e8406ea76dc67b778b575670d2d27f07695f26d098a13a14':
        raise ValueError(name)
    components.append(dict(name='temporal-server' if name!='source.zip' else 'temporal-schema-source',
        version='1.33.0',repository='https://github.com/temporalio/temporal',sha256=digest,
        archive=path.name,bytes=path.stat().st_size,signature=None,distribution='internal'))
print(json.dumps(dict(format=1,release='0.1.3',publishable=False,components=components,
    pending=['python','node','PostgreSQL and DLLs','SDK and transitive dependencies','dart-core license','trusted signing']),
    indent=2,sort_keys=True))
