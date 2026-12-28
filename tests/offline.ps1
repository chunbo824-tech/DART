param([Parameter(Mandatory)][string]$Evidence)
$ErrorActionPreference='Stop'
$Evidence=(Resolve-Path -LiteralPath $Evidence).Path
$items=Get-Content "$Evidence\artifacts.json" -Raw | ConvertFrom-Json
$root=Join-Path $Evidence ("offline-"+[guid]::NewGuid())
New-Item -ItemType Directory $root | Out-Null
$files=@{}
foreach($item in $items){
 $folder=if($item.name -eq 'bridge'){Join-Path $Evidence 'bridge-artifact'}else{$Evidence}
 $file=Join-Path $folder $item.artifact
 if((Get-FileHash -LiteralPath $file).Hash -ne $item.digest){throw 'digest mismatch'}
 $files[$item.name]=$file
}
$env:CI='true'
$env:npm_config_registry='http://127.0.0.1:1/'
$env:npm_config_userconfig=Join-Path $root 'empty.npmrc'
New-Item -ItemType File $env:npm_config_userconfig | Out-Null
foreach($name in 'missing','complete'){
 $dir=New-Item -ItemType Directory (Join-Path $root $name)
 Push-Location $dir.FullName
 try {
  '{"name":"dart-offline-check","private":true,"version":"0.0.0"}' | Set-Content -Encoding ascii package.json
  Copy-Item $files.bridge bridge.tgz
  if($name -eq 'complete'){Copy-Item $files.quota quota.tgz}
  pnpm.cmd add --offline --ignore-scripts --store-dir=./store --reporter=append-only file:bridge.tgz file:quota.tgz *> result.log
  $code=$LASTEXITCODE
  if($name -eq 'missing'){
   if(!$code -or (Test-Path node_modules/dsh-subagent-bridge) -or !(Select-String result.log -Pattern 'quota.tgz' -Quiet)){throw 'unexpected partial install'}
  } else {
   if($code){Get-Content result.log -Tail 6;throw 'install failed'}
   foreach($pkg in 'dsh-subagent-bridge','dsh-codex-quota-handoff'){
    $meta=Get-Content "node_modules/$pkg/package.json" -Raw | ConvertFrom-Json
    if($meta.name -ne $pkg){throw 'identity mismatch'}
    Write-Output "$pkg $($meta.version)"
   }
  }
  Write-Output "$name expected result, exit $code"
 }finally{Pop-Location}
}
