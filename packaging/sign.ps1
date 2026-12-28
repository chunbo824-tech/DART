param([Parameter(Mandatory)][string]$Manifest)
$ErrorActionPreference='Stop'
$folder=Join-Path $env:LOCALAPPDATA 'DART-Release-Signing'
$keyFile=Join-Path $folder 'ed25519-v1.dpapi'
$publicFile=Join-Path (Split-Path $Manifest) 'public.json'
Add-Type -AssemblyName System.Security
$protect=[Security.Cryptography.DataProtectionScope]::CurrentUser
if(!(Test-Path -LiteralPath $keyFile)){
 if(Test-Path -LiteralPath $publicFile){throw 'Original signing key missing'}
 New-Item $folder -ItemType Directory -Force|Out-Null
 $raw=node -e "const {privateKey}=require('node:crypto').generateKeyPairSync('ed25519'); process.stdout.write(privateKey.export({type:'pkcs8',format:'der'}).toString('base64'))"
 if($LASTEXITCODE){throw 'key generation failed'}
 $enc=[Security.Cryptography.ProtectedData]::Protect([Convert]::FromBase64String($raw),$null,$protect)
 $stream=[IO.File]::Open($keyFile,[IO.FileMode]::CreateNew)
 try{$stream.Write($enc,0,$enc.Length)}finally{$stream.Dispose()}
}
$bytes=[Security.Cryptography.ProtectedData]::Unprotect([IO.File]::ReadAllBytes($keyFile),$null,$protect)
try{
 [Convert]::ToBase64String($bytes) | node "$PSScriptRoot\sign.mjs" (Resolve-Path -LiteralPath $Manifest).Path
 if($LASTEXITCODE){throw 'Signing failed'}
}finally{[Array]::Clear($bytes,0,$bytes.Length)}
