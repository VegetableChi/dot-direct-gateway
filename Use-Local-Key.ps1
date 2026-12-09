param([string]$StatePath=(Join-Path $HOME 'dot-direct-gateway-v02'))
$ErrorActionPreference='Stop'
$keyPath=Join-Path $StatePath 'local-key.dpapi'
if(!(Test-Path -LiteralPath $keyPath -PathType Leaf)){throw "Missing $keyPath. See README.md for setup."}
$e=(Get-Content -LiteralPath $keyPath -Raw).Trim()|ConvertTo-SecureString
$ptr=[Runtime.InteropServices.Marshal]::SecureStringToBSTR($e)
try{
 $key=[Runtime.InteropServices.Marshal]::PtrToStringBSTR($ptr)
 if($key -cnotmatch '^[A-Za-z0-9._~-]{16,256}$'){throw 'Invalid local gateway key.'}
 $env:DOT_GATEWAY_KEY=$key
} finally {
 [Runtime.InteropServices.Marshal]::ZeroFreeBSTR($ptr)
 $key=$null
}
