# Keep CLI flags such as -c/-a unbound so PowerShell forwards them verbatim.
$CodexArgs = @($args)
$ErrorActionPreference = 'Stop'
$gatewayState = Join-Path $env:USERPROFILE 'dot-direct-gateway-v02'
$codex = (Get-Content -LiteralPath (Join-Path $gatewayState 'codex-exe.txt') -Raw).Trim()
if (!(Test-Path -LiteralPath $codex -PathType Leaf)) { throw 'Configured native Codex executable is missing.' }
$savedHome = [Environment]::GetEnvironmentVariable('CODEX_HOME','Process')
$savedKey = [Environment]::GetEnvironmentVariable('DOT_GATEWAY_KEY','Process')
try {
    & (Join-Path $PSScriptRoot 'Use-Local-Key.ps1') -StatePath $gatewayState
    $models = Invoke-RestMethod 'http://127.0.0.1:8789/v1/models' -Headers @{Authorization='Bearer '+$env:DOT_GATEWAY_KEY} -TimeoutSec 5
    if ($models.data[0].id -ne 'dot') { throw 'Unexpected gateway model.' }
    $env:CODEX_HOME = Join-Path $PSScriptRoot 'codex-client'
    $catalog = Join-Path $PSScriptRoot 'codex-client/models.json'
    $catalogSetting = 'model_catalog_json=' + (ConvertTo-Json -InputObject $catalog -Compress)
    & $codex -c $catalogSetting @CodexArgs
    $codexExitCode = $LASTEXITCODE
} finally {
    [Environment]::SetEnvironmentVariable('CODEX_HOME',$savedHome,'Process')
    [Environment]::SetEnvironmentVariable('DOT_GATEWAY_KEY',$savedKey,'Process')
}
if ($null -ne $codexExitCode) { exit $codexExitCode }
