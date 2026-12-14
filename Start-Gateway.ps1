param(
 [ValidateRange(1024,65535)][int]$Port=8789,
 [switch]$Reauthenticate,
 [switch]$SessionAgents=$true,
 [ValidateSet('gpt-6.3-astra','gpt-6.2-astra')][string]$NativeModel='gpt-6.3-astra',
 [ValidateRange(1,5)][int]$SessionConcurrency=3,
 [ValidateRange(0,90)][int]$QueueWait=90,
 [switch]$AsyncDispatch=$false,
 [switch]$NoRoomPush,
 [ValidateRange(1,3)][int]$AsyncPairs=1,
 [string]$StateDb,
 [string]$SessionsDb,
 [ValidatePattern('^[A-Za-z0-9_~-]{1,240}$')][string]$ExpectedRoom,
 [string]$StatePath=(Join-Path $HOME 'dot-direct-gateway-v02')
)
$ErrorActionPreference='Stop'
$root=$PSScriptRoot
if(!$ExpectedRoom){
 $roomFile=Join-Path $StatePath 'expected-room.txt'
 if(!(Test-Path -LiteralPath $roomFile -PathType Leaf)){throw 'Specify -ExpectedRoom or configure expected-room.txt in your local state directory.'}
 $ExpectedRoom=(Get-Content -LiteralPath $roomFile -Raw).Trim()
 if($ExpectedRoom -cnotmatch '^[A-Za-z0-9_~-]{1,240}$'){throw 'Invalid local expected-room.txt.'}
}
$codexHome=Join-Path $StatePath 'codex-profile'
$codexFile=Join-Path $StatePath 'codex-exe.txt'
if(!(Test-Path -LiteralPath $codexFile -PathType Leaf)){throw "Missing $codexFile. See README.md for setup."}
$codex=(Get-Content -LiteralPath $codexFile -Raw).Trim()
if(!(Test-Path -LiteralPath $codex -PathType Leaf) -or [IO.Path]::GetExtension($codex) -ine '.exe'){throw 'Configure a native Codex .exe in codex-exe.txt.'}
if(!(Test-Path -LiteralPath $codexHome -PathType Container)){throw 'Create and sign in to the isolated codex-profile first. See README.md.'}
$program=Join-Path $root 'direct.py'
$python=Join-Path $root '.venv\Scripts\python.exe'
$usingVenv=Test-Path -LiteralPath $python -PathType Leaf
if($usingVenv){
 $basePython=(& $python -c 'import sys; print(sys._base_executable)' | Out-String).Trim()
 if($LASTEXITCODE -or !$basePython){throw 'The project Python virtual environment is unavailable.'}
}else{
 $python=(& py -3.11 -c 'import sys; print(sys.executable)' | Out-String).Trim()
 if($LASTEXITCODE -or !(Test-Path -LiteralPath $python -PathType Leaf)){throw 'Python 3.11 is required by this launcher.'}
}
if(Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue){throw "Port $Port is already in use."}
$saved=@{}
foreach($name in @('DOT_GATEWAY_KEY','CODEX_HOME','OPENAI_API_KEY','CODEX_API_KEY')){
 $saved[$name]=[Environment]::GetEnvironmentVariable($name,'Process')
}
$sub=$null
$child=$null
$ready=$false
try{
 if($Reauthenticate){
  $env:CODEX_HOME=$codexHome
  Remove-Item Env:OPENAI_API_KEY,Env:CODEX_API_KEY -ErrorAction SilentlyContinue
  & $codex login
  if($LASTEXITCODE){throw 'OpenAI sign-in did not complete.'}
 }
 $room=(& $python $program --live --inspect-room --codex $codex --profile $codexHome --expect-room $ExpectedRoom | Out-String).Trim()
 if($LASTEXITCODE -or $room -cne $ExpectedRoom){throw 'The intended Dot room could not be verified.'}
 & (Join-Path $root 'Use-Local-Key.ps1') -StatePath $StatePath
 if(!$StateDb){$StateDb=Join-Path $StatePath 'requests.sqlite3'}
 $args2=@(('"' + $program + '"'),'--live','--port',$Port,'--codex',('"' + $codex + '"'),'--profile',('"' + $codexHome + '"'),'--expect-room',$ExpectedRoom,'--state-db',('"' + $StateDb + '"'))
 if($SessionAgents){$args2 += @('--session-agents','--session-concurrency',$SessionConcurrency,'--queue-wait',$QueueWait,'--timeout','300')}
 if($NoRoomPush){$args2 += '--no-room-push'}
 if($SessionAgents -and $NativeModel){$args2 += @('--native-model',$NativeModel)}
 if($SessionAgents -and $AsyncDispatch){$args2 += @('--async-dispatch','--async-pairs',$AsyncPairs)}
 if($SessionAgents -and $SessionsDb){$args2 += @('--sessions-db',('"' + $SessionsDb + '"'))}
 $sub=Start-Process -FilePath $python -ArgumentList $args2 -WindowStyle Hidden -RedirectStandardOutput (Join-Path $root "direct-$Port.stdout.log") -RedirectStandardError (Join-Path $root "direct-$Port.stderr.log") -PassThru
 $deadline=[datetime]::UtcNow.AddSeconds(7)
 do{
  Start-Sleep -Milliseconds 250
  if($sub.HasExited){throw "Gateway exited. See direct-$Port.stderr.log."}
  $found=@(Get-NetTCPConnection -State Listen -LocalPort $Port -ErrorAction SilentlyContinue)
 }while(!$found.Count -and [datetime]::UtcNow -lt $deadline)
 if($found.Count -ne 1 -or $found[0].LocalAddress -ne '127.0.0.1'){throw 'The launched gateway did not bind only to the expected loopback port.'}
 $listenerId=$found[0].OwningProcess
 if($listenerId -ne $sub.Id){
  # On Windows the venv redirector launches the base interpreter as its child.
  # Validate the listening process before sending the local authorization key.
  if(!$usingVenv -or $sub.HasExited){throw 'Unexpected gateway process.'}
  $owner=Get-CimInstance -ClassName Win32_Process -Filter "ProcessId=$listenerId"
  if(!$owner -or $owner.ParentProcessId -ne $sub.Id -or $owner.ExecutablePath -ine $basePython -or
     !$owner.CommandLine.Contains($program) -or $sub.HasExited){throw 'Unexpected virtual environment listener.'}
  $child=Get-Process -Id $listenerId
 }
 $model=Invoke-RestMethod "http://127.0.0.1:$Port/v1/models" -Headers @{Authorization='Bearer '+$env:DOT_GATEWAY_KEY} -TimeoutSec 5
 if($model.data[0].id -ne 'dot'){throw 'Model check failed.'}
 $ready=$true
 Write-Output "Live gateway ready: http://127.0.0.1:$Port/v1 (PID $listenerId)"
} finally {
 if(!$ready -and $null -ne $child -and !$child.HasExited){$child.Kill(); $child.WaitForExit()}
 if($null -ne $child){$child.Dispose()}
 if(!$ready -and $null -ne $sub -and !$sub.HasExited){$sub.Kill(); $sub.WaitForExit()}
 if($null -ne $sub){$sub.Dispose()}
 foreach($name in $saved.Keys){[Environment]::SetEnvironmentVariable($name,$saved[$name],'Process')}
}
