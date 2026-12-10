param(
  [ValidatePattern('^fastslow-smoke-r[1-9][0-9]*$')][string]$Run='fastslow-smoke-r2743',
  [ValidateRange(1024,65535)][int]$Port=18741
)
$ErrorActionPreference='Stop'
$known=Join-Path $env:TEMP '716-five-nodes-hostkeys'
$opts=@('-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o',("UserKnownHostsFile="+$known))
$gpu='wyh@192.168.10.189'
$data=ssh @opts $gpu cat "/home/wyh/716-flink/runs/$Run/online-job.json"
if($LASTEXITCODE -ne 0){throw 'Unable to discover the running job'}
$cfg=$data|ConvertFrom-Json
$rest=[uri]$cfg.rest
if($rest.Host -ne '127.0.0.1' -or $cfg.jobId -notmatch '^[a-f0-9]{32}$'){throw 'Unexpected job descriptor'}
$media=if($cfg.livePort){[int]$cfg.livePort}else{18740}
$sshForward=@('-N','-T','-o','ExitOnForwardFailure=yes','-o','ServerAliveInterval=15','-o','ServerAliveCountMax=3')
$sshForward+=@('-o','StrictHostKeyChecking=yes','-o','BatchMode=yes','-o',('"UserKnownHostsFile='+$known+'"'))
$sshForward+=@('-L',"127.0.0.1:$($Port+1):127.0.0.1:$($rest.Port)",'-L',"127.0.0.1:$($Port+2):127.0.0.1:$media",$gpu)
$t=Start-Process ssh -ArgumentList $sshForward -WindowStyle Hidden -PassThru
try {
  Start-Sleep -Milliseconds 750
  if($t.HasExited){throw 'SSH port forward failed'}
  $argsList=@('-B','console.py','--port',"$Port",'--rest-port',"$($Port+1)",'--upstream',"$($Port+2)",'--job',$cfg.jobId)
  if($cfg.managedRun -eq $Run){$argsList+=@('--managed-run',$Run)}
  $c=Start-Process python -WorkingDirectory $PSScriptRoot -ArgumentList $argsList -WindowStyle Hidden -PassThru
  Start-Sleep -Seconds 1
  if($c.HasExited){throw 'Console failed to start'}
  [PSCustomObject]@{Url="http://127.0.0.1:$Port/";Job=$cfg.jobId;ConsolePid=$c.Id;TunnelPid=$t.Id}
} catch {
  if(!$t.HasExited){$t.Kill()}
  throw
}
