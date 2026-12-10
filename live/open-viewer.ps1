param([ValidateRange(1024,65535)][int]$Port=18740)
$ErrorActionPreference='Stop'
$knownHosts=Join-Path $env:TEMP '716-five-nodes-hostkeys'
if (!(Test-Path -LiteralPath $knownHosts)) {throw 'Missing laboratory SSH known-hosts file'}
$opts=@('-N','-T','-o','ExitOnForwardFailure=yes','-o','ServerAliveInterval=20','-o','ServerAliveCountMax=3',
        '-o','BatchMode=yes','-o','StrictHostKeyChecking=yes','-o',('"UserKnownHostsFile='+$knownHosts+'"'),
        '-L',("127.0.0.1:"+$Port+":127.0.0.1:"+$Port),'wyh@192.168.10.189')
$p=Start-Process ssh.exe -ArgumentList $opts -WindowStyle Hidden -PassThru
Start-Sleep -Milliseconds 900
if ($p.HasExited) {throw "SSH forwarding failed (exit $($p.ExitCode))"}
Write-Output ("http://127.0.0.1:"+$Port+"/  SSH PID "+$p.Id)
