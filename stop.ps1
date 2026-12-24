param([ValidateRange(1,65535)][int]$Port=18081)
$ErrorActionPreference='Stop'
$go=Join-Path $PSScriptRoot 'webook.exe'
# Match the loopback listener by both endpoints, regardless of Windows display language.
foreach ($line in (netstat.exe -ano -p TCP)) {
    if ($line -notmatch "^\s*TCP\s+127\.0\.0\.1:$Port\s+0\.0\.0\.0:0\s+\S+\s+(\d+)\s*$") { continue }
    $ownerId=[int]$Matches[1]
    $proc=Get-CimInstance Win32_Process -Filter "ProcessId=$ownerId"
    if ($proc.ExecutablePath -eq $go -and $proc.CommandLine -match '\s+demo$') {
        Stop-Process -Id $proc.ProcessId
        Write-Output "Stopped WeBook demo PID $($proc.ProcessId) on port $Port."
    } else {
        Write-Warning "Not this project: ignoring PID $ownerId on port $Port."
    }
}
