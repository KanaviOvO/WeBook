param([ValidateRange(1,65535)][int]$Port=18081)
$ErrorActionPreference='Stop'
if ([Net.NetworkInformation.IPGlobalProperties]::GetIPGlobalProperties().GetActiveTcpListeners().Port -contains $Port) {
    throw "Port $Port is already in use. Use -Port or stop the existing process."
}
$oldPort=$env:WEBOOK_DEMO_PORT
Push-Location -LiteralPath $PSScriptRoot
try {
    go build -o webook.exe .
    if ($LASTEXITCODE -ne 0) { throw 'Go build failed. Check the frontend/dist build.' }
    $env:WEBOOK_DEMO_PORT="$Port"
    $p=Start-Process -FilePath (Join-Path $PSScriptRoot 'webook.exe') -ArgumentList 'demo' -WorkingDirectory $PSScriptRoot -PassThru -WindowStyle Hidden -RedirectStandardOutput (Join-Path $PSScriptRoot 'http.log') -RedirectStandardError (Join-Path $PSScriptRoot 'server.log')
    $url="http://127.0.0.1:$Port"
    for($i=0;$i -lt 30;$i++){
        if($p.HasExited){throw 'WeBook exited; see server.log'}
        try {if((Invoke-RestMethod "$url/articles/ranking" -TimeoutSec 2).code -eq 0){break}}catch{}
        Start-Sleep -Milliseconds 300
    }
    if ($i -eq 30) { Stop-Process -Id $p.Id; throw 'WeBook did not respond.' }
    Write-Output "WeBook: $url/  |  Stop: .\stop.ps1 -Port $Port"
} finally {
    $env:WEBOOK_DEMO_PORT=$oldPort
    Pop-Location
}
