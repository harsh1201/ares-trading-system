param(
    [Parameter(Mandatory)]
    [ValidateSet('start', 'monday-start', 'schedule', 'status', 'stop')]
    [string]$Action
)

$ErrorActionPreference = 'Stop'
$aresRoot = Split-Path -Parent $PSScriptRoot
$aresData = Join-Path $aresRoot 'data'
$aresLog = Join-Path $aresRoot 'logs'
$aresManifest = Join-Path $aresData 'connected-runtime.json'
$aresPython = Join-Path $aresRoot '.venv/Scripts/python.exe'
$aresTask = 'ARES Trading System - Connected SHADOW 2026-12-14'
$env:PYTHONPATH = Join-Path $aresRoot 'src'
$env:ARES_CONNECTED_SHADOW = '1'
$env:ARES_DASHBOARD_DEMO = '0'
$env:STREAMLIT_BROWSER_GATHER_USAGE_STATS = 'false'
[void][IO.Directory]::CreateDirectory($aresData)
[void][IO.Directory]::CreateDirectory($aresLog)

function Get-AresProcess($Record) {
    if (-not $Record) { return }
    $process = Get-Process -Id $Record.Id -ErrorAction SilentlyContinue
    if ($process -and $process.StartTime.ToUniversalTime().Ticks -eq $Record.StartTicks) {
        $resolved = [IO.Path]::GetFullPath($process.Path)
        $prefixVenv = (Join-Path $aresRoot '.venv') + [IO.Path]::DirectorySeparatorChar
        $prefixPython = (Join-Path $aresRoot '.uv-python') + [IO.Path]::DirectorySeparatorChar
        if ($resolved.StartsWith($prefixVenv, [StringComparison]::OrdinalIgnoreCase) -or
            $resolved.StartsWith($prefixPython, [StringComparison]::OrdinalIgnoreCase)) {
            return $process
        }
    }
}

function Start-AresProcess([string]$Role, [string]$Arguments) {
    $launch = @{
        FilePath = $aresPython
        ArgumentList = $Arguments
        WorkingDirectory = $aresRoot
        WindowStyle = 'Hidden'
        PassThru = $true
        RedirectStandardOutput = Join-Path $aresLog "$Role.out.log"
        RedirectStandardError = Join-Path $aresLog "$Role.err.log"
    }
    $process = Start-Process @launch
    return @{ Id = $process.Id; StartTicks = $process.StartTime.ToUniversalTime().Ticks }
}

function Get-FreeAresPort {
    foreach ($candidate in 18741..18760) {
        $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, $candidate)
        try {
            $listener.Server.ExclusiveAddressUse = $true
            $listener.Start()
            return $candidate
        }
        catch [Net.Sockets.SocketException] { }
        finally { $listener.Stop() }
    }
    throw 'No loopback port is available in the ARES range 18741-18760.'
}

if ($Action -eq 'schedule') {
    $at = [DateTimeOffset]::Parse('2026-12-14T08:30:00+05:30').LocalDateTime
    $shell = (Get-Process -Id $PID).Path
    $script = Join-Path $PSScriptRoot 'connected.ps1'
    $arguments = '-NoProfile -NonInteractive -ExecutionPolicy Bypass -WindowStyle Hidden -File "' + $script + '" -Action monday-start'
    $taskAction = New-ScheduledTaskAction -Execute $shell -Argument $arguments -WorkingDirectory $aresRoot
    $trigger = New-ScheduledTaskTrigger -Once -At $at
    $principal = New-ScheduledTaskPrincipal -UserId ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType Interactive -RunLevel Limited
    $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -ExecutionTimeLimit ([TimeSpan]::FromMinutes(5))
    $registration = @{
        TaskName = $aresTask
        Action = $taskAction
        Trigger = $trigger
        Principal = $principal
        Settings = $settings
        Description = 'Refresh the Dhan master and ensure the ARES SHADOW collector and loopback dashboard are running.'
        Force = $true
        ErrorAction = 'Stop'
    }
    Register-ScheduledTask @registration | Out-Null
    Get-ScheduledTaskInfo -TaskName $aresTask -ErrorAction Stop | Select-Object TaskName,NextRunTime
    return
}

$lock = [IO.File]::Open((Join-Path $aresData 'connected-launcher.lock'), 'OpenOrCreate', 'ReadWrite', 'None')
try {
    $state = if (Test-Path -LiteralPath $aresManifest) {
        Get-Content -LiteralPath $aresManifest -Raw | ConvertFrom-Json -AsHashtable
    } else { @{} }
    if ($Action -eq 'monday-start') {
        Push-Location $aresRoot
        try {
            & $aresPython -m ares.master > (Join-Path $aresLog 'monday-master.log') 2>&1
            if ($LASTEXITCODE) { Write-Warning 'Dhan master refresh failed; using the last verified file if available.' }
        }
        finally { Pop-Location }
    }
    if ($Action -in 'start','monday-start') {
        if (-not (Get-AresProcess $state.Collector)) {
            $state.Collector = Start-AresProcess 'collector' '-m ares.main connected-shadow'
        }
        if (-not (Get-AresProcess $state.Dashboard)) {
            $state.Port = Get-FreeAresPort
            $state.Dashboard = Start-AresProcess 'dashboard' (
                "-m streamlit run src/ares/dashboard.py --server.address 127.0.0.1 --server.port $($state.Port) --server.headless true"
            )
        }
        $pending = "$aresManifest.new"
        $state | ConvertTo-Json -Depth 3 | Set-Content -LiteralPath $pending -Encoding utf8
        Move-Item -LiteralPath $pending -Destination $aresManifest -Force
    }
    if ($Action -eq 'stop') {
        foreach ($role in 'Dashboard','Collector') {
            $process = Get-AresProcess $state[$role]
            if ($process) {
                & taskkill.exe /PID $process.Id /T /F
                if ($LASTEXITCODE) { throw "Could not stop the recorded ARES $role process tree." }
            }
        }
    }
    [pscustomobject]@{
        Collector = [bool](Get-AresProcess $state.Collector)
        Dashboard = [bool](Get-AresProcess $state.Dashboard)
        DashboardUrl = if ($state.Port) { "http://127.0.0.1:$($state.Port)" }
    }
}
finally { $lock.Dispose() }
