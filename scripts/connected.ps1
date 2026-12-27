param(
    [Parameter(Mandatory)]
    [ValidateSet('start', 'recover', 'monday-start', 'market-start', 'schedule', 'schedule-market', 'schedule-recovery', 'status', 'stop', 'dashboard-start', 'schedule-dashboard')]
    [string]$Action,
    [switch]$Native,
    [switch]$SessionManaged,
    [string]$SchedulerShell,
    [ValidateSet('Interactive','S4U')]
    [string]$SchedulerLogon = 'Interactive'
)

$ErrorActionPreference = 'Stop'
$aresRoot = Split-Path -Parent $PSScriptRoot
$aresData = Join-Path $aresRoot 'data'
$aresLog = Join-Path $aresRoot 'logs'
$aresManifest = Join-Path $aresData 'connected-runtime.json'
$aresStopped = Join-Path $aresData 'connected-stopped.lock'
$aresSessionState = Join-Path $aresData 'connected-session.json'
$aresReconciliation = Join-Path $aresData 'connected-reconciliation.json'
$aresMasterProof = Join-Path $aresData 'connected-master.json'
$aresPythonPath = (Join-Path $aresRoot 'src') + ';' + (Join-Path $aresRoot '.venv/Lib/site-packages')
$aresTask = 'ARES Trading System - Connected SHADOW 2026-12-14'
$aresMarketTask = 'ARES Trading System - Connected SHADOW Weekday Startup'
$aresRecoveryTask = 'ARES Trading System - Connected SHADOW Recovery'
$aresDashboardTask = 'ARES Trading System - Dashboard Recovery'
$aresDashboardPort = 18741
$aresShutdownTime = [TimeSpan]::FromMinutes(935)
$env:PYTHONPATH = Join-Path $aresRoot 'src'
$env:ARES_CONNECTED_SHADOW = '1'
$env:ARES_NATIVE_LIVE_DASHBOARD = if ($Native) { '1' } else { '0' }
$env:ARES_SESSION_MANAGED = if ($Native -and $SessionManaged) { '1' } else { '0' }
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

function Get-AresGuiPython {
    # The uv venv's pythonw redirector can itself be a console executable.
    $venv = Join-Path $aresRoot '.venv/pyvenv.cfg'
    $homeLine = Get-Content -LiteralPath $venv | Where-Object { $_ -match '^home\s*=' } | Select-Object -First 1
    if (-not $homeLine) { throw 'ARES Python home is missing from its virtual environment.' }
    $pythonInstallDir = ($homeLine -split '=', 2)[1].Trim()
    $binary = [IO.Path]::GetFullPath((Join-Path $pythonInstallDir 'pythonw.exe'))
    $managed = (Join-Path $aresRoot '.uv-python') + [IO.Path]::DirectorySeparatorChar
    if (-not $binary.StartsWith($managed, [StringComparison]::OrdinalIgnoreCase)) {
        throw 'ARES scheduled Python must use the project-managed installation.'
    }
    $reader = [IO.BinaryReader]::new([IO.File]::OpenRead($binary))
    try {
        $reader.BaseStream.Position = 60
        $peOffset = $reader.ReadInt32()
        $reader.BaseStream.Position = $peOffset + 92
        if ($reader.ReadUInt16() -ne 2) { throw 'ARES scheduled Python must use the Windows GUI subsystem.' }
    } finally { $reader.Dispose() }
    return $binary
}

function Start-AresProcess([string]$Role, [string]$Arguments) {
    $launch = @{
        FilePath = Get-AresGuiPython
        Environment = @{ PYTHONPATH = $aresPythonPath }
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

function Start-AresDashboard($State) {
    if (Get-AresProcess $State.Dashboard) {
        if ($State.Port -ne $aresDashboardPort) { throw 'The recorded ARES dashboard is using a different port.' }
        return
    }
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, $aresDashboardPort)
    try {
        $listener.Server.ExclusiveAddressUse = $true
        $listener.Start()
    }
    catch [Net.Sockets.SocketException] { throw "ARES dashboard port $aresDashboardPort is already in use." }
    finally { $listener.Stop() }
    $State.Port = $aresDashboardPort
    $State.Dashboard = Start-AresProcess 'dashboard' (
        "-m streamlit run src/ares/dashboard.py --server.address 127.0.0.1 --server.port $aresDashboardPort --server.headless true"
    )
    Save-AresRuntime $State
}

function Write-AresJson($Path, $Record) {
    $bytes = [Text.Encoding]::UTF8.GetBytes(($Record | ConvertTo-Json -Depth 3))
    $pending = "$Path.$([guid]::NewGuid()).tmp"
    try {
        $stream = [IO.File]::Open($pending, 'CreateNew', 'Write', 'None')
        try {
            $stream.Write($bytes, 0, $bytes.Length)
            $stream.Flush($true)
        } finally { $stream.Dispose() }
        [IO.File]::Move($pending, $Path, $true)
    } finally { [IO.File]::Delete($pending) }
}

function Test-AresRuntime($Record) {
    if ($Record -isnot [System.Collections.IDictionary] -or
        $Record.Profile -isnot [string] -or $Record.Profile -cnotin 'native','shadow' -or
        ($null -ne $Record.Port -and ($Record.Port -isnot [long] -and $Record.Port -isnot [int] -or $Record.Port -ne $aresDashboardPort)) -or
        ($Record.Dashboard -and $Record.Port -ne $aresDashboardPort)) { return $false }
    foreach ($role in 'Collector','Dashboard') {
        $item = $Record[$role]
        if ($null -eq $item) { continue }
        if ($item -isnot [System.Collections.IDictionary] -or
            $item.Id -isnot [long] -and $item.Id -isnot [int] -or
            $item.Id -le 0 -or $item.Id -gt [int]::MaxValue -or
            $item.StartTicks -isnot [long] -or $item.StartTicks -le 0) { return $false }
    }
    return $true
}

function Save-AresRuntime($State) {
    if (-not (Test-AresRuntime $State)) { throw 'Invalid ARES launcher state.' }
    Write-AresJson $aresManifest $State
}

function Read-AresRuntime([string]$Profile) {
    if (Test-Path -LiteralPath $aresManifest) {
        try {
            $record = Get-Content -LiteralPath $aresManifest -Raw | ConvertFrom-Json -AsHashtable -NoEnumerate
            if (Test-AresRuntime $record) { return $record }
        } catch [System.ArgumentException] { }
    }
    # The launcher lock covers discovery and publication. Never adopt a PID by name alone.
    $record = @{ Profile=$Profile; Port=$aresDashboardPort }
    $python = Get-AresGuiPython
    foreach ($candidate in Get-CimInstance Win32_Process -Filter "Name='pythonw.exe'" -ErrorAction Stop) {
        if ($candidate.ExecutablePath -ne $python) { continue }
        if ($candidate.CommandLine -match '\s-m ares\.main connected-(native|shadow)\s*$') {
            $role = 'Collector'
            $record.Profile = $Matches[1]
        } elseif ($candidate.CommandLine -match "\s-m streamlit run src/ares/dashboard\.py --server\.address 127\.0\.0\.1 --server\.port $aresDashboardPort --server\.headless true\s*$") {
            $role = 'Dashboard'
        } else { continue }
        if ($record.ContainsKey($role)) { throw "Ambiguous ARES $role processes." }
        $process = Get-Process -Id $candidate.ProcessId -ErrorAction Stop
        if ($process.Path -ne $python -or
            [Math]::Abs(($process.StartTime - $candidate.CreationDate).TotalMilliseconds) -gt 1) {
            throw 'ARES process identity changed during recovery.'
        }
        $record[$role] = @{ Id=$process.Id; StartTicks=$process.StartTime.ToUniversalTime().Ticks }
    }
    if ($Action -ne 'status') { Save-AresRuntime $record }
    return $record
}

function Invoke-AresTool([string]$Executable, [string[]]$Arguments) {
    $start = [Diagnostics.ProcessStartInfo]::new($Executable)
    $start.WorkingDirectory = $aresRoot
    $start.Environment["PYTHONPATH"] = $aresPythonPath
    $start.UseShellExecute = $false
    $start.CreateNoWindow = $true
    $start.RedirectStandardOutput = $true
    $start.RedirectStandardError = $true
    foreach ($argument in $Arguments) { $start.ArgumentList.Add($argument) }
    $process = [Diagnostics.Process]::Start($start)
    try {
        $stdout = $process.StandardOutput.ReadToEndAsync()
        $stderr = $process.StandardError.ReadToEndAsync()
        $process.WaitForExit()
        $global:LASTEXITCODE = $process.ExitCode
        $errorText = $stderr.GetAwaiter().GetResult()
        if ($errorText) { Write-Warning $errorText.TrimEnd() }
        $stdout.GetAwaiter().GetResult().TrimEnd()
    } finally { $process.Dispose() }
}

function New-AresTaskAction([string]$Startup, [string]$Shell, [bool]$UseNative, [bool]$Managed) {
    $script = Join-Path $PSScriptRoot 'connected-task.py'
    $arguments = '"' + $script + '" "' + $Shell + '" ' + $Startup
    if ($UseNative) { $arguments += ' --native' }
    if ($Managed) { $arguments += ' --session-managed' }
    New-ScheduledTaskAction -Execute (Get-AresGuiPython) -Argument $arguments -WorkingDirectory $aresRoot
}

function Get-AresSchedulerShell {
    $shell = if ($SchedulerShell) { (Resolve-Path -LiteralPath $SchedulerShell).ProviderPath }
        else { (Get-Process -Id $PID).Path }
    if ($shell -match '[\\/]codex-runtimes[\\/]' -or (Split-Path -Leaf $shell) -ne 'pwsh.exe') {
        throw 'Register ARES with a durable PowerShell 7 executable.'
    }
    $shell
}

function Get-AresMasterStamp {
    $master = Get-Item -LiteralPath (Join-Path $aresData 'instruments.csv') -ErrorAction SilentlyContinue
    if ($master) { "$($master.Length)/$($master.LastWriteTimeUtc.Ticks)" }
}

function Test-AresMasterRefreshed([string]$Day) {
    if (-not (Test-Path -LiteralPath $aresMasterProof)) { return $false }
    try {
        $proof = Get-Content -LiteralPath $aresMasterProof -Raw | ConvertFrom-Json -DateKind String
        return ($proof.Date -eq $Day -and $proof.Stamp -and $proof.Stamp -eq (Get-AresMasterStamp))
    } catch { return $false }
}

function Assert-NativeProfile {
    Invoke-AresTool (Get-AresGuiPython) @('-c', "from ares.config import load_secrets,load_settings; s=load_settings(native=True); c=load_secrets(native=True); raise SystemExit(0 if s.normal_live_authorized and s.native_live_account and s.native_live_account == c.dhan_id and c.dhan_token and c.control else 1)")
    if ($LASTEXITCODE) { throw 'Native ARES profile is not authorized or its account configuration is incomplete.' }
}

function Stop-AresCollector($State) {
    $process = Get-AresProcess $State.Collector
    if ($process) {
        Invoke-AresTool (Join-Path $env:SystemRoot 'System32/taskkill.exe') @('/PID', [string]$process.Id, '/T', '/F')
        if ($LASTEXITCODE) { throw 'Could not stop the recorded ARES collector process tree.' }
    }
}

function Get-AresFlatStamp {
    # Ignore SQLite SHM bookkeeping. Persistent ledger or account config changes invalidate the proof.
    $paths = @('ares.sqlite3', 'ares.sqlite3-wal', 'ares-native.sqlite3', 'ares-native.sqlite3-wal',
        'private/native.toml', 'private/.env.native', '../config/local.toml')
    $parts = foreach ($name in $paths) {
        $path = Join-Path $aresData $name
        if (Test-Path -LiteralPath $path) {
            $item = Get-Item -LiteralPath $path -Force
            "$($item.Length)/$($item.LastWriteTimeUtc.Ticks)"
        } else { '-' }
    }
    $parts -join '|'
}

function Test-AresClosedSessionFlat([string]$Profile, [DateTimeOffset]$Now) {
    if (-not (Test-Path -LiteralPath $aresSessionState)) { return $false }
    try {
        $record = Get-Content -LiteralPath $aresSessionState -Raw | ConvertFrom-Json -DateKind String -NoEnumerate
        if ($record -isnot [pscustomobject] -or $record.Profile -cne $Profile -or
            $record.ShadowFlat -isnot [bool] -or -not $record.ShadowFlat -or
            $record.NativeFlat -isnot [bool] -or -not $record.NativeFlat -or
            $record.Profile -isnot [string] -or $record.Date -isnot [string] -or
            $record.CheckedAt -isnot [string] -or $record.Phase -isnot [string] -or
            $record.FlatStamp -isnot [string] -or -not $record.FlatStamp -or
            $record.Phase -cnotin 'shutdown','recovery') { return $false }
        $checkedAt = [DateTimeOffset]::ParseExact($record.CheckedAt, 'o', [CultureInfo]::InvariantCulture)
        if ($record.Date -cne $checkedAt.ToString('yyyy-MM-dd')) { return $false }
        $age = $Now - $checkedAt
        $todayClose = [DateTimeOffset]::new($Now.Date.Add($aresShutdownTime), $Now.Offset)
        if ($Now.DayOfWeek -notin 'Saturday','Sunday' -and $Now -ge $todayClose -and $checkedAt -lt $todayClose) {
            return $false
        }
        return ($age.TotalSeconds -ge 0 -and $age.TotalHours -lt 18 -and
            $record.FlatStamp -eq (Get-AresFlatStamp))
    } catch {
        return $false
    }
}

function Get-AresSessionState([string]$Profile, [string]$Phase, [DateTimeOffset]$Now) {
    $stamp = Get-AresFlatStamp
    $payload = Invoke-AresTool (Get-AresGuiPython) @('-m', 'ares.session', $Profile)
    if ($LASTEXITCODE) { throw 'ARES session exposure could not be verified.' }
    $snapshot = $payload | ConvertFrom-Json
    if ($snapshot.shadow_flat -isnot [bool] -or $snapshot.native_flat -isnot [bool]) {
        throw 'ARES session exposure checks returned invalid evidence.'
    }
    $record = [ordered]@{
        Date = $Now.ToString('yyyy-MM-dd')
        CheckedAt = $Now.ToString('o')
        Phase = $Phase
        Profile = $Profile
        FlatStamp = if ($snapshot.shadow_flat -and $snapshot.native_flat -and $stamp -eq (Get-AresFlatStamp)) { $stamp }
        ShadowFlat = $snapshot.shadow_flat
        NativeFlat = $snapshot.native_flat
    }
    $report = if ($Phase -eq 'reconciliation') { $aresReconciliation } else { $aresSessionState }
    Write-AresJson $report $record
    return [bool]($snapshot.shadow_flat -and $snapshot.native_flat)
}

if ($Action -eq 'schedule-dashboard') {
    $shell = Get-AresSchedulerShell
    $taskAction = New-AresTaskAction 'dashboard-start' $shell ([bool]$Native) $false
    $identity = [Security.Principal.WindowsIdentity]::GetCurrent().Name
    $triggers = @(
        New-ScheduledTaskTrigger -AtLogOn -User $identity
        New-ScheduledTaskTrigger -Once -At ([DateTime]::Now.AddMinutes(1)) -RepetitionInterval ([TimeSpan]::FromMinutes(1))
    )
    $principal = New-ScheduledTaskPrincipal -UserId $identity -LogonType $SchedulerLogon -RunLevel Limited
    $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::FromMinutes(2))
    Register-ScheduledTask -TaskName $aresDashboardTask -TaskPath '\' -Action $taskAction -Trigger $triggers -Principal $principal -Settings $settings -Description 'Keep only the ARES loopback dashboard available independently of the trading collector.' -Force | Out-Null
    Get-ScheduledTaskInfo -TaskPath '\' -TaskName $aresDashboardTask | Select-Object TaskName,NextRunTime
    return
}

if ($Action -in 'schedule','schedule-market','schedule-recovery') {
    if ($Native) {
        Invoke-AresTool (Get-AresGuiPython) @('-c', "from ares.config import load_settings; raise SystemExit(0 if load_settings(native=True).native_startup_live else 1)")
        if ($LASTEXITCODE) { throw 'The ARES native profile has no explicit LIVE startup request.' }
    }
    $recovery = $Action -eq 'schedule-recovery'
    $weekdays = $Action -eq 'schedule-market'
    $at = [DateTimeOffset]::Parse('2026-12-14T08:30:00+05:30').LocalDateTime
    if ($weekdays) {
        $at = [DateTimeOffset]::UtcNow.ToOffset([TimeSpan]::FromMinutes(330)).Date.AddDays(1).AddHours(8.5)
        $at = [DateTimeOffset]::new($at, [TimeSpan]::FromMinutes(330)).LocalDateTime
    }
    if ($recovery) {
        $ist = [TimeSpan]::FromMinutes(330)
        $local = [DateTimeOffset]::UtcNow.ToOffset($ist)
        $next = $local.Date.AddHours(8.5).AddMinutes(1)
        if ($local.TimeOfDay -ge $aresShutdownTime) {
            $next = $next.AddDays(1)
        } elseif ($local.DateTime -ge $next) {
            $next = $local.Date.AddMinutes([Math]::Floor($local.TimeOfDay.TotalMinutes) + 1)
        }
        $at = [DateTimeOffset]::new($next, $ist).LocalDateTime
    }
    $shell = Get-AresSchedulerShell
    $startup = if ($recovery) { 'recover' } elseif ($weekdays) { 'market-start' } else { 'monday-start' }
    $taskAction = New-AresTaskAction $startup $shell ([bool]$Native) ($weekdays -or $recovery)
    $trigger = if ($recovery) {
        New-ScheduledTaskTrigger -Once -At $at -RepetitionInterval ([TimeSpan]::FromMinutes(1))
    } elseif ($weekdays -and $Native) {
        New-ScheduledTaskTrigger -Daily -At $at
    } elseif ($weekdays) {
        New-ScheduledTaskTrigger -Weekly -At $at -DaysOfWeek Monday,Tuesday,Wednesday,Thursday,Friday
    } else { New-ScheduledTaskTrigger -Once -At $at }
    $principal = New-ScheduledTaskPrincipal -UserId ([Security.Principal.WindowsIdentity]::GetCurrent().Name) -LogonType $SchedulerLogon -RunLevel Limited
    $power = if ($Native) { @{AllowStartIfOnBatteries=$true;DontStopIfGoingOnBatteries=$true} }
        else { @{} }
    if ($Native -and $weekdays) { $power.WakeToRun = $true }
    $settings = New-ScheduledTaskSettingsSet -StartWhenAvailable -MultipleInstances IgnoreNew -ExecutionTimeLimit ([TimeSpan]::FromMinutes(5)) @power
    $registration = @{
        TaskName = if ($recovery) { $aresRecoveryTask } elseif ($weekdays) { $aresMarketTask } else { $aresTask }
        TaskPath = '\'
        Action = $taskAction
        Trigger = $trigger
        Principal = $principal
        Settings = $settings
        Description = if ($recovery) {
            'Recover only ARES during its session, verify exposure at close, and stop after 15:35 IST when flat.'
        } else { 'Refresh the Dhan master and start the configured ARES collector.' }
        Force = $true
        ErrorAction = 'Stop'
    }
    Register-ScheduledTask @registration | Out-Null
    Get-ScheduledTaskInfo -TaskPath '\' -TaskName $registration.TaskName -ErrorAction Stop | Select-Object TaskName,NextRunTime
    return
}

$lockPath = Join-Path $aresData 'connected-launcher.lock'
$deadline = [DateTime]::UtcNow.AddSeconds(15)
while ($true) {
    try {
        $lock = [IO.File]::Open($lockPath, 'OpenOrCreate', 'ReadWrite', 'None')
        break
    } catch [IO.IOException] {
        if ([DateTime]::UtcNow -ge $deadline) { throw }
        Start-Sleep -Milliseconds 200
    }
}
try {
    $profile = if ($Native) { 'native' } else { 'shadow' }
    $state = Read-AresRuntime $profile
    $now = [DateTimeOffset]::UtcNow.ToOffset([TimeSpan]::FromMinutes(330))
    $today = $now.ToString('yyyy-MM-dd')
    $inWindow = $false
    $currentProfile = if ($state.Profile) { $state.Profile } else { 'shadow' }
    if ($Action -eq 'dashboard-start') {
        Start-AresDashboard $state
    }
    if ($Action -notin 'status','dashboard-start' -and $currentProfile -ne $profile -and
        (Get-AresProcess $state.Collector)) {
        throw 'A different ARES collector profile is running. Stop that collector before switching.'
    }
    if ($SessionManaged -and $Action -in 'recover','market-start') {
        # Manual stop always wins. The scheduled flat shutdown leaves no manual-stop marker.
        if (Test-Path -LiteralPath $aresStopped) { return }
        $tradingDay = $now.DayOfWeek -notin 'Saturday','Sunday'
        if ($Native) {
            $calendar = Invoke-AresTool (Get-AresGuiPython) @('-m','ares.trading_calendar')
            $tradingDay = ($LASTEXITCODE -eq 0 -and ([string]$calendar).Trim() -eq 'open')
        }
        $inWindow = $tradingDay -and
            $now.TimeOfDay -ge [TimeSpan]::FromHours(8.5) -and
            $now.TimeOfDay -lt $aresShutdownTime
        $running = Get-AresProcess $state.Collector
        if ($Native -and $currentProfile -ne 'native' -and -not $inWindow) { return }
        if ($inWindow -and $now.TimeOfDay -ge [TimeSpan]::FromMinutes(930)) {
            $previous = if (Test-Path -LiteralPath $aresReconciliation) {
                Get-Content -LiteralPath $aresReconciliation -Raw | ConvertFrom-Json
            }
            if ($previous.Date -ne $now.ToString('yyyy-MM-dd') -or $previous.Phase -ne 'reconciliation') {
                Get-AresSessionState $profile 'reconciliation' $now | Out-Null
            }
        }
        if (-not $inWindow) {
            if (-not ($running -or $Native)) { return }
            if (-not $running -and (Test-AresClosedSessionFlat $profile $now)) { return }
            if (-not $tradingDay -or $now.TimeOfDay -ge $aresShutdownTime) {
                if (Get-AresSessionState $profile 'shutdown' $now) {
                    Stop-AresCollector $state
                    'ARES collector stopped after confirming both ledgers flat.'
                    return
                }
                if ($running) { 'ARES kept running because exposure could not be cleared.' }
            } elseif (-not $Native -or (Get-AresSessionState $profile 'recovery' $now)) {
                return
            }
            if (-not $Native -or $Action -ne 'recover') { return }
        }
    }
    if ($Action -in 'monday-start','market-start' -or ($Native -and $inWindow -and $Action -eq 'recover')) {
        Push-Location $aresRoot
        try {
            if (-not (Test-AresMasterRefreshed $today)) {
                # Replacing the file reloads the collector. Defer that while it manages exposure.
                if (-not $Native -or -not (Get-AresProcess $state.Collector) -or
                    (Get-AresSessionState $profile 'master-refresh' $now)) {
                    $masterLog = if ($Action -eq 'monday-start') { 'monday-master.log' } else { 'market-master.log' }
                    Invoke-AresTool (Get-AresGuiPython) @('-m','ares.master') *> (Join-Path $aresLog $masterLog)
                    if ($LASTEXITCODE) {
                        Write-Warning 'Dhan master refresh failed; using the last verified file for recovery if available.'
                    } else {
                        @{ Date=$today; Stamp=(Get-AresMasterStamp) } | ConvertTo-Json |
                            Set-Content -LiteralPath $aresMasterProof -Encoding utf8
                    }
                }
            }
        }
        finally { Pop-Location }
    }
    if (($Action -eq 'start') -and (Test-Path -LiteralPath $aresStopped)) {
        Remove-Item -LiteralPath $aresStopped
    }
    if ($Action -in 'start','recover','monday-start','market-start' -and -not (Test-Path -LiteralPath $aresStopped)) {
        if ($Native -and $currentProfile -ne 'native') {
            $preflight = Invoke-AresTool (Get-AresGuiPython) @("-m", "ares.native_preflight")
            $passed = $LASTEXITCODE -eq 0
            $preflight | Set-Content -LiteralPath (Join-Path $aresLog 'native-startup-preflight.log') -Encoding utf8
            if (-not $passed) {
                throw 'Native startup blocked by the ARES preflight. See the project startup log.'
            }
        }
        $state.Profile = $profile
        if (-not (Get-AresProcess $state.Collector)) {
            if ($Native) { Assert-NativeProfile }
            $collectorAction = if ($Native) { 'connected-native' } else { 'connected-shadow' }
            $state.Collector = Start-AresProcess 'collector' "-m ares.main $collectorAction"
            Save-AresRuntime $state
        }
    }
    if ($Action -eq 'stop') {
        [IO.File]::WriteAllText($aresStopped, '')
        Stop-AresCollector $state
    }
    [pscustomobject]@{
        Collector = [bool](Get-AresProcess $state.Collector)
        Dashboard = [bool](Get-AresProcess $state.Dashboard)
        DashboardUrl = if ($state.Port) { "http://127.0.0.1:$($state.Port)" }
    }
}
finally { $lock.Dispose() }
