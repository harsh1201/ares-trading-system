import shutil
import subprocess
from pathlib import Path

import pytest


def test_launcher_state_recovery(tmp_path: Path) -> None:
    shell = shutil.which("pwsh")
    if not shell:
        pytest.skip("PowerShell 7 required")
    launcher = Path("scripts/connected.ps1").resolve()
    script = r"""
$ErrorActionPreference = 'Stop'
$source = Get-Content -LiteralPath $args[0] -Raw
Invoke-Expression $source.Substring($source.IndexOf('function Write-AresJson'), $source.IndexOf('function Invoke-AresTool') - $source.IndexOf('function Write-AresJson'))
Invoke-Expression $source.Substring($source.IndexOf('function Test-AresClosedSessionFlat'), $source.IndexOf('function Get-AresSessionState') - $source.IndexOf('function Test-AresClosedSessionFlat'))
$aresManifest = Join-Path $PWD 'state.json'
$aresSessionState = Join-Path $PWD 'session.json'
$aresDashboardPort = 18741
$aresShutdownTime = [timespan]::FromMinutes(935)
$Action = 'recover'
function Get-AresGuiPython { 'fixture.exe' }
function Get-CimInstance($Filter) { }
function Get-AresFlatStamp { 'fixture' }
$now = [datetimeoffset]::Now
foreach ($bad in $null,'',"{",([string][char]0 * 206),'[]','null','{"Profile":"native","Collector":{"Id":"1"}}') {
    if ($null -ne $bad) {
        [IO.File]::WriteAllText($aresManifest,$bad)
        [IO.File]::WriteAllText($aresSessionState,$bad)
    }
    if (Test-AresClosedSessionFlat native $now) { throw 'False flat' }
    1..2 | ForEach-Object {
        $state = Read-AresRuntime native
        if ($state.Profile -ne 'native' -or $state.Port -ne 18741 -or $state.Collector) { throw 'Invalid recovery' }
    }
}
$proof = @{Profile='native';Phase='shutdown';CheckedAt=$now.ToString('o');Date=$now.ToString('yyyy-MM-dd');FlatStamp='fixture';NativeFlat=$true;ShadowFlat=$true}
Write-AresJson $aresSessionState $proof
if (-not (Test-AresClosedSessionFlat native $now)) { throw 'Valid proof rejected' }
$proof.NativeFlat='false'
Write-AresJson $aresSessionState $proof
if (Test-AresClosedSessionFlat native $now) { throw 'Invalid proof accepted' }
[IO.File]::WriteAllText("$aresManifest.interrupted.tmp",'{')
if ((Read-AresRuntime shadow).Profile -ne 'native') { throw 'Partial file adopted' }
$lock = [IO.File]::Open($aresManifest,'Open','Read','Read')
try {
    try { Save-AresRuntime @{Profile='shadow'} } catch [IO.IOException], [UnauthorizedAccessException] { }
} finally { $lock.Dispose() }
if ($IsWindows -and (Read-AresRuntime shadow).Profile -ne 'native') { throw 'Lost original' }
"""
    check = tmp_path / "check.ps1"
    check.write_text(script, encoding="utf-8")
    subprocess.run(
        [shell, "-NoProfile", "-File", str(check), str(launcher)],
        cwd=tmp_path,
        check=True,
    )
