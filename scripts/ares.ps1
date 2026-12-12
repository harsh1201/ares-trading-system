param(
    [Parameter(Mandatory)][ValidateSet('run','demo','dashboard','demo-dashboard','telegram-login','benchmark')]
    [string]$Action,
    [int]$Samples = 200
)
$ErrorActionPreference = 'Stop'
Push-Location (Split-Path -Parent $PSScriptRoot)
try {
    $env:PYTHONPATH = Join-Path $PWD 'src'
    $env:STREAMLIT_BROWSER_GATHER_USAGE_STATS = 'false'
    $python = Join-Path $PWD '.venv/Scripts/python.exe'
    if (-not (Test-Path -LiteralPath $python)) {
        throw 'Project environment missing. Run uv sync from this directory.'
    }
    switch ($Action) {
        { $_ -in 'dashboard','demo-dashboard' } {
            $env:ARES_DASHBOARD_DEMO = if ($Action -eq 'demo-dashboard') { '1' } else { '0' }
            & $python -m streamlit run src/ares/dashboard.py --server.address 127.0.0.1 --server.headless true
        }
        default { & $python -m ares.main $Action --samples $Samples }
    }
    $exitCode = $LASTEXITCODE
}
finally {
    Pop-Location
}
exit $exitCode
