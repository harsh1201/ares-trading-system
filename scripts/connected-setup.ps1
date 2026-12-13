$ErrorActionPreference = 'Stop'
$Host.UI.RawUI.WindowTitle = 'ARES Connected SHADOW Setup'
$aresRoot = Split-Path -Parent $PSScriptRoot
$env:PYTHONPATH = Join-Path $aresRoot 'src'
& (Join-Path $aresRoot '.venv/Scripts/python.exe') -m ares.onboard
