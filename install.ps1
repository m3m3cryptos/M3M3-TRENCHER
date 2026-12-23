[CmdletBinding()]
param(
    [switch]$Dev
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

if ($env:OS -ne "Windows_NT") {
    throw "install.ps1 supports Windows only. On Linux run ./install.sh."
}

$RepoRoot = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location -LiteralPath $RepoRoot

function Test-Python312([string]$Executable, [string[]]$PrefixArgs = @()) {
    try {
        $version = & $Executable @PrefixArgs -c "import sys; print(f'{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}')" 2>$null
        if ($LASTEXITCODE -eq 0 -and $version -match '^3\.12\.') {
            return [pscustomobject]@{ Executable = $Executable; PrefixArgs = $PrefixArgs; Version = $version.Trim() }
        }
    } catch { }
    return $null
}

function Find-Python312 {
    if (Get-Command py -ErrorAction SilentlyContinue) {
        $candidate = Test-Python312 "py" @("-3.12")
        if ($candidate) { return $candidate }
    }
    foreach ($name in @("python3.12", "python")) {
        $command = Get-Command $name -ErrorAction SilentlyContinue
        if ($command) {
            $candidate = Test-Python312 $command.Source
            if ($candidate) { return $candidate }
        }
    }
    foreach ($path in @(
        "$env:LOCALAPPDATA\Programs\Python\Python312\python.exe",
        "$env:ProgramFiles\Python312\python.exe"
    )) {
        if (Test-Path -LiteralPath $path) {
            $candidate = Test-Python312 $path
            if ($candidate) { return $candidate }
        }
    }
    return $null
}

$Python = Find-Python312
if (-not $Python) {
    $Winget = Get-Command winget -ErrorAction SilentlyContinue
    if (-not $Winget) {
        throw "Python 3.12 was not found and winget is unavailable. Install official Python 3.12 from https://www.python.org/downloads/windows/, enable the py launcher, then rerun .\install.ps1."
    }
    Write-Host "Python 3.12 not found; installing official winget package Python.Python.3.12..."
    & $Winget.Source install --id Python.Python.3.12 --exact --source winget --accept-package-agreements --accept-source-agreements
    if ($LASTEXITCODE -ne 0) { throw "winget could not install Python 3.12. Install it manually and rerun." }
    $Python = Find-Python312
    if (-not $Python) { throw "Python 3.12 installation completed but was not detectable. Open a new terminal and rerun .\install.ps1." }
}

Write-Host "Selected Python: $($Python.Executable) $($Python.PrefixArgs -join ' ')"
Write-Host "Python version: $($Python.Version)"

$VenvPython = Join-Path $RepoRoot ".venv\Scripts\python.exe"
if (-not (Test-Path -LiteralPath $VenvPython)) {
    & $Python.Executable @($Python.PrefixArgs) -m venv (Join-Path $RepoRoot ".venv")
    if ($LASTEXITCODE -ne 0) { throw "Failed to create .venv with Python 3.12." }
}
$Venv = Test-Python312 $VenvPython
if (-not $Venv) { throw "Existing .venv is not Python 3.12. Preserve/remove it explicitly, then rerun; the installer will not replace it silently." }
Write-Host "Virtual environment: $VenvPython ($($Venv.Version))"

# Long Windows temp paths can exceed MAX_PATH in pip's editable-wheel cache.
$PreviousTemp = $env:TEMP
$PreviousTmp = $env:TMP
$PreviousTmpDir = $env:TMPDIR
try {
    $BuildTemp = Join-Path $RepoRoot ".venv/tmp"
    if ([IO.Path]::GetTempPath().Length -gt $BuildTemp.Length) {
        New-Item -ItemType Directory -Force -Path $BuildTemp | Out-Null
        $env:TEMP = $env:TMP = $env:TMPDIR = $BuildTemp
    }
    $InstallTarget = if ($Dev) { ".[test]" } else { "." }
    & $VenvPython -m pip install -e $InstallTarget
    if ($LASTEXITCODE -ne 0) { throw "Install failed. Check pip output, package index access and Windows path length." }
    & $VenvPython -m pip check
    if ($LASTEXITCODE -ne 0) { throw "Dependency checks failed." }
} finally {
    $env:TEMP = $PreviousTemp
    $env:TMP = $PreviousTmp
    $env:TMPDIR = $PreviousTmpDir
}

$EnvPath = Join-Path $RepoRoot ".env"
if (-not (Test-Path -LiteralPath $EnvPath)) {
    Copy-Item -LiteralPath (Join-Path $RepoRoot ".env.example") -Destination $EnvPath
    Write-Host "Created .env from .env.example; existing secrets were not generated."
} else {
    Write-Host "Preserved existing .env."
}

& $VenvPython -m m3m3.bootstrap
if ($LASTEXITCODE -ne 0) { throw "Canonical database bootstrap failed." }
& $VenvPython -m m3m3.install_preflight
if ($LASTEXITCODE -ne 0) { throw "First-install preflight failed." }

Write-Host "Core installation complete. Optional Node/npm/gmgn-cli/Ollama absence does not fail core installation."
Write-Host "Safe local start (fixture dashboard, no execution/signing):"
Write-Host ".\.venv\Scripts\python.exe -m m3m3.dashboard.server --mode fixture --host 127.0.0.1 --port 8765"
Write-Host "Mobile demo (separate terminal, use a unique test password):"
Write-Host ".\.venv\Scripts\python.exe -m m3m3.mobile_api.cli user add demo"
Write-Host ".\.venv\Scripts\python.exe -m m3m3.mobile_api.cli serve --mode fixture --host 127.0.0.1 --port 8766"
