# PayGuard End-to-End Defense Command Center — Native Windows PowerShell Launcher
# Portable path resolution, auto-installs missing Python/Node dependencies,
# starts FastAPI (:8000) + React/Vite (:5173), and cleans up streaming jobs on exit.

$ErrorActionPreference = "Stop"

$WebappDir   = Split-Path -Parent $MyInvocation.MyCommand.Path
$RepoRoot    = Split-Path -Parent $WebappDir
$BackendDir  = Join-Path $WebappDir "backend"
$FrontendDir = Join-Path $WebappDir "frontend"

$BackendPort  = if ($env:BACKEND_PORT)  { $env:BACKEND_PORT }  else { "8000" }
$FrontendPort = if ($env:FRONTEND_PORT) { $env:FRONTEND_PORT } else { "5173" }

Write-Host "==================================================================" -ForegroundColor Cyan
Write-Host "  PayGuard End-to-End Defense Command Center (Windows PowerShell)" -ForegroundColor Cyan
Write-Host "  Repository Root : $RepoRoot" -ForegroundColor Gray
Write-Host "==================================================================" -ForegroundColor Cyan

# 1. Resolve or create Python virtual environment
$PyCandidates = @(
    (Join-Path $RepoRoot ".venv\Scripts\python.exe"),
    (Join-Path $WebappDir ".venv\Scripts\python.exe")
)
$PyBin = $PyCandidates | Where-Object { Test-Path $_ } | Select-Object -First 1

if (-not $PyBin) {
    Write-Host "[setup] Creating Python virtual environment at $RepoRoot\.venv ..." -ForegroundColor Yellow
    python -m venv (Join-Path $RepoRoot ".venv")
    $PyBin = Join-Path $RepoRoot ".venv\Scripts\python.exe"
}

& $PyBin -c "import fastapi, uvicorn, websockets, kafka" 2>$null
if ($LASTEXITCODE -ne 0) {
    Write-Host "[setup] Installing backend Python packages..." -ForegroundColor Yellow
    & $PyBin -m pip install --upgrade pip -q
    & $PyBin -m pip install -r (Join-Path $BackendDir "requirements.txt")
}
Write-Host "[ready] Python runtime : $PyBin" -ForegroundColor Green

# 2. Verify Node/Vite frontend dependencies
$NodeModules = Join-Path $FrontendDir "node_modules"
if (-not (Test-Path $NodeModules)) {
    Write-Host "[setup] Installing frontend npm packages..." -ForegroundColor Yellow
    Push-Location $FrontendDir
    npm install
    Pop-Location
}
Write-Host "[ready] Frontend deps  : $NodeModules" -ForegroundColor Green

# 3. Start FastAPI Backend (:8000) & Vite Frontend (:5173)
$BackendProc = $null
$FrontendProc = $null

try {
    Write-Host "[start] Launching FastAPI Backend on http://localhost:$BackendPort ..." -ForegroundColor Cyan
    $BackendProc = Start-Process -FilePath $PyBin `
        -ArgumentList @("-m", "uvicorn", "main:app", "--host", "0.0.0.0", "--port", $BackendPort, "--log-level", "info") `
        -WorkingDirectory $BackendDir `
        -NoNewWindow -PassThru

    # Wait for FastAPI health
    for ($i = 0; $i -lt 30; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri "http://127.0.0.1:$BackendPort/api/health" -UseBasicParsing -TimeoutSec 2
            if ($resp.StatusCode -eq 200) { break }
        } catch {
            Start-Sleep -Milliseconds 500
        }
    }

    Write-Host "[start] Launching React + Vite SOC UI on http://localhost:$FrontendPort ..." -ForegroundColor Cyan
    $NpmCmd = (Get-Command npm.cmd -ErrorAction SilentlyContinue).Source
    if (-not $NpmCmd) { $NpmCmd = "npm.cmd" }

    $FrontendProc = Start-Process -FilePath $NpmCmd `
        -ArgumentList @("run", "dev", "--", "--port", $FrontendPort) `
        -WorkingDirectory $FrontendDir `
        -NoNewWindow -PassThru

    Write-Host ""
    Write-Host "==================================================================" -ForegroundColor Green
    Write-Host "  PayGuard Command Center is LIVE:" -ForegroundColor Green
    Write-Host "    -> Defense Dashboard : http://localhost:$FrontendPort" -ForegroundColor White
    Write-Host "    -> Backend API Docs  : http://localhost:$BackendPort/docs" -ForegroundColor White
    Write-Host "  Press Ctrl+C to stop both servers and clean up streaming jobs." -ForegroundColor Yellow
    Write-Host "==================================================================" -ForegroundColor Green

    while (-not $BackendProc.HasExited -and -not $FrontendProc.HasExited) {
        Start-Sleep -Seconds 1
    }
}
finally {
    Write-Host "`n[PayGuard] Shutting down Defense Command Center..." -ForegroundColor Yellow
    try { Invoke-WebRequest -Method POST -Uri "http://127.0.0.1:$BackendPort/api/phase4b/stop" -UseBasicParsing -TimeoutSec 3 | Out-Null } catch {}
    try { docker exec payguard-jupyter pkill -f stream_fraud_detector.py 2>$null } catch {}

    if ($FrontendProc -and -not $FrontendProc.HasExited) {
        Stop-Process -Id $FrontendProc.Id -Force -ErrorAction SilentlyContinue
    }
    if ($BackendProc -and -not $BackendProc.HasExited) {
        Stop-Process -Id $BackendProc.Id -Force -ErrorAction SilentlyContinue
    }
    Write-Host "[PayGuard] Clean shutdown complete." -ForegroundColor Green
}
