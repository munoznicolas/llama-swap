param(
    [string]$RepoDir = "C:\Users\munoz\.gemini\antigravity\scratch\llama-swap",
    [string]$RemoteHost = "qwen-worker"
)

$ErrorActionPreference = "Stop"

$LlamaSwapExe = Join-Path $RepoDir "build\llama-swap.exe"
$PoolProxyExe = Join-Path $RepoDir "build\pool-proxy.exe"
$LocalConfig  = Join-Path $RepoDir "deploy\config.local.yaml"
$PoolConfig   = Join-Path $RepoDir "deploy\pool.yaml"

function Test-PortReady([int]$Port) {
    try {
        Invoke-WebRequest -Uri "http://127.0.0.1:$Port/v1/models" -TimeoutSec 2 -UseBasicParsing | Out-Null
        return $true
    } catch {
        return $false
    }
}

Write-Host "=== [1/3] llama-swap local (127.0.0.1:8081) ===" -ForegroundColor Cyan
if (-not (Test-PortReady 8081)) {
    Start-Process -FilePath $LlamaSwapExe `
        -ArgumentList "--config", $LocalConfig, "--listen", "127.0.0.1:8081" `
        -WindowStyle Minimized
    Start-Sleep -Seconds 2
}
if (Test-PortReady 8081) {
    Write-Host "  OK: local-pc activo en http://127.0.0.1:8081" -ForegroundColor Green
} else {
    Write-Host "  AVISO: local-pc no respondio en :8081" -ForegroundColor Yellow
}

Write-Host "=== [2/3] Tunel SSH hacia $RemoteHost (127.0.0.1:8082) ===" -ForegroundColor Cyan
if (-not (Test-PortReady 8082)) {
    Start-Process -FilePath "ssh" `
        -ArgumentList "-N","-o","ServerAliveInterval=30","-o","ServerAliveCountMax=3","-o","ExitOnForwardFailure=yes","-L","127.0.0.1:8082:127.0.0.1:8080",$RemoteHost `
        -WindowStyle Minimized
    for ($i = 0; $i -lt 10; $i++) {
        if (Test-PortReady 8082) { break }
        Start-Sleep -Milliseconds 500
    }
}
if (Test-PortReady 8082) {
    Write-Host "  OK: $RemoteHost activo en http://127.0.0.1:8082" -ForegroundColor Green
} else {
    Write-Host "  AVISO: $RemoteHost no disponible ahora (el pool seguira funcionando con local-pc)." -ForegroundColor Yellow
}

Write-Host "=== [3/3] Iniciando pool-proxy en http://127.0.0.1:8080 ===" -ForegroundColor Cyan
Write-Host "  UI de topologia: http://127.0.0.1:8080/pool/ui/" -ForegroundColor Green
Write-Host "  Estado JSON:     http://127.0.0.1:8080/pool/status" -ForegroundColor DarkGray
Write-Host "  Pausar tu PC:    Invoke-RestMethod -Method Post http://127.0.0.1:8080/pool/workers/local-pc/pause" -ForegroundColor DarkGray
& $PoolProxyExe --config $PoolConfig
