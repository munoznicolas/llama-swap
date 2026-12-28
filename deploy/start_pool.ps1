param(
    [string]$RepoDir = "C:\Users\munoz\.gemini\antigravity\scratch\llama-swap"
)

$ErrorActionPreference = "Stop"

$PoolProxyExe = Join-Path $RepoDir "build\pool-proxy.exe"
$PoolConfig   = Join-Path $RepoDir "deploy\pool.yaml"

Write-Host "Iniciando LLM Gateway (supervisor unico) en http://127.0.0.1:8080" -ForegroundColor Cyan
Write-Host "  UI de topologia: http://127.0.0.1:8080/pool/ui/" -ForegroundColor Green
Write-Host "  Estado JSON:     http://127.0.0.1:8080/pool/status" -ForegroundColor DarkGray
& $PoolProxyExe --config $PoolConfig
