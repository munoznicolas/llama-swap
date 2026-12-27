param(
    [string]$HostAlias = "qwen-worker",
    [int]$LocalPort = 8080,
    [int]$RemotePort = 8080
)

Write-Host "Abriendo tunel SSH: http://127.0.0.1:$LocalPort -> ${HostAlias}:127.0.0.1:$RemotePort" -ForegroundColor Cyan
Write-Host "UI de llama-swap: http://127.0.0.1:$LocalPort/ui" -ForegroundColor Green

ssh -N `
    -o ServerAliveInterval=30 `
    -o ServerAliveCountMax=3 `
    -o ExitOnForwardFailure=yes `
    -L "127.0.0.1:${LocalPort}:127.0.0.1:${RemotePort}" `
    $HostAlias
