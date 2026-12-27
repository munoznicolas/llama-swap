$ErrorActionPreference = 'Continue'
$BaseDir = 'C:\tools\llama-swap'
$ExePath = Join-Path $BaseDir 'llama-swap.exe'
$ConfigPath = Join-Path $BaseDir 'config.yaml'
$LogPath = Join-Path $BaseDir 'llama_swap.log'

# Bind strictly to localhost; remote clients connect via SSH tunnel.
& $ExePath --config $ConfigPath --listen '127.0.0.1:8080' 2>&1 | Out-File -FilePath $LogPath -Encoding utf8 -Append
