$ErrorActionPreference = "Stop"
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $here

$venv = Join-Path $here ".venv"
$py = Join-Path $venv "Scripts\python.exe"
if (-not (Test-Path $py)) {
    Write-Host "Preparing Python environment (first run only)..."
    python -m venv $venv
}
& $py -m pip install --quiet --disable-pip-version-check -r (Join-Path $here "requirements.txt")

$tokenFile = Join-Path $here "relay-token.txt"
if (Test-Path $tokenFile) {
    $token = (Get-Content $tokenFile -Raw).Trim()
} else {
    $token = (& $py -c "import secrets; print(secrets.token_urlsafe(18))").Trim()
    Set-Content -Path $tokenFile -Value $token -Encoding ascii -NoNewline
}
if (-not $token) {
    $token = "toby-secret"
    Set-Content -Path $tokenFile -Value $token -Encoding ascii -NoNewline
}

$port = if ($env:PORT) { $env:PORT } else { "10000" }
$env:RELAY_TOKEN = $token
$env:PORT = $port

$ip = ""
try {
    $ip = [string](Get-NetIPAddress -AddressFamily IPv4 -ErrorAction Stop |
        Where-Object { $_.IPAddress -notlike "127.*" -and $_.IPAddress -notlike "169.254.*" -and $_.PrefixOrigin -ne "WellKnown" } |
        Select-Object -First 1 -ExpandProperty IPAddress)
} catch { $ip = "" }

$localUrl = "http://127.0.0.1:$port"
$adminUrl = "$localUrl/admin?token=$token"
Write-Host ""
Write-Host "=================================================="
Write-Host " TOBY TV relay - running on this computer"
Write-Host "=================================================="
Write-Host " Admin page (this PC):   $adminUrl"
if ($ip) {
    Write-Host " App server URL (LAN):   http://${ip}:$port"
} else {
    Write-Host " App server URL (LAN):   http://YOUR-PC-IP:${port}"
}
Write-Host " App token:              $token"
Write-Host ""
Write-Host " Keep this window open while you use the app."
Write-Host " Press Ctrl+C to stop the server."
Write-Host "=================================================="
Write-Host ""

try { Start-Process $adminUrl } catch { }
& $py (Join-Path $here "app.py")
