param(
    [Parameter(Mandatory=$true)][string]$Body,
    [string]$Secret = $env:WEBHOOK_SECRET
)
if (-not $Secret) {
    throw "Set -Secret or WEBHOOK_SECRET environment variable"
}
$ts = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$payload = "$ts.$Body"
$hmac = New-Object System.Security.Cryptography.HMACSHA256
$hmac.Key = [System.Text.Encoding]::UTF8.GetBytes($Secret)
$sigBytes = $hmac.ComputeHash([System.Text.Encoding]::UTF8.GetBytes($payload))
$hex = ($sigBytes | ForEach-Object { $_.ToString("x2") }) -join ""
Write-Output "t=$ts,v1=$hex"
