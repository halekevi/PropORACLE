# Light PrizePicks Discount / taco watcher (every 30-60 min between fetch windows).
# Skips when a full refresh holds data/cache/refresh.lock.
# One CDP session, cooldown between leagues. Hidden console OK.

param(
    [double]$CooldownSeconds = 4.0,
    [switch]$DryRun
)

$ErrorActionPreference = "Continue"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $Root

$lockFile = Join-Path $Root "data\cache\refresh.lock"
if (Test-Path -LiteralPath $lockFile) {
    $ageMin = ((Get-Date) - (Get-Item -LiteralPath $lockFile).LastWriteTime).TotalMinutes
    $line = ""
    try { $line = (Get-Content -LiteralPath $lockFile -TotalCount 1 -ErrorAction SilentlyContinue) } catch {}
    $alive = $false
    if ($line -match '(\d{2,})') {
        $pidTok = [int]$Matches[1]
        try {
            $p = Get-Process -Id $pidTok -ErrorAction SilentlyContinue
            if ($p) { $alive = $true }
        } catch {}
    }
    if ($alive -and $ageMin -lt 180) {
        Write-Host "[promo-watch] SKIP refresh.lock held (ageMin=$([int]$ageMin)): $line"
        exit 0
    }
}

$pyArgs = @("-3.14", "scripts\watch_pp_promos.py", "--cooldown", "$CooldownSeconds")
if ($DryRun) { $pyArgs += "--dry-run" }

Write-Host "[promo-watch] $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') starting"
& py @pyArgs
$code = $LASTEXITCODE
Write-Host "[promo-watch] exit $code"
exit $code
