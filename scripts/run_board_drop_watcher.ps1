# Board-drop watcher: one PrizePicks /leagues read on the warm CDP session.
# Schedule suggestion (do NOT auto-register here): every 45 min, 2:00 PM–1:00 AM ET.
# Skips when refresh.lock is held or DataDome cooldown is active.
# Stops after first 403 (stamp + pp_403_log.jsonl).

param(
    [string]$CdpUrl = "http://127.0.0.1:9222",
    [switch]$SummaryOnly,
    [string]$Date = ""
)

$ErrorActionPreference = "Continue"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $Root

$stamp = Join-Path $Root "data\cache\pp_datadome_cooldown.stamp"
if ((-not $SummaryOnly) -and (Test-Path -LiteralPath $stamp)) {
    $raw = (Get-Content -LiteralPath $stamp -Raw).Trim()
    $until = 0.0
    if ([double]::TryParse($raw, [ref]$until)) {
        $left = $until - [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        if ($left -gt 0) {
            Write-Host "[board-drop] SKIP DataDome cooldown ${left}s left"
            exit 0
        }
    }
}

$lockFile = Join-Path $Root "data\cache\refresh.lock"
if ((-not $SummaryOnly) -and (Test-Path -LiteralPath $lockFile)) {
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
        Write-Host "[board-drop] SKIP refresh.lock held (ageMin=$([int]$ageMin)): $line"
        exit 0
    }
}

$pyArgs = @("-3.14", "scripts\watch_board_drop.py", "--cdp", $CdpUrl, "--also-summary")
if ($SummaryOnly) {
    $pyArgs = @("-3.14", "scripts\watch_board_drop.py", "--summary-only")
}
if ($Date) { $pyArgs += @("--date", $Date) }

Write-Host "[board-drop] $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') starting"
& py @pyArgs
$code = $LASTEXITCODE
Write-Host "[board-drop] exit $code"
exit $code
