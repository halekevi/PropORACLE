#requires -Version 5.1
<#
.SYNOPSIS
  Fetch, score the props board, and stamp line history. No tickets and no Chrome payout.

.NOTES
  Windows: 4AM, 8AM, 4PM. Waits for refresh.lock so it does not overlap another PrizePicks pull.
  Sequential HTTP only. A 403 stops the pull.
#>
param(
    [Parameter(Mandatory)]
    [ValidateSet("4AM", "8AM", "4PM")]
    [string]$Window
)

$ErrorActionPreference = "Continue"
try { $Host.UI.RawUI.WindowTitle = "PropOracle - Fetch $Window" } catch { }
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
$env:PROPORACLE_REPO = $Root
$env:PYTHONUTF8 = "1"
$env:PROPORACLE_BET_WINDOW = $Window
$env:PROPORACLE_PP_FETCH_SPORTS = ""
$env:PROPORACLE_PIPELINE_SPORTS = ""

$LogsDir = Join-Path $Root "logs"
if (-not (Test-Path -LiteralPath $LogsDir)) {
    New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null
}
$WrapperLog = Join-Path $LogsDir ("task_fetch_{0}_{1:yyyy-MM-dd_HHmmss}.log" -f $Window, (Get-Date))
try { Start-Transcript -Path $WrapperLog -Append | Out-Null } catch { }

function Get-EasternToday {
    try {
        $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
        return [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tz).ToString("yyyy-MM-dd")
    } catch {
        return (Get-Date).ToString("yyyy-MM-dd")
    }
}

$Today = Get-EasternToday
$tag = "FETCH $Window"
$lockFile = Join-Path $Root "data\cache\refresh.lock"
$script:lockHeld = $false

function Get-FetchLockInfo {
    if (-not (Test-Path -LiteralPath $lockFile)) { return $null }
    $content = (Get-Content -LiteralPath $lockFile -ErrorAction SilentlyContinue | Select-Object -First 1)
    $lockPid = $null
    if ("$content" -match 'PID\s+(\d+)') { $lockPid = [int]$Matches[1] }
    $alive = $false
    if ($lockPid) { $alive = $null -ne (Get-Process -Id $lockPid -ErrorAction SilentlyContinue) }
    return @{ Content = "$content"; Alive = $alive }
}

function Release-FetchLock {
    if (-not $script:lockHeld) { return }
    Remove-Item -LiteralPath $lockFile -Force -ErrorAction SilentlyContinue
    $script:lockHeld = $false
    Write-Host "[$tag] refresh.lock released" -ForegroundColor DarkGray
}

$EnsurePull = Join-Path $PSScriptRoot "Ensure-CleanPull.ps1"
if (Test-Path -LiteralPath $EnsurePull) {
    Write-Host "[$tag] Pulling latest repository (main)..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[$tag]" -StashMessage ("proporacle-fetch-pre-pull-{0:yyyyMMdd_HHmmss}" -f (Get-Date))
    if ($LASTEXITCODE -eq 2) {
        & pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[$tag]" -SkipPull
    }
    if ($LASTEXITCODE -eq 2) {
        Write-Host "[$tag] FAILED: source-code conflicts block pull." -ForegroundColor Red
        try { Stop-Transcript | Out-Null } catch { }
        exit 128
    }
}

. (Join-Path $PSScriptRoot "Test-PrizePicksCooldown.ps1")
$cooldown = Get-PrizePicksCooldown -Root $Root
if ($cooldown.Active) {
    Write-Host "[$tag] SKIP fetch -- $($cooldown.Message)" -ForegroundColor Yellow
    try { Stop-Transcript | Out-Null } catch { }
    exit 0
}

$deadline = (Get-Date).AddMinutes(90)
while ($true) {
    $info = Get-FetchLockInfo
    if (-not $info -or -not $info.Alive) { break }
    if ((Get-Date) -ge $deadline) {
        Write-Host "[$tag] SKIP: refresh.lock still held after 90 min ($($info.Content))" -ForegroundColor Yellow
        try { Stop-Transcript | Out-Null } catch { }
        exit 1
    }
    Write-Host "[$tag] waiting for refresh.lock ($($info.Content))" -ForegroundColor DarkGray
    Start-Sleep -Seconds 30
}

$lockDir = Split-Path -Parent $lockFile
if (-not (Test-Path -LiteralPath $lockDir)) {
    New-Item -ItemType Directory -Path $lockDir -Force | Out-Null
}
$lockContent = "{0} | PID {1} | {2}" -f $tag, $PID, (Get-Date -Format "yyyy-MM-dd HH:mm:ss")
Set-Content -LiteralPath $lockFile -Value $lockContent -Encoding utf8
$script:lockHeld = $true
Write-Host "[$tag] refresh.lock acquired: $lockContent" -ForegroundColor DarkGray
$env:PROPORACLE_REFRESH_LOCK_OWNER_PID = "$PID"

$exitCode = 0
try {
    $ppHttp = Join-Path $Root "scripts\run_scheduled_pp_http.ps1"
    Write-Host "[$tag] Sequential PrizePicks HTTP for slate $Today" -ForegroundColor Cyan
    & pwsh -NoProfile -File $ppHttp -Date $Today -Window $Window -TennisDate $Today
    $httpExit = $LASTEXITCODE
    if ($httpExit -eq 2) {
        Write-Host "[$tag] PrizePicks cooldown -- stopping this window" -ForegroundColor Yellow
        $exitCode = 0
    } elseif ($httpExit -ne 0) {
        Write-Host "[$tag] HTTP fetch exit $httpExit" -ForegroundColor Yellow
        $exitCode = $httpExit
    }

    $stampPy = Join-Path $Root "scripts\stamp_fetch_window.py"
    if (Test-Path -LiteralPath $stampPy) {
        & py -3.14 -X utf8 $stampPy --date $Today --window $Window --archive-missing | Out-Null
    }
    $movePy = Join-Path $Root "scripts\report_line_movement.py"
    if (Test-Path -LiteralPath $movePy) {
        & py -3.14 -X utf8 $movePy --date $Today
    }

    if ($httpExit -ne 2) {
        $pipe = Join-Path $Root "run_pipeline.ps1"
        foreach ($nba in @(
            @{ Name = "NBA"; Args = @("-NBAOnly", "-SkipNbaPeriod") },
            @{ Name = "NBA1H"; Args = @("-NBA1HOnly") },
            @{ Name = "NBA1Q"; Args = @("-NBA1QOnly") }
        )) {
            Write-Host "[$tag] Score $($nba.Name)" -ForegroundColor Cyan
            $nbaArgs = @($nba.Args)
            & pwsh -NoProfile -File $pipe -Date $Today -TennisDate $Today -SkipFetch -SkipCombined -SkipPush -SkipDailyGrader -SkipLivePayoutCapture @nbaArgs
            if ($LASTEXITCODE -ne 0) {
                Write-Host "[$tag] $($nba.Name) score exit $LASTEXITCODE -- keeping last good board" -ForegroundColor Yellow
            }
        }
        Write-Host "[$tag] Score remaining sports" -ForegroundColor Cyan
        & pwsh -NoProfile -File $pipe -Date $Today -TennisDate $Today -SkipFetch -SkipCombined -SkipPush -SkipDailyGrader -SkipLivePayoutCapture -SkipNbaPeriod -ForceAll
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[$tag] sport score exit $LASTEXITCODE" -ForegroundColor Yellow
            if ($exitCode -eq 0) { $exitCode = $LASTEXITCODE }
        }
    }

    $publishWindow = Join-Path $Root "scripts\Publish-WindowLiveSite.ps1"
    if (Test-Path -LiteralPath $publishWindow) {
        & pwsh -NoProfile -File $publishWindow -Date $Today -TennisDate $Today -Window $Window -RepoRoot $Root `
            -CommitMessage "chore: live slate $Today $Window"
        if ($LASTEXITCODE -ne 0 -and $exitCode -eq 0) { $exitCode = $LASTEXITCODE }
    }
}
finally {
    Release-FetchLock
}

$scorecard = Join-Path $Root "scripts\run_job_scorecard.py"
if (Test-Path -LiteralPath $scorecard) {
    & py -3.14 -X utf8 $scorecard --root $Root --date $Today --job $Window
}
Write-Host "[$tag] done exit $exitCode" -ForegroundColor Green
try { Stop-Transcript | Out-Null } catch { }
exit $exitCode
