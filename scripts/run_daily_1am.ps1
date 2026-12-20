#requires -Version 5.1
<#
.SYNOPSIS
  Scheduled 1:00 AM overnight update: fetch, change-check vs 9PM, conditional rebuild, publish.

.NOTES
  Initial scrape + live publish is 9PM day-ahead (run_daily_day_ahead.ps1).
  This job is the overnight **update** + payout CDP republish of that slate.
  Same change-check as 10:30 / 4:30 (stamp_fetch_window → last_line_window.json):
  skip pipeline + tickets when lines/props are unchanged; rebuild only sports that
  gained new props (or full rebuild when lines moved). Catches NHL / soccer
  props that post after 9PM without a quiet-night 68-minute full rebuild.
  NBA1H and NBA1Q stay off this run; 3:45 and 8AM fetch those boards.
  Grader + A1 stay at 3AM. Registered as "PropOracle - Daily 1AM".
#>
param()

$ErrorActionPreference = "Continue"
try { $Host.UI.RawUI.WindowTitle = "PropOracle - Daily 1AM" } catch { }
$Root = Split-Path $PSScriptRoot -Parent
$LateFetch = Join-Path $Root "scripts\run_nba_late_fetch.ps1"
$Snapshot = Join-Path $Root "scripts\log_prop_snapshot.ps1"

if (-not (Test-Path $LateFetch)) {
    Write-Error "Missing late-fetch script: $LateFetch"
    exit 1
}
if (-not (Test-Path $Snapshot)) {
    Write-Error "Missing prop snapshot script: $Snapshot"
    exit 1
}

Set-Location $Root

function Get-MainWorktreeRoot {
    param([string]$RepoRoot = $Root)
    $porcelain = git -C $RepoRoot worktree list --porcelain 2>$null
    if (-not $porcelain) { return $null }
    $wt = $null
    foreach ($line in $porcelain) {
        if ($line -match '^worktree (.+)$') { $wt = $Matches[1].Trim() }
        elseif ($line -match '^branch refs/heads/main$' -and $wt) { return $wt }
        elseif ($line -eq "") { $wt = $null }
    }
    return $null
}

# Railway tracks origin/main. Prefer running daily on the main worktree when this
# checkout is a feature branch (main may already be locked in PropORACLE_main_cp).
$branch = (git rev-parse --abbrev-ref HEAD 2>$null | Out-String).Trim()
$mainWt = Get-MainWorktreeRoot
if ($branch -ne "main") {
    if ($mainWt -and (Test-Path -LiteralPath (Join-Path $mainWt "scripts\run_daily.ps1"))) {
        Write-Host "[1AM DAILY] On '$branch' - running overnight update inside main worktree: $mainWt" -ForegroundColor Yellow
        $Root = $mainWt
        $LateFetch = Join-Path $Root "scripts\run_nba_late_fetch.ps1"
        $Snapshot = Join-Path $Root "scripts\log_prop_snapshot.ps1"
        Set-Location $Root
    }
    else {
        Write-Host "[1AM DAILY] On '$branch' - switching to main for Railway freshness..." -ForegroundColor Yellow
        git checkout main 2>&1 | ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[1AM DAILY] FAILED: cannot checkout main (locked by another worktree or WIP). Abort." -ForegroundColor Red
            exit 1
        }
    }
}

$LogsDir = Join-Path $Root "logs"
if (-not (Test-Path -LiteralPath $LogsDir)) {
    New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null
}
$WrapperLog = Join-Path $LogsDir ("task_1am_{0:yyyy-MM-dd_HHmmss}.log" -f (Get-Date))
try { Start-Transcript -Path $WrapperLog -Append | Out-Null } catch { }

Write-Host "[1AM DAILY] Pulling latest repository (main)..." -ForegroundColor Cyan
$EnsurePull = Join-Path $PSScriptRoot "Ensure-CleanPull.ps1"
if (-not (Test-Path -LiteralPath $EnsurePull)) {
    $EnsurePull = Join-Path $Root "scripts\Ensure-CleanPull.ps1"
}
& pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[1AM DAILY]" -StashMessage ("proporacle-1am-pre-pull-{0:yyyyMMdd_HHmmss}" -f (Get-Date))
$pullPrepExit = $LASTEXITCODE
if ($pullPrepExit -eq 2) {
    Write-Host "[1AM DAILY] Source conflict reported -- retrying publish-artifact repair..." -ForegroundColor Yellow
    & pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[1AM DAILY]" -SkipPull
    $pullPrepExit = $LASTEXITCODE
}
if ($pullPrepExit -eq 2) {
    Write-Host "[1AM DAILY] FAILED: source-code conflicts block pull (resolve manually)." -ForegroundColor Red
    try { Stop-Transcript | Out-Null } catch { }
    exit 128
}
if ($pullPrepExit -ne 0) {
    Write-Host "[1AM DAILY] Pull prep warned (exit $pullPrepExit); continuing with local tree." -ForegroundColor Yellow
}

# Sports go inactive the day after their championship and return the day before their
# first preseason game (ESPN calendar); inactive sports are never fetched.
$syncActive = Join-Path $Root "scripts\sync_active_sports.py"
if (Test-Path -LiteralPath $syncActive) {
    Write-Host "[1AM DAILY] Syncing active sports from the ESPN season calendar..." -ForegroundColor DarkGray
    & py -3.14 -X utf8 $syncActive
}

$Today = (Get-Date).ToString("yyyy-MM-dd")
try {
    $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
    $Today = [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tz).ToString("yyyy-MM-dd")
} catch { }

# Same gate as 10:30 / 4:30: fetch -> stamp -> skip rebuild when nothing moved.
$env:PROPORACLE_BET_WINDOW = "1AM"
if (-not "$($env:PROPORACLE_LATE_SPORT_REBUILD)".Trim()) {
    $env:PROPORACLE_LATE_SPORT_REBUILD = "TENNIS,NBA,NHL,SOCCER,CBB,WCBB,CFB,NFL,MLB"
}
# Soft-pull overnight gaps only (skip fresh 9PM boards; stop on first 403).
$softPull = Join-Path $Root "scripts\Apply-SoftPullFetchPlan.ps1"
if (Test-Path -LiteralPath $softPull) {
    . $softPull
    [void](Set-SoftPullFetchPlan -Window "1AM" -Date $Today -RepoRoot $Root)
}
Write-Host "[1AM DAILY] Overnight update via late_fetch (change-check vs 9PM; grader is 3AM)..." -ForegroundColor Cyan
$loggedHelper = Join-Path $PSScriptRoot "Invoke-LoggedPwsh.ps1"
if (-not (Test-Path -LiteralPath $loggedHelper)) { $loggedHelper = Join-Path $Root "scripts\Invoke-LoggedPwsh.ps1" }
$childLog = Join-Path $LogsDir ("run_late_fetch_1am_{0:yyyy-MM-dd_HHmmss}.log" -f (Get-Date))
$lateArgs = @("-Date", $Today, "-RunLabel", "1AM", "-SkipPayout")
$dailyExit = 0
if (Test-Path -LiteralPath $loggedHelper) {
    . $loggedHelper
    $dailyExit = Invoke-LoggedPwsh -File $LateFetch -ArgumentList $lateArgs -LogPath $childLog -WorkingDirectory $Root
} else {
    Write-Host "[1AM DAILY] WARN: Invoke-LoggedPwsh.ps1 missing -- child output may not be logged" -ForegroundColor Yellow
    & pwsh -NoProfile -File $LateFetch @lateArgs
    $dailyExit = $LASTEXITCODE
}

$rebuildTickets = $true
$forcePayout = $false
$deltaPath = Join-Path $Root "data\cache\last_line_window.json"
if (Test-Path -LiteralPath $deltaPath) {
    try {
        $delta = Get-Content -LiteralPath $deltaPath -Raw | ConvertFrom-Json
        if ($null -ne $delta.rebuild_tickets) { $rebuildTickets = [bool]$delta.rebuild_tickets }
        if (($null -ne $delta.rebuild_sports) -and (@($delta.rebuild_sports).Count -gt 0)) {
            $rebuildTickets = $true
        }
        if ([string]$delta.date -eq $Today -and [string]$delta.window -and [string]$delta.window -ne "other") {
            $forcePayout = [bool]$delta.force_payout
        }
        Write-Host ("[1AM DAILY] stamp window={0} moved={1} rebuild_tickets={2} rebuild_sports={3}" -f `
            $delta.window, $delta.n_moved_this_window, $rebuildTickets, `
            (($delta.rebuild_sports | ForEach-Object { "$_" }) -join ",")) -ForegroundColor DarkGray
    } catch { }
}

Write-Host "[1AM DAILY] Logging fetched prop snapshot..." -ForegroundColor Cyan
& pwsh -NoProfile -File $Snapshot -Label "1AM DAILY POST" -CompareToState -WriteState
if ($LASTEXITCODE -ne 0) {
    Write-Host "[1AM DAILY] Snapshot logging failed" -ForegroundColor Yellow
}

$Health = Join-Path $Root "scripts\Write-DailyRunHealth.ps1"
if (Test-Path -LiteralPath $Health) {
    Write-Host "[1AM DAILY] Writing health stamp (empty no_slate is OK at 1AM; 5AM keeps updating)..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $Health -RepoRoot $Root -Label "1AM"
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[1AM DAILY] Health stamp not green (exit $LASTEXITCODE) -- continuing; later windows update" -ForegroundColor Yellow
    }
}
else {
    Write-Host "[1AM DAILY] WARN: Write-DailyRunHealth.ps1 missing" -ForegroundColor Yellow
}

# late_fetch already stamps + rebuilds G100 when needed. Re-run G100 only if lines/props moved
# and late_fetch somehow skipped write-web (tickets exist but stamp says rebuild).
$goblin100 = Join-Path $Root "scripts\build_goblin100_tickets.py"
if ($rebuildTickets -and (Test-Path -LiteralPath $goblin100)) {
    Write-Host "[1AM DAILY] Goblin-100 + mixer dual card for $Today (post late_fetch)..." -ForegroundColor Cyan
    $g100Log = Join-Path $LogsDir ("g100_writeweb_1am_{0}_{1:yyyyMMdd_HHmmss}.log" -f $Today, (Get-Date))
    $g100Exit = 1
    if ((Test-Path -LiteralPath $loggedHelper) -and (Get-Command Invoke-G100WriteWebStandalone -ErrorAction SilentlyContinue)) {
        $g100Exit = Invoke-G100WriteWebStandalone -ScriptPath $goblin100 -Date $Today -LogPath $g100Log -WorkingDirectory $Root
    }
    else {
        & py -3.14 -u -X utf8 $goblin100 --date $Today --write-web 2>&1 | Tee-Object -FilePath $g100Log
        $g100Exit = $LASTEXITCODE
    }
    if ($g100Exit -ne 0) {
        Write-Host "[1AM DAILY] WARN: Goblin-100 dual card exit $g100Exit" -ForegroundColor Yellow
    }
}
elseif (-not $rebuildTickets) {
    Write-Host "[1AM DAILY] Lines/props unchanged vs 9PM -- skipped ticket rebuild" -ForegroundColor DarkGray
}

$bookLines = Join-Path $Root "scripts\run_book_line_capture.ps1"
if (Test-Path -LiteralPath $bookLines) {
    Write-Host "[1AM DAILY] Book line capture (FD/DK/UD, non-blocking)..." -ForegroundColor Cyan
    try {
        & pwsh -NoProfile -File $bookLines -Date $Today -Root $Root -Window "1AM"
        Write-Host "[1AM DAILY] Book line capture exit $LASTEXITCODE" -ForegroundColor DarkGray
    } catch {
        Write-Host "[1AM DAILY] WARN: book line capture failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

$livePayScript = Join-Path $Root "scripts\run_live_payout_capture.ps1"
$dualTickets = Join-Path $Root "ui_runner\templates\tickets_latest.json"
if (Test-Path -LiteralPath $livePayScript) {
    $rescrapeMode = if ($forcePayout) { "Force" } else { "Auto" }
    Write-Host "[1AM DAILY] Payout CDP update (RescrapeMode=$rescrapeMode)..." -ForegroundColor Cyan
    try {
        & pwsh -NoProfile -File $livePayScript -Date $Today -Root $Root -TicketsPath $dualTickets `
            -RescrapeMode $rescrapeMode -Window "1AM" -RebuildRateCard -FillMissingTickets
        Write-Host "[1AM DAILY] Payout scrape exit $LASTEXITCODE" -ForegroundColor DarkGray
    } catch {
        Write-Host "[1AM DAILY] WARN: payout scrape failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

$publish = Join-Path $Root "scripts\Publish-LiveSite.ps1"
if (Test-Path -LiteralPath $publish) {
    Write-Host "[1AM DAILY] Publishing live site JSON to origin/main..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage "chore: live tickets/slate $Today 1AM"
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[1AM DAILY] LIVE SITE PUBLISH FAILED (exit $LASTEXITCODE)" -ForegroundColor Red
    }
}
else {
    Write-Host "[1AM DAILY] WARN: Publish-LiveSite.ps1 missing" -ForegroundColor Yellow
}

if ($dailyExit -ne 0) {
    Write-Host "[1AM DAILY] late_fetch failed (exit $dailyExit) -- publish still attempted" -ForegroundColor Red
    try { Stop-Transcript | Out-Null } catch { }
    exit $dailyExit
}

$AssertFresh = Join-Path $Root "scripts\Assert-ActiveSportsFresh.ps1"
if (Test-Path -LiteralPath $AssertFresh) {
    Write-Host "[1AM DAILY] Asserting active sports FRESH (soft -- no_slate expected overnight)..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $AssertFresh -RepoRoot $Root -Today $Today -JsonOut (Join-Path $Root "logs\LAST_ACTIVE_SPORTS_FRESH.json")
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[1AM DAILY] Freshness not all-green (exit $LASTEXITCODE) -- not failing 1AM; 8AM re-checks" -ForegroundColor Yellow
    }
}

Write-Host "[1AM DAILY] Complete" -ForegroundColor Green
try { Stop-Transcript | Out-Null } catch { }
exit 0
