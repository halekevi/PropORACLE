#requires -Version 5.1
<#
.SYNOPSIS
  Scheduled 9:00 PM initial fetch for Eastern tomorrow, then live /tickets publish.

.NOTES
  First scrape of slate D happens the evening of D-1. Most of today's props have
  already started or finished by 9PM ET, so this job publishes tomorrow's dual
  card (Goblin-100 + mixer) to Railway. 1AM / 5AM / 8AM+ on day D are updates.
  Grader 3AM is unchanged (yesterday).

  Registered by scripts\Register_Daily_Task.ps1 as "PropOracle - DayAhead 9PM".
#>
param()

$ErrorActionPreference = "Continue"
try { $Host.UI.RawUI.WindowTitle = "PropOracle - DayAhead 9PM" } catch { }
$Root = Split-Path $PSScriptRoot -Parent
$Daily = Join-Path $Root "scripts\run_daily.ps1"
$Snapshot = Join-Path $Root "scripts\log_prop_snapshot.ps1"
$script:DayAheadStarted = (Get-Date).ToUniversalTime().ToString("o")
$script:DayAheadReportWritten = $false

function Write-DayAheadRunReport {
    param([string]$Note = "", [int]$ExitCode = 0, [string]$Slate = "")
    if ($script:DayAheadReportWritten) { return }
    $script:DayAheadReportWritten = $true
    $rr = Join-Path $Root "scripts\Write-PropOracleRunReport.ps1"
    if (-not (Test-Path -LiteralPath $rr)) { return }
    $d = if ("$Slate".Trim()) { "$Slate" } elseif ("$SlateDate".Trim()) { "$SlateDate" } else { "" }
    try {
        Write-Host "[DAY-AHEAD] Writing run report..." -ForegroundColor DarkGray
        # Same-process call -- nested pwsh + Out-Null was killed by Stop-Transcript/exit
        # before run_report_*_9PM.txt could land (2026-12-17).
        $path = & $rr -Date $d -Window "9PM" -RepoRoot $Root `
            -Started $script:DayAheadStarted -Note $Note -ExitCode $ExitCode
        if (-not "$path" -or -not (Test-Path -LiteralPath "$path")) {
            Write-Host "[DAY-AHEAD] WARN: run report file missing after write" -ForegroundColor Yellow
        } else {
            Write-Host "[DAY-AHEAD] Run report OK -> $path" -ForegroundColor DarkGray
        }
    } catch {
        Write-Host "[DAY-AHEAD] WARN: run report failed: $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

if (-not (Test-Path $Daily)) {
    Write-Error "Missing daily script: $Daily"
    exit 1
}

Set-Location $Root
. (Join-Path $Root "scripts\Test-PrizePicksCooldown.ps1")
$ppCooldown = Get-PrizePicksCooldown -Root $Root
if ($ppCooldown.Active) {
    Write-Host ("[DAY-AHEAD] {0}" -f $ppCooldown.Message) -ForegroundColor Yellow
    $env:PROPORACLE_PP_COOLDOWN_ACTIVE = "1"
    $env:PROPORACLE_SKIP_LIVE_PAYOUT = "1"
}
if ("$($env:PROPORACLE_COOLDOWN_PROBE)".Trim() -eq "1") {
    Write-Host ("cooldown_probe script=run_daily_day_ahead active={0} message={1}" -f $ppCooldown.Active, $ppCooldown.Message)
    exit 0
}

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

function Get-EasternNow {
    try {
        $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
        return [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tz)
    } catch {
        return Get-Date
    }
}

$branch = (git rev-parse --abbrev-ref HEAD 2>$null | Out-String).Trim()
$mainWt = Get-MainWorktreeRoot
if ($branch -ne "main") {
    if ($mainWt -and (Test-Path -LiteralPath (Join-Path $mainWt "scripts\run_daily.ps1"))) {
        Write-Host "[DAY-AHEAD] On '$branch' - running inside main worktree: $mainWt" -ForegroundColor Yellow
        $Root = $mainWt
        $Daily = Join-Path $Root "scripts\run_daily.ps1"
        $Snapshot = Join-Path $Root "scripts\log_prop_snapshot.ps1"
        Set-Location $Root
    }
    else {
        Write-Host "[DAY-AHEAD] On '$branch' - switching to main..." -ForegroundColor Yellow
        git checkout main 2>&1 | ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[DAY-AHEAD] FAILED: cannot checkout main. Abort." -ForegroundColor Red
            exit 1
        }
    }
}

$LogsDir = Join-Path $Root "logs"
if (-not (Test-Path -LiteralPath $LogsDir)) {
    New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null
}
$WrapperLog = Join-Path $LogsDir ("task_dayahead_{0:yyyy-MM-dd_HHmmss}.log" -f (Get-Date))
try { Start-Transcript -Path $WrapperLog -Append | Out-Null } catch { }

$etNow = Get-EasternNow
# Before 8AM ET this is an accidental catchup on today's slate, not tomorrow.
if ($etNow.Hour -lt 8) {
    $SlateDate = $etNow.ToString("yyyy-MM-dd")
} else {
    $SlateDate = $etNow.Date.AddDays(1).ToString("yyyy-MM-dd")
}
$TodayEt = $etNow.ToString("yyyy-MM-dd")
Write-Host "[DAY-AHEAD] Initial fetch for slate $SlateDate (ET now $TodayEt $($etNow.ToString('HH:mm')))" -ForegroundColor Cyan

$EnsurePull = Join-Path $PSScriptRoot "Ensure-CleanPull.ps1"
if (-not (Test-Path -LiteralPath $EnsurePull)) {
    $EnsurePull = Join-Path $Root "scripts\Ensure-CleanPull.ps1"
}
if (Test-Path -LiteralPath $EnsurePull) {
    Write-Host "[DAY-AHEAD] Pulling latest repository (main)..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[DAY-AHEAD]" -StashMessage ("proporacle-dayahead-pre-pull-{0:yyyyMMdd_HHmmss}" -f (Get-Date))
    $pullPrepExit = $LASTEXITCODE
    if ($pullPrepExit -eq 2) {
        & pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[DAY-AHEAD]" -SkipPull
        $pullPrepExit = $LASTEXITCODE
    }
    if ($pullPrepExit -eq 2) {
        Write-Host "[DAY-AHEAD] FAILED: source-code conflicts block pull." -ForegroundColor Red
        try { Stop-Transcript | Out-Null } catch { }
        exit 128
    }
}

# Sports go inactive the day after their championship and return the day before their
# first preseason game (ESPN calendar); inactive sports are never fetched.
$syncActive = Join-Path $Root "scripts\sync_active_sports.py"
if (Test-Path -LiteralPath $syncActive) {
    Write-Host "[DAY-AHEAD] Syncing active sports from the ESPN season calendar..." -ForegroundColor DarkGray
    & py -3.14 -X utf8 $syncActive
}

$env:PROPORACLE_BET_WINDOW = "9PM"
# Soft-pull: early posters + full-game NBA (NFL/NHL/soccer/tennis/NBA + CFB/CBB). Periods/WCBB wait for 3:45.
$softPull = Join-Path $Root "scripts\Apply-SoftPullFetchPlan.ps1"
if (Test-Path -LiteralPath $softPull) {
    . $softPull
    [void](Set-SoftPullFetchPlan -Window "9PM" -Date $SlateDate -RepoRoot $Root)
}
# Pace → Daily: reuse fresh Line Tracker boards (2h TTL). No PP calls.
$paceReuse = Join-Path $Root "scripts\Apply-PaceDailyReuse.ps1"
if (Test-Path -LiteralPath $paceReuse) {
    . $paceReuse
    [void](Set-PaceDailyReuse -Window "9PM" -Date $SlateDate -RepoRoot $Root)
}
# 64 first-leg seeds took 35+ min on the day-ahead combined; 12 keeps the 9PM publish on time.
# Env (not -TicketGenStarts) so run_pipeline does not treat this as a mid-day rebuild.
if (-not ($env:PROPORACLE_TICKET_GEN_STARTS -match '^\d+$')) { $env:PROPORACLE_TICKET_GEN_STARTS = "12" }
# Skip D-payout inside daily: G100 is rebuilt below, then we scrape that dual card
# before Publish-LiveSite so Railway gets live N-correct floors (not pending_live).
$dailyArgs = @(
    "-Date", $SlateDate,
    "-GradeDate", $TodayEt,
    "-SkipGrader",
    "-SkipHistoricalActuals",
    "-SkipLivePayout"
)
Write-Host ("[DAY-AHEAD] Running run_daily.ps1 {0} (G100 + payout CDP + live publish after)" -f ($dailyArgs -join " ")) -ForegroundColor Cyan
$loggedHelper = Join-Path $PSScriptRoot "Invoke-LoggedPwsh.ps1"
if (-not (Test-Path -LiteralPath $loggedHelper)) { $loggedHelper = Join-Path $Root "scripts\Invoke-LoggedPwsh.ps1" }
$childLog = Join-Path $LogsDir ("run_daily_child_dayahead_{0:yyyy-MM-dd_HHmmss}.log" -f (Get-Date))
$dailyExit = 1
$loggedHelperLoaded = $false
if (Test-Path -LiteralPath $loggedHelper) {
    . $loggedHelper
    $loggedHelperLoaded = $true
    $dailyExit = Invoke-LoggedPwsh -File $Daily -ArgumentList $dailyArgs -LogPath $childLog -WorkingDirectory $Root
} else {
    Write-Host "[DAY-AHEAD] WARN: Invoke-LoggedPwsh.ps1 missing -- child output may not be logged" -ForegroundColor Yellow
    & pwsh -NoProfile -File $Daily @dailyArgs
    $dailyExit = $LASTEXITCODE
}

$goblin100 = Join-Path $Root "scripts\build_goblin100_tickets.py"
if (Test-Path -LiteralPath $goblin100) {
    Write-Host "[DAY-AHEAD] Goblin-100 + mixer dual card for $SlateDate..." -ForegroundColor Cyan
    $g100Log = Join-Path $LogsDir ("g100_writeweb_dayahead_{0}_{1:yyyyMMdd_HHmmss}.log" -f $SlateDate, (Get-Date))
    $g100Exit = 1
    if ($loggedHelperLoaded -and (Get-Command Invoke-G100WriteWebStandalone -ErrorAction SilentlyContinue)) {
        $g100Exit = Invoke-G100WriteWebStandalone -ScriptPath $goblin100 -Date $SlateDate -LogPath $g100Log -WorkingDirectory $Root
    }
    else {
        Write-Host "[DAY-AHEAD] WARN: Invoke-LoggedPwsh.ps1 missing -- falling back to Tee-Object for --write-web" -ForegroundColor Yellow
        & py -3.14 -u -X utf8 $goblin100 --date $SlateDate --write-web 2>&1 | Tee-Object -FilePath $g100Log
        $g100Exit = $LASTEXITCODE
        Write-Host "write-web exit code: $g100Exit"
    }
    if ($g100Exit -ne 0) {
        Write-Host "[DAY-AHEAD] WARN: Goblin-100 dual card exit $g100Exit" -ForegroundColor Yellow
    }
}

$bookLines = Join-Path $Root "scripts\run_book_line_capture.ps1"
if (Test-Path -LiteralPath $bookLines) {
    Write-Host "[DAY-AHEAD] Book line capture (FD/DK/UD, non-blocking)..." -ForegroundColor Cyan
    try {
        & pwsh -NoProfile -File $bookLines -Date $SlateDate -Root $Root -Window "9PM"
        Write-Host "[DAY-AHEAD] Book line capture exit $LASTEXITCODE" -ForegroundColor DarkGray
    } catch {
        Write-Host "[DAY-AHEAD] WARN: book line capture failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

# Initial payout scrape on the dual card -- first scrape of slate D is always Force
# (runs the evening of D-1). Later 1AM/5AM/8AM+ use Auto (missing + changed only).
$livePayScript = Join-Path $Root "scripts\run_live_payout_capture.ps1"
$dualTickets = Join-Path $Root "ui_runner\templates\tickets_latest.json"
if (-not (Test-Path -LiteralPath $dualTickets)) {
    $dualTickets = Join-Path $Root "ui_runner\data\tickets_latest.json"
}
if ($ppCooldown.Active) {
    Write-Host ("[DAY-AHEAD] payout {0}" -f $ppCooldown.Message) -ForegroundColor Yellow
} elseif ((Test-Path -LiteralPath $livePayScript) -and (Test-Path -LiteralPath $dualTickets)) {
    Write-Host "[DAY-AHEAD] Live payout CDP Force scrape for slate $SlateDate (night-before initial)..." -ForegroundColor Cyan
    try {
        & pwsh -NoProfile -File $livePayScript -Date $SlateDate -Root $Root -TicketsPath $dualTickets `
            -RescrapeMode Force -Window "9PM" -RebuildRateCard -FillMissingTickets
        Write-Host "[DAY-AHEAD] Payout scrape exit $LASTEXITCODE" -ForegroundColor DarkGray
    } catch {
        Write-Host "[DAY-AHEAD] WARN: payout scrape failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
    }
} elseif (-not (Test-Path -LiteralPath $livePayScript)) {
    Write-Host "[DAY-AHEAD] WARN: run_live_payout_capture.ps1 missing -- tickets stay pending_live" -ForegroundColor Yellow
} else {
    Write-Host "[DAY-AHEAD] WARN: no tickets_latest.json for payout scrape -- skip CDP" -ForegroundColor Yellow
}

$newTickets = Join-Path $Root "ui_runner\templates\tickets_latest.json"
$aheadDir = Join-Path $Root "outputs\$SlateDate"
if (-not (Test-Path -LiteralPath $aheadDir)) {
    New-Item -ItemType Directory -Path $aheadDir -Force | Out-Null
}
$aheadTickets = Join-Path $aheadDir "tickets_day_ahead.json"
$uiAhead = Join-Path $Root "ui_runner\data\tickets_day_ahead.json"
if (Test-Path -LiteralPath $newTickets) {
    Copy-Item -LiteralPath $newTickets -Destination $aheadTickets -Force
    $uiAheadDir = Split-Path $uiAhead -Parent
    if (-not (Test-Path -LiteralPath $uiAheadDir)) {
        New-Item -ItemType Directory -Path $uiAheadDir -Force | Out-Null
    }
    Copy-Item -LiteralPath $newTickets -Destination $uiAhead -Force
    Write-Host "[DAY-AHEAD] Archived tomorrow card -> $aheadTickets" -ForegroundColor Cyan
} else {
    Write-Host "[DAY-AHEAD] WARN: no tickets_latest.json after pipeline (exit $dailyExit)" -ForegroundColor Yellow
}

if (Test-Path -LiteralPath $Snapshot) {
    Write-Host "[DAY-AHEAD] Logging fetched prop snapshot..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $Snapshot -Label "DAY-AHEAD 9PM POST" -CompareToState -WriteState
}

$watchlist = Join-Path $Root "scripts\day_ahead_standard_under_watchlist.py"
if (Test-Path -LiteralPath $watchlist) {
    Write-Host "[DAY-AHEAD] Standard UNDER watchlist for $SlateDate..." -ForegroundColor Cyan
    & py -3.14 $watchlist --date $SlateDate --game-date $SlateDate
}

$stampPy = Join-Path $Root "scripts\stamp_fetch_window.py"
if (Test-Path -LiteralPath $stampPy) {
    $stampArgs = @("-3.14", $stampPy, "--date", $SlateDate, "--window", "9PM", "--write-stamp")
    if ($dailyExit -ne 0 -and (Test-Path -LiteralPath $aheadDir)) { $stampArgs += "--restamp-csvs" } else { $stampArgs += "--archive-missing" }
    & py @stampArgs
}

$Health = Join-Path $Root "scripts\Write-DailyRunHealth.ps1"
if (Test-Path -LiteralPath $Health) {
    Write-Host "[DAY-AHEAD] Writing health stamp for $SlateDate..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $Health -RepoRoot $Root -Label "9PM" -ExpectDate $SlateDate
}

$publish = Join-Path $Root "scripts\Publish-LiveSite.ps1"
if (Test-Path -LiteralPath $publish) {
    Write-Host "[DAY-AHEAD] Publishing live site JSON to origin/main..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage "chore: live tickets/slate $SlateDate 9PM day-ahead"
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[DAY-AHEAD] LIVE SITE PUBLISH FAILED (exit $LASTEXITCODE)" -ForegroundColor Red
    }
}
else {
    Write-Host "[DAY-AHEAD] WARN: Publish-LiveSite.ps1 missing" -ForegroundColor Yellow
}

$flagDir = Join-Path $Root "data\cache"
if (-not (Test-Path -LiteralPath $flagDir)) {
    New-Item -ItemType Directory -Path $flagDir -Force | Out-Null
}
$flag = Join-Path $flagDir "day_ahead_ok_$SlateDate.flag"
@(
    "slate=$SlateDate",
    "fetched_et=$($etNow.ToString('o'))",
    "exit=$dailyExit",
    "tickets=$(Test-Path -LiteralPath $aheadTickets)"
) | Set-Content -LiteralPath $flag -Encoding utf8

Write-Host "[DAY-AHEAD] Done slate=$SlateDate daily_exit=$dailyExit (live /tickets published)" -ForegroundColor Green
$daNote = if ($dailyExit -ne 0) { "complete_with_errors" } else { "complete" }
if ("$($env:PROPORACLE_PP_COOLDOWN_ACTIVE)".Trim() -eq "1") { $daNote = "complete_cooldown_active" }
Write-DayAheadRunReport -Note $daNote -ExitCode ([int]$dailyExit) -Slate $SlateDate
try { Stop-Transcript | Out-Null } catch { }
exit $dailyExit
