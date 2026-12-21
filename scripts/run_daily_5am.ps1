#requires -Version 5.1
<#
.SYNOPSIS
  Unscheduled or scheduled full daily: git pull main, run_daily.ps1 (today's pipeline + publish), prop snapshot.

.NOTES
  Scheduled 5:00 AM full sequential HTTP, including period boards, then score, tickets, payout, publish.
  Grader/A1 stay at 3AM when overnight stamps exist. Morning Goblin ladder fill is retired
  (standalone Ladder Fill is 2PM only) to cut PrizePicks CDP load after the board fetch.
#>
param()

$ErrorActionPreference = "Continue"
try { $Host.UI.RawUI.WindowTitle = "PropOracle - Daily 5AM" } catch { }
$Root = Split-Path $PSScriptRoot -Parent
$Daily = Join-Path $Root "scripts\run_daily.ps1"
$Snapshot = Join-Path $Root "scripts\log_prop_snapshot.ps1"
$script:FiveAmStarted = (Get-Date).ToUniversalTime().ToString("o")
$script:FiveAmReportWritten = $false

function Write-FiveAmRunReport {
    param([string]$Note = "", [int]$ExitCode = 0, [string]$Slate = "")
    if ($script:FiveAmReportWritten) { return }
    $script:FiveAmReportWritten = $true
    $rr = Join-Path $Root "scripts\Write-PropOracleRunReport.ps1"
    if (-not (Test-Path -LiteralPath $rr)) { return }
    $d = if ("$Slate".Trim()) { "$Slate" } elseif ("$Today".Trim()) { "$Today" } else { "" }
    try {
        Write-Host "[5AM DAILY] Writing run report..." -ForegroundColor DarkGray
        $path = & $rr -Date $d -Window "5AM" -RepoRoot $Root `
            -Started $script:FiveAmStarted -Note $Note -ExitCode $ExitCode
        if (-not "$path" -or -not (Test-Path -LiteralPath "$path")) {
            Write-Host "[5AM DAILY] WARN: run report file missing after write" -ForegroundColor Yellow
        } else {
            Write-Host "[5AM DAILY] Run report OK -> $path" -ForegroundColor DarkGray
        }
    } catch {
        Write-Host "[5AM DAILY] WARN: run report failed: $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

if (-not (Test-Path $Daily)) {
    Write-Error "Missing daily script: $Daily"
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
        Write-Host "[5AM DAILY] On '$branch' - running daily inside main worktree: $mainWt" -ForegroundColor Yellow
        $Root = $mainWt
        $Daily = Join-Path $Root "scripts\run_daily.ps1"
        $Snapshot = Join-Path $Root "scripts\log_prop_snapshot.ps1"
        Set-Location $Root
    }
    else {
        Write-Host "[5AM DAILY] On '$branch' - switching to main for Railway freshness..." -ForegroundColor Yellow
        git checkout main 2>&1 | ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[5AM DAILY] FAILED: cannot checkout main (locked by another worktree or WIP). Abort." -ForegroundColor Red
            exit 1
        }
    }
}

# Always capture wrapper output (Task Scheduler has no console + history often disabled).
$LogsDir = Join-Path $Root "logs"
if (-not (Test-Path -LiteralPath $LogsDir)) {
    New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null
}
$WrapperLog = Join-Path $LogsDir ("task_5am_{0:yyyy-MM-dd_HHmmss}.log" -f (Get-Date))
try { Start-Transcript -Path $WrapperLog -Append | Out-Null } catch { }

Write-Host "[5AM DAILY] Pulling latest repository (main)..." -ForegroundColor Cyan
# Permanent fix: generated publish JSON (tickets_latest / tickets_winrate_latest /
# pipeline_status / sport_breakdown / slate_sport_*) used to leave orphaned
# unmerged index entries and abort every early run with exit 128 before STEP A/C.
# Ensure-CleanPull clears those; only real source-code conflicts abort (exit 2).
$EnsurePull = Join-Path $PSScriptRoot "Ensure-CleanPull.ps1"
if (-not (Test-Path -LiteralPath $EnsurePull)) {
    $EnsurePull = Join-Path $Root "scripts\Ensure-CleanPull.ps1"
}
& pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[5AM DAILY]" -StashMessage ("proporacle-5am-pre-pull-{0:yyyyMMdd_HHmmss}" -f (Get-Date))
$pullPrepExit = $LASTEXITCODE
if ($pullPrepExit -eq 2) {
    # One retry after publish-only repair (handles leftover winrate/slate stages).
    Write-Host "[5AM DAILY] Source conflict reported -- retrying publish-artifact repair..." -ForegroundColor Yellow
    & pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[5AM DAILY]" -SkipPull
    $pullPrepExit = $LASTEXITCODE
}
if ($pullPrepExit -eq 2) {
    Write-Host "[5AM DAILY] FAILED: source-code conflicts block pull (resolve manually)." -ForegroundColor Red
    try { Stop-Transcript | Out-Null } catch { }
    exit 128
}
if ($pullPrepExit -ne 0) {
    Write-Host "[5AM DAILY] Pull prep warned (exit $pullPrepExit); continuing with local tree." -ForegroundColor Yellow
}

# Sports go inactive the day after their championship and return the day before their
# first preseason game (ESPN calendar); inactive sports are never fetched.
$syncActive = Join-Path $Root "scripts\sync_active_sports.py"
if (Test-Path -LiteralPath $syncActive) {
    Write-Host "[5AM DAILY] Syncing active sports from the ESPN season calendar..." -ForegroundColor DarkGray
    & py -3.14 -X utf8 $syncActive
}
. (Join-Path $Root "scripts\_active_sports.ps1")
Read-ActiveSportsConfig -RepoRoot $Root

# Grader 3AM owns grader + A1. Fall back if overnight outputs never landed, OR if
# NFL/CFB still show a pile of NO_ACTUAL voids (SNF / late Sat CFB missed the 1AM pull).
$Today = (Get-Date).ToString("yyyy-MM-dd")
$Yesterday = (Get-Date).AddDays(-1).ToString("yyyy-MM-dd")
$gradedProbe = @(
    @("MLB", (Join-Path $Root "outputs\$Yesterday\graded_mlb_$Yesterday.xlsx")),
    @("SOCCER", (Join-Path $Root "outputs\$Yesterday\graded_soccer_$Yesterday.xlsx")),
    @("WNBA", (Join-Path $Root "outputs\$Yesterday\graded_wnba_$Yesterday.xlsx"))
) | Where-Object { Test-SportOn $_[0] } | ForEach-Object { $_[1] }
$missingOvernight = @($gradedProbe | Where-Object { -not (Test-Path -LiteralPath $_) })
$footballHoles = $false
$footballHolesPy = Join-Path $Root "scripts\check_football_grade_holes.py"
if (Test-Path -LiteralPath $footballHolesPy) {
    & py -3.14 -X utf8 $footballHolesPy --date $Yesterday
    if ($LASTEXITCODE -ne 0) {
        $footballHoles = $true
        Write-Host "[5AM DAILY] Football NO_ACTUAL holes on $Yesterday (warn; grader_ok still wins)" -ForegroundColor Yellow
    }
}
$activeForGrade = @()
foreach ($sp in @("MLB", "SOCCER", "WNBA")) {
    if (Test-SportOn $sp) { $activeForGrade += $sp }
}
$gradeDecPy = Join-Path $Root "utils\grader_completion.py"
$skipGrader = $false
if (Test-Path -LiteralPath $gradeDecPy) {
    $gArgs = @("-3.14", $gradeDecPy, "--repo", $Root, "--slate", $Yesterday, "--sports", ($activeForGrade -join ","))
    if ($footballHoles) { $gArgs += "--football-holes" }
    # Opt-in only: PROPORACLE_FORCE_FOOTBALL_HOLES=1 regrades despite grader_ok.
    if ("$($env:PROPORACLE_FORCE_FOOTBALL_HOLES)".Trim() -eq "1") { $gArgs += "--force-football-holes" }
    $gOut = & py @gArgs 2>&1
    foreach ($line in @($gOut)) { if ("$line".Trim()) { Write-Host "[5AM DAILY] $line" -ForegroundColor DarkGray } }
    $skipGrader = ($LASTEXITCODE -eq 0)
} else {
    $okFlag = Join-Path $Root "data\cache\grader_ok_$Yesterday.flag"
    $skipGrader = Test-Path -LiteralPath $okFlag
}
$a1Stamp = Join-Path $Root "data\cache\historical_actuals_ok_$Today.flag"
$dailyArgs = @()
if ($skipGrader) {
    $dailyArgs += "-SkipGrader"
    Write-Host "[5AM DAILY] Grader 3AM completion recognized -- SkipGrader ($Yesterday)" -ForegroundColor Cyan
} else {
    Write-Host "[5AM DAILY] Overnight grade incomplete -- grader fallback ON" -ForegroundColor Yellow
    foreach ($m in $missingOvernight) {
        Write-Host "  missing -> $m" -ForegroundColor DarkYellow
    }
}
if (Test-Path -LiteralPath $a1Stamp) {
    $dailyArgs += "-SkipHistoricalActuals"
    Write-Host "[5AM DAILY] A1 stamp present -- SkipHistoricalActuals" -ForegroundColor DarkGray
}
else {
    Write-Host "[5AM DAILY] No A1 stamp -- historical actuals will run in daily" -ForegroundColor Yellow
}
Write-Host ("[5AM DAILY] Running run_daily.ps1 {0}" -f ($dailyArgs -join " ")) -ForegroundColor Cyan
$env:PROPORACLE_BET_WINDOW = "5AM"
# Full board list, including period boards. Same sequential HTTP commands as the manual pulls.
$env:PROPORACLE_PP_FETCH_SPORTS = ""
$env:PROPORACLE_PIPELINE_SPORTS = ""
Write-Host "[5AM DAILY] Full sequential HTTP for every enabled in-season board" -ForegroundColor Cyan
$loggedHelper = Join-Path $PSScriptRoot "Invoke-LoggedPwsh.ps1"
if (-not (Test-Path -LiteralPath $loggedHelper)) { $loggedHelper = Join-Path $Root "scripts\Invoke-LoggedPwsh.ps1" }
$childLog = Join-Path $LogsDir ("run_daily_child_5am_{0:yyyy-MM-dd_HHmmss}.log" -f (Get-Date))
$loggedHelperLoaded = $false
if (Test-Path -LiteralPath $loggedHelper) {
    . $loggedHelper
    $loggedHelperLoaded = $true
    $dailyExit = Invoke-LoggedPwsh -File $Daily -ArgumentList $dailyArgs -LogPath $childLog -WorkingDirectory $Root
} else {
    Write-Host "[5AM DAILY] WARN: Invoke-LoggedPwsh.ps1 missing -- child output may not be logged" -ForegroundColor Yellow
    & pwsh -NoProfile -File $Daily @dailyArgs
    $dailyExit = $LASTEXITCODE
}

Write-Host "[5AM DAILY] Logging fetched prop snapshot..." -ForegroundColor Cyan
& pwsh -NoProfile -File $Snapshot -Label "5AM DAILY POST" -CompareToState -WriteState
if ($LASTEXITCODE -ne 0) {
    Write-Host "[5AM DAILY] Snapshot logging failed" -ForegroundColor Yellow
}

# Fetches archive themselves; this saves any board a locked line_history.db skipped.
$stampPy = Join-Path $Root "scripts\stamp_fetch_window.py"
if (Test-Path -LiteralPath $stampPy) {
    & py -3.14 -X utf8 $stampPy --date $Today --window "5AM" --archive-missing | Out-Null
}

$Health = Join-Path $Root "scripts\Write-DailyRunHealth.ps1"
$healthExit = 0
if (Test-Path -LiteralPath $Health) {
    Write-Host "[5AM DAILY] Writing health stamp (fails task if board date != today)..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $Health -RepoRoot $Root -Label "5AM" -RequireTickets
    $healthExit = $LASTEXITCODE
}
else {
    Write-Host "[5AM DAILY] WARN: Write-DailyRunHealth.ps1 missing" -ForegroundColor Yellow
}

$publishWindow = Join-Path $Root "scripts\Publish-WindowLiveSite.ps1"
$boardPublishExit = 1
if (Test-Path -LiteralPath $publishWindow) {
    & pwsh -NoProfile -File $publishWindow -Date $Today -TennisDate $Today -Window "5AM" -RepoRoot $Root `
        -CommitMessage "chore: live slate $Today 5AM"
    $boardPublishExit = $LASTEXITCODE
}
else {
    Write-Host "[5AM DAILY] FAILED: Publish-WindowLiveSite.ps1 missing" -ForegroundColor Red
}

if ($dailyExit -ne 0) {
    Write-Host "[5AM DAILY] run_daily failed (exit $dailyExit); live publish exit $boardPublishExit" -ForegroundColor Red
    $failExit = if ($boardPublishExit -ne 0) { [int]$boardPublishExit } else { [int]$dailyExit }
    Write-FiveAmRunReport -Note "run_daily_failed" -ExitCode $failExit -Slate $Today
    try { Stop-Transcript | Out-Null } catch { }
    exit $failExit
}
if ($healthExit -ne 0) {
    Write-Host "[5AM DAILY] HEALTH CHECK FAILED (exit $healthExit) -- Task Scheduler will show non-zero LastTaskResult" -ForegroundColor Red
    Write-FiveAmRunReport -Note "health_check_failed" -ExitCode ([int]$healthExit) -Slate $Today
    try { Stop-Transcript | Out-Null } catch { }
    exit $healthExit
}

# Dual card → publish first (hit ~5AM), then optional payout CDP + republish floors.
$goblin100 = Join-Path $Root "scripts\build_goblin100_tickets.py"
if (Test-Path -LiteralPath $goblin100) {
    Write-Host "[5AM DAILY] Goblin-100 + mixer dual card for $Today..." -ForegroundColor Cyan
    $g100Log = Join-Path $LogsDir ("g100_writeweb_5am_{0}_{1:yyyyMMdd_HHmmss}.log" -f $Today, (Get-Date))
    $g100Exit = 1
    if ($loggedHelperLoaded -and (Get-Command Invoke-G100WriteWebStandalone -ErrorAction SilentlyContinue)) {
        $g100Exit = Invoke-G100WriteWebStandalone -ScriptPath $goblin100 -Date $Today -LogPath $g100Log -WorkingDirectory $Root
    }
    else {
        Write-Host "[5AM DAILY] WARN: Invoke-LoggedPwsh.ps1 missing -- falling back to Tee-Object for --write-web" -ForegroundColor Yellow
        & py -3.14 -u -X utf8 $goblin100 --date $Today --write-web 2>&1 | Tee-Object -FilePath $g100Log
        $g100Exit = $LASTEXITCODE
        Write-Host "write-web exit code: $g100Exit"
    }
    if ($g100Exit -ne 0) {
        Write-Host "[5AM DAILY] WARN: Goblin-100 dual card exit $g100Exit" -ForegroundColor Yellow
    }
}

$publish = Join-Path $Root "scripts\Publish-LiveSite.ps1"
if (Test-Path -LiteralPath $publish) {
    Write-Host "[5AM DAILY] Publishing live site JSON to origin/main (before payout CDP)..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage "chore: live tickets/slate $Today 5AM"
    $boardPublishExit = $LASTEXITCODE
    if ($boardPublishExit -ne 0) {
        Write-Host "[5AM DAILY] LIVE SITE PUBLISH FAILED (exit $boardPublishExit)" -ForegroundColor Red
    }
}

$bookLines = Join-Path $Root "scripts\run_book_line_capture.ps1"
if (Test-Path -LiteralPath $bookLines) {
    Write-Host "[5AM DAILY] Book line capture (FD/DK/UD, non-blocking)..." -ForegroundColor Cyan
    try {
        & pwsh -NoProfile -File $bookLines -Date $Today -Root $Root -Window "5AM"
        Write-Host "[5AM DAILY] Book line capture exit $LASTEXITCODE" -ForegroundColor DarkGray
    } catch {
        Write-Host "[5AM DAILY] WARN: book line capture failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

$livePayScript = Join-Path $Root "scripts\run_live_payout_capture.ps1"
$dualTickets = Join-Path $Root "ui_runner\templates\tickets_latest.json"
$ppCd5 = $null
if (Get-Command Get-PrizePicksCooldown -ErrorAction SilentlyContinue) {
    $ppCd5 = Get-PrizePicksCooldown -Root $Root
} elseif (Test-Path -LiteralPath (Join-Path $Root "scripts\Test-PrizePicksCooldown.ps1")) {
    . (Join-Path $Root "scripts\Test-PrizePicksCooldown.ps1")
    if (Get-Command Get-PrizePicksCooldown -ErrorAction SilentlyContinue) {
        $ppCd5 = Get-PrizePicksCooldown -Root $Root
    }
}
if ($ppCd5 -and $ppCd5.Active) {
    Write-Host ("[5AM DAILY] payout {0}" -f $ppCd5.Message) -ForegroundColor Yellow
} elseif (Test-Path -LiteralPath $livePayScript) {
    Write-Host "[5AM DAILY] Payout CDP update (missing live + changed props)..." -ForegroundColor Cyan
    try {
        & pwsh -NoProfile -File $livePayScript -Date $Today -Root $Root -TicketsPath $dualTickets `
            -RescrapeMode Auto -Window "5AM" -RebuildRateCard -FillMissingTickets
        Write-Host "[5AM DAILY] Payout scrape exit $LASTEXITCODE" -ForegroundColor DarkGray
        if ((Test-Path -LiteralPath $publish) -and $LASTEXITCODE -eq 0) {
            Write-Host "[5AM DAILY] Republishing after payout floors..." -ForegroundColor Cyan
            & pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage "chore: live tickets/slate $Today 5AM payout floors"
            if ($LASTEXITCODE -ne 0) { $boardPublishExit = $LASTEXITCODE }
        }
    } catch {
        Write-Host "[5AM DAILY] WARN: payout scrape failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

if ($boardPublishExit -ne 0) {
    Write-Host "[5AM DAILY] LIVE SITE PUBLISH FAILED (exit $boardPublishExit)" -ForegroundColor Red
    Write-FiveAmRunReport -Note "publish_failed" -ExitCode ([int]$boardPublishExit) -Slate $Today
    try { Stop-Transcript | Out-Null } catch { }
    exit $boardPublishExit
}

# Morning Goblin ladder fill retired (extra PrizePicks CDP after the board fetch).
# Standalone Ladder Fill stays at 2PM only.
Write-Host "[5AM DAILY] Goblin ladder fill: SKIPPED (2PM task only; fewer PP hits)" -ForegroundColor DarkGray

$AssertFresh = Join-Path $Root "scripts\Assert-ActiveSportsFresh.ps1"
if (Test-Path -LiteralPath $AssertFresh) {
    Write-Host "[5AM DAILY] Asserting active sports FRESH..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $AssertFresh -RepoRoot $Root -Today $Today -JsonOut (Join-Path $Root "logs\LAST_ACTIVE_SPORTS_FRESH.json")
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[5AM DAILY] ACTIVE SPORTS FRESHNESS GATE FAILED (exit $LASTEXITCODE)" -ForegroundColor Red
        Write-FiveAmRunReport -Note "freshness_gate_failed" -ExitCode ([int]$LASTEXITCODE) -Slate $Today
        try { Stop-Transcript | Out-Null } catch { }
        exit $LASTEXITCODE
    }
}

Write-Host "[5AM DAILY] Complete" -ForegroundColor Green
Write-FiveAmRunReport -Note "complete" -ExitCode 0 -Slate $Today
try { Stop-Transcript | Out-Null } catch { }
exit 0
