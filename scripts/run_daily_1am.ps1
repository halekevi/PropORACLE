#requires -Version 5.1
<#
.SYNOPSIS
  Scheduled 1:00 AM full daily: git pull main, run_daily.ps1, prop snapshot, publish.

.NOTES
  Same run path as 9PM and 5AM. Sequential PrizePicks HTTP, then score, tickets, and publish.
  Grader + A1 stay at 3AM. NBA1H and NBA1Q stay off this window.
  Registered as "PropOracle - Daily 1AM".
#>
param()

$ErrorActionPreference = "Continue"
try { $Host.UI.RawUI.WindowTitle = "PropOracle - Daily 1AM" } catch { }
$Root = Split-Path $PSScriptRoot -Parent
$Daily = Join-Path $Root "scripts\run_daily.ps1"
$Snapshot = Join-Path $Root "scripts\log_prop_snapshot.ps1"
$script:OneAmStarted = (Get-Date).ToUniversalTime().ToString("o")
$script:OneAmReportWritten = $false

function Write-OneAmRunReport {
    param([string]$Note = "", [int]$ExitCode = 0, [string]$Slate = "")
    if ($script:OneAmReportWritten) { return }
    $script:OneAmReportWritten = $true
    $rr = Join-Path $Root "scripts\Write-PropOracleRunReport.ps1"
    if (-not (Test-Path -LiteralPath $rr)) { return }
    $d = if ("$Slate".Trim()) { "$Slate" } elseif ("$Today".Trim()) { "$Today" } else { "" }
    try {
        Write-Host "[1AM DAILY] Writing run report..." -ForegroundColor DarkGray
        $path = & $rr -Date $d -Window "1AM" -RepoRoot $Root `
            -Started $script:OneAmStarted -Note $Note -ExitCode $ExitCode
        if (-not "$path" -or -not (Test-Path -LiteralPath "$path")) {
            Write-Host "[1AM DAILY] WARN: run report file missing after write" -ForegroundColor Yellow
        } else {
            Write-Host "[1AM DAILY] Run report OK -> $path" -ForegroundColor DarkGray
        }
    } catch {
        Write-Host "[1AM DAILY] WARN: run report failed: $($_.Exception.Message)" -ForegroundColor Yellow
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
        Write-Host "[1AM DAILY] On '$branch' - running daily inside main worktree: $mainWt" -ForegroundColor Yellow
        $Root = $mainWt
        $Daily = Join-Path $Root "scripts\run_daily.ps1"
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

# Grader 3AM owns grader + A1. 1AM is the overnight full daily, not a grade pass.
$dailyArgs = @(
    "-Date", $Today,
    "-SkipGrader",
    "-SkipHistoricalActuals"
)
Write-Host ("[1AM DAILY] Running run_daily.ps1 {0}" -f ($dailyArgs -join " ")) -ForegroundColor Cyan
$env:PROPORACLE_BET_WINDOW = "1AM"
# Full board list. NBA period boards stay off this window.
$env:PROPORACLE_PP_FETCH_SPORTS = ""
$env:PROPORACLE_PIPELINE_SPORTS = ""
Write-Host "[1AM DAILY] Full sequential HTTP; NBA1Q/NBA1H/NBA2H/NBA4Q stay off until 5AM" -ForegroundColor Cyan
$loggedHelper = Join-Path $PSScriptRoot "Invoke-LoggedPwsh.ps1"
if (-not (Test-Path -LiteralPath $loggedHelper)) { $loggedHelper = Join-Path $Root "scripts\Invoke-LoggedPwsh.ps1" }
$childLog = Join-Path $LogsDir ("run_daily_child_1am_{0:yyyy-MM-dd_HHmmss}.log" -f (Get-Date))
$loggedHelperLoaded = $false
$dailyExit = 1
if (Test-Path -LiteralPath $loggedHelper) {
    . $loggedHelper
    $loggedHelperLoaded = $true
    $dailyExit = Invoke-LoggedPwsh -File $Daily -ArgumentList $dailyArgs -LogPath $childLog -WorkingDirectory $Root
} else {
    Write-Host "[1AM DAILY] WARN: Invoke-LoggedPwsh.ps1 missing -- child output may not be logged" -ForegroundColor Yellow
    & pwsh -NoProfile -File $Daily @dailyArgs
    $dailyExit = $LASTEXITCODE
}

Write-Host "[1AM DAILY] Logging fetched prop snapshot..." -ForegroundColor Cyan
& pwsh -NoProfile -File $Snapshot -Label "1AM DAILY POST" -CompareToState -WriteState
if ($LASTEXITCODE -ne 0) {
    Write-Host "[1AM DAILY] Snapshot logging failed" -ForegroundColor Yellow
}

$stampPy = Join-Path $Root "scripts\stamp_fetch_window.py"
if (Test-Path -LiteralPath $stampPy) {
    & py -3.14 -X utf8 $stampPy --date $Today --window "1AM" --archive-missing | Out-Null
}

$Health = Join-Path $Root "scripts\Write-DailyRunHealth.ps1"
$healthExit = 0
if (Test-Path -LiteralPath $Health) {
    Write-Host "[1AM DAILY] Writing health stamp..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $Health -RepoRoot $Root -Label "1AM" -RequireTickets
    $healthExit = $LASTEXITCODE
}
else {
    Write-Host "[1AM DAILY] WARN: Write-DailyRunHealth.ps1 missing" -ForegroundColor Yellow
}

$publishWindow = Join-Path $Root "scripts\Publish-WindowLiveSite.ps1"
$boardPublishExit = 1
if (Test-Path -LiteralPath $publishWindow) {
    & pwsh -NoProfile -File $publishWindow -Date $Today -TennisDate $Today -Window "1AM" -RepoRoot $Root `
        -CommitMessage "chore: live slate $Today 1AM"
    $boardPublishExit = $LASTEXITCODE
}
else {
    Write-Host "[1AM DAILY] FAILED: Publish-WindowLiveSite.ps1 missing" -ForegroundColor Red
}

if ($dailyExit -ne 0) {
    Write-Host "[1AM DAILY] run_daily failed (exit $dailyExit); live publish exit $boardPublishExit" -ForegroundColor Red
    $failExit = if ($boardPublishExit -ne 0) { [int]$boardPublishExit } else { [int]$dailyExit }
    Write-OneAmRunReport -Note "run_daily_failed" -ExitCode $failExit -Slate $Today
    try { Stop-Transcript | Out-Null } catch { }
    exit $failExit
}
if ($healthExit -ne 0) {
    Write-Host "[1AM DAILY] HEALTH CHECK FAILED (exit $healthExit) -- Task Scheduler will show non-zero LastTaskResult" -ForegroundColor Red
    Write-OneAmRunReport -Note "health_check_failed" -ExitCode ([int]$healthExit) -Slate $Today
    try { Stop-Transcript | Out-Null } catch { }
    exit $healthExit
}

$goblin100 = Join-Path $Root "scripts\build_goblin100_tickets.py"
if (Test-Path -LiteralPath $goblin100) {
    Write-Host "[1AM DAILY] Goblin-100 + mixer dual card for $Today..." -ForegroundColor Cyan
    $g100Log = Join-Path $LogsDir ("g100_writeweb_1am_{0}_{1:yyyyMMdd_HHmmss}.log" -f $Today, (Get-Date))
    $g100Exit = 1
    if ($loggedHelperLoaded -and (Get-Command Invoke-G100WriteWebStandalone -ErrorAction SilentlyContinue)) {
        $g100Exit = Invoke-G100WriteWebStandalone -ScriptPath $goblin100 -Date $Today -LogPath $g100Log -WorkingDirectory $Root
    }
    else {
        Write-Host "[1AM DAILY] WARN: Invoke-LoggedPwsh.ps1 missing -- falling back to Tee-Object for --write-web" -ForegroundColor Yellow
        & py -3.14 -u -X utf8 $goblin100 --date $Today --write-web 2>&1 | Tee-Object -FilePath $g100Log
        $g100Exit = $LASTEXITCODE
        Write-Host "write-web exit code: $g100Exit"
    }
    if ($g100Exit -ne 0) {
        Write-Host "[1AM DAILY] WARN: Goblin-100 dual card exit $g100Exit" -ForegroundColor Yellow
    }
}

$publish = Join-Path $Root "scripts\Publish-LiveSite.ps1"
if (Test-Path -LiteralPath $publish) {
    Write-Host "[1AM DAILY] Publishing live site JSON to origin/main (before payout CDP)..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage "chore: live tickets/slate $Today 1AM"
    $boardPublishExit = $LASTEXITCODE
    if ($boardPublishExit -ne 0) {
        Write-Host "[1AM DAILY] LIVE SITE PUBLISH FAILED (exit $boardPublishExit)" -ForegroundColor Red
    }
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
$ppCd1 = $null
if (Get-Command Get-PrizePicksCooldown -ErrorAction SilentlyContinue) {
    $ppCd1 = Get-PrizePicksCooldown -Root $Root
} elseif (Test-Path -LiteralPath (Join-Path $Root "scripts\Test-PrizePicksCooldown.ps1")) {
    . (Join-Path $Root "scripts\Test-PrizePicksCooldown.ps1")
    if (Get-Command Get-PrizePicksCooldown -ErrorAction SilentlyContinue) {
        $ppCd1 = Get-PrizePicksCooldown -Root $Root
    }
}
if ($ppCd1 -and $ppCd1.Active) {
    Write-Host ("[1AM DAILY] payout {0}" -f $ppCd1.Message) -ForegroundColor Yellow
} elseif (Test-Path -LiteralPath $livePayScript) {
    Write-Host "[1AM DAILY] Payout CDP update (missing live + changed props)..." -ForegroundColor Cyan
    try {
        & pwsh -NoProfile -File $livePayScript -Date $Today -Root $Root -TicketsPath $dualTickets `
            -RescrapeMode Auto -Window "1AM" -RebuildRateCard -FillMissingTickets
        Write-Host "[1AM DAILY] Payout scrape exit $LASTEXITCODE" -ForegroundColor DarkGray
        if ((Test-Path -LiteralPath $publish) -and $LASTEXITCODE -eq 0) {
            Write-Host "[1AM DAILY] Republishing after payout floors..." -ForegroundColor Cyan
            & pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage "chore: live tickets/slate $Today 1AM payout floors"
            if ($LASTEXITCODE -ne 0) { $boardPublishExit = $LASTEXITCODE }
        }
    } catch {
        Write-Host "[1AM DAILY] WARN: payout scrape failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

if ($boardPublishExit -ne 0) {
    Write-Host "[1AM DAILY] LIVE SITE PUBLISH FAILED (exit $boardPublishExit)" -ForegroundColor Red
    Write-OneAmRunReport -Note "publish_failed" -ExitCode ([int]$boardPublishExit) -Slate $Today
    try { Stop-Transcript | Out-Null } catch { }
    exit $boardPublishExit
}

$AssertFresh = Join-Path $Root "scripts\Assert-ActiveSportsFresh.ps1"
if (Test-Path -LiteralPath $AssertFresh) {
    Write-Host "[1AM DAILY] Asserting active sports FRESH..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $AssertFresh -RepoRoot $Root -Today $Today -JsonOut (Join-Path $Root "logs\LAST_ACTIVE_SPORTS_FRESH.json")
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[1AM DAILY] ACTIVE SPORTS FRESHNESS GATE FAILED (exit $LASTEXITCODE)" -ForegroundColor Red
        Write-OneAmRunReport -Note "freshness_gate_failed" -ExitCode ([int]$LASTEXITCODE) -Slate $Today
        try { Stop-Transcript | Out-Null } catch { }
        exit $LASTEXITCODE
    }
}

Write-Host "[1AM DAILY] Complete" -ForegroundColor Green
Write-OneAmRunReport -Note "complete" -ExitCode 0 -Slate $Today
try { Stop-Transcript | Out-Null } catch { }
exit 0
