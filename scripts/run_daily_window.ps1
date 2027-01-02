#requires -Version 5.1
<#
.SYNOPSIS
  Full 4-hour PrizePicks window: pull main, sequential HTTP for every enabled board,
  score, tickets, payout, publish. Same fetch commands as the manual pulls.

.NOTES
  Windows: 2AM, 6AM, 10AM, 12PM. Old 9AM and 1PM labels still run if a leftover task fires.
  Slate date is Eastern today. 9PM stays day-ahead (tomorrow).
#>
param(
    [Parameter(Mandatory)]
    [ValidateSet("2AM", "6AM", "10AM", "12PM", "9AM", "1PM", "5PM")]
    [string]$Window
)

$ErrorActionPreference = "Continue"
try { $Host.UI.RawUI.WindowTitle = "PropOracle - Daily $Window" } catch { }
$Root = Split-Path $PSScriptRoot -Parent
$Daily = Join-Path $Root "scripts\run_daily.ps1"
$Snapshot = Join-Path $Root "scripts\log_prop_snapshot.ps1"
$script:WindowStarted = (Get-Date).ToUniversalTime().ToString("o")
$script:WindowReportWritten = $false
$tag = "$Window DAILY"

function Write-WindowRunReport {
    param([string]$Note = "", [int]$ExitCode = 0, [string]$Slate = "")
    if ($script:WindowReportWritten) { return }
    $script:WindowReportWritten = $true
    $rr = Join-Path $Root "scripts\Write-PropOracleRunReport.ps1"
    if (-not (Test-Path -LiteralPath $rr)) { return }
    $d = if ("$Slate".Trim()) { "$Slate" } elseif ("$Today".Trim()) { "$Today" } else { "" }
    try {
        $path = & $rr -Date $d -Window $Window -RepoRoot $Root `
            -Started $script:WindowStarted -Note $Note -ExitCode $ExitCode
        if (-not "$path" -or -not (Test-Path -LiteralPath "$path")) {
            Write-Host "[$tag] WARN: run report file missing after write" -ForegroundColor Yellow
        }
    } catch {
        Write-Host "[$tag] WARN: run report failed: $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

if (-not (Test-Path $Daily)) {
    Write-Error "Missing daily script: $Daily"
    exit 1
}

Set-Location $Root
$LogsDir = Join-Path $Root "logs"
if (-not (Test-Path -LiteralPath $LogsDir)) {
    New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null
}
$WrapperLog = Join-Path $LogsDir ("task_window_{0}_{1:yyyy-MM-dd_HHmmss}.log" -f $Window, (Get-Date))
try { Start-Transcript -Path $WrapperLog -Append | Out-Null } catch { }

$EnsurePull = Join-Path $PSScriptRoot "Ensure-CleanPull.ps1"
if (-not (Test-Path -LiteralPath $EnsurePull)) {
    $EnsurePull = Join-Path $Root "scripts\Ensure-CleanPull.ps1"
}
if (Test-Path -LiteralPath $EnsurePull) {
    Write-Host "[$tag] Pulling latest repository (main)..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[$tag]" -StashMessage ("proporacle-window-pre-pull-{0:yyyyMMdd_HHmmss}" -f (Get-Date))
    $pullPrepExit = $LASTEXITCODE
    if ($pullPrepExit -eq 2) {
        & pwsh -NoProfile -File $EnsurePull -RepoRoot $Root -Label "[$tag]" -SkipPull
        $pullPrepExit = $LASTEXITCODE
    }
    if ($pullPrepExit -eq 2) {
        Write-Host "[$tag] FAILED: source-code conflicts block pull." -ForegroundColor Red
        try { Stop-Transcript | Out-Null } catch { }
        exit 128
    }
}

$syncActive = Join-Path $Root "scripts\sync_active_sports.py"
if (Test-Path -LiteralPath $syncActive) {
    & py -3.14 -X utf8 $syncActive
}

$Today = (Get-Date).ToString("yyyy-MM-dd")
try {
    $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
    $Today = [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tz).ToString("yyyy-MM-dd")
} catch { }

$env:PROPORACLE_BET_WINDOW = $Window
$env:PROPORACLE_PP_FETCH_SPORTS = ""
$env:PROPORACLE_PIPELINE_SPORTS = ""
Write-Host "[$tag] Full sequential HTTP for every enabled in-season board, slate $Today" -ForegroundColor Cyan

$dailyArgs = @(
    "-Date", $Today,
    "-SkipGrader",
    "-SkipHistoricalActuals"
)
$loggedHelper = Join-Path $PSScriptRoot "Invoke-LoggedPwsh.ps1"
if (-not (Test-Path -LiteralPath $loggedHelper)) { $loggedHelper = Join-Path $Root "scripts\Invoke-LoggedPwsh.ps1" }
$childLog = Join-Path $LogsDir ("run_daily_child_{0}_{1:yyyy-MM-dd_HHmmss}.log" -f $Window, (Get-Date))
$dailyExit = 1
$loggedHelperLoaded = $false
if (Test-Path -LiteralPath $loggedHelper) {
    . $loggedHelper
    $loggedHelperLoaded = $true
    $dailyExit = Invoke-LoggedPwsh -File $Daily -ArgumentList $dailyArgs -LogPath $childLog -WorkingDirectory $Root
} else {
    & pwsh -NoProfile -File $Daily @dailyArgs
    $dailyExit = $LASTEXITCODE
}

if (Test-Path -LiteralPath $Snapshot) {
    & pwsh -NoProfile -File $Snapshot -Label "$Window DAILY POST" -CompareToState -WriteState
}

$stampPy = Join-Path $Root "scripts\stamp_fetch_window.py"
if (Test-Path -LiteralPath $stampPy) {
    & py -3.14 -X utf8 $stampPy --date $Today --window $Window --archive-missing | Out-Null
}

$movePy = Join-Path $Root "scripts\report_line_movement.py"
if (Test-Path -LiteralPath $movePy) {
    Write-Host "[$tag] Line and Standard/Goblin/Demon movement..." -ForegroundColor Cyan
    & py -3.14 -X utf8 $movePy --date $Today
}

$publishWindow = Join-Path $Root "scripts\Publish-WindowLiveSite.ps1"
$publishExit = 1
if (Test-Path -LiteralPath $publishWindow) {
    & pwsh -NoProfile -File $publishWindow -Date $Today -TennisDate $Today -Window $Window -RepoRoot $Root `
        -CommitMessage "chore: live slate $Today $Window"
    $publishExit = $LASTEXITCODE
}
else {
    Write-Host "[$tag] FAILED: Publish-WindowLiveSite.ps1 missing" -ForegroundColor Red
}

$staleBoards = @()
$stalePath = Join-Path $Root "data\cache\score_stale_boards.json"
if (Test-Path -LiteralPath $stalePath) {
    try {
        $stale = Get-Content -LiteralPath $stalePath -Raw | ConvertFrom-Json
        if ("$($stale.slate)" -eq "$Today") { $staleBoards = @($stale.boards | Where-Object { "$_".Trim() }) }
    } catch { }
}

$scorecardEarly = Join-Path $Root "scripts\run_job_scorecard.py"
if (Test-Path -LiteralPath $scorecardEarly) {
    & py -3.14 -X utf8 $scorecardEarly --root $Root --date $Today --job $Window
    Write-Host "[$tag] scorecard after daily exit $LASTEXITCODE" -ForegroundColor DarkGray
}

if ($dailyExit -ne 0) {
    if ($publishExit -eq 0 -and $staleBoards.Count -gt 0) {
        Write-Host "[$tag] score left stale boards ($($staleBoards -join ', ')); card already published, continuing" -ForegroundColor Yellow
        $dailyExit = 0
    } else {
        Write-Host "[$tag] run_daily failed (exit $dailyExit); live publish exit $publishExit" -ForegroundColor Red
        $failExit = if ($publishExit -ne 0) { [int]$publishExit } else { [int]$dailyExit }
        Write-WindowRunReport -Note "run_daily_failed" -ExitCode $failExit -Slate $Today
        try { Stop-Transcript | Out-Null } catch { }
        exit $failExit
    }
}

$goblin100 = Join-Path $Root "scripts\build_goblin100_tickets.py"
if (Test-Path -LiteralPath $goblin100) {
    Write-Host "[$tag] Goblin-100 + mixer dual card for $Today..." -ForegroundColor Cyan
    $g100Log = Join-Path $LogsDir ("g100_writeweb_{0}_{1}_{2:yyyyMMdd_HHmmss}.log" -f $Window, $Today, (Get-Date))
    if ($loggedHelperLoaded -and (Get-Command Invoke-G100WriteWebStandalone -ErrorAction SilentlyContinue)) {
        [void](Invoke-G100WriteWebStandalone -ScriptPath $goblin100 -Date $Today -LogPath $g100Log -WorkingDirectory $Root)
    } else {
        & py -3.14 -u -X utf8 $goblin100 --date $Today --write-web 2>&1 | Tee-Object -FilePath $g100Log
    }
}

$publish = Join-Path $Root "scripts\Publish-LiveSite.ps1"
if (Test-Path -LiteralPath $publish) {
    Write-Host "[$tag] Publishing live tickets..." -ForegroundColor Cyan
    & pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage "chore: live tickets/slate $Today $Window"
    $publishExit = $LASTEXITCODE
    if ($publishExit -ne 0) {
        Write-Host "[$tag] LIVE SITE PUBLISH FAILED (exit $publishExit)" -ForegroundColor Red
    }
}

Write-Host "[$tag] Book lines and Chrome payout stay in the free-window job after this publish." -ForegroundColor DarkGray

if ($publishExit -ne 0) {
    Write-WindowRunReport -Note "publish_failed" -ExitCode ([int]$publishExit) -Slate $Today
    try { Stop-Transcript | Out-Null } catch { }
    exit $publishExit
}

$doneNote = "complete"
if ($staleBoards.Count -gt 0) { $doneNote = "published_with_stale_boards" }
Write-Host "[$tag] $doneNote" -ForegroundColor Green
Write-WindowRunReport -Note $doneNote -ExitCode 0 -Slate $Today
$scorecard = Join-Path $Root "scripts\run_job_scorecard.py"
if (Test-Path -LiteralPath $scorecard) {
    & py -3.14 -X utf8 $scorecard --root $Root --date $Today --job $Window
    Write-Host "[$tag] scorecard exit $LASTEXITCODE" -ForegroundColor DarkGray
}
try { Stop-Transcript | Out-Null } catch { }
exit 0
