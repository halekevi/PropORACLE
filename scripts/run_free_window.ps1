#requires -Version 5.1
<#
.SYNOPSIS
  After a core window publishes, capture alt-books, rebuild matchup-edge and mobile,
  then scrape Chrome payout floors and republish. No PrizePicks board fetch.
#>
param(
    [Parameter(Mandatory)]
    [ValidateSet("9PM", "1AM", "5AM", "9AM", "1PM", "4AM", "12PM")]
    [string]$Window
)

$ErrorActionPreference = "Continue"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
$env:PROPORACLE_REPO = $Root
$env:PYTHONUTF8 = "1"

. (Join-Path $PSScriptRoot "Test-PrizePicksCooldown.ps1")

function Get-EasternNow {
    try {
        $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
        return [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tz)
    } catch {
        return Get-Date
    }
}

$stopAt = @{
    "9PM" = "00:45"
    "1AM" = "02:50"
    "5AM" = "08:45"
    "9AM" = "12:45"
    "1PM" = "15:45"
    "4AM" = "05:45"
    "12PM" = "15:45"
}
$coreTask = @{
    "9PM" = "PropOracle - DayAhead 9PM"
    "1AM" = "PropOracle - Daily 1AM"
    "5AM" = "PropOracle - Daily 5AM"
    "9AM" = "PropOracle - Daily 9AM"
    "1PM" = "PropOracle - Daily 1PM"
    "4AM" = "PropOracle - Fetch 4AM"
    "12PM" = "PropOracle - Daily 12PM"
}

function Test-PastHardStop {
    $now = Get-EasternNow
    $parts = $stopAt[$Window].Split(":")
    $stop = $now.Date.AddHours([int]$parts[0]).AddMinutes([int]$parts[1])
    if ($Window -eq "9PM" -and $now.Hour -ge 21) {
        $stop = $stop.AddDays(1)
    }
    return ($now -ge $stop)
}

$tag = "FREE $Window"
$logDir = Join-Path $Root "logs"
if (-not (Test-Path -LiteralPath $logDir)) {
    New-Item -ItemType Directory -Path $logDir -Force | Out-Null
}
$freeLog = Join-Path $logDir ("free_window_{0}_{1:yyyy-MM-dd_HHmmss}.log" -f $Window, (Get-Date))
try { Start-Transcript -LiteralPath $freeLog -Force | Out-Null } catch { }
Write-Host "[$tag] start log=$freeLog" -ForegroundColor Cyan

while ($true) {
    if (Test-PastHardStop) {
        Write-Host "[$tag] hard stop $($stopAt[$Window]) -- skip remaining free-window work" -ForegroundColor Yellow
        try { Stop-Transcript | Out-Null } catch { }
        exit 0
    }
    $core = Get-ScheduledTask -TaskName $coreTask[$Window] -ErrorAction SilentlyContinue
    if ($core -and $core.State -eq "Running") {
        Write-Host "[$tag] waiting for $($coreTask[$Window])" -ForegroundColor DarkGray
        Start-Sleep -Seconds 30
        continue
    }
    break
}

$et = Get-EasternNow
$slate = $et.ToString("yyyy-MM-dd")
if ($Window -eq "9PM") {
    $slate = $et.Date.AddDays(1).ToString("yyyy-MM-dd")
}

function Invoke-TimedPy {
    param([string]$Label, [string[]]$PyArgs, [int]$TimeoutSec)
    if ($TimeoutSec -lt 5) {
        Write-Host "[$tag] $Label SKIP -- alt-book budget used" -ForegroundColor Yellow
        return
    }
    Write-Host "[$tag] $Label timeout ${TimeoutSec}s" -ForegroundColor DarkGray
    $proc = Start-Process -FilePath "py" -ArgumentList (@("-3.14") + $PyArgs) -WorkingDirectory $Root -NoNewWindow -PassThru
    if (-not $proc.WaitForExit($TimeoutSec * 1000)) {
        try { & taskkill.exe /PID $proc.Id /T /F | Out-Null } catch { }
        Write-Host "[$tag] $Label TIMEOUT" -ForegroundColor Yellow
    }
}

# Underdog + DraftKings share a 2 minute budget.
$budgetLeft = 120
$altStart = Get-Date
$ud = Join-Path $Root "scripts\fetch_underdog_pickem.py"
$udOut = Join-Path $Root "outputs\$slate\underdog_props.csv"
if (Test-Path -LiteralPath $ud) {
    Invoke-TimedPy -Label "Underdog" -PyArgs @($ud, "--sport", "ALL", "--output", $udOut, "--min-rows", "0") -TimeoutSec $budgetLeft
    $budgetLeft = 120 - [int]((Get-Date) - $altStart).TotalSeconds
}
$dk = Join-Path $Root "scripts\fetch_draftkings_player_props.py"
if ((Test-Path -LiteralPath $dk) -and $budgetLeft -ge 5) {
    $dkOut = Join-Path $Root "outputs\$slate\dk_props_nba.csv"
    Invoke-TimedPy -Label "DraftKings NBA" -PyArgs @($dk, "--league", "nba", "-o", $dkOut) -TimeoutSec $budgetLeft
}

$books = Join-Path $Root "scripts\run_book_line_capture.ps1"
if ((Test-Path -LiteralPath $books) -and -not (Test-PastHardStop)) {
    Write-Host "[$tag] FanDuel / DraftKings / Underdog book lines" -ForegroundColor Cyan
    & pwsh -NoProfile -File $books -Date $slate -Root $Root -Window $Window
}

$me = Join-Path $Root "scripts\build_matchup_edge_json.py"
if ((Test-Path -LiteralPath $me) -and -not (Test-PastHardStop)) {
    foreach ($sport in @("nba", "soccer", "tennis", "mlb", "wnba")) {
        if (Test-PastHardStop) { break }
        & py -3.14 -X utf8 $me --sport $sport
    }
}

$mobile = Join-Path $Root "scripts\generate_mobile_bundle.py"
if ((Test-Path -LiteralPath $mobile) -and -not (Test-PastHardStop)) {
    & py -3.14 -X utf8 $mobile
}

$cooldown = Get-PrizePicksCooldown -Root $Root
$pay = Join-Path $Root "scripts\run_live_payout_capture.ps1"
$tickets = Join-Path $Root "ui_runner\templates\tickets_latest.json"
if ($cooldown.Active) {
    Write-Host ("[$tag] payout skipped -- {0}" -f $cooldown.Message) -ForegroundColor Yellow
} elseif (Test-PastHardStop) {
    Write-Host "[$tag] payout skipped -- hard stop" -ForegroundColor Yellow
} elseif ((Test-Path -LiteralPath $pay) -and (Test-Path -LiteralPath $tickets)) {
    $mode = if ($Window -eq "9PM") { "Force" } else { "Auto" }
    Write-Host "[$tag] Chrome payout scrape mode=$mode" -ForegroundColor Cyan
    & pwsh -NoProfile -File $pay -Date $slate -Root $Root -TicketsPath $tickets `
        -RescrapeMode $mode -Window $Window -RebuildRateCard -FillMissingTickets
    Write-Host "[$tag] payout exit $LASTEXITCODE" -ForegroundColor DarkGray
} else {
    Write-Host "[$tag] payout skipped -- script or tickets missing" -ForegroundColor Yellow
}

$publish = Join-Path $Root "scripts\Publish-LiveSite.ps1"
if (Test-Path -LiteralPath $publish) {
    & pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage "chore: free window $Window $slate"
    Write-Host "[$tag] publish exit $LASTEXITCODE" -ForegroundColor DarkGray
}

# After the card: restart STRONG Standard and Goblin opt3 only. Other shadows stay off.
$shadow = Join-Path $Root "scripts\combined_slate_tickets.py"
if ((Test-Path -LiteralPath $shadow) -and -not (Test-PastHardStop)) {
    $prevSkip = $env:SKIP_TICKET_SIDECARS
    $env:SKIP_TICKET_SIDECARS = "0"
    Write-Host "[$tag] shadow sidecars STRONG Standard + Goblin opt3 for $slate" -ForegroundColor Cyan
    & py -3.14 -X utf8 $shadow --date $slate --tennis-date $slate --soccer-date $slate --shadow-sidecars-only
    Write-Host "[$tag] shadow sidecars exit $LASTEXITCODE" -ForegroundColor DarkGray
    if ($null -eq $prevSkip) { Remove-Item Env:SKIP_TICKET_SIDECARS -ErrorAction SilentlyContinue }
    else { $env:SKIP_TICKET_SIDECARS = $prevSkip }
}

$scorecard = Join-Path $Root "scripts\run_job_scorecard.py"
if (Test-Path -LiteralPath $scorecard) {
    & py -3.14 -X utf8 $scorecard --root $Root --date $slate --job "free-$Window"
    Write-Host "[$tag] scorecard exit $LASTEXITCODE" -ForegroundColor DarkGray
}

Write-Host "[$tag] done" -ForegroundColor Green
try { Stop-Transcript | Out-Null } catch { }
exit 0
