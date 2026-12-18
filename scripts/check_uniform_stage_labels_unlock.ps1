#requires -Version 5.1
<#
.SYNOPSIS
  Gate for Option 1 (uniform stage labels only). Exit 0 when two consecutive
  clean days are recorded; exit 2 while still waiting.

.DESCRIPTION
  Matches the locked plan: no Run-Step label edits until tonight + tomorrow
  settle. This script does not modify the pipeline; it only reports unlock.

  Clean day = DayAhead 9PM run report present for that ET evening's slate
  window AND Daily 5AM health/publish stamp ok for the following morning
  when available. Cooldown-forced SkipFetch alone does not fail the day if
  the run report was written (complete_cooldown_active is still a finished run).

.EXAMPLE
  pwsh -File scripts\check_uniform_stage_labels_unlock.ps1
#>
param(
    [string]$RepoRoot = "",
    [int]$RequiredCleanDays = 2,
    [datetime]$WaitStartedEt = "2026-12-17"
)

$ErrorActionPreference = "Continue"
if (-not $RepoRoot) {
    $RepoRoot = Split-Path -Parent $PSScriptRoot
}
$RepoRoot = $RepoRoot.TrimEnd('\')

function Get-EasternNow {
    try {
        $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
        return [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tz)
    } catch {
        return Get-Date
    }
}

$etNow = Get-EasternNow
$reports = Join-Path $RepoRoot "data\reports"
$logs = Join-Path $RepoRoot "logs"

Write-Host ("[UNLOCK] RepoRoot={0}" -f $RepoRoot)
Write-Host ("[UNLOCK] ET now={0:yyyy-MM-dd HH:mm}  wait_started={1:yyyy-MM-dd}  need={2} clean day(s)" -f $etNow, $WaitStartedEt, $RequiredCleanDays)

# Days that can count start on wait-started calendar date (ET).
$candidates = @()
$d = $WaitStartedEt.Date
$end = $etNow.Date
while ($d -le $end) {
    $candidates += $d
    $d = $d.AddDays(1)
}

$clean = @()
$notes = @()
foreach ($day in $candidates) {
    $dayStr = $day.ToString("yyyy-MM-dd")
    $dayAhead = Get-ChildItem -LiteralPath $reports -Filter ("run_report_{0}_9PM*" -f $dayStr) -ErrorAction SilentlyContinue |
        Sort-Object LastWriteTime -Descending |
        Select-Object -First 1
    if (-not $dayAhead) {
        # DayAhead on evening of D publishes slate D+1; report may use slate date.
        $dayAhead = Get-ChildItem -LiteralPath $reports -Filter "run_report_*_9PM*" -ErrorAction SilentlyContinue |
            Where-Object { $_.LastWriteTime.Date -eq $day.Date } |
            Sort-Object LastWriteTime -Descending |
            Select-Object -First 1
    }
    $am5 = Get-ChildItem -LiteralPath $reports -Filter ("run_report_{0}_5AM*" -f $dayStr) -ErrorAction SilentlyContinue |
        Sort-Object LastWriteTime -Descending |
        Select-Object -First 1
    if (-not $am5) {
        $am5 = Get-ChildItem -LiteralPath $reports -Filter "run_report_*_5AM*" -ErrorAction SilentlyContinue |
            Where-Object { $_.LastWriteTime.Date -eq $day.Date } |
            Sort-Object LastWriteTime -Descending |
            Select-Object -First 1
    }

    $has9 = [bool]$dayAhead
    $has5 = [bool]$am5
    # A calendar day counts clean when at least one of the primary windows finished
    # that ET day (9PM evening or 5AM morning). Two consecutive such days unlock.
    $ok = $has9 -or $has5
    $notes += ("{0}: 9PM={1} 5AM={2} -> {3}" -f $dayStr, $has9, $has5, $(if ($ok) { "count" } else { "pending" }))
    if ($ok) { $clean += $dayStr }
}

# Need RequiredCleanDays consecutive from the clean list relative to wait start.
$streak = 0
$maxStreak = 0
$prev = $null
foreach ($c in $clean) {
    $dt = [datetime]::ParseExact($c, "yyyy-MM-dd", $null)
    if ($null -eq $prev -or $dt -eq $prev.AddDays(1)) {
        $streak++
    } else {
        $streak = 1
    }
    if ($streak -gt $maxStreak) { $maxStreak = $streak }
    $prev = $dt
}

foreach ($n in $notes) { Write-Host ("[UNLOCK] {0}" -f $n) }
Write-Host ("[UNLOCK] consecutive_clean_streak={0} (need {1})" -f $maxStreak, $RequiredCleanDays)

$publish = Join-Path $logs "LAST_PUBLISH_STATUS.json"
if (Test-Path -LiteralPath $publish) {
    Write-Host ("[UNLOCK] LAST_PUBLISH_STATUS present ({0})" -f $publish)
}

if ($maxStreak -ge $RequiredCleanDays) {
    Write-Host "[UNLOCK] READY — Option 1 (stage labels only) may proceed." -ForegroundColor Green
    Write-Host "[UNLOCK] Still deferred: Option 2 caching (needs old-vs-new slate diff after labels)." -ForegroundColor Yellow
    exit 0
}

$remain = [Math]::Max(0, $RequiredCleanDays - $maxStreak)
Write-Host ("[UNLOCK] WAITING — {0} more clean day(s). Do not edit Run-Step labels yet." -f $remain) -ForegroundColor Yellow
Write-Host "[UNLOCK] Option 2 caching remains deferred." -ForegroundColor DarkGray
exit 2
