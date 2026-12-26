#requires -Version 5.1
<#
.SYNOPSIS
  WO master daily runner (CURSOR_MASTER_DIRECTIVE.md + Kevin 1b).

.DESCRIPTION
  - Refresh game logs through yesterday
  - Optionally fetch boards via run_pipeline (PrizePicks)
  - Rebuild ranked lists + tickets (checks = tags)
  - Rebuild best-of-the-day
  - NFL freeze copy before 1 PM ET Sunday
  - Write TICKETS_<date>.md (or PREVIEW_TICKETS_<date>.md)

.EXAMPLE
  pwsh -File scripts\run_daily_wo.ps1 -Date 2026-11-01 -Preview
  pwsh -File scripts\run_daily_wo.ps1 -Date 2026-11-01 -Mode Final -FetchBoards
  pwsh -File scripts\run_daily_wo.ps1 -Date 2026-11-01 -Mode TipRefresh
#>
param(
    [string]$Date = "",
    [ValidateSet("Preview", "Final", "TipRefresh")]
    [string]$Mode = "Final",
    [switch]$Preview,          # alias → Mode=Preview
    [switch]$FetchBoards,
    [switch]$SkipFetch,
    [switch]$SkipLogRefresh,
    [int]$TipBufferMin = 30
)

$ErrorActionPreference = "Continue"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
$env:PYTHONPATH = "$Root;$Root\scripts"

function Get-EtNow {
    try {
        $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
        return [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tz)
    } catch {
        return Get-Date
    }
}

$et = Get-EtNow
if (-not $Date) { $Date = $et.ToString("yyyy-MM-dd") }
if ($Preview) { $Mode = "Preview" }

$LogsDir = Join-Path $Root "logs"
New-Item -ItemType Directory -Force -Path $LogsDir | Out-Null
$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$LogPath = Join-Path $LogsDir ("run_daily_wo_{0}_{1}_{2}.log" -f $Date, $Mode, $stamp)
# Append-only file log (avoid Tee-Object fighting Start-Transcript / redirected stdout)
function Write-WoLog {
    param([string]$Message)
    $line = "{0} {1}" -f (Get-Date -Format "HH:mm:ss"), $Message
    Write-Host $line
    Add-Content -LiteralPath $LogPath -Value $line -Encoding utf8 -ErrorAction SilentlyContinue
}

Write-WoLog "==== run_daily_wo $Mode slate=$Date ET=$($et.ToString('o')) ===="
Write-WoLog "Directive: CURSOR_MASTER_DIRECTIVE.md (1b labels-not-blockers)"

$OutDir = Join-Path $Root "outputs\$Date"
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
$Ranked = Join-Path $OutDir "ranked"
$Tickets = Join-Path $OutDir "tickets"
New-Item -ItemType Directory -Force -Path $Ranked, $Tickets | Out-Null

# Yesterday for log freshness label
$yday = ([datetime]::ParseExact($Date, "yyyy-MM-dd", $null)).AddDays(-1).ToString("yyyy-MM-dd")

# --- Log refresh through yesterday ---
if (-not $SkipLogRefresh -and $Mode -ne "TipRefresh") {
    Write-WoLog "=== refresh game logs through $yday ==="
    py -3.14 (Join-Path $Root "scripts\wo_scrub_backfill_participation.py") *>> $LogPath
    py -3.14 (Join-Path $Root "scripts\build_requested_sport_game_logs.py") --sports "NFL,SOCCER,TENNIS,GOLF" *>> $LogPath
    py -3.14 (Join-Path $Root "scripts\build_nhl_game_log_table.py") *>> $LogPath
}

# --- Board fetch (PrizePicks pipeline) ---
$doFetch = $FetchBoards -or ($Mode -eq "Final" -and -not $SkipFetch)
if ($Mode -eq "Preview" -and $FetchBoards) { $doFetch = $true }
if ($Mode -eq "TipRefresh") { $doFetch = $false }
if ($doFetch) {
    Write-WoLog "=== fetch boards via run_pipeline -Date $Date ==="
    $pipe = Join-Path $Root "run_pipeline.ps1"
    & pwsh -NoProfile -File $pipe -Date $Date -ForceAll -SkipCombined -SkipPush -SkipLivePayoutCapture *>> $LogPath
}

# --- NFL freeze before 1 PM ET (Final morning + any run before kick) ---
$nflBoard = Join-Path $OutDir "nfl\step8_nfl_direction_clean_$Date.xlsx"
$nflAlt = Join-Path $OutDir "nfl\step8_nfl_direction_clean.xlsx"
$freezeDir = Join-Path $OutDir "nfl\freeze"
New-Item -ItemType Directory -Force -Path $freezeDir | Out-Null
$freezePath = Join-Path $freezeDir ("step8_nfl_direction_clean_FROZEN_{0}.xlsx" -f $Date)
if ($et.Hour -lt 13 -and $Mode -ne "Preview") {
    $src = if (Test-Path $nflBoard) { $nflBoard } elseif (Test-Path $nflAlt) { $nflAlt } else { $null }
    if ($src) {
        Copy-Item -LiteralPath $src -Destination $freezePath -Force
        Write-WoLog "NFL FREEZE copied → $freezePath (before 1 PM ET)"
        @{
            frozen_at_et = $et.ToString("o")
            source       = $src
            path         = $freezePath
            slate        = $Date
        } | ConvertTo-Json | Set-Content -Path (Join-Path $freezeDir "freeze_meta_$Date.json") -Encoding utf8
    } else {
        Write-WoLog "NFL freeze skipped — no step8 board yet"
    }
}

# --- Ranked lists + tickets ---
Write-WoLog "=== ranked lists ==="
py -3.14 (Join-Path $Root "scripts\wo_rebuild_ranked_lists.py") --date $Date *>> $LogPath

Write-WoLog "=== tickets (tip buffer ${TipBufferMin}m) ==="
$nowEt = $et.ToString("yyyy-MM-ddTHH:mm:ss")
$ticketArgs = @("--date", $Date, "--tip-buffer-min", "$TipBufferMin", "--now-et", $nowEt)
$botdArgs = @("--date", $Date, "--tip-buffer-min", "$TipBufferMin", "--now-et", $nowEt)
if ($Mode -eq "Preview") {
    $ticketArgs += "--preview"
    $botdArgs += "--preview"
}
py -3.14 (Join-Path $Root "scripts\build_daily_wo_tickets.py") @ticketArgs *>> $LogPath
py -3.14 (Join-Path $Root "scripts\build_best_of_day_tickets.py") @botdArgs *>> $LogPath

# Stamp PREVIEW banner on every ticket md
$builtLabel = $et.ToString("yyyy-MM-dd HH:mm ET")
$tagLine = if ($Mode -eq "Preview") {
    "PREVIEW, built $builtLabel, logs through $yday — not final; 9AM rebuild is authoritative. NFL rebuild in morning before 1 PM freeze."
} elseif ($Mode -eq "TipRefresh") {
    "TIP-REFRESH, built $builtLabel, logs through $yday — tip filter re-applied."
} else {
    "FINAL morning set, built $builtLabel, logs through $yday — NFL freeze before 1 PM ET."
}

Get-ChildItem -Path $Tickets -Recurse -Filter "*.md" -ErrorAction SilentlyContinue | ForEach-Object {
    if ($_.Name -like "_*") { return }
    $txt = Get-Content -LiteralPath $_.FullName -Raw -ErrorAction SilentlyContinue
    if (-not $txt) { return }
    if ($txt -notmatch [regex]::Escape("PREVIEW, built") -and $txt -notmatch "FINAL morning set" -and $txt -notmatch "TIP-REFRESH, built") {
        if ($txt -match '^(# [^\r\n]+)') {
            $txt = $txt -replace '^(# [^\r\n]+)', "`$1`r`n`r`n**$tagLine**"
        } else {
            $txt = "**$tagLine**`r`n`r`n" + $txt
        }
        Set-Content -LiteralPath $_.FullName -Value $txt -Encoding utf8
    }
}

# Master report (labels)
Write-WoLog "=== master report ==="
py -3.14 (Join-Path $Root "scripts\wo_daily_master_pipeline.py") --date $Date --skip-refresh *>> $LogPath

# Summary markdown
$summaryName = if ($Mode -eq "Preview") { "PREVIEW_TICKETS_$Date.md" } else { "TICKETS_$Date.md" }
$summaryPath = Join-Path $OutDir $summaryName
$bookCounts = @{}
Get-ChildItem -Path $Tickets -Directory -ErrorAction SilentlyContinue | ForEach-Object {
    $n = (Get-ChildItem $_.FullName -Filter "*.md" | Where-Object { $_.Name -notlike "_*" } | Measure-Object).Count
    $bookCounts[$_.Name] = $n
}
$claudeNflStd = Join-Path $OutDir "claude_NFL_STANDARD_TICKETS_$Date.md"
$claudeNflDem = Join-Path $OutDir "claude_NFL_DEMON_TICKETS_$Date.md"
$lines = @(
    "# $($summaryName.Replace('.md','')) — $Date",
    "",
    "**$tagLine**",
    "",
    "Mode: **$Mode** · Built: **$builtLabel** · Tip buffer: ${TipBufferMin}m",
    "Directive: ``CURSOR_MASTER_DIRECTIVE.md`` (1a Demons + 1b labels).",
    "",
    "## NFL Standard (Claude hand builder — authoritative until prop map folds in)",
    ""
)
if (Test-Path $claudeNflStd) {
    $lines += "- **USE THIS** for NFL Standard: ``outputs/$Date/claude_NFL_STANDARD_TICKETS_$Date.md``"
    $lines += "- Pipeline ``tickets/nfl_standard/`` is often empty (unmapped props) — ignore for NFL Standard."
    $lines += "- Rebuild after inactives (~11:30 AM ET) when Kevin says **rebuild NFL**. Builder: ``scripts/claude_nfl/``."
} else {
    $lines += "- No Claude NFL Standard file yet for $Date. Pipeline nfl_standard may be empty — do not invent fills."
}
if (Test-Path $claudeNflDem) {
    $lines += "- Claude NFL Demon twin: ``outputs/$Date/claude_NFL_DEMON_TICKETS_$Date.md``"
}
$lines += @(
    "",
    "## Ticket books (WO pipeline)",
    ""
)
foreach ($k in ($bookCounts.Keys | Sort-Object)) {
    $note = ""
    if ($k -eq "nfl_standard") { $note = " (pipeline; prefer Claude hand file above)" }
    $lines += "- ``$k``: **$($bookCounts[$k])** tickets$note"
}
$lines += @(
    "",
    "## Paths",
    "",
    "- Ranked lists: ``outputs/$Date/ranked/`` (Claude NFL: ``claude_nfl_standard_*.csv``)",
    "- Tickets: ``outputs/$Date/tickets/``",
    "- Best-of-day: ``outputs/$Date/tickets/best_of_day/``",
    "- Master report: ``data/reports/wo_daily_master_$Date.md``",
    "- This file: ``outputs/$Date/$summaryName``",
    "- Run log: ``$LogPath``",
    ""
)
if (Test-Path $freezePath) {
    $lines += "- NFL freeze: ``$freezePath``"
    $lines += ""
}
Set-Content -Path $summaryPath -Value ($lines -join "`n") -Encoding utf8
Write-WoLog "Wrote $summaryPath"
Write-WoLog "==== run_daily_wo DONE ===="
exit 0
