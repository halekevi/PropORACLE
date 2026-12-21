# Pre-tip closing-odds snapshot: FanDuel + DraftKings only. Zero PrizePicks calls.
# Feeds the CLV report (scripts/report_clv_closing.py). Never touches tickets or gates.
#
# Meant for a 30-60 min schedule from 4 PM to 10 PM ET so evening tips get a closing price.
# Fetchers skip games that have already started, so in-game odds never land in the tape.
#
#   .\scripts\run_closing_odds_snapshot.ps1
#   .\scripts\run_closing_odds_snapshot.ps1 -Date 2026-12-21 -Sports "nba,nfl,nhl"

param(
    [string]$Date = "",
    [string]$Root = "",
    [string]$Sports = "nba,nfl,nhl",
    [string]$DkLeagues = "nba,nfl"
)

$ErrorActionPreference = "Continue"
if (-not $Root) { $Root = Split-Path -Parent $PSScriptRoot }
if (-not $Date) {
    $et = [System.TimeZoneInfo]::ConvertTimeBySystemTimeZoneId([DateTime]::UtcNow, "Eastern Standard Time")
    $Date = $et.ToString("yyyy-MM-dd")
}

$capture = Join-Path $Root "scripts\run_book_line_capture.ps1"
$stamp = (Get-Date).ToString("HHmm")
Write-Host "[CLOSE-ODDS] $Date $stamp -- FanDuel/DraftKings only (no PrizePicks, no Underdog)" -ForegroundColor Cyan
& $capture -Date $Date -Root $Root -Window "CLOSE_$stamp" -SkipUnderdog -Sports $Sports -DkLeagues $DkLeagues
exit 0
