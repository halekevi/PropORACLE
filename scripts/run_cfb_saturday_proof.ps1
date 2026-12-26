#requires -Version 7.2
<#
.SYNOPSIS
  CFB Saturday proof night + Sunday NFL observe freeze.

.DESCRIPTION
  Sat 2026-10-31 is the first clean CFB proof night.
  - Freeze ALL CFB faces before first kick (noon ET).
  - Freeze ALL NFL faces before first Sunday kick (1 PM ET).
  - Grade next day with zero-fill + broken-box-section check.
  - Demons / Standard Overs stay off tickets.
  - Any CFB Goblin ticket needs open-slip Flex ladder + calculator GO (+5%).
  - NFL Goblin stays observe-only.

.EXAMPLE
  pwsh -File scripts\run_cfb_saturday_proof.ps1 -Phase FreezeSat
  pwsh -File scripts\run_cfb_saturday_proof.ps1 -Phase FreezeSun
  pwsh -File scripts\run_cfb_saturday_proof.ps1 -Phase GradeSat
#>
param(
    [ValidateSet("FreezeSat", "FreezeSun", "GradeSat", "GradeSun", "Calibrate")]
    [string]$Phase = "FreezeSat",
    [string]$Root = "H:\PropORACLE",
    [string]$SatDate = "2026-10-31",
    [string]$SunDate = "2026-11-01",
    [string]$NflBoardDate = "2026-10-29"
)

$ErrorActionPreference = "Stop"
Set-Location $Root

function Invoke-Py([string]$Label, [string[]]$PyArgs) {
    Write-Host "[PROOF] $Label" -ForegroundColor Cyan
    & py -3.14 -X utf8 -u @PyArgs
    if ($LASTEXITCODE -ne 0) { throw "$Label failed exit $LASTEXITCODE" }
}

switch ($Phase) {
    "FreezeSat" {
        $src = Join-Path $Root "outputs\$SatDate\cfb\step5b_cfb.csv"
        if (-not (Test-Path $src)) {
            $src = Join-Path $Root "outputs\$SatDate\cfb\step8_cfb_direction_clean.xlsx"
        }
        if (-not (Test-Path $src)) { throw "missing CFB board for $SatDate" }
        Invoke-Py "Freeze CFB all faces tip=$SatDate" @(
            "scripts\freeze_pre_tip_board.py",
            "--sport", "CFB",
            "--date", $SatDate,
            "--source", $src,
            "--tip-date", $SatDate
        )
        Write-Host "[PROOF] CFB freeze done. Re-run this before noon ET if the board moves." -ForegroundColor Green
    }
    "FreezeSun" {
        $src = Join-Path $Root "outputs\$NflBoardDate\nfl\step8_nfl_direction_clean_2026-10-29_ALL.parquet"
        if (-not (Test-Path $src)) {
            $src = Join-Path $Root "outputs\$NflBoardDate\nfl\step8_nfl_direction_clean_ALL.parquet"
        }
        if (-not (Test-Path $src)) { throw "missing NFL board under $NflBoardDate" }
        Invoke-Py "Freeze NFL all faces (Sunday tips on $NflBoardDate board)" @(
            "scripts\freeze_pre_tip_board.py",
            "--sport", "NFL",
            "--date", $NflBoardDate,
            "--source", $src,
            "--tip-date", $SunDate
        )
        Write-Host "[PROOF] NFL Sunday-tip freeze done. Re-run before 1 PM ET Sunday if lines move." -ForegroundColor Green
    }
    "Calibrate" {
        Invoke-Py "Family as-of Goblin calibration" @(
            "scripts\report_goblin_family_asof_calibration.py"
        )
    }
    "GradeSat" {
        Write-Host "[PROOF] GradeSat: fetch CFB actuals with zero-fill, then grade freeze sha against actuals." -ForegroundColor Yellow
        Write-Host "  1) scripts/fetch_football_actuals.py --league cfb --date $SatDate"
        Write-Host "  2) broken-box-section check (team receiving sum vs opp netPassingYards)"
        Write-Host "  3) append decided legs to observe / master tape; refresh calibration"
        Write-Host "Manual until grader hook is wired — do not ticket from this night."
    }
    "GradeSun" {
        Write-Host "[PROOF] GradeSun: NFL actuals + zero-fill against Sunday freeze. Observe-only." -ForegroundColor Yellow
    }
}
