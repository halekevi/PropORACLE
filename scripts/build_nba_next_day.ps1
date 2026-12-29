#requires -Version 5.1
<#
.SYNOPSIS
  Build the next date's NBA board for the Props Board "Tomorrow" section.

.NOTES
  NBA step1 saves the next date's games from the same PrizePicks fetch
  (--next-day-output outputs/<D+1>/nba_next/step1_pp_props_today.csv), so this
  makes no PrizePicks request. It only rebuilds when that file is fresh and has
  rows, and always rewrites slate_next_day.json so a stale board never lingers.
  Everything stays under outputs/<D+1>/nba_next; the day-ahead run's own
  outputs/<D+1>/nba files are never touched.
#>
param(
    [Parameter(Mandatory)]
    [string]$Date,
    [string]$RepoRoot = "",
    [int]$MaxStep1AgeMinutes = 240,
    [int]$MinRows = 50
)

$ErrorActionPreference = "Continue"
$Root = if ($RepoRoot) { $RepoRoot } else { Split-Path $PSScriptRoot -Parent }
$next = ([datetime]::ParseExact($Date, 'yyyy-MM-dd', [Globalization.CultureInfo]::InvariantCulture)).AddDays(1).ToString('yyyy-MM-dd')
$dir = Join-Path $Root "outputs\$next\nba_next"
$step1 = Join-Path $dir "step1_pp_props_today.csv"
$step8 = Join-Path $dir "step8_all_direction_clean.xlsx"
$writer = Join-Path $Root "scripts\write_slate_next_day.py"

$rows = 0
$fresh = $false
if (Test-Path -LiteralPath $step1) {
    $fresh = (Get-Item -LiteralPath $step1).LastWriteTime -gt (Get-Date).AddMinutes(-$MaxStep1AgeMinutes)
    if ($fresh) { $rows = @(Import-Csv -LiteralPath $step1).Count }
}

$useStep8 = $false
if ($fresh -and $rows -ge $MinRows) {
    $built = (Test-Path -LiteralPath $step8) -and ((Get-Item -LiteralPath $step8).LastWriteTime -gt (Get-Item -LiteralPath $step1).LastWriteTime)
    if ($built) {
        Write-Host "[NEXT-DAY NBA] $next board already built from this fetch ($rows props)" -ForegroundColor DarkGray
        $useStep8 = $true
    }
    else {
        Write-Host "[NEXT-DAY NBA] Building $next board from $rows props" -ForegroundColor Cyan
        & pwsh -NoProfile -File (Join-Path $Root "scripts\_run_nba_full_slate.ps1") -Date $next -Step1 $step1 -OutDir $dir -NextDay
        if ($LASTEXITCODE -eq 0 -and (Test-Path -LiteralPath $step8)) {
            $useStep8 = $true
        }
        else {
            Write-Host "[NEXT-DAY NBA] WARN: build failed (exit $LASTEXITCODE); no Tomorrow section this window" -ForegroundColor Yellow
        }
    }
}
else {
    Write-Host "[NEXT-DAY NBA] No fresh $next NBA board (rows=$rows, fresh=$fresh); clearing Tomorrow section" -ForegroundColor DarkGray
}

$writerArgs = @("-3.14", "-X", "utf8", $writer, "--date", $next)
if ($useStep8) { $writerArgs += @("--nba-step8", $step8) }
& py @writerArgs
exit $LASTEXITCODE
