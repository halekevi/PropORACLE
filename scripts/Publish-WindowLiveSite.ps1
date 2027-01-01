#requires -Version 5.1
<#
.SYNOPSIS
  Write the dated board JSON and publish it to the live site.

.NOTES
  Used by every 4-hour window. A failed daily still publishes the board that
  was scored. Publish-LiveSite keeps the last good tickets card if a rebuild
  would blank /tickets.
#>
param(
    [Parameter(Mandatory)]
    [string]$Date,
    [string]$TennisDate = "",
    [string]$Window = "",
    [string]$RepoRoot = "",
    [string]$CommitMessage = ""
)

$ErrorActionPreference = "Continue"
$Root = if ($RepoRoot) { $RepoRoot } else { Split-Path $PSScriptRoot -Parent }
Set-Location $Root
if (-not $TennisDate) { $TennisDate = $Date }
# Day-ahead used to pass calendar today. Tennis MM/DD tips then take today's
# year, miss the slate date, and the publish rewrite empties the tennis board.
if ($TennisDate -lt $Date) { $TennisDate = $Date }
$label = if ($Window) { $Window } else { "window" }

$slatePy = Join-Path $Root "scripts\combined_slate_tickets.py"
$webOut = Join-Path $Root "ui_runner\templates"
if (Test-Path -LiteralPath $slatePy) {
    Write-Host "[PUBLISH $label] Writing slate JSON from dated step8 for $Date" -ForegroundColor Cyan
    & py -3.14 -X utf8 $slatePy --date $Date --tennis-date $TennisDate --soccer-date $Date --write-slate-web-only --web-outdir $webOut
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[PUBLISH $label] WARN: slate JSON write failed (exit $LASTEXITCODE); publishing whatever board is already on disk" -ForegroundColor Yellow
    }
}
else {
    Write-Host "[PUBLISH $label] WARN: combined_slate_tickets.py missing; publishing existing slate JSON" -ForegroundColor Yellow
}

$publish = Join-Path $Root "scripts\Publish-LiveSite.ps1"
if (-not (Test-Path -LiteralPath $publish)) {
    Write-Host "[PUBLISH $label] FAILED: Publish-LiveSite.ps1 missing" -ForegroundColor Red
    exit 1
}
if (-not $CommitMessage) {
    $CommitMessage = "chore: live slate/tickets $Date $label"
}
Write-Host "[PUBLISH $label] Publishing live site..." -ForegroundColor Cyan
& pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage $CommitMessage
$publishExit = $LASTEXITCODE
if ($publishExit -ne 0) {
    Write-Host "[PUBLISH $label] LIVE SITE PUBLISH FAILED (exit $publishExit)" -ForegroundColor Red
    exit $publishExit
}
Write-Host "[PUBLISH $label] Live site updated" -ForegroundColor Green

# Next date's NBA board for the Props Board Tomorrow section. Runs after the main
# publish so today's board is never delayed, and only republishes when it changed.
$nextDay = Join-Path $Root "scripts\build_nba_next_day.ps1"
if (Test-Path -LiteralPath $nextDay) {
    & pwsh -NoProfile -File $nextDay -Date $Date -RepoRoot $Root
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[PUBLISH $label] WARN: next-day NBA board failed (exit $LASTEXITCODE); Tomorrow section unchanged" -ForegroundColor Yellow
    }
    elseif (git -C $Root status --porcelain -- "ui_runner/templates/slate_next_day.json") {
        Write-Host "[PUBLISH $label] Publishing next-day NBA board..." -ForegroundColor Cyan
        & pwsh -NoProfile -File $publish -RepoRoot $Root -CommitMessage "chore: next-day NBA board after $Date $label"
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[PUBLISH $label] WARN: next-day NBA publish failed (exit $LASTEXITCODE)" -ForegroundColor Yellow
        }
    }
}
exit 0
