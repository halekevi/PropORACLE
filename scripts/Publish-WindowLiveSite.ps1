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
exit 0
