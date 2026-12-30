#requires -Version 5.1
<#
.SYNOPSIS
  Publish moved NBA lines right after the NBA fetch, before the other boards and scoring.

.NOTES
  Called by run_scheduled_pp_http.ps1 in the gap after the NBA board. Makes no PrizePicks
  request and never touches tickets. Any problem here is a warning: the window's normal
  publish still runs later. Turn off with PROPORACLE_FAST_LINES=0.
#>
param(
    [Parameter(Mandatory)]
    [string]$Date,
    [string]$RepoRoot = "",
    [switch]$NoPush
)

$ErrorActionPreference = "Continue"
$env:GIT_TERMINAL_PROMPT = "0"
$Root = if ($RepoRoot) { $RepoRoot } else { Split-Path $PSScriptRoot -Parent }

if ("$($env:PROPORACLE_FAST_LINES)".Trim() -eq "0") {
    Write-Host "[FAST-LINES] off (PROPORACLE_FAST_LINES=0)" -ForegroundColor DarkGray
    exit 0
}

& py -3.14 -X utf8 (Join-Path $Root "scripts\fast_line_update.py") --date $Date --sport nba --root $Root
$updateExit = $LASTEXITCODE
if ($updateExit -eq 3) {
    Write-Host "[FAST-LINES] nothing to publish" -ForegroundColor DarkGray
    exit 0
}
if ($updateExit -ne 0) {
    Write-Host "[FAST-LINES] WARN: line update failed (exit $updateExit); the full run will publish these lines" -ForegroundColor Yellow
    exit 1
}
if ($NoPush) { exit 0 }

$branch = (git -C $Root rev-parse --abbrev-ref HEAD 2>$null | Out-String).Trim()
if ($branch -ne "main") {
    Write-Host "[FAST-LINES] WARN: checkout is on '$branch', not main; not publishing" -ForegroundColor Yellow
    exit 1
}
& py -3.14 -X utf8 (Join-Path $Root "scripts\check_publish_tree.py") --root $Root --json | Out-Null
if ($LASTEXITCODE -ne 0) {
    Write-Host "[FAST-LINES] WARN: publish-path code is dirty; not publishing" -ForegroundColor Yellow
    exit 1
}

$files = @(
    "ui_runner/templates/slate_latest.json",
    "ui_runner/runtime/slate_latest.json",
    "ui_runner/templates/slate_sport_nba.json",
    "ui_runner/runtime/slate_sport_nba.json",
    "ui_runner/templates/line_moves_latest.json"
) | Where-Object { Test-Path -LiteralPath (Join-Path $Root $_) }

# Give up on a stalled connection instead of holding the next board's fetch.
$net = @("-c", "http.lowSpeedLimit=1000", "-c", "http.lowSpeedTime=20")
git -C $Root @net pull --ff-only origin main 2>&1 | Out-Null
git -C $Root add -- $files 2>&1 | Out-Null
git -C $Root commit -m "chore: live NBA lines $Date after fetch" -- $files 2>&1 | Out-Null
if ($LASTEXITCODE -ne 0) {
    Write-Host "[FAST-LINES] no line changes vs main" -ForegroundColor DarkGray
    exit 0
}
$pushOut = git -C $Root @net push origin main 2>&1 | Out-String
if ($LASTEXITCODE -ne 0) {
    # Undo only the commit (files stay as they are) so the later publish can still fast-forward.
    git -C $Root reset --soft HEAD~1 2>&1 | Out-Null
    Write-Host "[FAST-LINES] WARN: push failed; the full run will publish these lines. $($pushOut.Trim())" -ForegroundColor Yellow
    exit 1
}
Write-Host "[FAST-LINES] live NBA lines pushed" -ForegroundColor Green
exit 0
