$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
. (Join-Path $root 'scripts\prizepicks_step1_cascade.ps1')
$out = @(
  '[INFO] NBA step1 fetched=1149 rows; date_filter=2026-12-19 (America/New_York); survived=0',
  "[INFO] NBA step1 board game_dates (unfiltered)=['2026-12-18']"
)
$h = @{ ok = $false; rows = 0; reason = 'empty_file' }
$yes = Test-PrizePicksHttpOtherDateOnly -Output $out -PipelineDate '2026-12-19' -Health $h
$blocked = Test-PrizePicksHttpOtherDateOnly -Output @('HTTP 403 Forbidden') -PipelineDate '2026-12-19' -Health $h
if (-not $yes) { throw 'expected other-date HTTP to count as not posted yet' }
if ($blocked) { throw '403 must not count as not posted yet' }
Write-Output 'ok'
