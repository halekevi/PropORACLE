# Paced line tracker. One tick. Does not publish tickets.
# The runner skips quiet hours, honors the DataDome stamp, and never
# falls back to fetching every board when /leagues fails.

$ErrorActionPreference = "Continue"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $Root
& py -3.14 scripts\line_tracker_pace.py --once
exit $LASTEXITCODE
