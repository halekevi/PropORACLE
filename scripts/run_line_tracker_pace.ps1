# Paced line tracker. One tick. Does not publish tickets.
# The runner checks the DataDome stamp first, skips quiet hours, and never
# falls back to fetching every board when /leagues fails.

$ErrorActionPreference = "Continue"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location -LiteralPath $Root
# No short timeout. A 38-page board at 2–4s/page can take a few minutes.
# The scheduled task allows 20 minutes, which covers the 10-minute CDP evaluate budget.
& py -3.14 scripts\line_tracker_pace.py --once
exit $LASTEXITCODE
