#requires -Version 5.1
# Fetch all-sports boards (incl NBA / NBA1H / NBA1Q) for Thu-Sun window.
$ErrorActionPreference = "Continue"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
$env:PYTHONPATH = "$Root;$Root\scripts"
$Dates = @("2026-11-05", "2026-11-06", "2026-11-07", "2026-11-08")
$LogDir = Join-Path $Root "logs"
New-Item -ItemType Directory -Force -Path $LogDir | Out-Null
$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$MasterLog = Join-Path $LogDir ("fetch_thu_sun_{0}.log" -f $stamp)

function Log([string]$m) {
    $line = "{0} {1}" -f (Get-Date -Format "HH:mm:ss"), $m
    Write-Host $line
    Add-Content -LiteralPath $MasterLog -Value $line -Encoding utf8
}

Log "==== fetch Thu-Sun start root=$Root log=$MasterLog ===="
foreach ($Date in $Dates) {
    Log "=== PIPELINE $Date ForceAll (NBA+1H+1Q + all sports) ==="
    $pipeLog = Join-Path $LogDir ("pipeline_{0}_{1}.log" -f $Date, $stamp)
    & pwsh -NoProfile -File (Join-Path $Root "run_pipeline.ps1") `
        -Date $Date -ForceAll -SkipCombined -SkipPush -SkipLivePayoutCapture `
        *>> $pipeLog
    $rc = $LASTEXITCODE
    Log "pipeline $Date exit=$rc (detail: $pipeLog)"

    Log "=== WO ranked lists $Date ==="
    py -3.14 (Join-Path $Root "scripts\wo_rebuild_ranked_lists.py") --date $Date *>> $MasterLog
    Log "=== WO tickets $Date ==="
    py -3.14 (Join-Path $Root "scripts\build_daily_wo_tickets.py") --date $Date --preview *>> $MasterLog
    py -3.14 (Join-Path $Root "scripts\build_best_of_day_tickets.py") --date $Date --preview *>> $MasterLog
    Log "=== done $Date ==="
}
Log "==== fetch Thu-Sun COMPLETE ===="
exit 0
