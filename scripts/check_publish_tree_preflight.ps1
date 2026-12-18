#requires -Version 5.1
<#
.SYNOPSIS
  8:30 PM preflight: alert if any publish-path file is dirty before the 9 PM day-ahead.

.DESCRIPTION
  Runs scripts/check_publish_tree.py (same guard Publish-LiveSite uses). On dirty or
  missing imports, posts a high-priority ntfy/webhook alert and writes
  logs/LAST_PUBLISH_TREE_PREFLIGHT.json so the phone buzzes ~30 minutes before 9 PM
  instead of the card dying on tree-check at publish time (Dec 9 and Dec 10).

  Exit 0 = clean. Exit 1 = dirty (alert sent). Never throws past the alert.
#>
param(
    [string]$Root = "",
    [switch]$NoAlert
)

$ErrorActionPreference = "Continue"
if (-not $Root) { $Root = Split-Path $PSScriptRoot -Parent }
Set-Location $Root

$logDir = Join-Path $Root "logs"
New-Item -ItemType Directory -Force $logDir | Out-Null
$stamp = Get-Date -Format "yyyyMMdd_HHmm"
$log = Join-Path $logDir "publish_tree_preflight_$stamp.log"
$statusPath = Join-Path $logDir "LAST_PUBLISH_TREE_PREFLIGHT.json"

function Write-Log([string]$msg) {
    $line = "[{0}] {1}" -f (Get-Date -Format "HH:mm:ss"), $msg
    Write-Host $line
    try { Add-Content -LiteralPath $log -Value $line -Encoding UTF8 } catch { }
}

$treePy = Join-Path $Root "scripts\check_publish_tree.py"
if (-not (Test-Path -LiteralPath $treePy)) {
    Write-Log "FAIL: check_publish_tree.py missing at $treePy"
    exit 1
}

Write-Log "Publish-tree preflight START under $Root"
$raw = & py -3.14 -X utf8 $treePy --json 2>&1
$exit = $LASTEXITCODE
$jsonText = ($raw | Out-String).Trim()
$report = $null
try {
    $report = $jsonText | ConvertFrom-Json
} catch {
    Write-Log ("WARN: could not parse check_publish_tree JSON: " + $_.Exception.Message)
}

$ok = $false
$dirty = @()
$missing = @()
$filesChecked = 0
if ($report) {
    $ok = [bool]$report.ok
    $filesChecked = [int]$report.files_checked
    if ($report.dirty) { $dirty = @($report.dirty) }
    if ($report.missing) { $missing = @($report.missing) }
} else {
    $ok = ($exit -eq 0)
}

$ts = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
$reason = if ($ok) {
    "publish-path clean ($filesChecked files)"
} else {
    $bits = @()
    if ($dirty.Count -gt 0) { $bits += ("dirty: " + ($dirty -join "; ")) }
    if ($missing.Count -gt 0) { $bits += ("missing: " + ($missing -join "; ")) }
    if (-not $bits) { $bits += "check_publish_tree exit $exit (no JSON detail)" }
    ($bits -join " | ")
}

try {
    ([ordered]@{
        ok            = $ok
        at            = $ts
        files_checked = $filesChecked
        dirty         = $dirty
        missing       = $missing
        reason        = $reason
        log           = $log
    } | ConvertTo-Json -Depth 5) | Set-Content -LiteralPath $statusPath -Encoding utf8
} catch {
    Write-Log ("WARN: could not write $statusPath : " + $_.Exception.Message)
}

if ($ok) {
    Write-Log "OK -- $reason"
    Write-Log "Publish-tree preflight DONE (clean)"
    exit 0
}

Write-Log "DIRTY -- $reason"
Write-Host ""
Write-Host "Publish-path files are dirty. Commit or stash them before 9 PM or Publish-LiveSite will refuse the card." -ForegroundColor Red
foreach ($d in $dirty) { Write-Host "  $d" -ForegroundColor Yellow }
foreach ($m in $missing) { Write-Host "  MISSING $m" -ForegroundColor Yellow }

if (-not $NoAlert) {
    $pushNote = "skipped (-NoAlert)"
    try {
        # critical=True -> urgent + critical topic (same path as publish FAIL).
        $alertReason = "8:30 PM preflight: publish-path dirty before 9PM. $reason"
        if ($alertReason.Length -gt 900) {
            $alertReason = $alertReason.Substring(0, 880) + "... (see logs/LAST_PUBLISH_TREE_PREFLIGHT.json)"
        }
        $reasonFile = Join-Path $logDir "publish_tree_preflight_reason.txt"
        Set-Content -LiteralPath $reasonFile -Value $alertReason -Encoding utf8
        $pushNote = & py -3.14 -X utf8 -c @"
import sys
from pathlib import Path
sys.path.insert(0, r'$Root')
from utils.pipeline_alerts import emit_pipeline_alert
reason = Path(r'$reasonFile').read_text(encoding='utf-8').strip()
print(emit_pipeline_alert('publish-tree-preflight', reason, critical=True))
"@
        if ($LASTEXITCODE -ne 0) { $pushNote = "emit_pipeline_alert exit $LASTEXITCODE" }
    } catch {
        $pushNote = "alert error: $($_.Exception.Message)"
    }
    Write-Log "ALERT -> $pushNote"
    try {
        Add-Content -LiteralPath (Join-Path $logDir "publish_alerts.log") `
            -Value ("{0} [PREFLIGHT-FAIL] {1} | push={2}" -f $ts, $reason, $pushNote) -Encoding utf8
    } catch { }
}

Write-Log "Publish-tree preflight DONE (dirty; fix before 9 PM)"
exit 1
