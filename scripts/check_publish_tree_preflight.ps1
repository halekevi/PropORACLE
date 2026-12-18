#requires -Version 5.1
<#
.SYNOPSIS
  8:30 PM preflight: alert if publish-path is dirty or scheduled scripts fail to parse.

.DESCRIPTION
  Runs scripts/check_publish_tree.py (same guard Publish-LiveSite uses) and
  scripts/check_scheduled_syntax.py (PowerShell 5.1 parse + Python compile for
  the scheduled script closure). On dirty tree, missing imports, or a syntax
  failure, posts a high-priority ntfy/webhook alert and writes
  logs/LAST_PUBLISH_TREE_PREFLIGHT.json so the phone buzzes ~30 minutes before
  9 PM instead of the card dying at publish time (Dec 9/10 tree; Dec 18 PS
  em-dash parse).

  Exit 0 = clean. Exit 1 = dirty or syntax fail (alert sent). Never throws past the alert.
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

$treeOk = $false
$dirty = @()
$missing = @()
$filesChecked = 0
if ($report) {
    $treeOk = [bool]$report.ok
    $filesChecked = [int]$report.files_checked
    if ($report.dirty) { $dirty = @($report.dirty) }
    if ($report.missing) { $missing = @($report.missing) }
} else {
    $treeOk = ($exit -eq 0)
}

# Scheduled-script syntax (PS 5.1 parse + Python compile) -- catch em-dash / ?? breaks
# before DayAhead 9PM, same window as the dirty-tree alert.
$syntaxPy = Join-Path $Root "scripts\check_scheduled_syntax.py"
$syntaxOk = $true
$syntaxFailures = @()
$syntaxWarnings = @()
$ps1Checked = 0
$pyChecked = 0
if (Test-Path -LiteralPath $syntaxPy) {
    Write-Log "Scheduled-syntax check START"
    $synRaw = & py -3.14 -X utf8 $syntaxPy --root $Root --json 2>&1
    $synExit = $LASTEXITCODE
    $synText = ($synRaw | Out-String).Trim()
    $synReport = $null
    try { $synReport = $synText | ConvertFrom-Json } catch {
        Write-Log ("WARN: could not parse check_scheduled_syntax JSON: " + $_.Exception.Message)
    }
    if ($synReport) {
        $syntaxOk = [bool]$synReport.ok
        $ps1Checked = [int]$synReport.ps1_checked
        $pyChecked = [int]$synReport.py_checked
        if ($synReport.failures) {
            foreach ($f in @($synReport.failures)) {
                $syntaxFailures += ("{0} [{1}] {2}" -f $f.path, $f.kind, $f.detail)
            }
        }
        if ($synReport.warnings) {
            foreach ($w in @($synReport.warnings | Select-Object -First 12)) {
                $syntaxWarnings += ("{0} [{1}] {2}" -f $w.path, $w.kind, $w.detail)
            }
        }
    } else {
        $syntaxOk = ($synExit -eq 0)
        if (-not $syntaxOk) {
            $syntaxFailures += "check_scheduled_syntax exit $synExit (no JSON detail)"
        }
    }
    Write-Log ("Scheduled-syntax DONE ok={0} ps1={1} py={2} fails={3}" -f $syntaxOk, $ps1Checked, $pyChecked, $syntaxFailures.Count)
} else {
    Write-Log "WARN: check_scheduled_syntax.py missing -- skipping syntax gate"
}

$ok = ($treeOk -and $syntaxOk)

$ts = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
$reasonBits = @()
if ($treeOk) {
    $reasonBits += "publish-path clean ($filesChecked files)"
} else {
    if ($dirty.Count -gt 0) { $reasonBits += ("dirty: " + ($dirty -join "; ")) }
    if ($missing.Count -gt 0) { $reasonBits += ("missing: " + ($missing -join "; ")) }
    if ($dirty.Count -eq 0 -and $missing.Count -eq 0) {
        $reasonBits += "check_publish_tree exit $exit (no JSON detail)"
    }
}
if ($syntaxOk) {
    $reasonBits += "syntax ok (ps1=$ps1Checked py=$pyChecked)"
} else {
    $reasonBits += ("syntax FAIL: " + ($syntaxFailures -join "; "))
}
$reason = ($reasonBits -join " | ")

try {
    ([ordered]@{
        ok              = $ok
        tree_ok         = $treeOk
        syntax_ok       = $syntaxOk
        at              = $ts
        files_checked   = $filesChecked
        ps1_checked     = $ps1Checked
        py_checked      = $pyChecked
        dirty           = $dirty
        missing         = $missing
        syntax_failures = $syntaxFailures
        syntax_warnings = $syntaxWarnings
        reason          = $reason
        log             = $log
    } | ConvertTo-Json -Depth 6) | Set-Content -LiteralPath $statusPath -Encoding utf8
} catch {
    Write-Log ("WARN: could not write $statusPath : " + $_.Exception.Message)
}

if ($ok) {
    Write-Log "OK -- $reason"
    Write-Log "Publish-tree preflight DONE (clean)"
    exit 0
}

Write-Log "FAIL -- $reason"
Write-Host ""
if (-not $treeOk) {
    Write-Host "Publish-path files are dirty. Commit or stash them before 9 PM or Publish-LiveSite will refuse the card." -ForegroundColor Red
    foreach ($d in $dirty) { Write-Host "  $d" -ForegroundColor Yellow }
    foreach ($m in $missing) { Write-Host "  MISSING $m" -ForegroundColor Yellow }
}
if (-not $syntaxOk) {
    Write-Host "Scheduled script(s) failed PowerShell parse or Python compile. Fix before 9 PM." -ForegroundColor Red
    foreach ($f in $syntaxFailures) { Write-Host "  $f" -ForegroundColor Yellow }
}

if (-not $NoAlert) {
    $pushNote = "skipped (-NoAlert)"
    try {
        # critical=True -> urgent + critical topic (same path as publish FAIL).
        $alertReason = if (-not $syntaxOk -and -not $treeOk) {
            "8:30 PM preflight: dirty tree AND syntax fail before 9PM. $reason"
        } elseif (-not $syntaxOk) {
            "8:30 PM preflight: scheduled script parse/compile fail before 9PM. $reason"
        } else {
            "8:30 PM preflight: publish-path dirty before 9PM. $reason"
        }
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

Write-Log "Publish-tree preflight DONE (fix before 9 PM)"
exit 1
