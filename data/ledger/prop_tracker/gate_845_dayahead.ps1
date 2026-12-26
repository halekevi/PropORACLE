# One reload at 8:45 PM ET. Allow DayAhead only if board is clear; otherwise skip.
$ErrorActionPreference = "Continue"
$root = "H:\PropORACLE_main_cp"
$lt = "H:\PropORACLE_line_tracker"
$statusPath = Join-Path $lt "data\ledger\prop_tracker\gate_845_dayahead_status.txt"
New-Item -ItemType Directory -Force -Path (Split-Path $statusPath) | Out-Null

function Write-Status([string]$msg) {
  $line = "{0} {1}" -f (Get-Date -Format "yyyy-MM-dd HH:mm:ss"), $msg
  Add-Content -LiteralPath $statusPath -Value $line
  Write-Output $line
}

function Page-Looks-Blocked([string]$jsonOut) {
  if ($jsonOut -match 'captcha-delivery|Access denied|blocked|unusual traffic|Datadome|geo\.captcha|restricted|Please verify you are|Press & Hold') {
    return $true
  }
  try {
    $jline = (($jsonOut -split "`n") | Where-Object { $_.Trim().StartsWith("{") } | Select-Object -Last 1)
    if (-not $jline) { return $true }
    $obj = $jline | ConvertFrom-Json
    $url = [string]$obj.url
    if ($url -match "captcha-delivery") { return $true }
    if ($obj.val -and $obj.val.blocked -eq $true) { return $true }
    return $false
  } catch {
    Write-Status "PARSE_FAIL treating as blocked: $_"
    return $true
  }
}

Set-Content -LiteralPath $statusPath -Value "" -Encoding utf8
Write-Status "GATE845_START DayAhead=Ready Pace=Disabled (no Chrome touch until 20:45)"

$gate = Get-Date "2026-12-15 20:45:00"
while ((Get-Date) -lt $gate) {
  $mins = [int](($gate - (Get-Date)).TotalMinutes)
  if ($mins % 30 -eq 0 -or $mins -le 5) {
    Write-Status "WAITING_FOR_845 mins_left=$mins"
  }
  Start-Sleep -Seconds 60
}

Write-Status "845_REACHED — single reload only"

$reloadPy = @'
import json, time
from playwright.sync_api import sync_playwright

with sync_playwright() as p:
    b = p.chromium.connect_over_cdp("http://127.0.0.1:9222", timeout=8000)
    page = None
    for ctx in b.contexts:
        for pg in ctx.pages:
            u = (pg.url or "")
            if "prizepicks" in u or "captcha-delivery" in u:
                page = pg
                break
        if page:
            break
    if page is None:
        print(json.dumps({"ok": False, "error": "no_pp_page"}))
        raise SystemExit(2)
    page.reload(wait_until="domcontentloaded", timeout=60000)
    time.sleep(3)
    val = page.evaluate(
        """() => {
      const href = location.href || '';
      const title = document.title || '';
      const text = ((document.body && document.body.innerText) || '').slice(0, 1200);
      const ifr = [...document.querySelectorAll('iframe')].map(i => i.src || '').filter(Boolean);
      const blocked = /captcha-delivery|datadome|access denied|unusual traffic|please verify|press\\s*&\\s*hold|restricted/i.test(
        href + ' ' + title + ' ' + text + ' ' + ifr.join(' ')
      );
      const boardOk = /app\\.prizepicks\\.com/i.test(href) && !blocked;
      return {
        href, title, blocked, boardOk,
        iframeCount: ifr.length,
        iframes: ifr.slice(0, 5),
        textSnippet: text.slice(0, 280)
      };
    }"""
    )
    print(json.dumps({"ok": True, "url": page.url, "title": page.title(), "val": val}, default=str))
'@

$tmpReload = Join-Path $env:TEMP "pp_845_reload_once.py"
Set-Content -LiteralPath $tmpReload -Value $reloadPy -Encoding utf8
$reloadOut = & py -3.14 $tmpReload 2>&1 | Out-String
$trim = $reloadOut.Trim()
$previewLen = [Math]::Min(800, $trim.Length)
Write-Status ("RELOAD_ONCE_OUT: " + $trim.Substring(0, $previewLen))

$blocked = Page-Looks-Blocked $reloadOut
$boardOk = $false
try {
  $jline = (($reloadOut -split "`n") | Where-Object { $_.Trim().StartsWith("{") } | Select-Object -Last 1)
  $obj = $jline | ConvertFrom-Json
  if ($obj.val.boardOk -eq $true -and $obj.val.blocked -ne $true) { $boardOk = $true }
  if ($obj.val.blocked -eq $true) { $blocked = $true }
} catch {
  Write-Status "BOARD_PARSE_FAIL: $_"
}

Write-Status "845_RESULT blocked=$blocked boardOk=$boardOk"

$dayAhead = "PropOracle - DayAhead 9PM"
if ($boardOk -and -not $blocked) {
  Write-Status "DECISION=ALLOW_DAYAHEAD — board looks clear after one reload"
  $t = Get-ScheduledTask -TaskName $dayAhead
  Write-Status "DAYAHEAD_STATE=$($t.State)"
  Write-Output "FINAL=ALLOW_DAYAHEAD"
  exit 0
}

Write-Status "DECISION=SKIP_DAYAHEAD — still restricted/block page"
try {
  Stop-ScheduledTask -TaskName $dayAhead -EA SilentlyContinue
  Write-Status "STOP_DAYAHEAD attempted"
} catch {
  Write-Status "STOP_DAYAHEAD_FAIL: $_"
}
try {
  Disable-ScheduledTask -TaskName $dayAhead -ErrorAction Stop
  Write-Status "DISABLE_DAYAHEAD=ok"
} catch {
  Write-Status "DISABLE_DAYAHEAD_FAIL: $_ — NEED_ADMIN"
  Write-Output "NEED_ADMIN_DISABLE_DAYAHEAD"
}
$t = Get-ScheduledTask -TaskName $dayAhead -EA SilentlyContinue
Write-Status "DAYAHEAD_STATE=$($t.State)"
Write-Output "FINAL=SKIP_DAYAHEAD state=$($t.State)"
exit 1
