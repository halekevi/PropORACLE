$ErrorActionPreference = "Continue"
$root = "H:\PropORACLE_main_cp"
$lt = "H:\PropORACLE_line_tracker"
$stampPath = Join-Path $root "data\cache\pp_datadome_cooldown.stamp"
$lockPath = Join-Path $root "data\cache\refresh.lock"
$outDir = Join-Path $lt "data\ledger\prop_tracker"
$statusPath = Join-Path $outDir "post_dayahead_probe_status.txt"
New-Item -ItemType Directory -Force -Path $outDir | Out-Null

function Write-Status([string]$msg) {
  $line = "{0} {1}" -f (Get-Date -Format "yyyy-MM-dd HH:mm:ss"), $msg
  Add-Content -LiteralPath $statusPath -Value $line
  Write-Output $line
}

function Stamp-Active {
  if (-not (Test-Path -LiteralPath $stampPath)) { return $false }
  try {
    $raw = (Get-Content -LiteralPath $stampPath -Raw).Trim()
    $until = [DateTimeOffset]::FromUnixTimeSeconds([long][double]$raw).LocalDateTime
    return ($until -gt (Get-Date))
  } catch { return $false }
}

function Captcha-Open {
  try {
    $tabs = Invoke-RestMethod "http://127.0.0.1:9222/json" -TimeoutSec 5
    return (@($tabs | Where-Object { $_.url -match "captcha-delivery|geo\.captcha" }).Count -gt 0)
  } catch {
    Write-Status "CDP_CHECK_FAIL: $_"
    return $true  # treat unknown as unsafe
  }
}

function DayAhead-Running {
  $t = Get-ScheduledTask -TaskName "PropOracle - DayAhead 9PM" -EA SilentlyContinue
  if ($t -and $t.State -eq "Running") { return $true }
  $procs = Get-CimInstance Win32_Process -EA SilentlyContinue | Where-Object {
    $_.CommandLine -and (
      $_.CommandLine -match "run_daily_day_ahead|DayAhead 9PM|run_daily\.ps1.*day.?ahead" -or
      ($_.CommandLine -match "PropORACLE_main_cp" -and $_.CommandLine -match "run_daily")
    )
  }
  return (@($procs).Count -gt 0)
}

function DayAhead-FinishedTonight {
  $info = Get-ScheduledTaskInfo -TaskName "PropOracle - DayAhead 9PM" -EA SilentlyContinue
  if (-not $info) { return $false }
  $last = $info.LastRunTime
  if (-not $last -or $last.Date -ne (Get-Date).Date -or $last.Hour -lt 21) { return $false }
  if (DayAhead-Running) { return $false }
  # prefer ok flag for slate Dec 16
  $flag = Join-Path $root "data\flags\day_ahead_ok_2026-12-16.flag"
  $altFlag = Join-Path $root "logs\day_ahead_ok_2026-12-16.flag"
  $logHit = Get-ChildItem (Join-Path $root "logs") -Filter "task_dayahead_2026-12-15_*.log" -EA SilentlyContinue |
    Sort-Object LastWriteTime -Descending | Select-Object -First 1
  if ((Test-Path $flag) -or (Test-Path $altFlag)) { return $true }
  if ($logHit -and $logHit.LastWriteTime -ge $last -and -not (DayAhead-Running)) {
    # task returned to Ready after tonight's run
    $t = Get-ScheduledTask -TaskName "PropOracle - DayAhead 9PM" -EA SilentlyContinue
    return ($t.State -eq "Ready")
  }
  $t = Get-ScheduledTask -TaskName "PropOracle - DayAhead 9PM" -EA SilentlyContinue
  return ($t.State -eq "Ready" -and $info.LastTaskResult -ne 267009) # 267009 = still running
}

Set-Content -LiteralPath $statusPath -Value "" -Encoding utf8
Write-Status "WATCHER_START pace=Disabled cooldown_active=$(Stamp-Active)"

# Confirm Pace stays off
$pace = Get-ScheduledTask -TaskName "PropOracle - Line Tracker Pace" -EA SilentlyContinue
if ($pace -and $pace.State -ne "Disabled") {
  Write-Status "WARN_PACE_NOT_DISABLED state=$($pace.State) — leaving alone"
}

# Wait for 9:05 PM ET before looking for start
$startGate = Get-Date "2026-12-15 21:05:00"
while ((Get-Date) -lt $startGate) {
  $mins = [int](($startGate - (Get-Date)).TotalMinutes)
  if ($mins % 30 -eq 0 -or $mins -le 5) { Write-Status "WAITING_FOR_9PM mins_left=$mins" }
  Start-Sleep -Seconds 60
}

Write-Status "POST_905 DayAhead_running=$(DayAhead-Running) stamp_active=$(Stamp-Active) captcha=$(Captcha-Open)"

# Poll until DayAhead finished (cap 3 hours = until midnight)
$deadline = Get-Date "2026-12-16 00:15:00"
$sawRunning = $false
while ((Get-Date) -lt $deadline) {
  $running = DayAhead-Running
  if ($running) { $sawRunning = $true; Write-Status "DAYAHEAD_RUNNING" }
  if ($sawRunning -and (DayAhead-FinishedTonight)) {
    Write-Status "DAYAHEAD_FINISHED"
    break
  }
  # If never saw Running but LastRunTime is tonight after 21:00 and Ready, accept
  if (-not $sawRunning -and (DayAhead-FinishedTonight)) {
    Write-Status "DAYAHEAD_FINISHED (detected via LastRunTime)"
    break
  }
  Start-Sleep -Seconds 90
}

if (-not (DayAhead-FinishedTonight)) {
  Write-Status "DAYAHEAD_TIMEOUT — not finished by deadline; SKIP_PROBE"
  Write-Output "FINAL=DAYAHEAD_TIMEOUT"
  exit 2
}

# Settle a minute
Start-Sleep -Seconds 60

# Pre-probe gates
$stampActive = Stamp-Active
$captcha = Captcha-Open
Write-Status "PRE_PROBE stamp_active=$stampActive captcha=$captcha"

if ($stampActive) {
  Write-Status "SKIP_PROBE reason=cooldown_active"
  Write-Output "FINAL=SKIP_COOLDOWN"
  exit 3
}
if ($captcha) {
  Write-Status "SKIP_PROBE reason=captcha_open"
  Write-Output "FINAL=SKIP_CAPTCHA"
  exit 4
}

# Hold refresh.lock briefly for probe only
$lockLine = "post-dayahead-probe | PID $PID | $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')"
Set-Content -LiteralPath $lockPath -Value $lockLine -Encoding utf8
Write-Status "LOCK_HELD $lockLine"

try {
  Set-Location $lt
  Write-Status "PROBE_START"
  & py -3.14 scripts\pp_tiny_probe.py 2>&1 | Tee-Object -Variable probeOut
  $code = $LASTEXITCODE
  Write-Status "PROBE_EXIT=$code"
  $probeOut | ForEach-Object { Write-Status "PROBE_OUT: $_" }
  if (Test-Path (Join-Path $outDir "tiny_probe.json")) {
    Write-Status "PROBE_JSON:"
    Get-Content (Join-Path $outDir "tiny_probe.json") -Raw | ForEach-Object { Write-Output $_ }
  }
} finally {
  Remove-Item -LiteralPath $lockPath -Force -EA SilentlyContinue
  Write-Status "LOCK_CLEARED"
}

# Pace stays Disabled — do not re-enable
$pace2 = Get-ScheduledTask -TaskName "PropOracle - Line Tracker Pace" -EA SilentlyContinue
Write-Status "PACE_STATE=$($pace2.State) (left off)"
Write-Status "WATCHER_DONE"
Write-Output "FINAL=PROBE_DONE exit=$code"
exit 0
