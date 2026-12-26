#requires -Version 7.2
# Skeletal = step1 only for all active sports. No L5 / step8 / tickets.
param(
    [string]$Date = "2026-10-30",
    [string]$AlsoDate = "2026-10-31",
    [string]$CdpUrl = "http://127.0.0.1:9222"
)

$ErrorActionPreference = "Continue"
$Root = Split-Path $PSScriptRoot -Parent
$Sports = Join-Path $Root "Sports"
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
if (-not "$($env:PROPORACLE_CURL_IMPERSONATE)".Trim()) {
    $env:PROPORACLE_CURL_IMPERSONATE = "chrome131"
}
Set-Location $Root

function Ensure-Dir([string]$p) {
    if (-not (Test-Path -LiteralPath $p)) { New-Item -ItemType Directory -Force -Path $p | Out-Null }
}
function Cdp-Up {
    try {
        $null = Invoke-RestMethod -Uri ($CdpUrl.TrimEnd("/") + "/json/version") -TimeoutSec 2 -ErrorAction Stop
        return $true
    } catch { return $false }
}
function Run-Py {
    param(
        [string]$Label,
        [string]$WorkDir,
        [string[]]$PyArgList,
        [int]$TimeoutSec = 300
    )
    Write-Host "`n=== $Label ===" -ForegroundColor Cyan
    Write-Host ("  py " + ($PyArgList -join " ")) -ForegroundColor DarkGray
    if (-not $PyArgList -or $PyArgList.Count -eq 0) {
        Write-Host "  FAIL empty arg list" -ForegroundColor Red
        return 1
    }
    $p = Start-Process -FilePath "py" -ArgumentList $PyArgList -WorkingDirectory $WorkDir -NoNewWindow -PassThru `
        -RedirectStandardOutput (Join-Path $env:TEMP "skeletal_$($Label -replace '[^\w]','_').out.log") `
        -RedirectStandardError  (Join-Path $env:TEMP "skeletal_$($Label -replace '[^\w]','_').err.log")
    if (-not $p) { Write-Host "  FAIL start" -ForegroundColor Red; return 1 }
    $ok = $p.WaitForExit([Math]::Max(30, $TimeoutSec) * 1000)
    if (-not $ok) {
        Write-Host "  TIMEOUT ${TimeoutSec}s — kill" -ForegroundColor Yellow
        try { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue } catch {}
        return 124
    }
    $errLog = Join-Path $env:TEMP "skeletal_$($Label -replace '[^\w]','_').err.log"
    $outLog = Join-Path $env:TEMP "skeletal_$($Label -replace '[^\w]','_').out.log"
    if (Test-Path $outLog) {
        Get-Content $outLog -Tail 8 -ErrorAction SilentlyContinue | ForEach-Object { Write-Host "  $_" }
    }
    if ($p.ExitCode -ne 0 -and (Test-Path $errLog)) {
        Get-Content $errLog -Tail 12 -ErrorAction SilentlyContinue | ForEach-Object { Write-Host "  ERR $_" -ForegroundColor DarkYellow }
    }
    Write-Host "  exit $($p.ExitCode)" -ForegroundColor $(if ($p.ExitCode -eq 0) { "Green" } else { "Yellow" })
    return $p.ExitCode
}
function Count-Csv([string]$path) {
    if (-not (Test-Path -LiteralPath $path)) { return 0 }
    try {
        $n = 0
        foreach ($line in [System.IO.File]::ReadLines($path)) { $n++ }
        return [Math]::Max(0, $n - 1)
    } catch { return 0 }
}

$cdp = Cdp-Up
Write-Host "[SKELETAL] All-sport step1  Fri=$Date Sat=$AlsoDate  CDP=$(if ($cdp) {'up'} else {'down'})  root=$Root" -ForegroundColor Cyan

$fri = $Date

# NBA (+ Sat via include-tomorrow)
$nbaOut = Join-Path $Root "outputs\$fri\nba"; Ensure-Dir $nbaOut
$nbaStep1 = Join-Path $nbaOut "step1_pp_props_today.csv"
$nbaArgs = @("-3.14", "-u", ".\scripts\step1_fetch_prizepicks_api.py",
    "--league_id", "7", "--game_mode", "pickem", "--per_page", "250", "--max_pages", "20",
    "--retries", "3", "--date", $fri, "--include-tomorrow", "--output", $nbaStep1)
if ($cdp) { $nbaArgs += @("--cdp", $CdpUrl) } else { $nbaArgs += "--fail-fast" }
[void](Run-Py "NBA_FriSat" (Join-Path $Sports "NBA") $nbaArgs 360)

# NHL
$nhlOut = Join-Path $Root "outputs\$fri\nhl"; Ensure-Dir $nhlOut
$nhlStep1 = Join-Path $nhlOut "step1_nhl_props.csv"
$nhlArgs = @("-3.14", "-u", ".\scripts\step1_fetch_prizepicks_nhl.py",
    "--date", $fri, "--output", $nhlStep1, "--fail-fast")
if ($cdp) { $nhlArgs += @("--cdp", $CdpUrl) }
[void](Run-Py "NHL_Fri" (Join-Path $Sports "NHL") $nhlArgs 240)

# Soccer already refreshed earlier; still refresh so Fri+Sat board is current
$socOut = Join-Path $Root "outputs\$fri\soccer"; Ensure-Dir $socOut
$socStep1 = Join-Path $socOut "step1_soccer_props.csv"
$socArgs = @("-3.14", "-u", ".\scripts\step1_fetch_prizepicks_soccer.py",
    "--date", $fri, "--include-tomorrow", "--output", $socStep1, "--fail-fast")
if ($cdp) { $socArgs += @("--cdp", $CdpUrl) }
[void](Run-Py "Soccer_FriSat" (Join-Path $Sports "Soccer") $socArgs 240)

# Tennis — one board (rolling); write into Fri folder (ranker window = today+2)
$tOut = Join-Path $Root "outputs\$fri\tennis"; Ensure-Dir $tOut
$tStep1 = Join-Path $tOut "step1_tennis_props.csv"
$tArgs = @("-3.14", "-u", ".\scripts\step1_fetch_prizepicks_tennis.py",
    "--league_id", "5", "--output", $tStep1, "--retries", "3", "--fail-fast", "--replace")
if ($cdp) { $tArgs += @("--cdp", $CdpUrl) }
[void](Run-Py "Tennis_board" (Join-Path $Sports "Tennis") $tArgs 240)
$tSat = Join-Path $Root "outputs\$AlsoDate\tennis"; Ensure-Dir $tSat
if (Test-Path -LiteralPath $tStep1) {
    Copy-Item -LiteralPath $tStep1 -Destination (Join-Path $tSat "step1_tennis_props.csv") -Force
}

# Golf — PGA board
$gOut = Join-Path $Root "outputs\$fri\golf"; Ensure-Dir $gOut
$gStep1 = Join-Path $gOut "step1_golf_props.csv"
$gArgs = @("-3.14", "-u", ".\scripts\step1_fetch_prizepicks_golf.py",
    "--league_id", "1", "--output", $gStep1, "--retries", "3", "--fail-fast", "--replace")
if ($cdp) { $gArgs += @("--cdp", $CdpUrl) }
[void](Run-Py "Golf_board" (Join-Path $Sports "Golf") $gArgs 240)
$gSat = Join-Path $Root "outputs\$AlsoDate\golf"; Ensure-Dir $gSat
if (Test-Path -LiteralPath $gStep1) {
    Copy-Item -LiteralPath $gStep1 -Destination (Join-Path $gSat "step1_golf_props.csv") -Force
}

# NFL
$nflOut = Join-Path $Root "outputs\$fri\nfl"; Ensure-Dir $nflOut
$nflStep1 = Join-Path $nflOut "step1_pp_props_today.csv"
$nflArgs = @("-3.14", "-u", ".\scripts\step1_fetch_prizepicks_nfl.py",
    "--date", $fri, "--replace", "--fail-fast", "--output", $nflStep1)
if ($cdp) { $nflArgs += @("--cdp", $CdpUrl) }
[void](Run-Py "NFL_Fri" (Join-Path $Sports "NFL") $nflArgs 240)

# CFB — HTTP prizepools only
$cfbOut = Join-Path $Root "outputs\$fri\cfb"; Ensure-Dir $cfbOut
$cfbStep1 = Join-Path $cfbOut "step1_cfb.csv"
$cfbArgs = @("-3.14", "-u", ".\scripts\pipeline\step1_pp_cfb_scraper.py",
    "--out", $cfbStep1, "--fail-fast")
[void](Run-Py "CFB_board" (Join-Path $Sports "CFB") $cfbArgs 180)
$cfbSat = Join-Path $Root "outputs\$AlsoDate\cfb"; Ensure-Dir $cfbSat
if (Test-Path -LiteralPath $cfbStep1) {
    Copy-Item -LiteralPath $cfbStep1 -Destination (Join-Path $cfbSat "step1_cfb.csv") -Force
}

# MLB (+ Sat via include-tomorrow)
$mlbOut = Join-Path $Root "outputs\$fri\mlb"; Ensure-Dir $mlbOut
$mlbStep1 = Join-Path $mlbOut "step1_mlb_props.csv"
if ($cdp) {
    $mlbArgs = @("-3.14", "-u", ".\scripts\step1_fetch_prizepicks_mlb.py",
        "--cdp", $CdpUrl, "--timeout", "120", "--retries", "1",
        "--date", $fri, "--include-tomorrow", "--append", "--output", $mlbStep1)
} else {
    $mlbArgs = @("-3.14", "-u", ".\scripts\step1_fetch_prizepicks_mlb.py",
        "--date", $fri, "--include-tomorrow", "--append", "--output", $mlbStep1,
        "--per-page", "250", "--max-pages", "10", "--max-retries", "3")
}
[void](Run-Py "MLB_FriSat" (Join-Path $Sports "MLB") $mlbArgs 300)

# CBB — CDP when up; split by ET start_time into dated folders (board often spans today+tomorrow)
$cbbScript = Join-Path $Sports "CBB\scripts\pipeline\step1_pp_cbb_scraper.py"
if (Test-Path -LiteralPath $cbbScript) {
    $cbbTmp = Join-Path $env:TEMP ("skeletal_cbb_{0}.csv" -f $fri)
    $cbbArgs = @("-3.14", "-u", ".\scripts\pipeline\step1_pp_cbb_scraper.py",
        "--board", "cbb", "--out", $cbbTmp, "--include_combos", "--fail-fast")
    if ($cdp) { $cbbArgs += @("--cdp", $CdpUrl) }
    [void](Run-Py "CBB_board" (Join-Path $Sports "CBB") $cbbArgs 240)
    if (Test-Path -LiteralPath $cbbTmp) {
        $splitPy = @"
import pandas as pd
from pathlib import Path
df = pd.read_csv(r'$cbbTmp')
root = Path(r'$Root') / 'outputs'
if df.empty or 'start_time' not in df.columns:
    print('CBB empty board')
else:
    gd = pd.to_datetime(df['start_time'], errors='coerce', utc=True).dt.tz_convert('America/New_York').dt.strftime('%Y-%m-%d')
    for d, g in df.assign(_gd=gd).groupby('_gd'):
        if not str(d).startswith('20'):
            continue
        out = root / str(d) / 'cbb'
        out.mkdir(parents=True, exist_ok=True)
        g.drop(columns=['_gd'], errors='ignore').to_csv(out / 'step1_cbb.csv', index=False)
        print(f'CBB wrote {d} n={len(g)}')
"@
        $tmpSplit = Join-Path $env:TEMP "skeletal_cbb_split.py"
        Set-Content -LiteralPath $tmpSplit -Value $splitPy -Encoding UTF8
        & py -3.14 $tmpSplit
        Remove-Item -LiteralPath $tmpSplit -Force -ErrorAction SilentlyContinue
    }
} else {
    Write-Host "`n=== CBB SKIP (no scraper) ===" -ForegroundColor DarkGray
}

Write-Host "`n===== SKELETAL SUMMARY =====" -ForegroundColor Cyan
$rows = @()
foreach ($d in @($fri, $AlsoDate)) {
    $base = Join-Path $Root "outputs\$d"
    if (-not (Test-Path $base)) { continue }
    Get-ChildItem $base -Directory | ForEach-Object {
        $csvs = Get-ChildItem $_.FullName -Filter "step1*.csv" -ErrorAction SilentlyContinue
        foreach ($c in $csvs) {
            $n = Count-Csv $c.FullName
            $rows += [pscustomobject]@{ Date = $d; Sport = $_.Name; File = $c.Name; Rows = $n }
        }
    }
}
$rows | Sort-Object Date, Sport | Format-Table -AutoSize
Write-Host "[SKELETAL] done — step1 only, no L5/tickets" -ForegroundColor Green
