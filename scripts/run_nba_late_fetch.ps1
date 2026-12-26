#requires -Version 5.1
<#
.SYNOPSIS
  Mid-day slate refresh: re-fetch props/lines (step1 --append), rebuild tickets, then re-scrape
  PrizePicks CDP payout floors for the new board.
.NOTES
  Cadence: Daily 8AM / Refresh 9AM / 1030AM / 1PM / 430PM (run_refresh_with_log.ps1).
  1AM is the initial full daily (tickets + first N-correct scrape). These runs
  re-fetch props/lines, rebuild tickets, then re-scrape only slips that are new
  or whose legs had a line/type change.
  Pipeline uses -SkipLivePayoutCapture so rebuild stays fast; CDP runs immediately after.
  Separate PropOracle - Payout CDP @ 11:00 / Update @ 15:00 are retired —
  CDP runs only after this fetch/rebuild (or manual run_payout_cdp.ps1).
  Writes step1 CSVs under outputs\<date>\<sport>\ (same paths as run_pipeline.ps1 -SkipFetch).
  Per-sport step1 failures are non-fatal; pipeline failure exits 1.
#>
param(
    [switch]$NoOverwrite,
    [string]$RunLabel = "",
    [switch]$SkipPayout,
    [string]$Date = ""
)

$ErrorActionPreference = "Continue"
$Root = Split-Path $PSScriptRoot -Parent
$SportsRoot = Join-Path $Root "Sports"
Set-Location $Root
$cascade = Join-Path $PSScriptRoot "prizepicks_step1_cascade.ps1"
if (Test-Path -LiteralPath $cascade) { . $cascade }
$script:FetchStarted = (Get-Date).ToUniversalTime().ToString("o")

$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
if ("$($env:NODE_OPTIONS)" -notmatch "(^|\s)--no-deprecation(\s|$)") {
    $env:NODE_OPTIONS = (("" + $env:NODE_OPTIONS).Trim() + " --no-deprecation").Trim()
}
if (-not "$($env:PROPORACLE_CURL_IMPERSONATE)".Trim()) {
    $env:PROPORACLE_CURL_IMPERSONATE = "chrome131"
}
if ($RunLabel -and -not "$($env:PROPORACLE_BET_WINDOW)".Trim()) {
    $env:PROPORACLE_BET_WINDOW = $RunLabel
}
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch { }

function Resolve-PipelineSlateDate {
    $pipeDate = (Get-Date).ToString("yyyy-MM-dd")
    try {
        $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
        $etNow = [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tz)
        if ($etNow.Hour -ge 20) {
            $pipeDate = $etNow.Date.AddDays(1).ToString("yyyy-MM-dd")
        }
    } catch { }
    return $pipeDate
}

function Ensure-RunOutDir {
    param([string]$SportTag)
    $dir = Join-Path $Root "outputs\$PipeDate\$SportTag"
    if (-not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
    }
    return $dir
}

function Copy-Step1Mirror {
    param([string]$Source, [string]$MirrorPath)
    if (-not (Test-Path -LiteralPath $Source)) { return }
    $mirrorDir = Split-Path -Parent $MirrorPath
    if (-not (Test-Path -LiteralPath $mirrorDir)) {
        New-Item -ItemType Directory -Force -Path $mirrorDir | Out-Null
    }
    Copy-Item -LiteralPath $Source -Destination $MirrorPath -Force
}

Write-Host "[LATE_FETCH] Starting full slate re-fetch $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')"

$PipeDate = if ($Date -and $Date.Trim()) { $Date.Trim() } else { Resolve-PipelineSlateDate }
Write-Host "[LATE_FETCH] Pipeline slate date: $PipeDate" -ForegroundColor Cyan

# Keep in sync with run_pipeline.ps1 summer off-season gates. Fetching off-season
# boards burns retries on 403s and can hang the whole refresh cadence for hours.
$NBA_SEASON_RESUME = "2026-10-01"
$NHL_SEASON_RESUME = "2026-09-01"
$NBAOffSeason = ([datetime]::ParseExact($PipeDate, "yyyy-MM-dd", $null) -lt [datetime]::ParseExact($NBA_SEASON_RESUME, "yyyy-MM-dd", $null))
$NHLOffSeason = ([datetime]::ParseExact($PipeDate, "yyyy-MM-dd", $null) -lt [datetime]::ParseExact($NHL_SEASON_RESUME, "yyyy-MM-dd", $null))

function Get-VersionedPath([string]$Path) {
    $dir = Split-Path -Parent $Path
    # Never drop *.bak_* next to live templates (Flask/OneDrive thrash).
    $templatesDir = Join-Path $Root "ui_runner\templates"
    if ($dir -and ($dir -eq $templatesDir -or $dir.StartsWith(($templatesDir.TrimEnd('\') + '\')))) {
        $dir = Join-Path $Root "ui_runner\data\backups"
        if (-not (Test-Path $dir)) {
            New-Item -ItemType Directory -Path $dir -Force | Out-Null
        }
    }
    # Sport-root live pointers: archive NoOverwrite baks under data/historical.
    $sportsDir = Join-Path $Root "Sports"
    $sportsPrefix = $sportsDir.TrimEnd('\') + '\'
    if ($dir -and ($dir -eq $sportsDir -or $dir.StartsWith($sportsPrefix))) {
        $rel = if ($dir.StartsWith($sportsPrefix)) { $dir.Substring($sportsPrefix.Length) } else { "" }
        $sportName = if ($rel) { ($rel -split '[\\/]', 2)[0] } else { "misc" }
        $dir = Join-Path $Root "data\historical\sport_root_backups\$sportName"
        if (-not (Test-Path $dir)) {
            New-Item -ItemType Directory -Path $dir -Force | Out-Null
        }
    }
    $name = [System.IO.Path]::GetFileNameWithoutExtension($Path)
    $ext = [System.IO.Path]::GetExtension($Path)
    $stamp = Get-Date -Format "yyyyMMdd_HHmmss"
    $candidate = Join-Path $dir "$name.bak_$stamp$ext"
    $i = 1
    while (Test-Path $candidate) {
        $candidate = Join-Path $dir "$name.bak_${stamp}_$i$ext"
        $i++
    }
    return $candidate
}

function Preserve-ExistingFile([string]$Path, [string]$Reason = "") {
    if (-not $NoOverwrite) { return }
    if (-not (Test-Path $Path)) { return }
    $backup = Get-VersionedPath -Path $Path
    Copy-Item -LiteralPath $Path -Destination $backup -Force -ErrorAction SilentlyContinue
    if ($Reason) {
        Write-Host "[LATE_FETCH][NO-OVERWRITE] Preserved '$Path' -> '$backup' ($Reason)" -ForegroundColor DarkGray
    }
    else {
        Write-Host "[LATE_FETCH][NO-OVERWRITE] Preserved '$Path' -> '$backup'" -ForegroundColor DarkGray
    }
}

function Get-CsvDataRowCount([string]$CsvPath) {
    if (-not (Test-Path $CsvPath)) { return 0 }
    try {
        $raw = Import-Csv -Path $CsvPath
        if ($null -eq $raw) { return 0 }
        if ($raw -is [array]) { return $raw.Count }
        return 1
    }
    catch {
        return 0
    }
}

function Test-NeedFootballStep8Rebuild {
    param([string]$Step1Path, [string]$Step8Path)
    $n = Get-CsvDataRowCount -CsvPath $Step1Path
    if ($n -le 0) { return $false }
    if (-not (Test-Path -LiteralPath $Step8Path)) { return $true }
    try {
        $t1 = (Get-Item -LiteralPath $Step1Path).LastWriteTimeUtc
        $t8 = (Get-Item -LiteralPath $Step8Path).LastWriteTimeUtc
        return ($t1 -gt $t8)
    } catch {
        return $true
    }
}

function Write-FootballStep8MissingWarn {
    param(
        [string]$Sport,
        [string]$Step1Path,
        [string]$Step8Path
    )
    $n = Get-CsvDataRowCount -CsvPath $Step1Path
    if ($n -le 0) { return }
    if (Test-Path -LiteralPath $Step8Path) { return }
    Write-Host (
        "[LATE_FETCH] WARNING: $Sport step8 failed intraday — board exists ($n rows) " +
        "but L5 not attached, props will not surface as keeps"
    ) -ForegroundColor Yellow
}

function Invoke-NFLStep8RebuildIfNeeded {
    param([string]$Step1Path)
    $step8 = Join-Path $Root "outputs\$PipeDate\nfl\step8_nfl_direction_clean.xlsx"
    if (-not (Test-NeedFootballStep8Rebuild -Step1Path $Step1Path -Step8Path $step8)) {
        Write-FootballStep8MissingWarn -Sport "NFL" -Step1Path $Step1Path -Step8Path $step8
        return
    }
    $n = Get-CsvDataRowCount -CsvPath $Step1Path
    Write-Host "[LATE_FETCH] NFL step1 has $n rows — rebuilding step5→step8 (SkipFetch)..." -ForegroundColor Cyan
    $nflPs1 = Join-Path $Root "scripts\run_nfl_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $nflPs1)) {
        Write-Host "[LATE_FETCH] WARNING: missing $nflPs1 — cannot attach NFL L5" -ForegroundColor Yellow
        return
    }
    $exit = Invoke-TimedCommand -Label "NFL step5-8" -FilePath "pwsh" -ArgumentList @(
        "-NoProfile", "-File", $nflPs1, "-Date", $PipeDate, "-SkipFetch"
    ) -WorkingDirectory $Root -TimeoutSec 1800
    if ($exit -ne 0) {
        Write-Host "[LATE_FETCH] WARNING: NFL step8 rebuild exit $exit" -ForegroundColor Yellow
    }
    Write-FootballStep8MissingWarn -Sport "NFL" -Step1Path $Step1Path -Step8Path $step8
}

function Invoke-CFBStep8RebuildIfNeeded {
    param([string]$Step1Path)
    $step8 = Join-Path $Root "outputs\$PipeDate\cfb\step8_cfb_direction_clean.xlsx"
    if (-not (Test-NeedFootballStep8Rebuild -Step1Path $Step1Path -Step8Path $step8)) {
        Write-FootballStep8MissingWarn -Sport "CFB" -Step1Path $Step1Path -Step8Path $step8
        return
    }
    $n = Get-CsvDataRowCount -CsvPath $Step1Path
    Write-Host "[LATE_FETCH] CFB step1 has $n rows — rebuilding step5→step8 (SkipFetch)..." -ForegroundColor Cyan
    $pipeScript = Join-Path $Root "run_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $pipeScript)) {
        Write-Host "[LATE_FETCH] WARNING: missing $pipeScript — cannot attach CFB L5" -ForegroundColor Yellow
        return
    }
    $exit = Invoke-TimedCommand -Label "CFB step5-8" -FilePath "pwsh" -ArgumentList @(
        "-NoProfile", "-File", $pipeScript,
        "-CFBOnly", "-SkipFetch", "-SkipCombined", "-SkipLivePayoutCapture",
        "-Date", $PipeDate
    ) -WorkingDirectory $Root -TimeoutSec 2400
    if ($exit -ne 0) {
        Write-Host "[LATE_FETCH] WARNING: CFB step8 rebuild exit $exit" -ForegroundColor Yellow
    }
    Write-FootballStep8MissingWarn -Sport "CFB" -Step1Path $Step1Path -Step8Path $step8
}

function Split-CbbStep1ByEtDate {
    param(
        [Parameter(Mandatory)][string]$SourceCsv,
        [Parameter(Mandatory)][string]$OutputsRoot,
        [string]$FileName = "step1_cbb.csv"
    )
    if (-not (Test-Path -LiteralPath $SourceCsv)) { return @{} }
    $py = @"
import pandas as pd
from pathlib import Path
src = Path(r'$SourceCsv')
root = Path(r'$OutputsRoot')
name = r'$FileName'
df = pd.read_csv(src)
if df.empty or 'start_time' not in df.columns:
    print('EMPTY')
    raise SystemExit(0)
gd = pd.to_datetime(df['start_time'], errors='coerce', utc=True).dt.tz_convert('America/New_York').dt.strftime('%Y-%m-%d')
counts = {}
for d, g in df.assign(_gd=gd).groupby('_gd'):
    if not str(d).startswith('20'):
        continue
    out = root / str(d) / 'cbb'
    out.mkdir(parents=True, exist_ok=True)
    path = out / name
    g.drop(columns=['_gd'], errors='ignore').to_csv(path, index=False)
    counts[str(d)] = len(g)
    print(f'{d}\t{len(g)}\t{path}')
"@
    $tmpPy = Join-Path $env:TEMP ("split_cbb_{0:yyyyMMddHHmmss}.py" -f (Get-Date))
    Set-Content -LiteralPath $tmpPy -Value $py -Encoding UTF8
    $map = @{}
    try {
        $lines = & py -3.14 $tmpPy 2>$null
        foreach ($line in @($lines)) {
            if ("$line" -match '^(\d{4}-\d{2}-\d{2})\t(\d+)\t(.+)$') {
                $map[$Matches[1]] = [int]$Matches[2]
            }
        }
    } finally {
        Remove-Item -LiteralPath $tmpPy -Force -ErrorAction SilentlyContinue
    }
    return $map
}

function Invoke-CBBStep8RebuildIfNeeded {
    param([string]$Step1Path)
    if ((Get-CsvDataRowCount -CsvPath $Step1Path) -le 0) { return }
    $step8 = Join-Path $Root "outputs\$PipeDate\cbb\step8_cbb_direction_clean.xlsx"
    $need = $true
    if (Test-Path -LiteralPath $step8) {
        try {
            if ((Get-Item -LiteralPath $step8).LastWriteTimeUtc -ge (Get-Item -LiteralPath $Step1Path).LastWriteTimeUtc) {
                $need = $false
            }
        } catch { $need = $true }
    }
    if (-not $need) { return }
    $n = Get-CsvDataRowCount -CsvPath $Step1Path
    Write-Host "[LATE_FETCH] CBB step1 has $n rows — rebuilding steps 2-8 (SkipFetch)..." -ForegroundColor Cyan
    $pipeScript = Join-Path $Root "run_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $pipeScript)) {
        Write-Host "[LATE_FETCH] WARNING: missing $pipeScript — cannot rebuild CBB" -ForegroundColor Yellow
        return
    }
    $exit = Invoke-TimedCommand -Label "CBB step2-8" -FilePath "pwsh" -ArgumentList @(
        "-NoProfile", "-File", $pipeScript,
        "-CBBOnly", "-SkipFetch", "-SkipCombined", "-SkipLivePayoutCapture",
        "-Date", $PipeDate
    ) -WorkingDirectory $Root -TimeoutSec 2400
    if ($exit -ne 0) {
        Write-Host "[LATE_FETCH] WARNING: CBB rebuild exit $exit" -ForegroundColor Yellow
    }
}

function Resolve-LateFetchMaxRetries {
    param([string]$Label)
    $lbl = "$Label".Trim()
    # Cap HTTP retries low — 5 boards × multi-wave 403 cooldowns was hanging Soccer
    # (and blocking MLB) for 30–120+ minutes during morning refresh.
    if ($lbl -match '^(MANUAL_FULL|MANUAL_RECOVERY)') { return 5 }
    if ($lbl -match '^(MANUAL_1800|MANUAL_1[3-9]|1PM|2PM|3PM)') { return 2 }
    if ($lbl -match '^(MANUAL_11|MANUAL_9|11AM|9AM|945AM|1030AM|8AM|430PM|MANUAL_CDP)') { return 2 }
    return 2
}

function Test-LateFetchCdp {
    param([string]$BaseUrl = "http://127.0.0.1:9222")
    try {
        $u = ($BaseUrl.TrimEnd("/")) + "/json/version"
        $null = Invoke-RestMethod -Uri $u -TimeoutSec 2 -ErrorAction Stop
        return $true
    }
    catch {
        return $false
    }
}

function Stop-ProcessTree {
    param([int]$ProcessId)
    try {
        Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
            Where-Object { $_.ParentProcessId -eq $ProcessId } |
            ForEach-Object { Stop-ProcessTree -ProcessId ([int]$_.ProcessId) }
    }
    catch { }
    try { Stop-Process -Id $ProcessId -Force -ErrorAction SilentlyContinue } catch { }
}

function Invoke-TimedCommand {
    param(
        [string]$Label,
        [string]$FilePath,
        [string[]]$ArgumentList,
        [string]$WorkingDirectory,
        [int]$TimeoutSec
    )
    Write-Host "[LATE_FETCH] $Label (timeout ${TimeoutSec}s)..." -ForegroundColor DarkGray
    $p = Start-Process -FilePath $FilePath `
        -ArgumentList $ArgumentList `
        -WorkingDirectory $WorkingDirectory `
        -NoNewWindow -PassThru
    if (-not $p) {
        Write-Host "[LATE_FETCH] $Label failed to start" -ForegroundColor Red
        return 1
    }
    $finished = $p.WaitForExit([Math]::Max(5, $TimeoutSec) * 1000)
    if (-not $finished) {
        Write-Host "[LATE_FETCH] $Label timed out after ${TimeoutSec}s — killing process tree" -ForegroundColor Yellow
        Stop-ProcessTree -ProcessId $p.Id
        try { $p.Refresh() } catch { }
        return 124
    }
    return [int]$p.ExitCode
}


function Resolve-Step1MorningFallback {
    param(
        [string]$Sport,
        [string]$Step1Path,
        [int]$MaxRetries,
        [bool]$FetchFailed,
        [string]$Reason = ""
    )
    $rows = Get-CsvDataRowCount -CsvPath $Step1Path
    if (-not $FetchFailed) {
        return ($rows -gt 0)
    }
    if ($rows -gt 0) {
        Write-Host "[LATE_FETCH] ${Sport}: fetch did not replace step1 — keeping existing file ($rows rows). This is not assumed to be a 403."
        return $true
    }
    if ($Reason -eq "empty") {
        Write-Host "[LATE_FETCH] ${Sport}: 0 rows for $PipeDate after fetch (date filter or no board) — not a 403" -ForegroundColor Yellow
        return $false
    }
    if (Test-Path -LiteralPath $Step1Path) {
        Write-Host "[LATE_FETCH] ${Sport}: fetch failed + empty step1 — skipping sport" -ForegroundColor Yellow
    }
    else {
        Write-Host "[LATE_FETCH] ${Sport}: fetch failed + no morning step1 — skipping sport" -ForegroundColor Yellow
    }
    return $false
}

function Get-SiblingRepoRoots {
    $roots = New-Object 'System.Collections.Generic.List[string]'
    $self = $Root.TrimEnd('\')
    foreach ($hard in @("H:\PropORACLE", "H:\PropORACLE_main_cp")) {
        $h = $hard.TrimEnd('\')
        if ($h -ne $self -and (Test-Path -LiteralPath $h)) { [void]$roots.Add($h) }
    }
    $porcelain = git -C $Root worktree list --porcelain 2>$null
    foreach ($line in @($porcelain)) {
        if ($line -match '^worktree (.+)$') {
            $cand = $Matches[1].Trim().TrimEnd('\')
            if ($cand -and $cand -ne $self -and (Test-Path -LiteralPath $cand) -and -not $roots.Contains($cand)) {
                [void]$roots.Add($cand)
            }
        }
    }
    return @($roots)
}

function Copy-SiblingDatedStep1 {
    param(
        [string]$Sport,
        [string]$SportTag,
        [string]$FileName,
        [string]$Step1Path
    )
    if ((Get-CsvDataRowCount -CsvPath $Step1Path) -gt 0) { return $true }
    foreach ($wt in Get-SiblingRepoRoots) {
        $cand = Join-Path $wt "outputs\$PipeDate\$SportTag\$FileName"
        $n = Get-CsvDataRowCount -CsvPath $cand
        if ($n -le 0) { continue }
        $destDir = Split-Path -Parent $Step1Path
        if (-not (Test-Path -LiteralPath $destDir)) {
            New-Item -ItemType Directory -Force -Path $destDir | Out-Null
        }
        Copy-Item -LiteralPath $cand -Destination $Step1Path -Force
        Write-Host "[LATE_FETCH] ${Sport}: recovered $n rows from sibling $wt" -ForegroundColor Yellow
        return $true
    }
    return $false
}

$MaxRetries = Resolve-LateFetchMaxRetries -Label $RunLabel
$Quiet403 = ($MaxRetries -le 2)
$CdpUrl = if ($env:PROPORACLE_MLB_CDP_URL) { "$($env:PROPORACLE_MLB_CDP_URL)".Trim() } else { "http://127.0.0.1:9222" }
$httpUp = if (Get-Command Test-PrizePicksCdpHttp -ErrorAction SilentlyContinue) {
    Test-PrizePicksCdpHttp -CdpUrl $CdpUrl
} else {
    Test-LateFetchCdp -BaseUrl $CdpUrl
}
if (-not $httpUp) {
    $ppChromePs1 = Join-Path $Root "scripts\launch_prizepicks_chrome_cdp.ps1"
    if (Test-Path -LiteralPath $ppChromePs1) {
        Write-Host "[LATE_FETCH] CDP down ($CdpUrl) — launching PP Chrome (plain /board, no league hop)" -ForegroundColor Yellow
        & pwsh -NoProfile -File $ppChromePs1 -OpenBoard
        Start-Sleep -Seconds 8
    }
}
# If DataDome already blocked this IP, stop hammering — keep overnight step1 files.
$ddCooldown = & py -3.14 -c "from utils.prizepicks_cdp import datadome_cooldown_active; a,s=datadome_cooldown_active(); print(f'{int(a)} {s}')" 2>$null
if ("$ddProbe" -match '^1\s+(\d+)') {
    $left = [int]$Matches[1]
    Write-Host "[LATE_FETCH] DataDome cooldown active (${left}s) — skipping all PP step1 pulls this window" -ForegroundColor Yellow
    Write-Host "[LATE_FETCH] Solve 'Access is temporarily restricted' in CDP Chrome, then delete data\cache\pp_datadome_cooldown.stamp" -ForegroundColor DarkYellow
    exit 0
}
$CdpReachable = if (Get-Command Test-PrizePicksCdpReachable -ErrorAction SilentlyContinue) {
    Test-PrizePicksCdpReachable -CdpUrl $CdpUrl
} else {
    Test-LateFetchCdp -BaseUrl $CdpUrl
}
if ($CdpReachable) {
    Write-Host "[LATE_FETCH] CDP attach OK at $CdpUrl" -ForegroundColor Green
    & py -3.14 -c "from utils.prizepicks_cdp import shared_league_counts; shared_league_counts(cdp_url=r'$CdpUrl')"
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[LATE_FETCH] /leagues read failed — each board will fetch (fail open)" -ForegroundColor Yellow
    }
} else {
    Write-Host "[LATE_FETCH] CDP attach failed — HTTP/fail-fast (empty boards likely)" -ForegroundColor Yellow
}
if ($RunLabel) {
    Write-Host "[LATE_FETCH] RunLabel=$RunLabel max_retries=$MaxRetries quiet_403=$Quiet403 cdp=$CdpReachable" -ForegroundColor DarkGray
} else {
    Write-Host "[LATE_FETCH] max_retries=$MaxRetries quiet_403=$Quiet403 cdp=$CdpReachable" -ForegroundColor DarkGray
}

# NBA — append; dated output + legacy mirror
if ($NBAOffSeason) {
    Write-Host "[LATE_FETCH] Skipping NBA fetch (off-season until $NBA_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    Write-Host "[LATE_FETCH] Fetching NBA props (append)..."
    $NBADir = Join-Path $SportsRoot "NBA"
    $nbaRunOut = Ensure-RunOutDir -SportTag "nba"
    $nbaStep1 = Join-Path $nbaRunOut "step1_pp_props_today.csv"
    $nbaLegacy = Join-Path $NBADir "data\outputs\step1_pp_props_today.csv"
    $nbaArgs = @(
        "--league_id", "7",
        "--game_mode", "pickem",
        "--per_page", "250",
        "--max_pages", "20",
        "--retries", "$MaxRetries",
        "--sleep", "2.0",
        "--cooldown_seconds", "180",
        "--max_cooldowns", "4",
        "--jitter_seconds", "14.0",
        "--append",
        "--date", $PipeDate,
        "--output", $nbaStep1
    )
    if ($CdpReachable) {
        $nbaArgs += @("--cdp", $CdpUrl)
        Write-Host "[LATE_FETCH] NBA: CDP reachable — in-page fetch (skip HTTP 403 stack)" -ForegroundColor DarkGray
    }
    else {
        $nbaArgs += "--fail-fast"
        Write-Host "[LATE_FETCH] NBA: CDP down — fail-fast HTTP" -ForegroundColor DarkGray
    }
    Push-Location $NBADir
    try {
        & py -3.14 ".\scripts\step1_fetch_prizepicks_api.py" @nbaArgs
    }
    finally {
        Pop-Location
    }
    if ($LASTEXITCODE -ne 0) {
        [void](Resolve-Step1MorningFallback -Sport "NBA" -Step1Path $nbaStep1 -MaxRetries $MaxRetries -FetchFailed $true -Reason "fetch")
    }
    elseif ((Get-CsvDataRowCount -CsvPath $nbaStep1) -gt 0) {
        Copy-Step1Mirror -Source $nbaStep1 -MirrorPath $nbaLegacy
    }
    else {
        Write-Host "[LATE_FETCH] NBA: no games on $PipeDate — empty slate kept (morning file not restored)" -ForegroundColor Yellow
    }
}

# WNBA — full step1 fetch into dated folder (pipeline -SkipFetch reads this path)
Write-Host "[LATE_FETCH] Fetching WNBA props..."
$wnbaPs1 = Join-Path $Root "scripts\run_wnba_pipeline.ps1"
$wnbaStep1 = Join-Path (Ensure-RunOutDir -SportTag "wnba") "step1_wnba_props.csv"
if (Test-Path -LiteralPath $wnbaPs1) {
    $wnbaArgs = @("-NoProfile", "-File", $wnbaPs1, "-Date", $PipeDate, "-Step1Only", "-Max403Retries", "$MaxRetries")
    if ($Quiet403) { $wnbaArgs += "-Quiet403" }
    # Prefer CDP whenever Chrome is listening — not only MANUAL_CDP labels.
    # HTTP-first with high retries was hanging refreshes on DataDome.
    if ($CdpReachable) {
        $wnbaArgs += "-CdpWhenListening"
        Write-Host "[LATE_FETCH] WNBA: CDP reachable — browser-first" -ForegroundColor DarkGray
    }
    $wnbaTimeout = if ($CdpReachable) { 240 } else { 180 }
    $wnbaExit = Invoke-TimedCommand -Label "WNBA step1" -FilePath "pwsh" -ArgumentList $wnbaArgs -WorkingDirectory $Root -TimeoutSec $wnbaTimeout
    $wnbaRows = Get-CsvDataRowCount -CsvPath $wnbaStep1
    if ($wnbaExit -eq 0 -and $wnbaRows -eq 0) {
        Write-Host "[LATE_FETCH] WNBA: no games on $PipeDate (playoff board can be a later day) — not a failure" -ForegroundColor DarkGray
    }
    elseif ($wnbaExit -ne 0) {
        [void](Resolve-Step1MorningFallback -Sport "WNBA" -Step1Path $wnbaStep1 -MaxRetries $MaxRetries -FetchFailed $true -Reason "fetch")
        [void](Copy-SiblingDatedStep1 -Sport "WNBA" -SportTag "wnba" -FileName "step1_wnba_props.csv" -Step1Path $wnbaStep1)
    }
}
else {
    Write-Host "[LATE_FETCH] WARN: missing $wnbaPs1 — skipping WNBA fetch" -ForegroundColor Yellow
}

# NHL — append
if ($NHLOffSeason) {
    Write-Host "[LATE_FETCH] Skipping NHL fetch (off-season until $NHL_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    Write-Host "[LATE_FETCH] Fetching NHL props (append)..."
    $NHLDir = Join-Path $SportsRoot "NHL"
    $nhlRunOut = Ensure-RunOutDir -SportTag "nhl"
    $nhlStep1 = Join-Path $nhlRunOut "step1_nhl_props.csv"
    $nhlArgs = @(
        "-3.14", ".\scripts\step1_fetch_prizepicks_nhl.py",
        "--append", "--date", "$PipeDate", "--output", $nhlStep1,
        "--max-retries", "$MaxRetries"
    )
    if ($CdpReachable) {
        $nhlArgs += @("--cdp", $CdpUrl)
        Write-Host "[LATE_FETCH] NHL: CDP reachable — in-page fetch (skip HTTP 403 stack)" -ForegroundColor DarkGray
    }
    else {
        $nhlArgs += "--fail-fast"
        Write-Host "[LATE_FETCH] NHL: CDP down — fail-fast HTTP" -ForegroundColor DarkGray
    }
    $nhlExit = Invoke-TimedCommand -Label "NHL step1" -FilePath "py" -ArgumentList $nhlArgs -WorkingDirectory $NHLDir -TimeoutSec $(if ($CdpReachable) { 240 } else { 150 })
    $nhlRows = Get-CsvDataRowCount -CsvPath $nhlStep1
    if ($nhlExit -ne 0) {
        [void](Resolve-Step1MorningFallback -Sport "NHL" -Step1Path $nhlStep1 -MaxRetries $MaxRetries -FetchFailed $true -Reason "fetch")
    }
    elseif ($nhlRows -le 0) {
        [void](Resolve-Step1MorningFallback -Sport "NHL" -Step1Path $nhlStep1 -MaxRetries $MaxRetries -FetchFailed $true -Reason "empty")
    }
    elseif ((Get-CsvDataRowCount -CsvPath $nhlStep1) -gt 0) {
        Copy-Step1Mirror -Source $nhlStep1 -MirrorPath (Join-Path $NHLDir "outputs\step1_nhl_props.csv")
    }
}

# Soccer — CDP when available; otherwise fail-fast HTTP (never multi-board 90s cooldown stacks)
Write-Host "[LATE_FETCH] Fetching Soccer props (append)..."
$SoccerDir = Join-Path $SportsRoot "Soccer"
$soccerRunOut = Ensure-RunOutDir -SportTag "soccer"
$soccerStep1 = Join-Path $soccerRunOut "step1_soccer_props.csv"
$soccerArgs = @(
    "-3.14", ".\scripts\step1_fetch_prizepicks_soccer.py",
    "--append", "--date", "$PipeDate", "--output", $soccerStep1,
    "--max-retries", "$MaxRetries", "--fail-fast", "--include-tomorrow"
)
if ($CdpReachable) {
    $soccerArgs += @("--cdp", $CdpUrl)
    Write-Host "[LATE_FETCH] Soccer: CDP reachable — in-page fetch" -ForegroundColor DarkGray
}
$soccerTimeout = if ($CdpReachable) { 240 } else { 150 }
$soccerExit = Invoke-TimedCommand -Label "Soccer step1" -FilePath "py" -ArgumentList $soccerArgs -WorkingDirectory $SoccerDir -TimeoutSec $soccerTimeout
$soccerFailed = ($soccerExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $soccerStep1) -eq 0)
if ($soccerFailed) {
    [void](Resolve-Step1MorningFallback -Sport "Soccer" -Step1Path $soccerStep1 -MaxRetries $MaxRetries -FetchFailed $true)
    [void](Copy-SiblingDatedStep1 -Sport "Soccer" -SportTag "soccer" -FileName "step1_soccer_props.csv" -Step1Path $soccerStep1)
}
elseif ((Get-CsvDataRowCount -CsvPath $soccerStep1) -gt 0) {
    Copy-Step1Mirror -Source $soccerStep1 -MirrorPath (Join-Path $SoccerDir "outputs\step1_soccer_props.csv")
}

# Tennis — CDP when available; otherwise fail-fast HTTP (was hanging morning refreshes)
Write-Host "[LATE_FETCH] Fetching Tennis props..."
$TennisDir = Join-Path $SportsRoot "Tennis"
$tennisRunOut = Ensure-RunOutDir -SportTag "tennis"
$tennisStep1 = Join-Path $tennisRunOut "step1_tennis_props.csv"
$tennisArgs = @(
    "-3.14", ".\scripts\step1_fetch_prizepicks_tennis.py",
    "--league_id", "5",
    "--output", $tennisStep1,
    "--retries", "$MaxRetries",
    "--fail-fast",
    "--replace"
)
if ($CdpReachable) {
    $tennisArgs += @("--cdp", $CdpUrl)
    Write-Host "[LATE_FETCH] Tennis: CDP reachable — in-page fetch" -ForegroundColor DarkGray
}
$tennisTimeout = if ($CdpReachable) { 240 } else { 150 }
$tennisExit = Invoke-TimedCommand -Label "Tennis step1" -FilePath "py" -ArgumentList $tennisArgs -WorkingDirectory $TennisDir -TimeoutSec $tennisTimeout
$tennisFailed = ($tennisExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $tennisStep1) -eq 0)
if ($tennisFailed) {
    [void](Resolve-Step1MorningFallback -Sport "Tennis" -Step1Path $tennisStep1 -MaxRetries $MaxRetries -FetchFailed $true)
    [void](Copy-SiblingDatedStep1 -Sport "Tennis" -SportTag "tennis" -FileName "step1_tennis_props.csv" -Step1Path $tennisStep1)
}
elseif ((Get-CsvDataRowCount -CsvPath $tennisStep1) -gt 0) {
    Copy-Step1Mirror -Source $tennisStep1 -MirrorPath (Join-Path $TennisDir "outputs\step1_tennis_props.csv")
}

# Golf — PGA board moves Thu–Sun; empty Mon–Wed is no_slate (do not treat 0 rows as fetch fail).
Write-Host "[LATE_FETCH] Fetching Golf props..."
$GolfDir = Join-Path $SportsRoot "Golf"
$golfRunOut = Ensure-RunOutDir -SportTag "golf"
$golfStep1 = Join-Path $golfRunOut "step1_golf_props.csv"
$golfArgs = @(
    "-3.14", ".\scripts\step1_fetch_prizepicks_golf.py",
    "--league_id", "1",
    "--output", $golfStep1,
    "--retries", "$MaxRetries",
    "--fail-fast",
    "--replace"
)
if ($CdpReachable) {
    $golfArgs += @("--cdp", $CdpUrl)
    Write-Host "[LATE_FETCH] Golf: CDP reachable — in-page fetch" -ForegroundColor DarkGray
}
$golfTimeout = if ($CdpReachable) { 240 } else { 150 }
$golfExit = Invoke-TimedCommand -Label "Golf step1" -FilePath "py" -ArgumentList $golfArgs -WorkingDirectory $GolfDir -TimeoutSec $golfTimeout
$golfFailed = ($golfExit -ne 0)
if ($golfFailed) {
    [void](Resolve-Step1MorningFallback -Sport "Golf" -Step1Path $golfStep1 -MaxRetries $MaxRetries -FetchFailed $true)
    [void](Copy-SiblingDatedStep1 -Sport "Golf" -SportTag "golf" -FileName "step1_golf_props.csv" -Step1Path $golfStep1)
}
elseif ((Get-CsvDataRowCount -CsvPath $golfStep1) -gt 0) {
    Copy-Step1Mirror -Source $golfStep1 -MirrorPath (Join-Path $GolfDir "outputs\step1_golf_props.csv")
}

# NFL — NFL (9) and NFLP (44) together. After preseason, NFLP is empty and that is fine.
$NFL_SEASON_RESUME = "2026-08-13"
$NFLOffSeason = ($PipeDate -lt $NFL_SEASON_RESUME)
if ($NFLOffSeason) {
    Write-Host "[LATE_FETCH] Skipping NFL fetch (off-season until $NFL_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    Write-Host "[LATE_FETCH] Fetching NFL + NFLP props..."
    $NFLDir = Join-Path $SportsRoot "NFL"
    $nflRunOut = Ensure-RunOutDir -SportTag "nfl"
    $nflStep1 = Join-Path $nflRunOut "step1_pp_props_today.csv"
    $nflArgs = @(
        "-3.14", ".\scripts\step1_fetch_prizepicks_nfl.py",
        "--output", $nflStep1,
        "--date", "$PipeDate",
        "--replace",
        "--fail-fast"
    )
    if ($CdpReachable) {
        $nflArgs += @("--cdp", $CdpUrl)
        Write-Host "[LATE_FETCH] NFL: CDP reachable — in-page fetch (NFL+NFLP)" -ForegroundColor DarkGray
    }
    $nflTimeout = if ($CdpReachable) { 240 } else { 150 }
    $nflExit = Invoke-TimedCommand -Label "NFL step1" -FilePath "py" -ArgumentList $nflArgs -WorkingDirectory $NFLDir -TimeoutSec $nflTimeout
    $nflFailed = ($nflExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $nflStep1) -eq 0)
    if ($nflFailed) {
        [void](Resolve-Step1MorningFallback -Sport "NFL" -Step1Path $nflStep1 -MaxRetries $MaxRetries -FetchFailed $true)
        [void](Copy-SiblingDatedStep1 -Sport "NFL" -SportTag "nfl" -FileName "step1_pp_props_today.csv" -Step1Path $nflStep1)
    }
    elseif ((Get-CsvDataRowCount -CsvPath $nflStep1) -gt 0) {
        Copy-Step1Mirror -Source $nflStep1 -MirrorPath (Join-Path $NFLDir "outputs\step1_pp_props_today.csv")
    }
    # TNF / midweek boards: step1 alone is not enough — attach L5 before G70.
    if ((Get-CsvDataRowCount -CsvPath $nflStep1) -gt 0) {
        Invoke-NFLStep8RebuildIfNeeded -Step1Path $nflStep1
    }
}

# CFB — Week 1+ boards move all morning; without this, 8AM/9AM refreshes keep overnight lines.
$CFB_SEASON_RESUME = "2026-08-18"
$CFBOffSeason = ($PipeDate -lt $CFB_SEASON_RESUME)
if ($CFBOffSeason) {
    Write-Host "[LATE_FETCH] Skipping CFB fetch (off-season until $CFB_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    Write-Host "[LATE_FETCH] Fetching CFB props..."
    $CFBDir = Join-Path $SportsRoot "CFB"
    $cfbRunOut = Ensure-RunOutDir -SportTag "cfb"
    $cfbStep1 = Join-Path $cfbRunOut "step1_cfb.csv"
    $cfbArgs = @(
        "-3.14", ".\scripts\pipeline\step1_pp_cfb_scraper.py",
        "--out", $cfbStep1,
        "--fail-fast"
    )
    # HTTP only: CFB is prizepools + combos. CDP in-page fetch is pickem/single_stat
    # and returns 0 rows, which would keep overnight lines via morning fallback.
    Write-Host "[LATE_FETCH] CFB: HTTP (prizepools) — not CDP pickem" -ForegroundColor DarkGray
    $cfbTimeout = 150
    $cfbExit = Invoke-TimedCommand -Label "CFB step1" -FilePath "py" -ArgumentList $cfbArgs -WorkingDirectory $CFBDir -TimeoutSec $cfbTimeout
    $cfbFailed = ($cfbExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $cfbStep1) -eq 0)
    if ($cfbFailed) {
        [void](Resolve-Step1MorningFallback -Sport "CFB" -Step1Path $cfbStep1 -MaxRetries $MaxRetries -FetchFailed $true)
        [void](Copy-SiblingDatedStep1 -Sport "CFB" -SportTag "cfb" -FileName "step1_cfb.csv" -Step1Path $cfbStep1)
    }
    elseif ((Get-CsvDataRowCount -CsvPath $cfbStep1) -gt 0) {
        Copy-Step1Mirror -Source $cfbStep1 -MirrorPath (Join-Path $CFBDir "outputs\step1_cfb.csv")
    }
    # Daily CFB board: step1 alone looks like "no CFB" in G70 until step8 exists.
    if ((Get-CsvDataRowCount -CsvPath $cfbStep1) -gt 0) {
        Invoke-CFBStep8RebuildIfNeeded -Step1Path $cfbStep1
    }
}

# CBB — in-season daily (resume 2026-10-20). Morning refreshes must re-pull; was missing
# from late_fetch so 8AM/9AM kept stale or empty boards.
$CBB_SEASON_RESUME = "2026-10-20"
if ($env:PROPORACLE_CBB_RESUME) { $CBB_SEASON_RESUME = "$($env:PROPORACLE_CBB_RESUME)".Trim() }
$CBBOffSeason = ($PipeDate -lt $CBB_SEASON_RESUME)
if ($CBBOffSeason) {
    Write-Host "[LATE_FETCH] Skipping CBB fetch (off-season until $CBB_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    Write-Host "[LATE_FETCH] Fetching CBB props..."
    $CBBDir = Join-Path $SportsRoot "CBB"
    $cbbRunOut = Ensure-RunOutDir -SportTag "cbb"
    $cbbStep1 = Join-Path $cbbRunOut "step1_cbb.csv"
    $cbbTmp = Join-Path $env:TEMP ("cbb_late_fetch_{0}.csv" -f $PipeDate)
    $cbbArgs = @(
        "-3.14", "-u", ".\scripts\pipeline\step1_pp_cbb_scraper.py",
        "--board", "cbb",
        "--out", $cbbTmp,
        "--include_combos",
        "--fail-fast"
    )
    if ($CdpReachable) {
        $cbbArgs += @("--cdp", $CdpUrl)
        Write-Host "[LATE_FETCH] CBB: CDP reachable — in-page pickem fetch" -ForegroundColor DarkGray
    } else {
        Write-Host "[LATE_FETCH] CBB: CDP down — HTTP prizepools (may 403)" -ForegroundColor DarkGray
    }
    $cbbTimeout = if ($CdpReachable) { 240 } else { 180 }
    $cbbExit = Invoke-TimedCommand -Label "CBB step1" -FilePath "py" -ArgumentList $cbbArgs -WorkingDirectory $CBBDir -TimeoutSec $cbbTimeout
    $cbbFailed = ($cbbExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $cbbTmp) -eq 0)
    if ($cbbFailed) {
        [void](Resolve-Step1MorningFallback -Sport "CBB" -Step1Path $cbbStep1 -MaxRetries $MaxRetries -FetchFailed $true)
        [void](Copy-SiblingDatedStep1 -Sport "CBB" -SportTag "cbb" -FileName "step1_cbb.csv" -Step1Path $cbbStep1)
    }
    else {
        $splitMap = Split-CbbStep1ByEtDate -SourceCsv $cbbTmp -OutputsRoot (Join-Path $Root "outputs")
        foreach ($kv in $splitMap.GetEnumerator()) {
            Write-Host ("[LATE_FETCH] CBB split {0}: {1} rows" -f $kv.Key, $kv.Value) -ForegroundColor DarkGray
        }
        # Ensure PipeDate file exists even when PP only has adjacent-day tips.
        if (-not (Test-Path -LiteralPath $cbbStep1)) {
            New-Item -ItemType Directory -Force -Path $cbbRunOut | Out-Null
            if (Test-Path -LiteralPath $cbbTmp) {
                # header-only empty slate for this PipeDate
                $hdr = Get-Content -LiteralPath $cbbTmp -TotalCount 1
                Set-Content -LiteralPath $cbbStep1 -Value $hdr -Encoding UTF8
            }
        }
        if ((Get-CsvDataRowCount -CsvPath $cbbStep1) -gt 0) {
            Copy-Step1Mirror -Source $cbbStep1 -MirrorPath (Join-Path $CBBDir "outputs\step1_cbb.csv")
            Invoke-CBBStep8RebuildIfNeeded -Step1Path $cbbStep1
        } else {
            Write-Host "[LATE_FETCH] CBB: no tips for $PipeDate on live board (adjacent dates split if present)" -ForegroundColor DarkGray
        }
    }
}

# MLB — CDP-first when Chrome is listening (same DataDome pattern as WNBA).
# HTTP full waves only when CDP is down; never burn 20–40 min of 403 stacks with CDP already up.
Write-Host "[LATE_FETCH] Fetching MLB props (append)..." -ForegroundColor Cyan
$MLBDir = Join-Path $SportsRoot "MLB"
$mlbRunOut = Ensure-RunOutDir -SportTag "mlb"
$mlbStep1 = Join-Path $mlbRunOut "step1_mlb_props.csv"
$env:PROPORACLE_CURL_IMPERSONATE = "chrome131"
$mlbHttpArgs = @(
    "--date", "$PipeDate",
    "--output", $mlbStep1,
    "--per-page", "250",
    "--max-pages", "10",
    "--max-retries", "$MaxRetries",
    "--api-session-waves", "3",
    "--api-403-cooldown-after", "$([Math]::Max(2, $MaxRetries + 1))",
    "--api-403-cooldown-seconds", "90",
    "--api-403-cooldown-jitter-min", "12",
    "--api-403-cooldown-jitter-max", "40",
    "--append"
)
$mlbCdpUrl = if ($env:PROPORACLE_MLB_CDP_URL) { "$($env:PROPORACLE_MLB_CDP_URL)".Trim() } else { $CdpUrl }
$mlbCdpReachable = $CdpReachable
if (-not $mlbCdpReachable) {
    try {
        $mlbCdpProbe = Invoke-RestMethod -Uri "$mlbCdpUrl/json/version" -TimeoutSec 2 -ErrorAction Stop
        if ($mlbCdpProbe) { $mlbCdpReachable = $true }
    }
    catch { $mlbCdpReachable = $false }
}

Push-Location $MLBDir
try {
    if ($mlbCdpReachable) {
        Write-Host "[LATE_FETCH] MLB: CDP reachable — browser-first ($mlbCdpUrl)" -ForegroundColor DarkGray
        & py -3.14 -u ".\scripts\step1_fetch_prizepicks_mlb.py" `
            "--cdp" $mlbCdpUrl `
            "--timeout" "120" `
            "--retries" "1" `
            "--retry_delay" "5" `
            "--append" `
            "--date" "$PipeDate" `
            "--output" $mlbStep1
        if ($LASTEXITCODE -ne 0) {
            Write-Host "[LATE_FETCH] MLB CDP failed (exit $LASTEXITCODE) — HTTP fallback (full 403 backoff)" -ForegroundColor Yellow
            & py -3.14 -u ".\scripts\step1_fetch_prizepicks_mlb.py" @mlbHttpArgs
        }
    }
    else {
        Write-Host "[LATE_FETCH] MLB: CDP down — HTTP first (full 403 backoff)" -ForegroundColor DarkGray
        & py -3.14 -u ".\scripts\step1_fetch_prizepicks_mlb.py" @mlbHttpArgs
    }
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[LATE_FETCH] MLB falling back to Playwright" -ForegroundColor Yellow
        & py -3.14 -u ".\scripts\step1_fetch_prizepicks_mlb.py" `
            "--playwright" `
            "--timeout" "240" `
            "--retries" "1" `
            "--retry_delay" "5" `
            "--append" `
            "--date" "$PipeDate" `
            "--output" $mlbStep1
    }
}
finally {
    Pop-Location
}
if ($LASTEXITCODE -ne 0) {
    $mlbRows = Get-CsvDataRowCount -CsvPath $mlbStep1
    if (-not (Resolve-Step1MorningFallback -Sport "MLB" -Step1Path $mlbStep1 -MaxRetries $MaxRetries -FetchFailed $true)) {
        Write-Host "[LATE_FETCH][HIGH] MLB step1 failed and no fallback rows are available. Continuing pipeline for other sports." -ForegroundColor Red
    }
}
elseif ((Get-CsvDataRowCount -CsvPath $mlbStep1) -gt 0) {
    Copy-Step1Mirror -Source $mlbStep1 -MirrorPath (Join-Path $MLBDir "data\outputs\step1_mlb_props.csv")
}
if ((Get-CsvDataRowCount -CsvPath $mlbStep1) -eq 0) {
    [void](Copy-SiblingDatedStep1 -Sport "MLB" -SportTag "mlb" -FileName "step1_mlb_props.csv" -Step1Path $mlbStep1)
}

$stampPy = Join-Path $Root "scripts\stamp_fetch_window.py"
$logSportPy = Join-Path $Root "scripts\log_sport_rebuild.py"
$rebuildTickets = $true
# Per-sport rebuild: a sport that gained >= 25 new props (or any new prop type) while lines did not
# move runs only that sport's steps 2-8 + Combined. Flag: PROPORACLE_LATE_SPORT_REBUILD (default TENNIS).
$sportRebuildSwitch = @{ TENNIS = "-TennisOnly" }
$rebuildSportsReq = @()
$pipeScopes = @("")
$rebuildMode = "full"
if (Test-Path -LiteralPath $stampPy) {
    Write-Host "[LATE_FETCH] Stamping this window into line_history (even if n_moved=0)..." -ForegroundColor Cyan
    & py -3.14 $stampPy --date $PipeDate --window $RunLabel --write-stamp --restamp-csvs
    $deltaPath = Join-Path $Root "data\cache\last_line_window.json"
    if (Test-Path -LiteralPath $deltaPath) {
        try {
            $delta = Get-Content -LiteralPath $deltaPath -Raw | ConvertFrom-Json
            Write-Host ("[LATE_FETCH] window={0} moved_this={1} from_initial={2} rebuild={3}" -f `
                $delta.window, $delta.n_moved_this_window, $delta.n_moved_from_initial, $delta.rebuild_tickets) -ForegroundColor DarkGray
            $ticketsNow = Join-Path $Root "ui_runner\templates\tickets_latest.json"
            if (($delta.rebuild_tickets -eq $false) -and (Test-Path -LiteralPath $ticketsNow)) {
                $rebuildTickets = $false
                $rebuildMode = "none"
                if ($delta.sport_rebuild_triggered) {
                    Write-Host ("[LATE_FETCH] new props by sport (triggered={0}, enabled={1}): {2}" -f `
                        (($delta.sport_rebuild_triggered) -join ","), (($delta.sport_rebuild_enabled) -join ","), `
                        (($delta.new_by_sport | ConvertTo-Json -Compress -Depth 4))) -ForegroundColor DarkGray
                }
                if ($delta.rebuild_sports) {
                    $rebuildSportsReq = @($delta.rebuild_sports | ForEach-Object { "$_".ToUpper() })
                    $scopes = @($rebuildSportsReq | Where-Object { $sportRebuildSwitch.ContainsKey($_) } | ForEach-Object { $sportRebuildSwitch[$_] })
                    $unsupported = @($rebuildSportsReq | Where-Object { -not $sportRebuildSwitch.ContainsKey($_) })
                    if ($unsupported.Count -gt 0) {
                        Write-Host ("[LATE_FETCH] per-sport rebuild not wired for: {0}" -f ($unsupported -join ",")) -ForegroundColor Yellow
                    }
                    if ($scopes.Count -gt 0) {
                        $rebuildTickets = $true
                        $pipeScopes = $scopes
                        $rebuildMode = "sport"
                        Write-Host ("[LATE_FETCH] New props posted - per-sport rebuild: {0}" -f ($rebuildSportsReq -join ",")) -ForegroundColor Cyan
                    }
                }
            }
        } catch { }
    }
}

$pipeScript = Join-Path $Root "run_pipeline.ps1"
if (-not (Test-Path $pipeScript)) {
    Write-Host "[LATE_FETCH] Missing run_pipeline.ps1 at $pipeScript" -ForegroundColor Red
    exit 1
}

# Mid-day refresh: lower ticket-gen (5AM keeps default 64). Cuts combined rebuild wall time hard.
$middayTicketStarts = 16
if ($env:PROPORACLE_REFRESH_TICKET_GEN_STARTS) {
    $parsedStarts = 0
    if ([int]::TryParse("$($env:PROPORACLE_REFRESH_TICKET_GEN_STARTS)".Trim(), [ref]$parsedStarts) -and $parsedStarts -gt 0) {
        $middayTicketStarts = $parsedStarts
    }
}
if (-not $rebuildTickets) {
    if (Test-Path -LiteralPath $logSportPy) {
        & py -3.14 $logSportPy --date $PipeDate --window $RunLabel --mode none --rebuilt "" --outcome "skipped_no_move_no_new_props"
    }
    Write-Host "[LATE_FETCH] Lines unchanged vs previous stamp — skip pipeline rebuild (timestamps + publish still run)" -ForegroundColor DarkGray
    # Football may still need step8 when morning STEP C failed at step5.
    $nflStep1Final = Join-Path $Root "outputs\$PipeDate\nfl\step1_pp_props_today.csv"
    $cfbStep1Final = Join-Path $Root "outputs\$PipeDate\cfb\step1_cfb.csv"
    $cbbStep1Final = Join-Path $Root "outputs\$PipeDate\cbb\step1_cbb.csv"
    if (-not $NFLOffSeason -and (Get-CsvDataRowCount -CsvPath $nflStep1Final) -gt 0) {
        Invoke-NFLStep8RebuildIfNeeded -Step1Path $nflStep1Final
    }
    if (-not $CFBOffSeason -and (Get-CsvDataRowCount -CsvPath $cfbStep1Final) -gt 0) {
        Invoke-CFBStep8RebuildIfNeeded -Step1Path $cfbStep1Final
    }
    if (-not $CBBOffSeason -and (Get-CsvDataRowCount -CsvPath $cbbStep1Final) -gt 0) {
        Invoke-CBBStep8RebuildIfNeeded -Step1Path $cbbStep1Final
    }
}
else {
Write-Host "[LATE_FETCH] NBA sequential rebuild first (parallel job skipped steps 2-4 at 10:30)..." -ForegroundColor Cyan
& pwsh -NoProfile -File $pipeScript -Date $PipeDate -NBAOnly -SkipFetch -SkipCombined -SkipLivePayoutCapture -SkipPush -SkipDailyGrader
if ($LASTEXITCODE -ne 0) {
    Write-Host "[LATE_FETCH] NBA sequential failed (exit $LASTEXITCODE)" -ForegroundColor Red
    exit 1
}
$env:PROPORACLE_SKIP_NBA_JOB = "1"
Write-Host "[LATE_FETCH] Running full pipeline -SkipFetch -SkipLivePayoutCapture -TicketGenStarts $middayTicketStarts -Date $PipeDate..."
# Pipeline skips embedded CDP (keeps rebuild fast). Parent publishes then scrapes
# payouts while still holding refresh.lock so 9AM cannot fetch during 8AM CDP.
if ($NoOverwrite) {
    $preserveTargets = @(
        (Join-Path $Root "outputs\$PipeDate\combined_slate_tickets_$PipeDate.xlsx"),
        (Join-Path $Root "outputs\$PipeDate\combined_slate_tickets_$PipeDate.json"),
        (Join-Path $Root "ui_runner\templates\tickets_latest.html"),
        (Join-Path $Root "ui_runner\templates\tickets_latest.json"),
        (Join-Path $Root "ui_runner\templates\slate_latest.json"),
        (Join-Path $Root "ui_runner\templates\slate_eval_$PipeDate.html"),
        (Join-Path $Root "ui_runner\templates\ticket_eval_$PipeDate.html"),
        (Join-Path $Root "ui_runner\templates\graded_props_$PipeDate.json"),
        (Join-Path $Root "Sports\NBA\step8_all_direction_clean.xlsx"),
        (Join-Path $Root "Sports\Soccer\step8_soccer_direction_clean.xlsx"),
        (Join-Path $Root "Sports\MLB\data\outputs\step8_mlb_direction_clean.xlsx"),
        (Join-Path $Root "Sports\MLB\step8_mlb_direction_clean.xlsx"),
        (Join-Path $Root "Sports\Tennis\step8_tennis_direction_clean.xlsx"),
        (Join-Path $Root "Sports\Golf\outputs\step8_golf_direction_clean.xlsx"),
        (Join-Path $Root "Sports\Golf\step8_golf_direction_clean.xlsx")
    )
    foreach ($pt in $preserveTargets) {
        Preserve-ExistingFile -Path $pt -Reason "pre-LATE_FETCH pipeline snapshot"
    }
}
foreach ($scope in $pipeScopes) {
    $scopeArgs = @()
    if ($scope) { $scopeArgs += $scope }
    & pwsh -NoProfile -File $pipeScript @scopeArgs -SkipFetch -SkipLivePayoutCapture -TicketGenStarts $middayTicketStarts -Date $PipeDate
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[LATE_FETCH] Pipeline failed (exit $LASTEXITCODE) scope='$scope'" -ForegroundColor Red
        if (Test-Path -LiteralPath $logSportPy) {
            & py -3.14 $logSportPy --date $PipeDate --window $RunLabel --mode $rebuildMode --rebuilt ($rebuildSportsReq -join ",") --outcome "pipeline_failed_exit_$LASTEXITCODE"
        }
        exit 1
    }
}
if (Test-Path -LiteralPath $logSportPy) {
    & py -3.14 $logSportPy --date $PipeDate --window $RunLabel --mode $rebuildMode --rebuilt ($rebuildSportsReq -join ",") --outcome "ok"
}

$goblin70 = Join-Path $Root "scripts\build_goblin70_tickets.py"
if (Test-Path -LiteralPath $goblin70) {
    Write-Host "[LATE_FETCH] Rebuilding Goblin-70 + patching mixer from this fetch..." -ForegroundColor Cyan
    $logsDir = Join-Path $Root "logs"
    if (-not (Test-Path -LiteralPath $logsDir)) {
        New-Item -ItemType Directory -Path $logsDir -Force | Out-Null
    }
    $loggedHelper = Join-Path $PSScriptRoot "Invoke-LoggedPwsh.ps1"
    if (-not (Test-Path -LiteralPath $loggedHelper)) { $loggedHelper = Join-Path $Root "scripts\Invoke-LoggedPwsh.ps1" }
    $g70Log = Join-Path $logsDir ("g70_writeweb_late_fetch_{0}_{1:yyyyMMdd_HHmmss}.log" -f $PipeDate, (Get-Date))
    $g70Exit = 1
    try {
        if (Test-Path -LiteralPath $loggedHelper) {
            . $loggedHelper
            $g70Exit = Invoke-G70WriteWebStandalone -ScriptPath $goblin70 -Date $PipeDate -LogPath $g70Log -WorkingDirectory $Root
        }
        else {
            Write-Host "[LATE_FETCH] WARN: Invoke-LoggedPwsh.ps1 missing — falling back to Tee-Object for --write-web" -ForegroundColor Yellow
            & py -3.14 -u -X utf8 $goblin70 --date $PipeDate --write-web 2>&1 | Tee-Object -FilePath $g70Log
            $g70Exit = $LASTEXITCODE
            Write-Host "write-web exit code: $g70Exit"
        }
        Write-Host "[LATE_FETCH] Goblin-70 dual card exit $g70Exit" -ForegroundColor DarkGray
    } catch {
        Write-Host "[LATE_FETCH] WARN: Goblin-70 rebuild failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
    }
}
}

$livePayScript = Join-Path $Root "scripts\run_live_payout_capture.ps1"
if ($SkipPayout) {
    Write-Host "[LATE_FETCH] SkipPayout — parent scrapes after live publish while still holding refresh.lock" -ForegroundColor DarkGray
}
elseif (Test-Path -LiteralPath $livePayScript) {
    # New tickets after a line-move rebuild need fresh live_cdp (≥1.5x) or the web
    # filter ships an empty board. Re-scrape all slips on the dual card (Force) so
    # Goblin-70 + mixer get N-correct floors — UpdateOnly/missing-only is not enough.
    $cdpReady = $false
    try {
        $null = Invoke-RestMethod -Uri "http://127.0.0.1:9222/json/version" -TimeoutSec 2 -ErrorAction Stop
        $cdpReady = $true
    } catch { }
    if ($cdpReady) {
        Write-Host "[LATE_FETCH] CDP payout scrape (initial full, later changed-props + missing live)..." -ForegroundColor Cyan
        try {
            $dualTickets = Join-Path $Root "ui_runner\templates\tickets_latest.json"
            & pwsh -NoProfile -File $livePayScript -Date $PipeDate -Root $Root -TicketsPath $dualTickets `
                -RescrapeMode Auto -FetchSince $script:FetchStarted -RebuildRateCard
            Write-Host "[LATE_FETCH] Payout scrape exit $LASTEXITCODE" -ForegroundColor DarkGray
        } catch {
            Write-Host "[LATE_FETCH] WARN: payout scrape failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
        }
    } else {
        Write-Host "[LATE_FETCH] WARN: CDP down — board stays pending_live until next refresh with Chrome up (or manual run_payout_cdp.ps1)" -ForegroundColor Yellow
        try {
            & pwsh -NoProfile -File $livePayScript -Date $PipeDate -Root $Root -UpdateOnly
            Write-Host "[LATE_FETCH] Payout audit exit $LASTEXITCODE" -ForegroundColor DarkGray
        } catch {
            Write-Host "[LATE_FETCH] WARN: payout audit failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
        }
    }
} else {
    Write-Host "[LATE_FETCH] WARN: run_live_payout_capture.ps1 missing — skip payout re-scrape" -ForegroundColor Yellow
}

Write-Host "[LATE_FETCH] Done $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')" -ForegroundColor Green
exit 0
