#requires -Version 5.1
<#
.SYNOPSIS
  Mid-day slate refresh: re-fetch props/lines (step1 --append), rebuild tickets, then re-scrape
  PrizePicks CDP payout floors for the new board.
.NOTES
  Cadence: Daily 1AM (overnight update) + 1030AM / 430PM (run_refresh_with_log.ps1).
  9PM day-ahead is the initial slate stamp. Later windows re-fetch, stamp, and
  skip pipeline/tickets when lines and props are unchanged; rebuild only sports
  that gained new props (or full rebuild when lines moved).
  Pipeline uses -SkipLivePayoutCapture so rebuild stays fast; CDP runs immediately after.
  Separate PropOracle - Payout CDP @ 11:00 / Update @ 15:00 are retired --
  CDP runs only after this fetch/rebuild (or manual run_payout_cdp.ps1).
  Writes step1 CSVs under outputs\<date>\<sport>\ (same paths as run_pipeline.ps1 -SkipFetch).
  Per-sport step1 failures are non-fatal; pipeline failure exits 1.
#>
param(
    [switch]$NoOverwrite,
    [string]$RunLabel = "",
    [switch]$SkipPayout,
    [string]$Date = "",
    # 945AM default: only re-pull failed/stale/empty boards (skip a fresh morning NBA ok).
    [switch]$RefillFailed
)

$ErrorActionPreference = "Continue"
$Root = Split-Path $PSScriptRoot -Parent
$SportsRoot = Join-Path $Root "Sports"
Set-Location $Root
$cascade = Join-Path $PSScriptRoot "prizepicks_step1_cascade.ps1"
if (Test-Path -LiteralPath $cascade) { . $cascade }
$script:FetchStarted = (Get-Date).ToUniversalTime().ToString("o")
$script:RunReportWritten = $false

function Write-LateFetchRunReport {
    param(
        [string]$Note = "",
        [int]$ExitCode = 0
    )
    if ($script:RunReportWritten) { return }
    $script:RunReportWritten = $true
    $rr = Join-Path $PSScriptRoot "Write-PropOracleRunReport.ps1"
    if (-not (Test-Path -LiteralPath $rr)) { return }
    $date = if ("$PipeDate".Trim()) { "$PipeDate" } else { (Get-Date).ToString("yyyy-MM-dd") }
    $win = if ("$RunLabel".Trim()) { "$RunLabel" } else { "$($env:PROPORACLE_BET_WINDOW)" }
    if (-not "$win".Trim()) { $win = "late_fetch" }
    try {
        Write-Host "[LATE_FETCH] Writing run report ($date / $win)..." -ForegroundColor DarkGray
        $path = & $rr -Date $date -Window $win -RepoRoot $Root `
            -Started $script:FetchStarted -Note $Note -ExitCode $ExitCode
        if (-not "$path" -or -not (Test-Path -LiteralPath "$path")) {
            Write-Host "[LATE_FETCH] WARN: run report file missing after write" -ForegroundColor Yellow
        } else {
            Write-Host "[LATE_FETCH] Run report OK -> $path" -ForegroundColor DarkGray
        }
    } catch {
        Write-Host "[LATE_FETCH] WARN: run report failed: $($_.Exception.Message)" -ForegroundColor Yellow
    }
}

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

function Write-LateFetch {
    param(
        [Parameter(Mandatory = $true)][string]$Message,
        [ConsoleColor]$Color = [ConsoleColor]::Gray
    )
    Write-Host ("[{0}] [LATE_FETCH] {1}" -f (Get-Date -Format "HH:mm:ss"), $Message) -ForegroundColor $Color
}

Write-LateFetch "Starting full slate re-fetch $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')" -Color Cyan

$PipeDate = if ($Date -and $Date.Trim()) { $Date.Trim() } else { Resolve-PipelineSlateDate }
Write-Host "[LATE_FETCH] Pipeline slate date: $PipeDate" -ForegroundColor Cyan
$script:CbbBoardStale = $false
$script:Nba1hBoardStale = $false

# 8AM / 945AM = refill failed/stale boards only (do not re-hammer a fresh morning ok).
# Also treat PROPORACLE_SOFT_PULL_WINDOW=945AM / REFILL_FAILED env (Launch once
# mangled -RunLabel 945AM -> RunLabel=9 via scalar string splat).
$runLabU = "$RunLabel".Trim().ToUpperInvariant()
$softWinU = "$($env:PROPORACLE_SOFT_PULL_WINDOW)".Trim().ToUpperInvariant()
# Lone "9" is the Launch ExtraArgs character-splat of "945AM" (Dec 17 hang).
$script:RefillOnly = $RefillFailed.IsPresent `
    -or ($runLabU -match '^(8AM|945)') `
    -or ($runLabU -eq '9') `
    -or ($softWinU -match '^(8AM|945)') `
    -or ("$($env:PROPORACLE_REFILL_FAILED)".Trim() -eq "1")
$cooldownPs1 = Join-Path $PSScriptRoot "Test-PrizePicksCooldown.ps1"
if (Test-Path -LiteralPath $cooldownPs1) { . $cooldownPs1 }
if (Get-Command Get-PrizePicksCooldown -ErrorAction SilentlyContinue) {
    $ppCd = Get-PrizePicksCooldown -Root $Root
    if ($ppCd.Active) {
        Write-Host "[LATE_FETCH] STOP -- $($ppCd.Message). No PrizePicks pulls until cooldown clears." -ForegroundColor Yellow
        Write-LateFetchRunReport -Note "aborted_cooldown_active" -ExitCode 0
        exit 0
    }
}
if ($script:RefillOnly) {
    Write-Host "[LATE_FETCH] Refill mode ($RunLabel): skip sports with fresh ok boards; pull failed/stale/empty only." -ForegroundColor Cyan
}

function Test-LateFetchShouldPullSport {
    param(
        [Parameter(Mandatory)][string]$SportTag,
        [string]$Step1Path = "",
        [string]$LeagueId = "",
        [switch]$PeriodBoard
    )
    if (Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue) {
        if (Test-PrizePicksFetchBlockedNow) {
            Write-Host "[LATE_FETCH] $SportTag SKIP -- cooldown/403 abort active" -ForegroundColor Yellow
            return $false
        }
    }
    if ($LeagueId -and $PeriodBoard -and (Get-Command Test-PrizePicksPeriodLeagueFetchAllowed -ErrorAction SilentlyContinue)) {
        if (-not (Test-PrizePicksPeriodLeagueFetchAllowed -LeagueId $LeagueId -SportTag $SportTag)) {
            return $false
        }
    } elseif ($LeagueId -and (Get-Command Test-PrizePicksLeagueEmptyNow -ErrorAction SilentlyContinue)) {
        if (Test-PrizePicksLeagueEmptyNow -LeagueId $LeagueId) {
            Write-Host "[LATE_FETCH] $SportTag SKIP -- shared /leagues count=0 (league_id=$LeagueId)" -ForegroundColor DarkGray
            return $false
        }
    }
    # Soft-pull allowlist (945 / day-ahead / 5AM parents set PROPORACLE_PP_FETCH_SPORTS).
    $allowRaw = "$($env:PROPORACLE_PP_FETCH_SPORTS)".Trim()
    if ($allowRaw) {
        $allow = @($allowRaw -split '[\s,]+' | ForEach-Object { "$_".Trim().ToUpperInvariant() } | Where-Object { $_ })
        $tagU = "$SportTag".Trim().ToUpperInvariant()
        if ($allow.Count -gt 0 -and ($tagU -notin $allow)) {
            Write-Host "[LATE_FETCH] $SportTag SKIP -- soft-pull fetch list" -ForegroundColor DarkGray
            return $false
        }
    }
    if (-not $script:RefillOnly) { return $true }
    $path = "$Step1Path"
    if (-not $path) {
        $path = Join-Path $Root "outputs\$PipeDate\$($SportTag.ToLower())"
    }
    $st = $null
    if (Get-Command Read-Step1FetchStatus -ErrorAction SilentlyContinue) {
        $st = Read-Step1FetchStatus -OutputPathOrDir $path
    }
    $n = 0
    if ($path -and (Test-Path -LiteralPath $path)) {
        if ($path.ToLower().EndsWith(".csv")) {
            $n = Get-CsvDataRowCount -CsvPath $path
        } else {
            $csv = Get-ChildItem -LiteralPath $path -Filter "step1*.csv" -ErrorAction SilentlyContinue |
                Sort-Object LastWriteTime -Descending | Select-Object -First 1
            if ($csv) { $n = Get-CsvDataRowCount -CsvPath $csv.FullName }
        }
    }
    # Period boards / empties always refill.
    if ($PeriodBoard -or $n -le 0) {
        Write-Host "[LATE_FETCH] $SportTag refill -- empty/period/missing rows=$n" -ForegroundColor DarkCyan
        return $true
    }
    if ($null -eq $st) {
        Write-Host "[LATE_FETCH] $SportTag refill -- no step1_fetch_status" -ForegroundColor DarkCyan
        return $true
    }
    $status = "$($st.status)".Trim().ToLowerInvariant()
    if ($status -in @("failed", "blocked") -or [bool]$st.blocked) {
        Write-Host "[LATE_FETCH] $SportTag refill -- status=$status blocked=$([bool]$st.blocked)" -ForegroundColor DarkCyan
        return $true
    }
    # Fresh morning ok (today after 04:00 ET stamp) → skip re-fetch.
    $at = "$($st.at)".Trim()
    $freshOk = ($status -eq "ok" -and $n -gt 0 -and $at -match '^\d{4}-\d{2}-\d{2}T(0[4-9]|1[0-9]|2[0-3]):')
    if ($freshOk -and $at.StartsWith($PipeDate)) {
        Write-Host "[LATE_FETCH] $SportTag SKIP refill -- fresh ok n=$n at=$at" -ForegroundColor DarkGray
        return $false
    }
    # no_slate after a morning 403 window is untrusted -- refill once.
    if ($status -eq "no_slate") {
        Write-Host "[LATE_FETCH] $SportTag refill -- recheck no_slate at=$at" -ForegroundColor DarkCyan
        return $true
    }
    Write-Host "[LATE_FETCH] $SportTag refill -- stale/other status=$status n=$n at=$at" -ForegroundColor DarkCyan
    return $true
}

# Keep in sync with run_pipeline.ps1 summer off-season gates. Fetching off-season
# boards burns retries on 403s and can hang the whole refresh cadence for hours.
$NBA_SEASON_RESUME = "2026-10-01"
$NHL_SEASON_RESUME = "2026-09-01"
$NBAOffSeason = ([datetime]::ParseExact($PipeDate, "yyyy-MM-dd", $null) -lt [datetime]::ParseExact($NBA_SEASON_RESUME, "yyyy-MM-dd", $null))
$NHLOffSeason = ([datetime]::ParseExact($PipeDate, "yyyy-MM-dd", $null) -lt [datetime]::ParseExact($NHL_SEASON_RESUME, "yyyy-MM-dd", $null))

# config/active_sports.json "inactive" sports are not fetched. An off-season board
# fetch returns nothing, and the HTTP fallback after it trips DataDome for every sport.
$InactiveSports = @()
try {
    $activeCfg = Get-Content -LiteralPath (Join-Path $Root "config\active_sports.json") -Raw | ConvertFrom-Json
    $InactiveSports = @($activeCfg.inactive | ForEach-Object { "$($_.key)".ToUpper() })
} catch {
    Write-Host "[LATE_FETCH] WARN: could not read config\active_sports.json ($($_.Exception.Message))" -ForegroundColor Yellow
}
function Test-SportInactive([string]$Key) { return ($InactiveSports -contains $Key.ToUpper()) }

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
        "[LATE_FETCH] WARNING: $Sport step8 failed intraday -- board exists ($n rows) " +
        "but L5 not attached, props will not surface as keeps"
    ) -ForegroundColor Yellow
}

function Test-IsLastAfternoonFetch {
    # Final same-day PP pull before tip (PropOracle - Refresh 430PM → RunLabel 430PM).
    # NBA1H often posts after 10:30 / 1PM -- this window must land it on the board.
    $lab = "$RunLabel".Trim().ToUpperInvariant()
    if (-not $lab) { return $false }
    return ($lab -match '430' -or $lab -eq '4' -or $lab -eq 'WINDOW4' -or $lab -eq 'W4')
}

function Test-NbaPeriodOnSlate {
    param([string]$Tag)
    $slatePath = Join-Path $Root "ui_runner\templates\slate_latest.json"
    if (-not (Test-Path -LiteralPath $slatePath)) { return $false }
    try {
        $j = Get-Content -LiteralPath $slatePath -Raw -Encoding UTF8 | ConvertFrom-Json
        $rows = $j.sports.$Tag
        if ($null -eq $rows) { return $false }
        return (@($rows).Count -gt 0)
    } catch {
        return $false
    }
}

function Get-NbaPeriodBuiltRowMarker {
    param([string]$Tag)
    return (Join-Path $Root "outputs\$PipeDate\$Tag\.step1_built_rows")
}

function Read-NbaPeriodBuiltRows {
    param([string]$Tag)
    $marker = Get-NbaPeriodBuiltRowMarker -Tag $Tag
    if (-not (Test-Path -LiteralPath $marker)) { return -1 }
    $raw = (Get-Content -LiteralPath $marker -TotalCount 1 -ErrorAction SilentlyContinue | Select-Object -First 1)
    $n = 0
    if ([int]::TryParse("$raw".Trim(), [ref]$n)) { return $n }
    return -1
}

function Write-NbaPeriodBuiltRows {
    param([string]$Tag, [int]$Rows)
    $marker = Get-NbaPeriodBuiltRowMarker -Tag $Tag
    $dir = Split-Path -Parent $marker
    if (-not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
    }
    Set-Content -LiteralPath $marker -Value "$Rows" -Encoding ascii
}

function Invoke-NBAPeriodStep8RebuildIfNeeded {
    # When midday stamp says "lines unchanged", full -NBAOnly is skipped -- but period
    # boards (1H/1Q) still need step2-8 whenever step1 landed and step8 is missing/stale.
    # Last afternoon window (430PM): always rebuild when step1 grew or board is empty --
    # NBA1H posts late and must make the slate by this pull.
    param()
    if ($NBAOffSeason) { return }
    $pipeScriptLocal = Join-Path $Root "run_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $pipeScriptLocal)) {
        Write-Host "[LATE_FETCH] WARNING: missing $pipeScriptLocal -- cannot rebuild NBA1H/1Q" -ForegroundColor Yellow
        return
    }
    $lastWindow = Test-IsLastAfternoonFetch
    $need = $false
    foreach ($tag in @("nba1h", "nba1q")) {
        $s1 = Join-Path $Root "outputs\$PipeDate\$tag\step1_${tag}_props.csv"
        $s8 = Join-Path $Root "outputs\$PipeDate\$tag\step8_${tag}_direction_clean.xlsx"
        $n = Get-CsvDataRowCount -CsvPath $s1
        if ($n -le 0) { continue }
        $builtRows = Read-NbaPeriodBuiltRows -Tag $tag
        $grew = ($builtRows -lt 0) -or ($n -ne $builtRows)
        $missingStep8 = -not (Test-Path -LiteralPath $s8)
        $missingSlate = -not (Test-NbaPeriodOnSlate -Tag $tag)
        # Mid windows: rebuild on growth / missing artifacts.
        # Last window: same, plus force when slate empty even if row marker matches.
        if ($missingStep8 -or $missingSlate -or $grew -or ($lastWindow -and $missingSlate)) {
            $need = $true
            $why = if ($missingStep8) { "step8 missing" }
                elseif ($missingSlate) { "slate has 0 $tag rows" }
                elseif ($grew) { "step1 rows $n (built marker=$builtRows)" }
                else { "last-fetch window ($RunLabel)" }
            Write-Host "[LATE_FETCH] $tag step1 has $n rows ($why) -- will rebuild period boards" -ForegroundColor Cyan
        }
        elseif ($lastWindow) {
            # Final pull: even if marker matches, re-run when step1 is newer than step8
            # so late Fantasy/Goblin posts after an earlier Standard-only build land.
            if (Test-NeedFootballStep8Rebuild -Step1Path $s1 -Step8Path $s8) {
                $need = $true
                Write-Host "[LATE_FETCH] $tag step1 newer than step8 on last fetch ($RunLabel) -- will rebuild" -ForegroundColor Cyan
            }
        }
    }
    if (-not $need) { return }
    Write-Host "[LATE_FETCH] NBA period rebuild (SkipFetch) so NBA1H/1Q reach the board..." -ForegroundColor Cyan
    $exit = Invoke-TimedCommand -Label "NBA period step2-8" -FilePath "pwsh" -ArgumentList @(
        "-NoProfile", "-File", $pipeScriptLocal,
        "-Date", $PipeDate, "-NBAOnly", "-SkipFetch",
        "-SkipCombined", "-SkipLivePayoutCapture", "-SkipPush", "-SkipDailyGrader"
    ) -WorkingDirectory $Root -TimeoutSec 2400
    if ($exit -ne 0) {
        Write-Host "[LATE_FETCH] WARNING: NBA period rebuild exit $exit" -ForegroundColor Yellow
    }
    $pubExit = Publish-NbaSlateAfterRebuild -Date $PipeDate
    if ($pubExit -ne 0) {
        Write-Host "[LATE_FETCH] HIGH: NBA/NBA1H/NBA1Q slate publish/verify failed (exit $pubExit)" -ForegroundColor Red
    }
    foreach ($tag in @("nba1h", "nba1q")) {
        $s1 = Join-Path $Root "outputs\$PipeDate\$tag\step1_${tag}_props.csv"
        $s8 = Join-Path $Root "outputs\$PipeDate\$tag\step8_${tag}_direction_clean.xlsx"
        $n = Get-CsvDataRowCount -CsvPath $s1
        if ($n -gt 0 -and (Test-Path -LiteralPath $s8)) {
            Write-NbaPeriodBuiltRows -Tag $tag -Rows $n
        }
    }
    # Last window hard gate: step1 with games must leave step8 (+ slate) for NBA1H.
    if ($lastWindow) {
        $s1h = Join-Path $Root "outputs\$PipeDate\nba1h\step1_nba1h_props.csv"
        $s8h = Join-Path $Root "outputs\$PipeDate\nba1h\step8_nba1h_direction_clean.xlsx"
        $n1h = Get-CsvDataRowCount -CsvPath $s1h
        if ($n1h -gt 0 -and (-not (Test-Path -LiteralPath $s8h) -or -not (Test-NbaPeriodOnSlate -Tag "nba1h"))) {
            $script:Nba1hBoardStale = $true
            Write-Host "[LATE_FETCH] HIGH: last fetch ($RunLabel) still missing NBA1H on board after rebuild (step1=$n1h)" -ForegroundColor Red
        }
    }
}

function Invoke-NFLStep8RebuildIfNeeded {
    param([string]$Step1Path)
    $step8 = Join-Path $Root "outputs\$PipeDate\nfl\step8_nfl_direction_clean.xlsx"
    if (-not (Test-NeedFootballStep8Rebuild -Step1Path $Step1Path -Step8Path $step8)) {
        Write-FootballStep8MissingWarn -Sport "NFL" -Step1Path $Step1Path -Step8Path $step8
        return
    }
    $n = Get-CsvDataRowCount -CsvPath $Step1Path
    Write-Host "[LATE_FETCH] NFL step1 has $n rows -- rebuilding step5→step8 (SkipFetch)..." -ForegroundColor Cyan
    $nflPs1 = Join-Path $Root "scripts\run_nfl_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $nflPs1)) {
        Write-Host "[LATE_FETCH] WARNING: missing $nflPs1 -- cannot attach NFL L5" -ForegroundColor Yellow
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
    Write-Host "[LATE_FETCH] CFB step1 has $n rows -- rebuilding step5→step8 (SkipFetch)..." -ForegroundColor Cyan
    $pipeScript = Join-Path $Root "run_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $pipeScript)) {
        Write-Host "[LATE_FETCH] WARNING: missing $pipeScript -- cannot attach CFB L5" -ForegroundColor Yellow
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

function Test-CbbStep8FreshVsStep1 {
    param(
        [string]$Step1Path,
        [string]$Step8Path
    )
    $n1 = Get-CsvDataRowCount -CsvPath $Step1Path
    if ($n1 -le 0) { return $true }
    if (-not (Test-Path -LiteralPath $Step8Path)) { return $false }
    try {
        $t1 = (Get-Item -LiteralPath $Step1Path).LastWriteTimeUtc
        $t8 = (Get-Item -LiteralPath $Step8Path).LastWriteTimeUtc
        return ($t8 -ge $t1)
    } catch {
        return $false
    }
}

function Publish-CbbSlateAfterRebuild {
    param([string]$Date)
    $pub = Join-Path $Root "scripts\_publish_cbb_slate_only.py"
    if (-not (Test-Path -LiteralPath $pub)) {
        Write-Host "[LATE_FETCH] WARNING: missing $pub -- CBB slate JSON not published" -ForegroundColor Yellow
        return 1
    }
    Write-Host "[LATE_FETCH] Publishing CBB/WCBB slate JSON + matchup edge for $Date..." -ForegroundColor Cyan
    & py -3.14 $pub $Date
    return [int]$LASTEXITCODE
}

function Publish-NbaSlateAfterRebuild {
    param([string]$Date)
    $pub = Join-Path $Root "scripts\_publish_nba_slate_only.py"
    if (-not (Test-Path -LiteralPath $pub)) {
        Write-Host "[LATE_FETCH] WARNING: missing $pub -- NBA slate JSON not published" -ForegroundColor Yellow
        return 1
    }
    Write-Host "[LATE_FETCH] Publishing NBA slate JSON with step1 team coverage for $Date..." -ForegroundColor Cyan
    & py -3.14 $pub $Date
    return [int]$LASTEXITCODE
}

function Invoke-CBBStep8RebuildIfNeeded {
    param(
        [string]$CbbStep1Path,
        [string]$WcbbStep1Path
    )
    $cbbRows = Get-CsvDataRowCount -CsvPath $CbbStep1Path
    $wcbbRows = Get-CsvDataRowCount -CsvPath $WcbbStep1Path
    if ($cbbRows -le 0 -and $wcbbRows -le 0) { return $true }
    $cbbStep8 = Join-Path $Root "outputs\$PipeDate\cbb\step8_cbb_direction_clean.xlsx"
    $wcbbStep8 = Join-Path $Root "outputs\$PipeDate\wcbb\step8_wcbb_direction_clean.xlsx"
    $needCbb = ($cbbRows -gt 0) -and (
        -not (Test-Path -LiteralPath $cbbStep8) -or
        ((Get-Item -LiteralPath $CbbStep1Path).LastWriteTimeUtc -gt (Get-Item -LiteralPath $cbbStep8).LastWriteTimeUtc)
    )
    $needWcbb = ($wcbbRows -gt 0) -and (
        -not (Test-Path -LiteralPath $wcbbStep8) -or
        ((Get-Item -LiteralPath $WcbbStep1Path).LastWriteTimeUtc -gt (Get-Item -LiteralPath $wcbbStep8).LastWriteTimeUtc)
    )
    if (-not $needCbb -and -not $needWcbb) {
        Write-Host "[LATE_FETCH] CBB/WCBB step8 already newer than step1 -- publish/verify only" -ForegroundColor DarkGray
        $pubOnly = Publish-CbbSlateAfterRebuild -Date $PipeDate
        if ($pubOnly -ne 0) {
            Write-Host "[LATE_FETCH] HIGH: CBB slate publish/verify failed (exit $pubOnly) -- current-date props may be missing on board" -ForegroundColor Red
            $script:CbbBoardStale = $true
            return $false
        }
        return $true
    }
    Write-Host "[LATE_FETCH] CBB/WCBB step1 rows cbb=$cbbRows wcbb=$wcbbRows -- rebuilding via -CBBOnly -SkipFetch..." -ForegroundColor Cyan
    $pipeScript = Join-Path $Root "run_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $pipeScript)) {
        Write-Host "[LATE_FETCH] HIGH: missing $pipeScript -- cannot attach CBB/WCBB L5" -ForegroundColor Red
        $script:CbbBoardStale = $true
        return $false
    }
    $ok = $false
    foreach ($attempt in 1..2) {
        $exit = Invoke-TimedCommand -Label "CBB/WCBB step2-8 (try $attempt)" -FilePath "pwsh" -ArgumentList @(
            "-NoProfile", "-File", $pipeScript,
            "-CBBOnly", "-SkipFetch", "-SkipCombined", "-SkipLivePayoutCapture",
            "-Date", $PipeDate
        ) -WorkingDirectory $Root -TimeoutSec 2400
        $cbbFresh = Test-CbbStep8FreshVsStep1 -Step1Path $CbbStep1Path -Step8Path $cbbStep8
        $wcbbFresh = ($wcbbRows -le 0) -or (Test-CbbStep8FreshVsStep1 -Step1Path $WcbbStep1Path -Step8Path $wcbbStep8)
        if (($exit -eq 0) -and $cbbFresh -and $wcbbFresh) {
            $ok = $true
            break
        }
        Write-Host "[LATE_FETCH] WARNING: CBB/WCBB rebuild try $attempt exit=$exit cbbFresh=$cbbFresh wcbbFresh=$wcbbFresh" -ForegroundColor Yellow
    }
    if (-not $ok) {
        Write-Host "[LATE_FETCH] HIGH: CBB/WCBB step8 still stale after retries -- tonight's board will miss current-date props" -ForegroundColor Red
        $script:CbbBoardStale = $true
        return $false
    }
    $pubExit = Publish-CbbSlateAfterRebuild -Date $PipeDate
    if ($pubExit -ne 0) {
        Write-Host "[LATE_FETCH] HIGH: CBB slate publish/verify failed (exit $pubExit)" -ForegroundColor Red
        $script:CbbBoardStale = $true
        return $false
    }
    Write-Host "[LATE_FETCH] CBB/WCBB step8 + slate JSON OK for $PipeDate" -ForegroundColor Green
    return $true
}

function Resolve-LateFetchMaxRetries {
    param([string]$Label)
    $lbl = "$Label".Trim()
    # Cap HTTP retries low -- 5 boards × multi-wave 403 cooldowns was hanging Soccer
    # (and blocking MLB) for 30-120+ minutes during morning refresh.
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
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $p = Start-Process -FilePath $FilePath `
        -ArgumentList $ArgumentList `
        -WorkingDirectory $WorkingDirectory `
        -NoNewWindow -PassThru
    if (-not $p) {
        Write-Host "[LATE_FETCH] $Label failed to start" -ForegroundColor Red
        return 1
    }
    $finished = $p.WaitForExit([Math]::Max(5, $TimeoutSec) * 1000)
    $sw.Stop()
    $exit = 124
    if (-not $finished) {
        Write-Host "[LATE_FETCH] $Label timed out after ${TimeoutSec}s -- killing process tree" -ForegroundColor Yellow
        Stop-ProcessTree -ProcessId $p.Id
        try { $p.Refresh() } catch { }
    } else {
        $exit = [int]$p.ExitCode
    }
    try {
        Add-PropOracleStepTiming -Label $Label -Script $FilePath -Seconds ([math]::Round($sw.Elapsed.TotalSeconds, 2)) -ExitCode $exit
    } catch {}
    return $exit
}

function Invoke-LateFetchHttpThenCdp {
    <#
      Morning path: HTTP first. CDP only when HTTP itself failed.
      A successful HTTP response, including an empty board, is not a CDP fallback.
    #>
    param(
        [string]$Label,
        [string[]]$HttpArgs,
        [string]$WorkingDirectory,
        [int]$HttpTimeoutSec,
        [int]$CdpTimeoutSec,
        [string]$CdpUrl
    )
    Write-Host "[LATE_FETCH] ${Label}: HTTP first" -ForegroundColor DarkGray
    $exit = Invoke-TimedCommand -Label "$Label HTTP" -FilePath "py" -ArgumentList $HttpArgs -WorkingDirectory $WorkingDirectory -TimeoutSec $HttpTimeoutSec
    if ((Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue) -and (Test-PrizePicksFetchBlockedNow)) {
        return $exit
    }
    if ($exit -eq 0) { return $exit }
    if ((Get-Command Test-PrizePicksDeferCdp -ErrorAction SilentlyContinue) -and (Test-PrizePicksDeferCdp)) {
        $scriptRel = ""
        $argList = @()
        if ($HttpArgs -and $HttpArgs.Count -ge 2) {
            $scriptRel = "$($HttpArgs[1])"
            if ($HttpArgs.Count -gt 2) { $argList = @($HttpArgs[2..($HttpArgs.Count - 1)]) }
        }
        Add-PrizePicksDeferredCdp -Kind "late" -SportLabel $Label -WorkDir $WorkingDirectory `
            -ScriptRel $scriptRel -HttpArgs $argList -TimeoutSec $CdpTimeoutSec -CdpUrl $CdpUrl
        Write-Host "[LATE_FETCH] ${Label}: HTTP failed (exit $exit) -- queued for CDP after every league HTTP" -ForegroundColor Yellow
        return $exit
    }
    if (-not $CdpReachable) { return $exit }
    Write-Host "[LATE_FETCH] ${Label}: HTTP failed (exit $exit) -- CDP fallback" -ForegroundColor Yellow
    $cdpArgs = @($HttpArgs) + @("--cdp", $CdpUrl)
    return (Invoke-TimedCommand -Label "$Label CDP" -FilePath "py" -ArgumentList $cdpArgs -WorkingDirectory $WorkingDirectory -TimeoutSec $CdpTimeoutSec)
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
        Write-Host "[LATE_FETCH] ${Sport}: fetch did not replace step1 -- keeping existing file ($rows rows). This is not assumed to be a 403."
        return $true
    }
    if ($Reason -eq "empty") {
        Write-Host "[LATE_FETCH] ${Sport}: 0 rows for $PipeDate after fetch (date filter or no board) -- not a 403" -ForegroundColor Yellow
        return $false
    }
    if (Test-Path -LiteralPath $Step1Path) {
        Write-Host "[LATE_FETCH] ${Sport}: fetch failed + empty step1 -- skipping sport" -ForegroundColor Yellow
    }
    else {
        Write-Host "[LATE_FETCH] ${Sport}: fetch failed + no morning step1 -- skipping sport" -ForegroundColor Yellow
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
# HTTP pass first. Do not launch or probe Chrome until every league has tried HTTP.
$env:PROPORACLE_PP_DEFER_CDP = "1"
if (Get-Command Clear-PrizePicksDeferredCdpQueue -ErrorAction SilentlyContinue) {
    Clear-PrizePicksDeferredCdpQueue
}
$CdpReachable = $false
Write-Host "[LATE_FETCH] HTTP pass first -- Chrome stays closed until every league has tried HTTP" -ForegroundColor Cyan
& py -3.14 -c "from utils.prizepicks_cdp import shared_league_counts; shared_league_counts()"
if ($LASTEXITCODE -ne 0) {
    Write-Host "[LATE_FETCH] HTTP /leagues read failed -- each board will fetch (fail open)" -ForegroundColor Yellow
}
# /leagues 403 stamps cooldown -- stop before any board fetch.
if ((Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue) -and (Test-PrizePicksFetchBlockedNow)) {
    if (Get-Command Set-PrizePicksFetchAbort -ErrorAction SilentlyContinue) {
        Set-PrizePicksFetchAbort -Reason "leagues_probe_blocked"
    } else {
        $env:PROPORACLE_PP_FETCH_ABORT = "1"
    }
    Write-Host "[LATE_FETCH] STOP -- HTTP /leagues hit cooldown/403; no board fetches this run" -ForegroundColor Yellow
    Write-LateFetchRunReport -Note "aborted_leagues_probe_403" -ExitCode 0
    exit 0
}
if ($RunLabel) {
    Write-Host "[LATE_FETCH] RunLabel=$RunLabel max_retries=$MaxRetries quiet_403=$Quiet403 cdp=$CdpReachable" -ForegroundColor DarkGray
} else {
    Write-Host "[LATE_FETCH] max_retries=$MaxRetries quiet_403=$Quiet403 cdp=$CdpReachable" -ForegroundColor DarkGray
}

function Stop-LateFetchIfPpBlocked {
    param([string]$AfterLabel = "")
    if (-not (Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue)) { return $false }
    if (-not (Test-PrizePicksFetchBlockedNow)) { return $false }
    if (Get-Command Set-PrizePicksFetchAbort -ErrorAction SilentlyContinue) {
        Set-PrizePicksFetchAbort -Reason ("after_{0}" -f $AfterLabel)
    } else {
        $env:PROPORACLE_PP_FETCH_ABORT = "1"
    }
    Write-Host "[LATE_FETCH] STOP after $AfterLabel -- cooldown/403 abort; no more PrizePicks pulls. Rebuild from boards already on disk." -ForegroundColor Yellow
    $script:LateFetchAbortedAfter = $AfterLabel
    return $true
}

# One sequential HTTP pass, same commands as the manual fetches. Later blocks
# score and rebuild from the CSVs this pass writes.
$script:LateFetchHttpPrefetched = $false
$ppHttp = Join-Path $Root "scripts\run_scheduled_pp_http.ps1"
if (Test-Path -LiteralPath $ppHttp) {
    $lateWindow = "$($env:PROPORACLE_BET_WINDOW)".Trim()
    if (-not $lateWindow) { $lateWindow = "$($env:PROPORACLE_SOFT_PULL_WINDOW)".Trim() }
    if (-not $lateWindow) { $lateWindow = "$RunLabel".Trim() }
    Write-Host "[LATE_FETCH] sequential PrizePicks HTTP -- same commands as the manual fetches" -ForegroundColor Cyan
    $lateHttpArgs = @("-NoProfile", "-File", $ppHttp, "-Date", $PipeDate, "-Window", $lateWindow, "-KeepQueue")
    if ($script:RefillOnly) { $lateHttpArgs += "-RefillOnly" }
    & pwsh @lateHttpArgs
    if ($LASTEXITCODE -eq 0 -or $LASTEXITCODE -eq 2) {
        $script:LateFetchHttpPrefetched = $true
    }
    if ($LASTEXITCODE -eq 2) {
        [void](Stop-LateFetchIfPpBlocked -AfterLabel "sequential HTTP")
    }
} else {
    Write-Host "[LATE_FETCH] WARN: missing $ppHttp -- falling back to per-sport HTTP" -ForegroundColor Yellow
}

function Test-LateFetchHttpPrefetched {
    return [bool]$script:LateFetchHttpPrefetched
}

function Get-LateFetchPrefetchExit {
    param([string]$Step1Path)
    if ((Get-CsvDataRowCount -CsvPath $Step1Path) -gt 0) { return 0 }
    $statusPath = Join-Path (Split-Path -Parent $Step1Path) "step1_fetch_status.json"
    if (Test-Path -LiteralPath $statusPath) {
        try {
            $st = Get-Content -LiteralPath $statusPath -Raw -Encoding utf8 | ConvertFrom-Json
            if ("$($st.status)".Trim().ToLowerInvariant() -in @("failed", "blocked") -or [bool]$st.blocked) {
                return 1
            }
        } catch { }
    }
    return 0
}

# NHL -- append
if ($NHLOffSeason) {
    Write-Host "[LATE_FETCH] Skipping NHL fetch (off-season until $NHL_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    $NHLDir = Join-Path $SportsRoot "NHL"
    $nhlRunOut = Ensure-RunOutDir -SportTag "nhl"
    $nhlStep1 = Join-Path $nhlRunOut "step1_nhl_props.csv"
    if (Test-LateFetchShouldPullSport -SportTag "NHL" -Step1Path $nhlStep1 -LeagueId "8") {
    Write-Host "[LATE_FETCH] Fetching NHL props (append)..."
    $nhlArgs = @(
        "-3.14", ".\scripts\step1_fetch_prizepicks_nhl.py",
        "--append", "--date", "$PipeDate", "--output", $nhlStep1,
        "--max-retries", "$MaxRetries"
    )
    if (Test-LateFetchHttpPrefetched) {
        Write-Host "[LATE_FETCH] NHL HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
        $nhlExit = Get-LateFetchPrefetchExit -Step1Path $nhlStep1
    } else {
        $nhlExit = Invoke-LateFetchHttpThenCdp -Label "NHL step1" -HttpArgs $nhlArgs -WorkingDirectory $NHLDir -HttpTimeoutSec 150 -CdpTimeoutSec 240 -CdpUrl $CdpUrl
    }
    [void](Stop-LateFetchIfPpBlocked -AfterLabel "NHL")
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
}

# Soccer -- HTTP first; CDP only if HTTP failed (never multi-board 90s cooldown stacks)
$SoccerDir = Join-Path $SportsRoot "Soccer"
$soccerRunOut = Ensure-RunOutDir -SportTag "soccer"
$soccerStep1 = Join-Path $soccerRunOut "step1_soccer_props.csv"
if (Test-LateFetchShouldPullSport -SportTag "Soccer" -Step1Path $soccerStep1 -LeagueId "82") {
Write-Host "[LATE_FETCH] Fetching Soccer props (append)..."
$soccerArgs = @(
    "-3.14", ".\scripts\step1_fetch_prizepicks_soccer.py",
    "--append", "--date", "$PipeDate", "--output", $soccerStep1,
    "--max-retries", "$MaxRetries", "--include-tomorrow"
)
if (Test-LateFetchHttpPrefetched) {
    Write-Host "[LATE_FETCH] Soccer HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
    $soccerExit = Get-LateFetchPrefetchExit -Step1Path $soccerStep1
} else {
    $soccerExit = Invoke-LateFetchHttpThenCdp -Label "Soccer step1" -HttpArgs $soccerArgs -WorkingDirectory $SoccerDir -HttpTimeoutSec 150 -CdpTimeoutSec 240 -CdpUrl $CdpUrl
}
[void](Stop-LateFetchIfPpBlocked -AfterLabel "Soccer")
$soccerFailed = ($soccerExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $soccerStep1) -eq 0)
if ($soccerFailed) {
    [void](Resolve-Step1MorningFallback -Sport "Soccer" -Step1Path $soccerStep1 -MaxRetries $MaxRetries -FetchFailed $true)
    [void](Copy-SiblingDatedStep1 -Sport "Soccer" -SportTag "soccer" -FileName "step1_soccer_props.csv" -Step1Path $soccerStep1)
}
elseif ((Get-CsvDataRowCount -CsvPath $soccerStep1) -gt 0) {
    Copy-Step1Mirror -Source $soccerStep1 -MirrorPath (Join-Path $SoccerDir "outputs\step1_soccer_props.csv")
}
}

# NBA -- append; dated output + legacy mirror
if ($NBAOffSeason) {
    Write-Host "[LATE_FETCH] Skipping NBA fetch (off-season until $NBA_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    $NBADir = Join-Path $SportsRoot "NBA"
    $nbaRunOut = Ensure-RunOutDir -SportTag "nba"
    $nbaStep1 = Join-Path $nbaRunOut "step1_pp_props_today.csv"
    $nbaLegacy = Join-Path $NBADir "data\outputs\step1_pp_props_today.csv"
    if (Test-LateFetchShouldPullSport -SportTag "NBA" -Step1Path $nbaStep1 -LeagueId "7") {
    Write-Host "[LATE_FETCH] Fetching NBA props (append)..."
    $nbaArgs = @(
        "-3.14", ".\scripts\step1_fetch_prizepicks_api.py",
        "--league_id", "7",
        "--game_mode", "pickem",
        "--per_page", "250",
        "--max_pages", "20",
        "--retries", "$MaxRetries",
        "--sleep", "2.0",
        "--cooldown_seconds", "180",
        "--max_cooldowns", "0",
        "--jitter_seconds", "14.0",
        "--append",
        "--no-preseason",
        "--date", $PipeDate,
        "--output", $nbaStep1
    )
    # Hard wall: silent CDP hang used to hold the parent refresh for 3h (10800s).
    # Healthy full NBA CDP board finishes in minutes; 10m is the ceiling.
    $nbaHttpTimeout = 300
    $nbaCdpTimeout = 600
    if ("$($env:PROPORACLE_NBA_STEP1_TIMEOUT_SEC)".Trim() -match '^\d+$') {
        $nbaCdpTimeout = [Math]::Max(60, [int]$Matches[0])
    }
    if (Test-LateFetchHttpPrefetched) {
        Write-Host "[LATE_FETCH] NBA HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
        $nbaExit = Get-LateFetchPrefetchExit -Step1Path $nbaStep1
    } else {
        $nbaExit = Invoke-LateFetchHttpThenCdp -Label "NBA step1" -HttpArgs $nbaArgs -WorkingDirectory $NBADir -HttpTimeoutSec $nbaHttpTimeout -CdpTimeoutSec $nbaCdpTimeout -CdpUrl $CdpUrl
    }
    [void](Stop-LateFetchIfPpBlocked -AfterLabel "NBA")
    if ($nbaExit -ne 0) {
        [void](Resolve-Step1MorningFallback -Sport "NBA" -Step1Path $nbaStep1 -MaxRetries $MaxRetries -FetchFailed $true -Reason "fetch")
    }
    elseif ((Get-CsvDataRowCount -CsvPath $nbaStep1) -gt 0) {
        Copy-Step1Mirror -Source $nbaStep1 -MirrorPath $nbaLegacy
    }
    else {
        Write-Host "[LATE_FETCH] NBA: no games on $PipeDate -- empty slate kept (morning file not restored)" -ForegroundColor Yellow
    }
    } # end NBA refill gate
}

if (Test-SportInactive "WNBA") {
    Write-Host "[LATE_FETCH] Skipping WNBA fetch (inactive in config\active_sports.json)" -ForegroundColor DarkGray
}
else {
    # WNBA -- full step1 fetch into dated folder (pipeline -SkipFetch reads this path)
    Write-Host "[LATE_FETCH] Fetching WNBA props..."
    $wnbaPs1 = Join-Path $Root "scripts\run_wnba_pipeline.ps1"
    $wnbaStep1 = Join-Path (Ensure-RunOutDir -SportTag "wnba") "step1_wnba_props.csv"
    if (Test-Path -LiteralPath $wnbaPs1) {
        $wnbaArgs = @("-NoProfile", "-File", $wnbaPs1, "-Date", $PipeDate, "-Step1Only", "-Max403Retries", "$MaxRetries")
        if ($Quiet403) { $wnbaArgs += "-Quiet403" }
        $wnbaTimeout = 240
        if (Test-LateFetchHttpPrefetched) {
            Write-Host "[LATE_FETCH] WNBA HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
            $wnbaExit = Get-LateFetchPrefetchExit -Step1Path $wnbaStep1
        } else {
            $wnbaExit = Invoke-TimedCommand -Label "WNBA step1" -FilePath "pwsh" -ArgumentList $wnbaArgs -WorkingDirectory $Root -TimeoutSec $wnbaTimeout
        }
        $wnbaRows = Get-CsvDataRowCount -CsvPath $wnbaStep1
        if ($wnbaExit -eq 0 -and $wnbaRows -eq 0) {
            Write-Host "[LATE_FETCH] WNBA: no games on $PipeDate (playoff board can be a later day) -- not a failure" -ForegroundColor DarkGray
        }
        elseif ($wnbaExit -ne 0) {
            [void](Resolve-Step1MorningFallback -Sport "WNBA" -Step1Path $wnbaStep1 -MaxRetries $MaxRetries -FetchFailed $true -Reason "fetch")
            [void](Copy-SiblingDatedStep1 -Sport "WNBA" -SportTag "wnba" -FileName "step1_wnba_props.csv" -Step1Path $wnbaStep1)
        }
    }
    else {
        Write-Host "[LATE_FETCH] WARN: missing $wnbaPs1 -- skipping WNBA fetch" -ForegroundColor Yellow
    }
}

# Tennis -- HTTP first; CDP only if HTTP failed (was hanging morning refreshes)
$TennisDir = Join-Path $SportsRoot "Tennis"
$tennisRunOut = Ensure-RunOutDir -SportTag "tennis"
$tennisStep1 = Join-Path $tennisRunOut "step1_tennis_props.csv"
if (Test-LateFetchShouldPullSport -SportTag "Tennis" -Step1Path $tennisStep1 -LeagueId "5") {
Write-Host "[LATE_FETCH] Fetching Tennis props..."
$tennisArgs = @(
    "-3.14", ".\scripts\step1_fetch_prizepicks_tennis.py",
    "--league_id", "5",
    "--output", $tennisStep1,
    "--retries", "$MaxRetries",
    "--replace"
)
if (Test-LateFetchHttpPrefetched) {
    Write-Host "[LATE_FETCH] Tennis HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
    $tennisExit = Get-LateFetchPrefetchExit -Step1Path $tennisStep1
} else {
    $tennisExit = Invoke-LateFetchHttpThenCdp -Label "Tennis step1" -HttpArgs $tennisArgs -WorkingDirectory $TennisDir -HttpTimeoutSec 150 -CdpTimeoutSec 240 -CdpUrl $CdpUrl
}
[void](Stop-LateFetchIfPpBlocked -AfterLabel "Tennis")
$tennisFailed = ($tennisExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $tennisStep1) -eq 0)
if ($tennisFailed) {
    [void](Resolve-Step1MorningFallback -Sport "Tennis" -Step1Path $tennisStep1 -MaxRetries $MaxRetries -FetchFailed $true)
    [void](Copy-SiblingDatedStep1 -Sport "Tennis" -SportTag "tennis" -FileName "step1_tennis_props.csv" -Step1Path $tennisStep1)
}
elseif ((Get-CsvDataRowCount -CsvPath $tennisStep1) -gt 0) {
    Copy-Step1Mirror -Source $tennisStep1 -MirrorPath (Join-Path $TennisDir "outputs\step1_tennis_props.csv")
}
}

# Golf -- PGA (1) + EUROGOLF (131). PGA board moves Thu-Sun; empty Mon-Wed is no_slate.
$GolfDir = Join-Path $SportsRoot "Golf"
$golfTimeout = if ($CdpReachable) { 240 } else { 150 }
foreach ($golfBoard in @(
    @{ Tag = "golf"; LeagueId = "1"; Label = "Golf"; Mirror = $true },
    @{ Tag = "eurogolf"; LeagueId = "131"; Label = "EuroGolf"; Mirror = $false }
)) {
    $gTag = [string]$golfBoard.Tag
    $gLid = [string]$golfBoard.LeagueId
    $gLabel = [string]$golfBoard.Label
    $golfRunOut = Ensure-RunOutDir -SportTag $gTag
    $golfStep1 = Join-Path $golfRunOut "step1_golf_props.csv"
    if (-not (Test-LateFetchShouldPullSport -SportTag $gLabel -Step1Path $golfStep1 -LeagueId $gLid)) { continue }
    Write-Host "[LATE_FETCH] Fetching $gLabel props (league_id=$gLid)..."
    $golfArgs = @(
        "-3.14", ".\scripts\step1_fetch_prizepicks_golf.py",
        "--league_id", $gLid,
        "--output", $golfStep1,
        "--retries", "$MaxRetries",
        "--replace"
    )
    if (Test-LateFetchHttpPrefetched) {
        Write-Host "[LATE_FETCH] $gLabel HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
        $golfExit = Get-LateFetchPrefetchExit -Step1Path $golfStep1
    } else {
        $golfExit = Invoke-LateFetchHttpThenCdp -Label "$gLabel step1" -HttpArgs $golfArgs -WorkingDirectory $GolfDir -HttpTimeoutSec 150 -CdpTimeoutSec 240 -CdpUrl $CdpUrl
    }
    [void](Stop-LateFetchIfPpBlocked -AfterLabel $gLabel)
    $golfFailed = ($golfExit -ne 0)
    if ($golfFailed) {
        [void](Resolve-Step1MorningFallback -Sport $gLabel -Step1Path $golfStep1 -MaxRetries $MaxRetries -FetchFailed $true)
        [void](Copy-SiblingDatedStep1 -Sport $gLabel -SportTag $gTag -FileName "step1_golf_props.csv" -Step1Path $golfStep1)
    }
    elseif (((Get-CsvDataRowCount -CsvPath $golfStep1) -gt 0) -and $golfBoard.Mirror) {
        Copy-Step1Mirror -Source $golfStep1 -MirrorPath (Join-Path $GolfDir "outputs\step1_golf_props.csv")
    }
    elseif ((Get-CsvDataRowCount -CsvPath $golfStep1) -eq 0) {
        Write-Host "[LATE_FETCH] $gLabel step1 empty -- no_slate ok" -ForegroundColor DarkGray
    }
}

# NFL -- NFL (9) and NFLP (44) together. After preseason, NFLP is empty and that is fine.
$NFL_SEASON_RESUME = "2026-08-13"
$NFLOffSeason = ($PipeDate -lt $NFL_SEASON_RESUME)
if ($NFLOffSeason) {
    Write-Host "[LATE_FETCH] Skipping NFL fetch (off-season until $NFL_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    $NFLDir = Join-Path $SportsRoot "NFL"
    $nflRunOut = Ensure-RunOutDir -SportTag "nfl"
    $nflStep1 = Join-Path $nflRunOut "step1_pp_props_today.csv"
    if (-not (Test-LateFetchShouldPullSport -SportTag "NFL" -Step1Path $nflStep1 -LeagueId "9")) {
        Write-Host "[LATE_FETCH] NFL SKIP -- soft-pull fetch list" -ForegroundColor DarkGray
    } else {
    Write-Host "[LATE_FETCH] Fetching NFL + NFLP props..."
    $nflArgs = @(
        "-3.14", ".\scripts\step1_fetch_prizepicks_nfl.py",
        "--output", $nflStep1,
        "--date", "$PipeDate",
        "--replace",
        "--horizon-days", "7",
        "--no-season"
    )
    $nflMonth = 0
    try { $nflMonth = [int]("$PipeDate".Substring(5, 2)) } catch { $nflMonth = 0 }
    if ($nflMonth -notin @(7, 8)) { $nflArgs += "--no-preseason" }
    if (Test-LateFetchHttpPrefetched) {
        Write-Host "[LATE_FETCH] NFL HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
        $nflExit = Get-LateFetchPrefetchExit -Step1Path $nflStep1
    } else {
        $nflExit = Invoke-LateFetchHttpThenCdp -Label "NFL step1" -HttpArgs $nflArgs -WorkingDirectory $NFLDir -HttpTimeoutSec 300 -CdpTimeoutSec 240 -CdpUrl $CdpUrl
    }
    [void](Stop-LateFetchIfPpBlocked -AfterLabel "NFL")
    $nflFailed = ($nflExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $nflStep1) -eq 0)
    if ($nflFailed) {
        [void](Resolve-Step1MorningFallback -Sport "NFL" -Step1Path $nflStep1 -MaxRetries $MaxRetries -FetchFailed $true)
        [void](Copy-SiblingDatedStep1 -Sport "NFL" -SportTag "nfl" -FileName "step1_pp_props_today.csv" -Step1Path $nflStep1)
    }
    elseif ((Get-CsvDataRowCount -CsvPath $nflStep1) -gt 0) {
        Copy-Step1Mirror -Source $nflStep1 -MirrorPath (Join-Path $NFLDir "outputs\step1_pp_props_today.csv")
    }
    # TNF / midweek boards: step1 alone is not enough -- attach L5 before G100.
    if ((Get-CsvDataRowCount -CsvPath $nflStep1) -gt 0) {
        Invoke-NFLStep8RebuildIfNeeded -Step1Path $nflStep1
    }

    # Period boards (NFL1Q / NFL1H) -- dedicated outdirs so home cards stay separate from NFL.
    $nflPs1 = Join-Path $Root "scripts\run_nfl_pipeline.ps1"
    foreach ($period in @(
        @{ Tag = "nfl1q"; LeagueId = "245" },
        @{ Tag = "nfl1h"; LeagueId = "35" }
    )) {
        $tag = [string]$period.Tag
        $lid = [string]$period.LeagueId
        Write-Host "[LATE_FETCH] Fetching $($tag.ToUpper()) (league_id=$lid)..."
        if (Test-Path -LiteralPath $nflPs1) {
            $pArgsNfl = @(
                "-NoProfile", "-File", $nflPs1,
                "-Date", $PipeDate, "-PeriodTag", $tag, "-LeagueId", $lid
            )
            if (Test-LateFetchHttpPrefetched) { $pArgsNfl += "-SkipFetch" }
            $pExit = Invoke-TimedCommand -Label "$($tag.ToUpper()) pipeline" -FilePath "pwsh" -ArgumentList $pArgsNfl -WorkingDirectory $Root -TimeoutSec 1800
            if ($pExit -ne 0) {
                Write-Host "[LATE_FETCH] WARNING: $($tag.ToUpper()) pipeline exit $pExit" -ForegroundColor Yellow
            }
        } else {
            $pOut = Ensure-RunOutDir -SportTag $tag
            $pStep1 = Join-Path $pOut "step1_pp_props_today.csv"
            $pArgs = @(
                "-3.14", ".\scripts\step1_fetch_prizepicks_nfl.py",
                "--output", $pStep1, "--date", "$PipeDate", "--replace", "--horizon-days", "7",
                "--league_id", $lid, "--no-preseason", "--no-season"
            )
            if (-not (Test-LateFetchHttpPrefetched)) {
                [void](Invoke-LateFetchHttpThenCdp -Label "$($tag.ToUpper()) step1" -HttpArgs $pArgs -WorkingDirectory $NFLDir -HttpTimeoutSec 300 -CdpTimeoutSec 240 -CdpUrl $CdpUrl)
            }
        }
    }
    }
}

# CBB / WCBB -- in-season boards move morning/afternoon; late-fetch used to skip them.
$CBB_SEASON_RESUME = "2026-10-20"
if ($env:PROPORACLE_CBB_RESUME) { $CBB_SEASON_RESUME = $env:PROPORACLE_CBB_RESUME.Trim() }
$CBBOffSeason = ($PipeDate -lt $CBB_SEASON_RESUME)
if ($CBBOffSeason) {
    Write-Host "[LATE_FETCH] Skipping CBB/WCBB fetch (off-season until $CBB_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    $CBBDir = Join-Path $SportsRoot "CBB"
    foreach ($board in @(
        @{ Tag = "cbb"; LeagueId = "20"; File = "step1_cbb.csv"; Label = "CBB" },
        @{ Tag = "wcbb"; LeagueId = "176"; File = "step1_wcbb.csv"; Label = "WCBB" }
    )) {
        $tag = [string]$board.Tag
        $lid = [string]$board.LeagueId
        $label = [string]$board.Label
        $runOut = Ensure-RunOutDir -SportTag $tag
        $step1 = Join-Path $runOut $board.File
        if (-not (Test-LateFetchShouldPullSport -SportTag $label -Step1Path $step1 -LeagueId $lid)) { continue }
        Write-Host "[LATE_FETCH] Fetching $label props (league_id=$lid)..."
        $cbbArgs = @(
            "-3.14", ".\scripts\pipeline\step1_pp_cbb_scraper.py",
            "--league_id", $lid, "--out", $step1
        )
        if (Test-LateFetchHttpPrefetched) {
            Write-Host "[LATE_FETCH] $label HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
            $cbbExit = Get-LateFetchPrefetchExit -Step1Path $step1
        } else {
            $cbbExit = Invoke-LateFetchHttpThenCdp -Label "$label step1" -HttpArgs $cbbArgs -WorkingDirectory $CBBDir -HttpTimeoutSec 150 -CdpTimeoutSec 240 -CdpUrl $CdpUrl
        }
        [void](Stop-LateFetchIfPpBlocked -AfterLabel $label)
        if (($cbbExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $step1) -eq 0)) {
            Write-Host "[LATE_FETCH] WARNING: $label step1 empty/failed (exit $cbbExit)" -ForegroundColor Yellow
            if ($cbbExit -ne 0) {
                if (Get-Command Set-PrizePicksFetchAbort -ErrorAction SilentlyContinue) {
                    Set-PrizePicksFetchAbort -Reason ("${label}_step1_exit")
                } else {
                    $env:PROPORACLE_PP_FETCH_ABORT = "1"
                }
            }
        } else {
            Write-Host "[LATE_FETCH] $label step1 rows=$((Get-CsvDataRowCount -CsvPath $step1))" -ForegroundColor DarkGray
        }
    }
    $cbbStep1Final = Join-Path (Join-Path $Root "outputs\$PipeDate\cbb") "step1_cbb.csv"
    $wcbbStep1Final = Join-Path (Join-Path $Root "outputs\$PipeDate\wcbb") "step1_wcbb.csv"
    Invoke-CBBStep8RebuildIfNeeded -CbbStep1Path $cbbStep1Final -WcbbStep1Path $wcbbStep1Final
}

# CFB -- Week 1+ boards move all morning; without this, 8AM/9AM refreshes keep overnight lines.
$CFB_SEASON_RESUME = "2026-08-18"
$CFBOffSeason = ($PipeDate -lt $CFB_SEASON_RESUME)
if ($CFBOffSeason) {
    Write-Host "[LATE_FETCH] Skipping CFB fetch (off-season until $CFB_SEASON_RESUME)" -ForegroundColor DarkGray
}
else {
    $CFBDir = Join-Path $SportsRoot "CFB"
    $cfbRunOut = Ensure-RunOutDir -SportTag "cfb"
    $cfbStep1 = Join-Path $cfbRunOut "step1_cfb.csv"
    if (-not (Test-LateFetchShouldPullSport -SportTag "CFB" -Step1Path $cfbStep1 -LeagueId "15")) {
        Write-Host "[LATE_FETCH] CFB SKIP refill/cooldown gate" -ForegroundColor DarkGray
    } else {
    Write-Host "[LATE_FETCH] Fetching CFB props..."
    $cfbArgs = @(
        "-3.14", ".\scripts\pipeline\step1_pp_cfb_scraper.py",
        "--out", $cfbStep1
    )
    # Prefer HTTP prizepools (combos). CDP pickem only when HTTP failed *without* a 403 --
    # never burn Chrome after DataDome already stamped the session.
    Write-Host "[LATE_FETCH] CFB: HTTP prizepools first; CDP pickem only if not blocked" -ForegroundColor DarkGray
    $cfbTimeout = 150
    if (Test-LateFetchHttpPrefetched) {
        Write-Host "[LATE_FETCH] CFB HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
        $cfbExit = Get-LateFetchPrefetchExit -Step1Path $cfbStep1
    } else {
        $cfbExit = Invoke-TimedCommand -Label "CFB step1" -FilePath "py" -ArgumentList $cfbArgs -WorkingDirectory $CFBDir -TimeoutSec $cfbTimeout
    }
    [void](Stop-LateFetchIfPpBlocked -AfterLabel "CFB-HTTP")
    $cfbFailed = ($cfbExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $cfbStep1) -eq 0)
    # Successful empty HTTP is no slate, not a CDP fallback.
    if ((-not (Test-LateFetchHttpPrefetched)) -and ($cfbExit -ne 0) -and -not (Test-PrizePicksFetchBlockedNow)) {
        if ((Get-Command Test-PrizePicksDeferCdp -ErrorAction SilentlyContinue) -and (Test-PrizePicksDeferCdp)) {
            Add-PrizePicksDeferredCdp -Kind "late" -SportLabel "CFB" -WorkDir $CFBDir `
                -ScriptRel ".\scripts\pipeline\step1_pp_cfb_scraper.py" `
                -HttpArgs @("--out", $cfbStep1) -OutputPath $cfbStep1 -TimeoutSec 240 -CdpUrl $CdpUrl
            Write-Host "[LATE_FETCH] CFB HTTP empty/failed -- queued for CDP after every league HTTP" -ForegroundColor Yellow
        } elseif ($CdpReachable) {
            Write-Host "[LATE_FETCH] CFB HTTP empty/failed -- CDP pickem fallback" -ForegroundColor Yellow
            $cfbCdpArgs = @(
                "-3.14", ".\scripts\pipeline\step1_pp_cfb_scraper.py",
                "--out", $cfbStep1, "--cdp", $CdpUrl
            )
            $cfbExit = Invoke-TimedCommand -Label "CFB step1 CDP" -FilePath "py" -ArgumentList $cfbCdpArgs -WorkingDirectory $CFBDir -TimeoutSec 240
            [void](Stop-LateFetchIfPpBlocked -AfterLabel "CFB-CDP")
            $cfbFailed = ($cfbExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $cfbStep1) -eq 0)
        }
    }
    if ($cfbFailed) {
        [void](Resolve-Step1MorningFallback -Sport "CFB" -Step1Path $cfbStep1 -MaxRetries $MaxRetries -FetchFailed $true)
        [void](Copy-SiblingDatedStep1 -Sport "CFB" -SportTag "cfb" -FileName "step1_cfb.csv" -Step1Path $cfbStep1)
    }
    elseif ((Get-CsvDataRowCount -CsvPath $cfbStep1) -gt 0) {
        Copy-Step1Mirror -Source $cfbStep1 -MirrorPath (Join-Path $CFBDir "outputs\step1_cfb.csv")
    }
    # Daily CFB board: step1 alone looks like "no CFB" in G100 until step8 exists.
    if ((Get-CsvDataRowCount -CsvPath $cfbStep1) -gt 0) {
        Invoke-CFBStep8RebuildIfNeeded -Step1Path $cfbStep1
    }

    # CFB1H -- separate PrizePicks board (184); was missing from late-fetch entirely.
    Write-Host "[LATE_FETCH] Fetching CFB1H props (league_id=184)..."
    $cfb1hRunOut = Ensure-RunOutDir -SportTag "cfb1h"
    $cfb1hStep1 = Join-Path $cfb1hRunOut "step1_cfb1h.csv"
    $cfb1hArgs = @(
        "-3.14", ".\scripts\pipeline\step1_pp_cfb_scraper.py",
        "--league_id", "184",
        "--out", $cfb1hStep1
    )
    if (Test-LateFetchHttpPrefetched) {
        Write-Host "[LATE_FETCH] CFB1H HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
        $cfb1hExit = Get-LateFetchPrefetchExit -Step1Path $cfb1hStep1
    } else {
        $cfb1hExit = Invoke-TimedCommand -Label "CFB1H step1" -FilePath "py" -ArgumentList $cfb1hArgs -WorkingDirectory $CFBDir -TimeoutSec 150
    }
    if (($cfb1hExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $cfb1hStep1) -eq 0)) {
        Write-Host "[LATE_FETCH] WARNING: CFB1H step1 empty/failed (exit $cfb1hExit)" -ForegroundColor Yellow
    } else {
        Write-Host "[LATE_FETCH] CFB1H step1 rows=$((Get-CsvDataRowCount -CsvPath $cfb1hStep1))" -ForegroundColor DarkGray
        # step1 alone leaves Prop Explorer empty-board -- rebuild through step8 when rows exist.
        $cfb1hStep8 = Join-Path $cfb1hRunOut "step8_cfb1h_direction_clean.xlsx"
        if (-not (Test-Path -LiteralPath $cfb1hStep8)) {
            Write-Host "[LATE_FETCH] CFB1H step1 has rows -- rebuilding through step8..." -ForegroundColor Cyan
            $cfbSeasonYear = (Get-Date).Year
            try {
                $d0 = [datetime]::ParseExact($PipeDate, "yyyy-MM-dd", $null)
                if ($d0.Month -lt 7) { $cfbSeasonYear = $d0.Year - 1 } else { $cfbSeasonYear = $d0.Year }
            } catch {}
            $ok1h = $true
            if ($ok1h) {
                $ok1h = (Invoke-TimedCommand -Label "CFB1H step2" -FilePath "py" -ArgumentList @(
                    "-3.14", ".\scripts\pipeline\step2_normalize.py",
                    "--input", $cfb1hStep1, "--output", (Join-Path $cfb1hRunOut "step2_cfb1h.csv")
                ) -WorkingDirectory $CFBDir -TimeoutSec 300) -eq 0
            }
            if ($ok1h) {
                $ok1h = (Invoke-TimedCommand -Label "CFB1H step3b" -FilePath "py" -ArgumentList @(
                    "-3.14", ".\scripts\pipeline\step3_attach_unit_rankings.py",
                    "--input", (Join-Path $cfb1hRunOut "step2_cfb1h.csv"),
                    "--rankings", "data\reference\cfb_team_unit_rankings.csv",
                    "--season", "$cfbSeasonYear",
                    "--output", (Join-Path $cfb1hRunOut "step3_with_unit_rankings_cfb1h.csv")
                ) -WorkingDirectory $CFBDir -TimeoutSec 300) -eq 0
            }
            if ($ok1h) {
                $ok1h = (Invoke-TimedCommand -Label "CFB1H step4" -FilePath "py" -ArgumentList @(
                    "-3.14", ".\scripts\pipeline\step5a_attach_espn_ids.py",
                    "--input", (Join-Path $cfb1hRunOut "step3_with_unit_rankings_cfb1h.csv"),
                    "--output", (Join-Path $cfb1hRunOut "step3_cfb1h.csv"),
                    "--master", "data/reference/ncaa_football_athletes_master.csv"
                ) -WorkingDirectory $CFBDir -TimeoutSec 300) -eq 0
            }
            if ($ok1h) {
                $ok1h = (Invoke-TimedCommand -Label "CFB1H step5" -FilePath "py" -ArgumentList @(
                    "-3.14", ".\scripts\pipeline\step5b_attach_boxscore_stats.py",
                    "--input", (Join-Path $cfb1hRunOut "step3_cfb1h.csv"),
                    "--output", (Join-Path $cfb1hRunOut "step5b_cfb1h.csv"),
                    "--date", $PipeDate, "--days", "200",
                    "--cache", "data\cache\cfb1h_boxscore_cache.csv",
                    "--workers", "8"
                ) -WorkingDirectory $CFBDir -TimeoutSec 1200) -eq 0
            }
            if ($ok1h) {
                $ok1h = (Invoke-TimedCommand -Label "CFB1H step6" -FilePath "py" -ArgumentList @(
                    "-3.14", ".\scripts\pipeline\step6_rank_props_cfb.py",
                    "--input", (Join-Path $cfb1hRunOut "step5b_cfb1h.csv"),
                    "--output", (Join-Path $cfb1hRunOut "step6_ranked_cfb1h.xlsx"),
                    "--cache", "data\cache\cfb1h_boxscore_cache.csv",
                    "--date", $PipeDate
                ) -WorkingDirectory $CFBDir -TimeoutSec 600) -eq 0
            }
            if ($ok1h) {
                $ok1h = (Invoke-TimedCommand -Label "CFB1H step8" -FilePath "py" -ArgumentList @(
                    "-3.14", ".\scripts\pipeline\step8_add_direction_context_cfb.py",
                    "--input", (Join-Path $cfb1hRunOut "step6_ranked_cfb1h.xlsx"),
                    "--output", $cfb1hStep8,
                    "--date", $PipeDate
                ) -WorkingDirectory $CFBDir -TimeoutSec 600) -eq 0
            }
            if ($ok1h) {
                Write-Host "[LATE_FETCH] CFB1H step8 ready" -ForegroundColor Green
            } else {
                Write-Host "[LATE_FETCH] WARNING: CFB1H step8 rebuild failed" -ForegroundColor Yellow
            }
        }
    }
    } # end CFB refill gate
}

# CBB/WCBB step1+step8 are handled once above (fetch then Invoke-CBBStep8RebuildIfNeeded).
# A second fetch here used to overwrite step1 after step8 and leave tonight's board stale.

if (Test-SportInactive "MLB") {
    Write-Host "[LATE_FETCH] Skipping MLB fetch (inactive in config\active_sports.json)" -ForegroundColor DarkGray
}
else {
    # MLB -- HTTP first, same as the other boards. Chrome on 9222 is not a CDP trigger.
    Write-Host "[LATE_FETCH] Fetching MLB props (append)..." -ForegroundColor Cyan
    $MLBDir = Join-Path $SportsRoot "MLB"
    $mlbRunOut = Ensure-RunOutDir -SportTag "mlb"
    $mlbStep1 = Join-Path $mlbRunOut "step1_mlb_props.csv"
    $env:PROPORACLE_CURL_IMPERSONATE = "chrome131"
    $mlbArgs = @(
        "-3.14", ".\scripts\step1_fetch_prizepicks_mlb.py",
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
    if (Test-LateFetchHttpPrefetched) {
        Write-Host "[LATE_FETCH] MLB HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
        $mlbExit = Get-LateFetchPrefetchExit -Step1Path $mlbStep1
    } else {
        $mlbExit = Invoke-LateFetchHttpThenCdp -Label "MLB step1" -HttpArgs $mlbArgs -WorkingDirectory $MLBDir -HttpTimeoutSec 240 -CdpTimeoutSec 240 -CdpUrl $CdpUrl
    }
    [void](Stop-LateFetchIfPpBlocked -AfterLabel "MLB")
    if ($mlbExit -ne 0) {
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
}

# NHL1P -- 1st-period board (227); after full-game boards.
if (-not $NHLOffSeason) {
    if (-not $NHLDir) { $NHLDir = Join-Path $SportsRoot "NHL" }
    # NHL1P -- 1st-period board (227); keep separate from full-game NHL.
    $nhl1pRunOut = Ensure-RunOutDir -SportTag "nhl1p"
    $nhl1pStep1 = Join-Path $nhl1pRunOut "step1_nhl1p_props.csv"
    if (Test-LateFetchShouldPullSport -SportTag "NHL1P" -Step1Path $nhl1pStep1 -LeagueId "227" -PeriodBoard) {
    Write-Host "[LATE_FETCH] Fetching NHL1P props (league_id=227)..."
    $nhl1pArgs = @(
        "-3.14", ".\scripts\step1_fetch_prizepicks_nhl.py",
        "--league_id", "227",
        "--date", "$PipeDate",
        "--output", $nhl1pStep1
    )
    if (Test-LateFetchHttpPrefetched) {
        Write-Host "[LATE_FETCH] NHL1P HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
        $nhl1pExit = Get-LateFetchPrefetchExit -Step1Path $nhl1pStep1
    } else {
        $nhl1pExit = Invoke-LateFetchHttpThenCdp -Label "NHL1P step1" -HttpArgs $nhl1pArgs -WorkingDirectory $NHLDir -HttpTimeoutSec 150 -CdpTimeoutSec 240 -CdpUrl $CdpUrl
    }
    [void](Stop-LateFetchIfPpBlocked -AfterLabel "NHL1P")
    if (($nhl1pExit -ne 0) -or ((Get-CsvDataRowCount -CsvPath $nhl1pStep1) -eq 0)) {
        Write-Host "[LATE_FETCH] WARNING: NHL1P step1 empty/failed (exit $nhl1pExit)" -ForegroundColor Yellow
    } else {
        Write-Host "[LATE_FETCH] NHL1P step1 rows=$((Get-CsvDataRowCount -CsvPath $nhl1pStep1))" -ForegroundColor DarkGray
    }
    }
}


# Period boards last. A 1H/1Q 403 must not burn NHL / soccer / other full-game boards.
# 1AM leaves NBA1H/NBA1Q for 3:45 and 8AM -- those boards are the most 403-prone.
$lateWin = "$($env:PROPORACLE_SOFT_PULL_WINDOW)".Trim().ToUpperInvariant()
if (-not $lateWin) { $lateWin = "$RunLabel".Trim().ToUpperInvariant() }
$skipNbaPeriodsThisRun = ($lateWin -eq "1AM")
if ($skipNbaPeriodsThisRun) {
    Write-Host "[LATE_FETCH] NBA1H/NBA1Q SKIP -- 1AM leaves period boards for 3:45 and 8AM" -ForegroundColor DarkGray
}
if (-not $NBAOffSeason -and -not $skipNbaPeriodsThisRun) {
    if (-not $NBADir) { $NBADir = Join-Path $SportsRoot "NBA" }
    foreach ($period in @(
        @{ Tag = "nba1h"; LeagueId = "84"; File = "step1_nba1h_props.csv" },
        @{ Tag = "nba1q"; LeagueId = "192"; File = "step1_nba1q_props.csv" }
    )) {
        $periodOut = Ensure-RunOutDir -SportTag $period.Tag
        $periodStep1 = Join-Path $periodOut $period.File
        if (-not (Test-LateFetchShouldPullSport -SportTag $period.Tag -Step1Path $periodStep1 -LeagueId $period.LeagueId -PeriodBoard)) {
            continue
        }
        Write-Host "[LATE_FETCH] Fetching $($period.Tag) props (league_id=$($period.LeagueId))..." -ForegroundColor Cyan
        $periodArgs = @(
            "-3.14", ".\scripts\step1_fetch_prizepicks_api.py",
            "--league_id", $period.LeagueId,
            "--game_mode", "pickem",
            "--per_page", "250",
            "--max_pages", "20",
            "--retries", "$MaxRetries",
            "--sleep", "2.0",
            "--cooldown_seconds", "180",
            "--max_cooldowns", "0",
            "--jitter_seconds", "14.0",
            "--replace",
            "--no-preseason",
            "--date", $PipeDate,
            "--output", $periodStep1
        )
        if (Test-LateFetchHttpPrefetched) {
            Write-Host "[LATE_FETCH] $($period.Tag) HTTP already pulled by sequential manual pass" -ForegroundColor DarkGray
            $periodExit = Get-LateFetchPrefetchExit -Step1Path $periodStep1
        } else {
            $periodExit = Invoke-LateFetchHttpThenCdp -Label "$($period.Tag) step1" -HttpArgs $periodArgs -WorkingDirectory $NBADir -HttpTimeoutSec 300 -CdpTimeoutSec 600 -CdpUrl $CdpUrl
        }
        [void](Stop-LateFetchIfPpBlocked -AfterLabel $period.Tag)
        $periodRows = Get-CsvDataRowCount -CsvPath $periodStep1
        if ($periodExit -ne 0) {
            Write-Host "[LATE_FETCH] $($period.Tag): fetch exit $periodExit (rows=$periodRows) -- continuing" -ForegroundColor Yellow
        } elseif ($periodRows -le 0) {
            Write-Host "[LATE_FETCH] $($period.Tag): no board on $PipeDate (empty is OK)" -ForegroundColor DarkGray
        } else {
            Write-Host "[LATE_FETCH] $($period.Tag): $periodRows props" -ForegroundColor Green
            Copy-Step1Mirror -Source $periodStep1 -MirrorPath (Join-Path $NBADir "data\outputs\$($period.File)")
        }
    }
}

# HTTP pass is done. CDP only the leagues whose HTTP failed, in one short batch.
if ((Get-Command Invoke-PrizePicksDeferredCdpBatch -ErrorAction SilentlyContinue) -and -not (Test-PrizePicksFetchBlockedNow)) {
    Write-Host "[LATE_FETCH] HTTP pass complete -- CDP only sports whose HTTP failed" -ForegroundColor Cyan
    $cdpFilled = @(Invoke-PrizePicksDeferredCdpBatch -CdpUrl $CdpUrl)
    if ($cdpFilled.Count -gt 0) {
        Write-Host ("[LATE_FETCH] CDP filled: " + ($cdpFilled -join ", ")) -ForegroundColor Green
    }
    $env:PROPORACLE_PP_DEFER_CDP = ""
    $CdpReachable = if (Get-Command Test-PrizePicksCdpHttp -ErrorAction SilentlyContinue) {
        Test-PrizePicksCdpHttp -CdpUrl $CdpUrl
    } else { $false }
    $nflStep1After = Join-Path $Root "outputs\$PipeDate\nfl\step1_pp_props_today.csv"
    if ((Get-CsvDataRowCount -CsvPath $nflStep1After) -gt 0) {
        Invoke-NFLStep8RebuildIfNeeded -Step1Path $nflStep1After
    }
    $cbbAfter = Join-Path $Root "outputs\$PipeDate\cbb\step1_cbb.csv"
    $wcbbAfter = Join-Path $Root "outputs\$PipeDate\wcbb\step1_wcbb.csv"
    if (((Get-CsvDataRowCount -CsvPath $cbbAfter) -gt 0) -or ((Get-CsvDataRowCount -CsvPath $wcbbAfter) -gt 0)) {
        Invoke-CBBStep8RebuildIfNeeded -CbbStep1Path $cbbAfter -WcbbStep1Path $wcbbAfter
    }
    $cfbAfter = Join-Path $Root "outputs\$PipeDate\cfb\step1_cfb.csv"
    if ((Get-CsvDataRowCount -CsvPath $cfbAfter) -gt 0) {
        Invoke-CFBStep8RebuildIfNeeded -Step1Path $cfbAfter
    }
} elseif (Get-Command Clear-PrizePicksDeferredCdpQueue -ErrorAction SilentlyContinue) {
    Clear-PrizePicksDeferredCdpQueue
    $env:PROPORACLE_PP_DEFER_CDP = ""
}

$stampPy = Join-Path $Root "scripts\stamp_fetch_window.py"
$logSportPy = Join-Path $Root "scripts\log_sport_rebuild.py"
$rebuildTickets = $true
# Per-sport rebuild: a sport that gained >= 25 new props (or any new prop type) while lines did not
# move runs only that sport's steps 2-8 + Combined. Flag: PROPORACLE_LATE_SPORT_REBUILD (default TENNIS).
$sportRebuildSwitch = @{
    TENNIS = "-TennisOnly"
    CBB    = "-CBBOnly"
    WCBB   = "-CBBOnly"
    CFB    = "-CFBOnly"
    # Overnight posters (1AM): NBA1H / NHL / soccer often appear after 9PM.
    NBA    = "-NBAOnly"
    NHL    = "-NHLOnly"
    SOCCER = "-SoccerOnly"
    NFL    = "-NFLOnly"
    MLB    = "-MLBOnly"
}
$rebuildSportsReq = @()
$pipeScopes = @("")
$rebuildMode = "full"
if (Test-Path -LiteralPath $stampPy) {
    Write-LateFetch "Stamping this window into line_history (even if n_moved=0)..." -Color Cyan
    & py -3.14 $stampPy --date $PipeDate --window $RunLabel --write-stamp --restamp-csvs
    $deltaPath = Join-Path $Root "data\cache\last_line_window.json"
    if (Test-Path -LiteralPath $deltaPath) {
        try {
            $delta = Get-Content -LiteralPath $deltaPath -Raw | ConvertFrom-Json
            Write-LateFetch ("window={0} moved_this={1} from_initial={2} rebuild={3}" -f `
                $delta.window, $delta.n_moved_this_window, $delta.n_moved_from_initial, $delta.rebuild_tickets)
            $ticketsNow = Join-Path $Root "ui_runner\templates\tickets_latest.json"
            if (($delta.rebuild_tickets -eq $false) -and (Test-Path -LiteralPath $ticketsNow)) {
                $rebuildTickets = $false
                $rebuildMode = "none"
                if ($delta.sport_rebuild_triggered) {
                    Write-LateFetch ("new props by sport (triggered={0}, enabled={1}): {2}" -f `
                        (($delta.sport_rebuild_triggered) -join ","), (($delta.sport_rebuild_enabled) -join ","), `
                        (($delta.new_by_sport | ConvertTo-Json -Compress -Depth 4)))
                }
                if ($delta.rebuild_sports) {
                    $rebuildSportsReq = @($delta.rebuild_sports | ForEach-Object { "$_".ToUpper() })
                    $scopes = @($rebuildSportsReq | Where-Object { $sportRebuildSwitch.ContainsKey($_) } | ForEach-Object { $sportRebuildSwitch[$_] })
                    $unsupported = @($rebuildSportsReq | Where-Object { -not $sportRebuildSwitch.ContainsKey($_) })
                    if ($unsupported.Count -gt 0) {
                        Write-LateFetch ("per-sport rebuild not wired for: {0}" -f ($unsupported -join ",")) -Color Yellow
                    }
                    if ($scopes.Count -gt 0) {
                        $rebuildTickets = $true
                        $pipeScopes = $scopes
                        $rebuildMode = "sport"
                        Write-LateFetch ("New props posted - per-sport rebuild: {0}" -f ($rebuildSportsReq -join ",")) -Color Cyan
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
    Write-LateFetch "Lines unchanged vs previous stamp -- skip pipeline + ticket rebuild (timestamps + publish still run)" -Color DarkGray
    # Football may still need step8 when morning STEP C failed at step5.
    $nflStep1Final = Join-Path $Root "outputs\$PipeDate\nfl\step1_pp_props_today.csv"
    $cfbStep1Final = Join-Path $Root "outputs\$PipeDate\cfb\step1_cfb.csv"
    if (-not $NFLOffSeason -and (Get-CsvDataRowCount -CsvPath $nflStep1Final) -gt 0) {
        Invoke-NFLStep8RebuildIfNeeded -Step1Path $nflStep1Final
    }
    if (-not $CFBOffSeason -and (Get-CsvDataRowCount -CsvPath $cfbStep1Final) -gt 0) {
        Invoke-CFBStep8RebuildIfNeeded -Step1Path $cfbStep1Final
    }
    if (-not $CBBOffSeason) {
        $cbbStep1Final = Join-Path $Root "outputs\$PipeDate\cbb\step1_cbb.csv"
        $wcbbStep1Final = Join-Path $Root "outputs\$PipeDate\wcbb\step1_wcbb.csv"
        Invoke-CBBStep8RebuildIfNeeded -CbbStep1Path $cbbStep1Final -WcbbStep1Path $wcbbStep1Final
    }
    # NBA1H/1Q post on their own clock; do not leave step1-only when stamp skipped -NBAOnly.
    Invoke-NBAPeriodStep8RebuildIfNeeded
    $nbaStep1Final = Join-Path $Root "outputs\$PipeDate\nba\step1_pp_props_today.csv"
    $nbaStep8Final = Join-Path $Root "outputs\$PipeDate\nba\step8_nba_direction_clean.xlsx"
    if (-not $NBAOffSeason -and (Get-CsvDataRowCount -CsvPath $nbaStep1Final) -gt 0 -and -not (Test-Path -LiteralPath $nbaStep8Final)) {
        Write-LateFetch "NBA step1 has rows and dated step8 is missing -- rebuilding NBA from disk" -Color Cyan
        & pwsh -NoProfile -File $pipeScript -Date $PipeDate -NBAOnly -SkipFetch -SkipCombined -SkipLivePayoutCapture -SkipPush -SkipDailyGrader
        if ($LASTEXITCODE -ne 0) {
            Write-LateFetch "NBA disk rebuild failed (exit $LASTEXITCODE)" -Color Yellow
        }
    }
}
else {
Write-LateFetch "Ticket rebuild START (lines moved or new props)" -Color Cyan
Write-LateFetch "NBA sequential rebuild first (parallel job skipped steps 2-4 at 10:30)..." -Color Cyan
& pwsh -NoProfile -File $pipeScript -Date $PipeDate -NBAOnly -SkipFetch -SkipCombined -SkipLivePayoutCapture -SkipPush -SkipDailyGrader
if ($LASTEXITCODE -ne 0) {
    Write-LateFetch "NBA sequential failed (exit $LASTEXITCODE)" -Color Red
    exit 1
}
Write-LateFetch ("NBA sequential DONE exit={0}" -f $LASTEXITCODE)
$nbaPubExit = Publish-NbaSlateAfterRebuild -Date $PipeDate
if ($nbaPubExit -ne 0) {
    Write-LateFetch "HIGH: NBA slate publish/verify failed (exit $nbaPubExit) -- board may miss games vs PP" -Color Red
}
foreach ($tag in @("nba1h", "nba1q")) {
    $s1 = Join-Path $Root "outputs\$PipeDate\$tag\step1_${tag}_props.csv"
    $s8 = Join-Path $Root "outputs\$PipeDate\$tag\step8_${tag}_direction_clean.xlsx"
    $n = Get-CsvDataRowCount -CsvPath $s1
    if ($n -gt 0 -and (Test-Path -LiteralPath $s8)) {
        Write-NbaPeriodBuiltRows -Tag $tag -Rows $n
    }
}
$env:PROPORACLE_SKIP_NBA_JOB = "1"
# Sequential -NBAOnly above already ran nba1h and nba1q. The follow-up pipeline
# (full, or a second -NBAOnly) must not rebuild either period board.
$env:PROPORACLE_SKIP_NBA_PERIOD = "1"
Write-LateFetch "Running full pipeline -SkipFetch -SkipNbaPeriod -SkipLivePayoutCapture -TicketGenStarts $middayTicketStarts -Date $PipeDate..." -Color Cyan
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
    & pwsh -NoProfile -File $pipeScript @scopeArgs -SkipFetch -SkipNbaPeriod -SkipLivePayoutCapture -TicketGenStarts $middayTicketStarts -Date $PipeDate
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

# Combined / full pipeline may rewrite slate_latest from a thinner Sports copy --
# force full dated NBA coverage onto the board before G100/publish.
$nbaPubExit2 = Publish-NbaSlateAfterRebuild -Date $PipeDate
if ($nbaPubExit2 -ne 0) {
    Write-Host "[LATE_FETCH] HIGH: post-pipeline NBA slate coverage failed (exit $nbaPubExit2)" -ForegroundColor Red
}

$goblin100 = Join-Path $Root "scripts\build_goblin100_tickets.py"
if (Test-Path -LiteralPath $goblin100) {
    Write-LateFetch "Rebuilding Goblin-100 + patching mixer from this fetch..." -Color Cyan
    $logsDir = Join-Path $Root "logs"
    if (-not (Test-Path -LiteralPath $logsDir)) {
        New-Item -ItemType Directory -Path $logsDir -Force | Out-Null
    }
    $loggedHelper = Join-Path $PSScriptRoot "Invoke-LoggedPwsh.ps1"
    if (-not (Test-Path -LiteralPath $loggedHelper)) { $loggedHelper = Join-Path $Root "scripts\Invoke-LoggedPwsh.ps1" }
    $g100Log = Join-Path $logsDir ("g100_writeweb_late_fetch_{0}_{1:yyyyMMdd_HHmmss}.log" -f $PipeDate, (Get-Date))
    $g100Exit = 1
    try {
        if (Test-Path -LiteralPath $loggedHelper) {
            . $loggedHelper
            $g100Exit = Invoke-G100WriteWebStandalone -ScriptPath $goblin100 -Date $PipeDate -LogPath $g100Log -WorkingDirectory $Root
        }
        else {
            Write-Host "[LATE_FETCH] WARN: Invoke-LoggedPwsh.ps1 missing -- falling back to Tee-Object for --write-web" -ForegroundColor Yellow
            & py -3.14 -u -X utf8 $goblin100 --date $PipeDate --write-web 2>&1 | Tee-Object -FilePath $g100Log
            $g100Exit = $LASTEXITCODE
            Write-Host "write-web exit code: $g100Exit"
        }
        Write-Host "[LATE_FETCH] Goblin-100 dual card exit $g100Exit" -ForegroundColor DarkGray
    } catch {
        Write-Host "[LATE_FETCH] WARN: Goblin-100 rebuild failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
    }
}
}

$livePayScript = Join-Path $Root "scripts\run_live_payout_capture.ps1"
if ($SkipPayout) {
    Write-Host "[LATE_FETCH] SkipPayout -- parent scrapes after live publish while still holding refresh.lock" -ForegroundColor DarkGray
}
elseif (Test-Path -LiteralPath $livePayScript) {
    # New tickets after a line-move rebuild need fresh live_cdp (≥1.5x) or the web
    # filter ships an empty board. Re-scrape all slips on the dual card (Force) so
    # Goblin-100 + mixer get N-correct floors -- UpdateOnly/missing-only is not enough.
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
        Write-Host "[LATE_FETCH] WARN: CDP down -- board stays pending_live until next refresh with Chrome up (or manual run_payout_cdp.ps1)" -ForegroundColor Yellow
        try {
            & pwsh -NoProfile -File $livePayScript -Date $PipeDate -Root $Root -UpdateOnly
            Write-Host "[LATE_FETCH] Payout audit exit $LASTEXITCODE" -ForegroundColor DarkGray
        } catch {
            Write-Host "[LATE_FETCH] WARN: payout audit failed (non-blocking): $($_.Exception.Message)" -ForegroundColor Yellow
        }
    }
} else {
    Write-Host "[LATE_FETCH] WARN: run_live_payout_capture.ps1 missing -- skip payout re-scrape" -ForegroundColor Yellow
}

# Last afternoon window: NBA1H posts late. If the stamp path already rebuilt and
# published, skip a second full -NBAOnly; only rebuild when still missing.
if ((Test-IsLastAfternoonFetch) -and -not $NBAOffSeason) {
    $s1hFinal = Join-Path $Root "outputs\$PipeDate\nba1h\step1_nba1h_props.csv"
    $s8hFinal = Join-Path $Root "outputs\$PipeDate\nba1h\step8_nba1h_direction_clean.xlsx"
    $n1hFinal = Get-CsvDataRowCount -CsvPath $s1hFinal
    if ($n1hFinal -gt 0 -and (-not (Test-Path -LiteralPath $s8hFinal) -or -not (Test-NbaPeriodOnSlate -Tag "nba1h"))) {
        Write-Host "[LATE_FETCH] Last fetch ($RunLabel) -- NBA1H still off board after pull; forcing period rebuild" -ForegroundColor Yellow
        Invoke-NBAPeriodStep8RebuildIfNeeded
    }
    elseif ($n1hFinal -gt 0) {
        Write-Host "[LATE_FETCH] Last fetch ($RunLabel) -- NBA1H on board (step1=$n1hFinal)" -ForegroundColor Green
    }
    else {
        Write-Host "[LATE_FETCH] Last fetch ($RunLabel) -- NBA1H step1 empty (PP board may still be dark)" -ForegroundColor DarkGray
    }
}

Write-LateFetch "Done $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss')" -Color Green
if ($script:CbbBoardStale) {
    Write-LateFetch "FAIL: CBB board stale -- current-date props were not published" -Color Red
    Write-LateFetchRunReport -Note "fail_cbb_board_stale" -ExitCode 1
    exit 1
}
if ($script:Nba1hBoardStale) {
    Write-LateFetch "FAIL: NBA1H missing from board after last fetch -- step1 had rows but step8/slate empty" -Color Red
    Write-LateFetchRunReport -Note "fail_nba1h_board_stale" -ExitCode 1
    exit 1
}
$doneNote = "complete"
if ("$($script:LateFetchAbortedAfter)".Trim()) {
    $doneNote = "aborted_after_$($script:LateFetchAbortedAfter)_rebuilt_disk"
}
Write-LateFetchRunReport -Note $doneNote -ExitCode 0
exit 0
