#requires -Version 7.2
# ============================================================
#  PROP PIPELINE  -  Master Run Script  [MULTI-SPORT]
#
#  Usage:
#    .\regenerate_defense_caches.ps1           # Refresh NBA/WNBA/NHL/Soccer defense CSVs (tier labels) -- run before pipeline if defense logic changed
#    .\run_pipeline.ps1                        # All sports parallel + Combined
#    .\run_pipeline.ps1 -NBAOnly               # NBA only + Combined
#    .\run_pipeline.ps1 -CBBOnly               # CBB only + Combined
#    .\run_pipeline.ps1 -CFBOnly               # College Football only + Combined
#    .\run_pipeline.ps1 -NHLOnly               # NHL only + Combined
#    .\run_pipeline.ps1 -MLBOnly               # MLB only + Combined
#    .\run_pipeline.ps1 -SoccerOnly            # Soccer only + Combined
#    .\run_pipeline.ps1 -TennisOnly           # Tennis (light pipeline) + Combined
#    .\run_pipeline.ps1 -GolfOnly             # PGA Golf (step1-7-8) + Combined
#    .\run_pipeline.ps1 -WNBAOnly              # WNBA only (delegates to scripts\run_wnba_pipeline.ps1)
#    .\run_pipeline.ps1 -WNBAOnly -WNBACdp http://127.0.0.1:9222   # PrizePicks via Chrome CDP (DataDome)
#    pwsh -File scripts\run_day_ahead_unders.ps1   # WNBA today+tomorrow ET step1 + Standard UNDER watchlist
#    pwsh -File scripts\run_daily_day_ahead.ps1    # 9PM initial scrape + live publish for Eastern tomorrow
#  WNBA / combined contract: step1 HTTP API by default (curl_cffi); optional CDP/-UsePlaywright; step8 preserves game_date;
#  scripts\run_wnba_pipeline.ps1 publishes step8 clean to outputs/<date>/ after step8 (before step9).
#  After full-game WNBA, the same runner fetches PrizePicks WNBA1H (193) and WNBA1Q (308).
#  WNBA CDP env (optional): PROPORACLE_PP_CDP or PRIZEPICKS_CDP -- used when -WNBACdp omitted.
#    .\run_pipeline.ps1 -NFLOnly               # NFL only (delegates to scripts\run_nfl_pipeline.ps1) + Combined
#    .\run_pipeline.ps1 -ForceWNBA           # Include WNBA in full parallel run before season start (QA)
#    .\run_pipeline.ps1 -ForceCBB            # Run NCAABB Mens+Women before CBB resume date
#    .\run_pipeline.ps1 -CBBOnly -ForceCBB   # Off-season dry run (boards are empty until tipoff)
#    .\run_pipeline.ps1 -CombinedOnly          # Re-run combined + web tickets (multi-sport /tickets JSON)
#    .\run_pipeline.ps1 -CombinedOnly -WebEvOnly   # Stricter /tickets: positive-EV gate only (+ Tennis bypass)
#    .\run_pipeline.ps1 -CombinedOnly -TicketGenStarts 16 -SkipLivePayoutCapture  # Mid-day fast rebuild
#    After tickets: live PP payout scrape via CDP (scripts\run_live_payout_capture.ps1) unless -SkipLivePayoutCapture
#    .\run_pipeline.ps1 -SkipFetch             # Skip step1 fetch for whatever sport(s) run
#    .\run_pipeline.ps1 -NBAOnly -SkipFetch    # NBA steps 2-8 + Combined
#    .\run_pipeline.ps1 -NHLOnly -SkipFetch    # NHL steps 2-8 + Combined
#    .\run_pipeline.ps1 -SoccerOnly -SkipFetch # Soccer steps 2-8 + Combined
#    .\run_pipeline.ps1 -TennisOnly -SkipFetch # Tennis steps 2-8 + Combined (no step1 fetch)
#    .\run_pipeline.ps1 -TennisOnly -TennisDate 2026-05-14   # Override match day (default: same day as -Date)
#    .\run_pipeline.ps1 -RefreshCache          # Wipe + rebuild ESPN cache before NBA
#    .\run_pipeline.ps1 -CacheAgeDays 7        # Auto-wipe cache if older than N days
#    .\run_pipeline.ps1 -SkipDailyGrader       # Skip run_grader + grade HTML git push after combined
#    .\run_pipeline.ps1                        # All sports + Combined (fetches Underdog + DraftKings + Vegas)
#    .\run_pipeline.ps1 -SkipAltBooks          # PrizePicks-only combined (skip UD/DK; Vegas still fetches)
#    .\run_pipeline.ps1 -SkipVegas             # Skip Odds API player-prop snapshot (saves quota)
#    .\run_pipeline.ps1 -UseAltBooks           # Kept for compatibility; alt books are on by default
#
#  Combined always auto-includes every sport whose step8 output exists on disk.
#  No -Include flags needed -- just run any sport, combined picks it up.
#
#  Prefer .\run_pipeline.ps1 from repo root; this copy under scripts\ is equivalent.
#  After combined + git push, runs scripts\run_grader.ps1 for yesterday's slate, builds
#  ticket_eval HTML for the pipeline date (today) so Grades matches live /tickets, then pushes grade artifacts.
#
# ENTRY POINTS
#   Full daily run  : scripts\run_daily.ps1 [-Date YYYY-MM-DD]
#     STEP C calls  : run_pipeline.ps1 -Date $Today -ForceAll -SkipCombined -SkipPush
#     STEP D calls  : run_pipeline.ps1 -Date $Today -CombinedOnly -DQWarnOnly -SkipLivePayoutCapture
#                     (CDP once in STEP D-payout)
#   Mid-day rebuild : scripts\run_fast_rebuild.ps1 [-CombinedOnly | -MLBOnly | …]
#   Manual rebuild  : .\run_pipeline.ps1 -Date YYYY-MM-DD [-CombinedOnly] [-TicketGenStarts N]
#
# ============================================================
param(
    [string]$Date       = "",
    # Prefer env ODDS_API_KEY; pass -OddsApiKey only for one-off overrides (never commit keys).
    [string]$OddsApiKey = "",
    [switch]$NBAOnly,
    # Daily score passes use these so NBA1H and NBA1Q each get their own clock.
    [switch]$NBA1HOnly,
    [switch]$NBA1QOnly,
    [switch]$CBBOnly,
    [switch]$CFBOnly,
    [switch]$NHLOnly,
    [switch]$MLBOnly,
    # Fast MLB verification mode: run MLB through Step 4 and exit.
    [switch]$MLBVerify,
    [switch]$SoccerOnly,
    [switch]$TennisOnly,
    [switch]$GolfOnly,
    [string]$TennisDate = "",
    [switch]$WNBAOnly,
    [switch]$NFLOnly,
    # Run WNBA in the full parallel block even if pipeline date is before WNBA season start (default off).
    [switch]$ForceWNBA,
    # Run NFL/CFB/CBB before their season resume dates (default off).
    [switch]$ForceNFL,
    [switch]$ForceCFB,
    [switch]$ForceCBB,
    [switch]$CombinedOnly,
    [switch]$SkipFetch,
    [switch]$RefreshCache,
    [switch]$ForceAll,
    [switch]$SkipDailyGrader,
    [switch]$RunPayoutEngine,
    # After combined tickets: CDP scrape MAIN/STRONG power_min_x onto tickets_latest (default on when CDP up).
    [switch]$SkipLivePayoutCapture,
    # Combined ticket candidate search starts (default 64 AM publish; use 8-16 for mid-day rebuilds).
    [int]$TicketGenStarts = 0,
    # Skip Soccer defense refresh network fetch (use cached cache\soccer_defense_summary.csv).
    [switch]$SkipDefenseRefresh,
    # Used by scripts/run_daily.ps1 to execute sport pipelines in STEP C
    # and defer combined generation to STEP D.
    [switch]$SkipCombined,
    # Used by scripts/run_daily.ps1 so git push is only handled once there.
    [switch]$SkipPush,
    [switch]$UseAltBooks,
    [switch]$SkipAltBooks,
    [switch]$SkipVegas,
    [int]$CacheAgeDays = 7,
    # By default /tickets JSON includes MLB/NHL/Soccer slips (not only strict positive-EV + Tennis).
    # Pass -WebEvOnly to restore the stricter web JSON filter.
    [switch]$WebEvOnly,
    # Compatibility flag passed by run_daily combined-only invocation.
    # Intentionally no-op here; ticket quality warnings are handled inside downstream scripts.
    [switch]$DQWarnOnly,
    # Seconds between parallel sport Start-Job launches (reduces PrizePicks stampede). 0 disables.
    # Default: random 180-300s (3-5 min). Override with -FetchStaggerSeconds or env PROPORACLE_FETCH_STAGGER_SEC.
    # Set PROPORACLE_FETCH_STAGGER_SEC=min-max (e.g. 180-300) for a random range, or a single int.
    [int]$FetchStaggerSeconds = -1,
    [switch]$NoFetchStagger,
    # Chrome CDP URL for WNBA step1 (PrizePicks); parallel WNBA job receives this explicitly (env may not propagate).
    [string]$WNBACdp = "",
    # run_daily sets this after sequential -NBAOnly already built nba1h/nba1q (avoids ~9 min duplicate step4).
    # Prefer the switch over env alone -- child pwsh always sees -File args; env can be missed if the
    # skip gate was only local WIP (Dec 9 9PM still double-ran period boards).
    [switch]$SkipNbaPeriod
)

$ErrorActionPreference = "Continue"
$script:CombinedRanThisSession = $false

# Parallel step1 stagger: avoid all sports hitting PrizePicks at once.
# Default 3-5 minutes (was 20s -- too bursty for DataDome when many sports launch).
$script:FetchStaggerMinSec = 180
$script:FetchStaggerMaxSec = 300
if ($NoFetchStagger) {
    $FetchStaggerSeconds = 0
} elseif ($FetchStaggerSeconds -lt 0) {
    $envStagger = "$($env:PROPORACLE_FETCH_STAGGER_SEC)".Trim()
    if ($envStagger -match '^(\d+)\s*-\s*(\d+)$') {
        $script:FetchStaggerMinSec = [Math]::Min([int]$Matches[1], [int]$Matches[2])
        $script:FetchStaggerMaxSec = [Math]::Max([int]$Matches[1], [int]$Matches[2])
        $FetchStaggerSeconds = -2  # sentinel: randomize each Wait-FetchStagger call
    } elseif ($envStagger -match '^\d+$') {
        $FetchStaggerSeconds = [int]$envStagger
    } else {
        $FetchStaggerSeconds = -2  # random 180-300 each gap
    }
}
$script:FetchJobsStarted = 0
# PP fetch slot helpers (single-thread step1; Steps 4-8 overlap the stagger wait).
$script:PpFetchStaggerPs1 = Join-Path $PSScriptRoot "scripts\pp_fetch_stagger.ps1"
if ((Test-Path -LiteralPath $script:PpFetchStaggerPs1) -and -not (Get-Command Get-PropOraclePpFetchStaggerWaitSec -ErrorAction SilentlyContinue)) {
    . $script:PpFetchStaggerPs1
}
function Wait-FetchStagger {
    if ($SkipFetch -or $FetchStaggerSeconds -eq 0) {
        $script:FetchJobsStarted++
        return
    }
    if ($script:FetchJobsStarted -gt 0) {
        $pauseSec = $FetchStaggerSeconds
        if ($FetchStaggerSeconds -lt 0) {
            $lo = [int]$script:FetchStaggerMinSec
            $hi = [int]$script:FetchStaggerMaxSec
            if ($hi -lt $lo) { $hi = $lo }
            $pauseSec = Get-Random -Minimum $lo -Maximum ($hi + 1)
        }
        # Prefer fetch-to-fetch spacing from the slot stamp (last step1 end). While we
        # sleep, the previous sport job continues Steps 4-8 with the PP slot released.
        # refresh.lock stays with the daily/refresh parent -- never released here.
        if (Get-Command Get-PropOraclePpFetchStaggerWaitSec -ErrorAction SilentlyContinue) {
            # Wait until previous step1 has released the slot (no double-fetch).
            $waitedForSlot = 0
            while ((Get-Command Read-PropOraclePpFetchSlot -ErrorAction SilentlyContinue)) {
                $slot = Read-PropOraclePpFetchSlot
                $busy = ($null -ne $slot -and "$($slot.state)".ToLowerInvariant() -eq "fetching")
                if (-not $busy) { break }
                if ($waitedForSlot -ge 3600) {
                    Write-Host "  [fetch-stagger] WARN prior PP slot still busy after 3600s -- continuing" -ForegroundColor Yellow
                    break
                }
                Start-Sleep -Seconds 2
                $waitedForSlot += 2
            }
            if ($waitedForSlot -gt 0) {
                Write-Host "  [fetch-stagger] waited ${waitedForSlot}s for prior sport step1 to finish (slot free; rebuild may still run)" -ForegroundColor DarkCyan
            }
            $remain = [double](Get-PropOraclePpFetchStaggerWaitSec -StaggerSec ([int]$pauseSec))
            $pauseSec = [int][Math]::Ceiling($remain)
        }
        if ($pauseSec -gt 0) {
            Write-Host "  [fetch-stagger] pausing ${pauseSec}s before next sport PP fetch (prior rebuild overlaps this wait)..." -ForegroundColor DarkCyan
            Start-Sleep -Seconds $pauseSec
        } else {
            Write-Host "  [fetch-stagger] stagger already satisfied since last PP fetch end -- launching next sport" -ForegroundColor DarkCyan
        }
    }
    $script:FetchJobsStarted++
}

# Soft-pull allowlists (Apply-SoftPullFetchPlan.ps1 / soft_pull_fetch_plan.py).
# Empty env = unrestricted (manual / full runs unchanged).
function Get-SoftPullSportSet {
    param([string]$EnvName)
    $raw = "$([Environment]::GetEnvironmentVariable($EnvName))".Trim()
    if (-not $raw) { return $null }
    $set = [System.Collections.Generic.HashSet[string]]::new([StringComparer]::OrdinalIgnoreCase)
    foreach ($p in ($raw -split "[,\s]+")) {
        $t = "$p".Trim().ToUpperInvariant()
        if ($t) { [void]$set.Add($t) }
    }
    return $set
}
function Test-SoftPullAllowFetch {
    param([Parameter(Mandatory)][string]$Sport)
    $set = Get-SoftPullSportSet "PROPORACLE_PP_FETCH_SPORTS"
    if ($null -eq $set) { return $true }
    return $set.Contains("$Sport".Trim().ToUpperInvariant())
}
function Test-SoftPullAllowJob {
    param([Parameter(Mandatory)][string]$Sport)
    $pipe = Get-SoftPullSportSet "PROPORACLE_PIPELINE_SPORTS"
    $fetch = Get-SoftPullSportSet "PROPORACLE_PP_FETCH_SPORTS"
    if ($null -eq $pipe -and $null -eq $fetch) { return $true }
    $sp = "$Sport".Trim().ToUpperInvariant()
    if ($null -ne $pipe -and $pipe.Contains($sp)) { return $true }
    if ($null -ne $fetch -and $fetch.Contains($sp)) { return $true }
    return $false
}
function Complete-SoftPullFetchTurn {
    param([Parameter(Mandatory)][string]$Sport)
    if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) {
        Complete-PropOraclePpFetchTurn -Sport $Sport
    }
}
function Get-SoftPullSkipFetch {
    param([Parameter(Mandatory)][string]$Sport)
    if ($SkipFetch) { return $true }
    # Pace → Daily reuse materializes step1 CSV; do not hit PrizePicks again.
    $reused = Get-SoftPullSportSet "PROPORACLE_PACE_REUSED_SPORTS"
    if ($null -ne $reused -and $reused.Contains("$Sport".Trim().ToUpperInvariant())) {
        return $true
    }
    return -not (Test-SoftPullAllowFetch -Sport $Sport)
}

function Test-PropOracleSkipRebuildAfterStep1 {
    param(
        [Parameter(Mandatory)][string]$Sport,
        [Parameter(Mandatory)][string]$Step1Path,
        [string]$Step8Path = "",
        [switch]$Persist
    )
    $gate = Join-Path $Root "utils\board_rebuild_gate.py"
    if (-not (Test-Path -LiteralPath $gate)) { return $false }
    $args = @("-3.14", $gate, "--sport", $Sport, "--date", $Date, "--step1", $Step1Path, "--repo", $Root)
    if ("$Step8Path".Trim()) { $args += @("--step8", $Step8Path) }
    if ($Persist) { $args += "--persist" }
    & py @args | Out-Null
    return ($LASTEXITCODE -eq 0)
}

if (-not $OddsApiKey) {
    $OddsApiKey = [string]$env:ODDS_API_KEY
}

$WNBACdp = ""
Write-Host "  [WNBA] Board fetch stays HTTP -- Chrome stays closed" -ForegroundColor DarkGray

# -- Date ---------------------------------------------------------------------
if (-not $Date) {
    $Date = Get-Date -Format "yyyy-MM-dd"
    Write-Host "  [Date] No date specified, using today: $Date" -ForegroundColor DarkGray
} else {
    if ($Date -match "^\d{4}-\d{2}-\d{2}$|^\d{1,2}/\d{1,2}/\d{4}$|^\d{1,2}-\d{1,2}-\d{4}$") {
        Write-Host "  [Date] Using specified date: $Date" -ForegroundColor Cyan
    } else {
        Write-Host "  [Date] ERROR: Invalid date format '$Date'. Use: 2026-03-12" -ForegroundColor Red
        exit 1
    }
}

function Get-NbaStatsSeason {
    param([string]$AsOf = $Date)
    $y = 0; $m = 0
    try {
        $dt = [datetime]::ParseExact($AsOf, 'yyyy-MM-dd', [System.Globalization.CultureInfo]::InvariantCulture)
        $y = $dt.Year
        $m = $dt.Month
    } catch {
        $y = (Get-Date).Year
        $m = (Get-Date).Month
    }
    $start = if ($m -ge 10) { $y } else { $y - 1 }
    return ('{0}-{1:d2}' -f $start, (($start + 1) % 100))
}
$NbaStatsSeason = Get-NbaStatsSeason -AsOf $Date
Write-Host "  [NBA] stats.nba.com season $NbaStatsSeason (from $Date)" -ForegroundColor DarkGray

# Tennis: early-AM board (~4:00-5:30 ET) → same Eastern calendar day as -Date.
# 3AM light fetch + 7AM full daily both use today's board (refresh at 7AM).
# Override with -TennisDate when needed.
function Get-PropOracleEasternTodayYmd {
    try {
        return [System.TimeZoneInfo]::ConvertTimeBySystemTimeZoneId(
            (Get-Date), 'Eastern Standard Time'
        ).ToString('yyyy-MM-dd')
    } catch {
        return (Get-Date).ToString('yyyy-MM-dd')
    }
}
$EasternToday = Get-PropOracleEasternTodayYmd
if (-not $TennisDate) {
    try {
        $bundleDt = [datetime]::ParseExact($Date, 'yyyy-MM-dd', [System.Globalization.CultureInfo]::InvariantCulture)
        $TennisDate = $bundleDt.ToString('yyyy-MM-dd')
        Write-Host "  [Tennis] TennisDate = same day as -Date ($TennisDate)  (ET today=$EasternToday)" -ForegroundColor DarkGray
    } catch {
        $TennisDate = $EasternToday
        Write-Host "  [Tennis] TennisDate = Eastern today fallback ($TennisDate)  (bundle Date=$Date)" -ForegroundColor DarkGray
    }
} else {
    Write-Host "  [Tennis] Using specified TennisDate: $TennisDate" -ForegroundColor Cyan
}

function Get-PropOracleEasternTomorrowYmd {
    $today = Get-PropOracleEasternTodayYmd
    try {
        return ([datetime]::ParseExact($today, 'yyyy-MM-dd', [System.Globalization.CultureInfo]::InvariantCulture)).AddDays(1).ToString('yyyy-MM-dd')
    } catch {
        return (Get-Date).AddDays(1).ToString('yyyy-MM-dd')
    }
}
$EasternTomorrow = Get-PropOracleEasternTomorrowYmd
$DatePlusOne = ""
try {
    $DatePlusOne = ([datetime]::ParseExact($Date, 'yyyy-MM-dd', [System.Globalization.CultureInfo]::InvariantCulture)).AddDays(1).ToString('yyyy-MM-dd')
} catch {
    $DatePlusOne = $EasternTomorrow
}
# 9PM day-ahead passes -Date=tomorrow, which equals EasternTomorrow. Combined still
# needs the *next* ET day as the extra WNBA/MLB window (not the same day twice).
$WnbaMlbExtraDate = $EasternTomorrow
if ($Date -ge $EasternTomorrow) {
    $WnbaMlbExtraDate = $DatePlusOne
}
Write-Host "  [DayAhead] WNBA/MLB extra match day (Combined --wnba-date/--mlb-date): $WnbaMlbExtraDate" -ForegroundColor DarkGray
# Day-ahead (Date != Eastern today) must not clobber undated Sports/*/outputs step8
# files the 3AM grader falls back to for yesterday.
$script:MirrorUndatedSportStep8 = ($Date -eq $EasternToday)

if ($MLBVerify -and -not $MLBOnly) {
    Write-Host "  [MLBVerify] Enabling -MLBOnly automatically." -ForegroundColor DarkGray
    $MLBOnly = $true
}

# MLB step4 ESPN/cache season: use slate calendar year (2026 slates must not pass --season 2025).
try {
    $MLBSeasonYear = ([datetime]::ParseExact($Date, "yyyy-MM-dd", [System.Globalization.CultureInfo]::InvariantCulture)).Year
    $CFBSeasonYear = $MLBSeasonYear
} catch {
    $MLBSeasonYear = (Get-Date).Year
    $CFBSeasonYear = $MLBSeasonYear
}
# Week 0 / early Sept: keep 2025 unit ranks until 2026 games exist.
if ($Date -lt "2026-09-15") { $CFBSeasonYear = 2025 }

$StartTime = Get-Date

# -- Paths --------------------------------------------------------------------
# Script may live at repo root or under scripts\; jobs also need a stable $Root for absolute step8 paths.
$Root = $PSScriptRoot
. (Join-Path $Root "scripts\Test-PrizePicksCooldown.ps1")
$ppCooldown = Get-PrizePicksCooldown -Root $Root
if ($ppCooldown.Active) {
    Write-Host $ppCooldown.Message -ForegroundColor Yellow
    $SkipFetch = $true
    $SkipLivePayoutCapture = $true
    $env:PROPORACLE_SKIP_LIVE_PAYOUT = "1"
    $env:PROPORACLE_PP_COOLDOWN_ACTIVE = "1"
}
if ("$($env:PROPORACLE_COOLDOWN_PROBE)".Trim() -eq "1") {
    Write-Host ("cooldown_probe script=run_pipeline active={0} skip_fetch={1} skip_payout={2} message={3}" -f $ppCooldown.Active, [bool]$SkipFetch, [bool]$SkipLivePayoutCapture, $ppCooldown.Message)
    exit 0
}
if ((Split-Path -Leaf $Root) -eq "scripts") {
    $Root = Split-Path -Parent $Root
}
$env:PROPORACLE_REPO = $Root
if (-not "$($env:PROPORACLE_RUN_ID)".Trim()) {
    $env:PROPORACLE_RUN_ID = (Get-Date).ToString("yyyyMMdd-HHmmss")
}
# All sport trees live under <repo>\Sports\ (not repo root).
. (Join-Path $Root "scripts\prizepicks_step1_cascade.ps1")
if (-not "$OddsApiKey".Trim()) {
    $envFile = Join-Path $Root ".env"
    if (Test-Path -LiteralPath $envFile) {
        Get-Content -LiteralPath $envFile | ForEach-Object {
            if ($_ -match '^\s*ODDS_API_KEY=(.*)$' -and -not "$OddsApiKey".Trim()) {
                $OddsApiKey = $Matches[1].Trim().Trim('"').Trim("'")
            }
        }
    }
}
$SportsRoot = Join-Path $Root "Sports"
$NBADir    = Join-Path $SportsRoot "NBA"
$CBBDir    = Join-Path $SportsRoot "CBB"
$CFBDir    = Join-Path $SportsRoot "CFB"
$NHLDir    = Join-Path $SportsRoot "NHL"
$MLBDir    = Join-Path $SportsRoot "MLB"
$SoccerDir = Join-Path $SportsRoot "Soccer"
$TennisDir = Join-Path $SportsRoot "Tennis"
$GolfDir   = Join-Path $SportsRoot "Golf"
$WNBADir   = Join-Path $SportsRoot "WNBA"
$NFLDir    = Join-Path $SportsRoot "NFL"
# WNBA regular season: include in full parallel runs on/after this date (ISO yyyy-MM-dd).
# 2026 opener starts May 1, so keep WNBA active for same-day fresh slates.
$WNBA_SEASON_START = "2026-05-01"
# After finals / board teardown -- keep in sync with run_nba_late_fetch (MM-DD > 11-05).
$WNBA_SEASON_END = "2026-11-06"
if ($env:WNBA_SEASON_END) { $WNBA_SEASON_END = $env:WNBA_SEASON_END.Trim() }
elseif ($env:PROPORACLE_WNBA_SEASON_END) { $WNBA_SEASON_END = $env:PROPORACLE_WNBA_SEASON_END.Trim() }
# WNBA All-Star mid-season pause: skip [PAUSE_START, RESUME). Resume on/after RESUME.
# Override: $env:WNBA_RESUME_DATE / $env:WNBA_PAUSE_START (or PROPORACLE_WNBA_*).
$WNBA_SEASON_RESUME = "2026-07-28"
if ($env:WNBA_RESUME_DATE) { $WNBA_SEASON_RESUME = $env:WNBA_RESUME_DATE.Trim() }
elseif ($env:PROPORACLE_WNBA_RESUME) { $WNBA_SEASON_RESUME = $env:PROPORACLE_WNBA_RESUME.Trim() }
$WNBA_ALLSTAR_PAUSE_START = "2026-07-19"
if ($env:WNBA_PAUSE_START) { $WNBA_ALLSTAR_PAUSE_START = $env:WNBA_PAUSE_START.Trim() }
elseif ($env:PROPORACLE_WNBA_PAUSE_START) { $WNBA_ALLSTAR_PAUSE_START = $env:PROPORACLE_WNBA_PAUSE_START.Trim() }
# Off before opener, after season end, or during All-Star pause. -ForceWNBA still runs.
$WNBAOffSeason = (
    ($Date -lt $WNBA_SEASON_START) -or
    ($Date -ge $WNBA_SEASON_END) -or
    (($Date -ge $WNBA_ALLSTAR_PAUSE_START) -and ($Date -lt $WNBA_SEASON_RESUME))
)

# NBA off-season: pause NBA / NBA1H / NBA1Q until this date (summer ops).
$NBA_SEASON_RESUME = "2026-10-01"
# Use pipeline -Date (not wall clock) so a night-ahead run still fetches on resume day.
$NBAOffSeason = (-not $ForceAll.IsPresent) -and ($Date -lt $NBA_SEASON_RESUME)

# NHL off-season: pause until September (next season prep).
$NHL_SEASON_RESUME = "2026-09-01"
$NHLOffSeason = (-not $ForceAll.IsPresent) -and ($Date -lt $NHL_SEASON_RESUME)

# NFL: skip until preseason week 1 (not the calendar month of August).
# Override: $env:PROPORACLE_NFL_RESUME / -ForceNFL / -ForceAll
$NFL_SEASON_RESUME = "2026-08-13"
if ($env:PROPORACLE_NFL_RESUME) { $NFL_SEASON_RESUME = $env:PROPORACLE_NFL_RESUME.Trim() }
# CFB: skip until Week 0 boards post (PP had 8/29 games live by 8/18). Override: $env:PROPORACLE_CFB_RESUME / -ForceCFB / -ForceAll
$CFB_SEASON_RESUME = "2026-08-18"
if ($env:PROPORACLE_CFB_RESUME) { $CFB_SEASON_RESUME = $env:PROPORACLE_CFB_RESUME.Trim() }
function Test-FootballOffSeason {
    param([string]$PipelineDate, [string]$ResumeYmd, [switch]$Force)
    if ($Force) { return $false }
    if ($PipelineDate -lt $ResumeYmd) { return $true }
    try {
        $d = [datetime]::ParseExact($PipelineDate, "yyyy-MM-dd", [System.Globalization.CultureInfo]::InvariantCulture)
        # After bowls / Super Bowl window, stay paused until the next resume date.
        return ($d.Month -ge 3 -and $d.Month -le 7)
    } catch {
        return $true
    }
}
$NFLOffSeason = Test-FootballOffSeason -PipelineDate $Date -ResumeYmd $NFL_SEASON_RESUME -Force:($ForceNFL.IsPresent -or $ForceAll.IsPresent)
$CFBOffSeason = Test-FootballOffSeason -PipelineDate $Date -ResumeYmd $CFB_SEASON_RESUME -Force:($ForceCFB.IsPresent -or $ForceAll.IsPresent)

# CBB / WCBB: 2025-26 ended after the 2026 titles (WCBB Apr 5, CBB Apr 6).
# Early DI / exhibition resume: 2026-10-20. Override: $env:PROPORACLE_CBB_RESUME / -ForceCBB / -ForceAll
$CBB_SEASON_END = "2026-04-07"
$CBB_SEASON_RESUME = "2026-10-20"
if ($env:PROPORACLE_CBB_RESUME) { $CBB_SEASON_RESUME = $env:PROPORACLE_CBB_RESUME.Trim() }
function Test-CbbOffSeason {
    param([string]$PipelineDate, [string]$EndYmd, [string]$ResumeYmd, [switch]$Force)
    if ($Force) { return $false }
    # In previous season (before title window end) → active.
    if ($PipelineDate -lt $EndYmd) { return $false }
    # On/after resume (early tip / exhibition) → active.
    if ($PipelineDate -ge $ResumeYmd) { return $false }
    # Between end and resume → off-season.
    return $true
}
$CBBOffSeason = Test-CbbOffSeason -PipelineDate $Date -EndYmd $CBB_SEASON_END -ResumeYmd $CBB_SEASON_RESUME -Force:($ForceCBB.IsPresent -or $ForceAll.IsPresent)

# The dates above are one-season fallbacks; config/active_sports.json (ESPN calendar sync) wins.
. (Join-Path $Root "scripts\_active_sports.ps1")
Read-ActiveSportsConfig -RepoRoot $Root
if (Test-ActiveSportsConfigLoaded) {
    $WNBAOffSeason = (-not (Test-SportOn "WNBA")) -or (($Date -ge $WNBA_ALLSTAR_PAUSE_START) -and ($Date -lt $WNBA_SEASON_RESUME))
    $NBAOffSeason = (-not $ForceAll.IsPresent) -and (-not (Test-SportOn "NBA"))
    $NHLOffSeason = (-not $ForceAll.IsPresent) -and (-not (Test-SportOn "NHL"))
    $NFLOffSeason = (-not ($ForceNFL.IsPresent -or $ForceAll.IsPresent)) -and (-not (Test-SportOn "NFL"))
    $CFBOffSeason = (-not ($ForceCFB.IsPresent -or $ForceAll.IsPresent)) -and (-not (Test-SportOn "CFB"))
    $CBBOffSeason = (-not ($ForceCBB.IsPresent -or $ForceAll.IsPresent)) -and (-not (Test-SportOn "CBB"))
}
$OutDir    = Join-Path $Root "outputs\$Date"
$NBARunOutDir = Join-Path $OutDir "nba"
$NBA1HRunOutDir = Join-Path $OutDir "nba1h"
$NBA1QRunOutDir = Join-Path $OutDir "nba1q"
$NHLRunOutDir = Join-Path $OutDir "nhl"
$SoccerRunOutDir = Join-Path $OutDir "soccer"
$TennisRunOutDir = Join-Path $OutDir "tennis"
$GolfRunOutDir = Join-Path $OutDir "golf"
$EuroGolfRunOutDir = Join-Path $OutDir "eurogolf"
$MLBRunOutDir = Join-Path $OutDir "mlb"
$NFLRunOutDir = Join-Path $OutDir "nfl"
$CBBRunOutDir = Join-Path $OutDir "cbb"
$WCBBRunOutDir = Join-Path $OutDir "wcbb"
$CFBRunOutDir = Join-Path $OutDir "cfb"
$CFB1HRunOutDir = Join-Path $OutDir "cfb1h"
$NHL1PRunOutDir = Join-Path $OutDir "nhl1p"
$CanonicalOutDir = Join-Path $OutDir "canonical"
$CanonicalPlatformUiDir = Join-Path $CanonicalOutDir "platform_ui"
$CanonicalMobileAppDir = Join-Path $CanonicalOutDir "mobile_app"
$WebOutDir = Join-Path $Root "ui_runner\templates"
$UiDataDir = Join-Path $Root "ui_runner\data"
$UiDataBackupsDir = Join-Path $UiDataDir "backups"
$MobileWwwDir = Join-Path $Root "mobile\www"

if (-not (Test-Path $OutDir)) { New-Item -ItemType Directory -Force -Path $OutDir | Out-Null }
if (-not (Test-Path $NBARunOutDir)) { New-Item -ItemType Directory -Force -Path $NBARunOutDir | Out-Null }
if (-not (Test-Path $NBA1HRunOutDir)) { New-Item -ItemType Directory -Force -Path $NBA1HRunOutDir | Out-Null }
if (-not (Test-Path $NBA1QRunOutDir)) { New-Item -ItemType Directory -Force -Path $NBA1QRunOutDir | Out-Null }
if (-not (Test-Path $NHLRunOutDir)) { New-Item -ItemType Directory -Force -Path $NHLRunOutDir | Out-Null }
if (-not (Test-Path $SoccerRunOutDir)) { New-Item -ItemType Directory -Force -Path $SoccerRunOutDir | Out-Null }
if (-not (Test-Path $TennisRunOutDir)) { New-Item -ItemType Directory -Force -Path $TennisRunOutDir | Out-Null }
if (-not (Test-Path $GolfRunOutDir)) { New-Item -ItemType Directory -Force -Path $GolfRunOutDir | Out-Null }
if (-not (Test-Path $EuroGolfRunOutDir)) { New-Item -ItemType Directory -Force -Path $EuroGolfRunOutDir | Out-Null }
if (-not (Test-Path $MLBRunOutDir)) { New-Item -ItemType Directory -Force -Path $MLBRunOutDir | Out-Null }
if (-not (Test-Path $NFLRunOutDir)) { New-Item -ItemType Directory -Force -Path $NFLRunOutDir | Out-Null }
if (-not (Test-Path $CBBRunOutDir)) { New-Item -ItemType Directory -Force -Path $CBBRunOutDir | Out-Null }
if (-not (Test-Path $WCBBRunOutDir)) { New-Item -ItemType Directory -Force -Path $WCBBRunOutDir | Out-Null }
if (-not (Test-Path $CFBRunOutDir)) { New-Item -ItemType Directory -Force -Path $CFBRunOutDir | Out-Null }
if (-not (Test-Path $CFB1HRunOutDir)) { New-Item -ItemType Directory -Force -Path $CFB1HRunOutDir | Out-Null }
if (-not (Test-Path $NHL1PRunOutDir)) { New-Item -ItemType Directory -Force -Path $NHL1PRunOutDir | Out-Null }
if (-not (Test-Path $CanonicalOutDir)) { New-Item -ItemType Directory -Force -Path $CanonicalOutDir | Out-Null }
if (-not (Test-Path $CanonicalPlatformUiDir)) { New-Item -ItemType Directory -Force -Path $CanonicalPlatformUiDir | Out-Null }
if (-not (Test-Path $UiDataDir)) { New-Item -ItemType Directory -Force -Path $UiDataDir | Out-Null }
if (-not (Test-Path $UiDataBackupsDir)) { New-Item -ItemType Directory -Force -Path $UiDataBackupsDir | Out-Null }
if (-not (Test-Path $CanonicalMobileAppDir)) { New-Item -ItemType Directory -Force -Path $CanonicalMobileAppDir | Out-Null }

# -- Encoding -----------------------------------------------------------------
$env:PYTHONUTF8       = "1"
$env:PYTHONIOENCODING = "utf-8"
if (-not "$($env:PROPORACLE_CURL_IMPERSONATE)".Trim()) {
    $env:PROPORACLE_CURL_IMPERSONATE = "chrome131"
}
[Console]::OutputEncoding = [System.Text.Encoding]::UTF8
try { chcp 65001 | Out-Null } catch { }

# -- Activate venv ------------------------------------------------------------
if (Test-Path (Join-Path $Root ".venv\Scripts\Activate.ps1")) {
    & (Join-Path $Root ".venv\Scripts\Activate.ps1")
}

$__graderPs1 = Join-Path $Root "scripts\run_post_pipeline_grader.ps1"
if (Test-Path $__graderPs1) {
    . $__graderPs1
} else {
    function Run-PostPipelineGrader {
        Write-Host "[PostGrader] run_post_pipeline_grader.ps1 missing -- skip" -ForegroundColor Yellow
    }
}

Write-Host ""
Write-Host "======================================================" -ForegroundColor Cyan
Write-Host "  PROP PIPELINE  -- $Date -- $(Get-Date -Format 'HH:mm:ss')" -ForegroundColor Cyan
Write-Host "======================================================" -ForegroundColor Cyan
if ($ForceAll) { Write-Host "  [flags] ForceAll -- off-season sports will run" -ForegroundColor DarkGray }
if ($SkipCombined) { Write-Host "  [flags] SkipCombined -- sport pipelines only (STEP D / CombinedOnly builds tickets)" -ForegroundColor DarkGray }
if ($SkipFetch) { Write-Host "  [flags] SkipFetch -- reuse existing step1 files" -ForegroundColor DarkGray }
Write-Host ""

# -- Helper: auto-wipe ESPN cache if stale ------------------------------------
function Check-AutoRefreshCache {
    $cacheFile = Join-Path $NBADir "nba_espn_boxscore_cache.csv"
    if (Test-Path $cacheFile) {
        $age = (Get-Date) - (Get-Item $cacheFile).LastWriteTime
        if ($age.TotalDays -gt $CacheAgeDays) {
            Write-Host "  [Cache] ESPN cache is $([math]::Round($age.TotalDays,1)) days old (threshold: $CacheAgeDays). Auto-wiping..." -ForegroundColor Yellow
            Remove-Item (Join-Path $NBADir "nba_espn_boxscore_cache.csv") -Force -ErrorAction SilentlyContinue
            Remove-Item (Join-Path $NBADir "nba_to_espn_id_map.csv")      -Force -ErrorAction SilentlyContinue
            Write-Host "  [Cache] Wiped. Will rebuild fresh." -ForegroundColor Green
        } else {
            Write-Host "  [Cache] ESPN cache is $([math]::Round($age.TotalDays,1)) days old -- keeping." -ForegroundColor DarkGray
        }
    }
}

# -- Helper: weekly NFL/CFB rankings refresh (in-season only) -----------------
function Invoke-RankingsRefresh {
    param(
        [ValidateSet("nfl", "cfb")]
        [string]$Sport,
        [string]$PipelineDate = $Date,
        [int]$CfbSeason = 0
    )
    try {
        $d = [datetime]::ParseExact($PipelineDate, "yyyy-MM-dd", [System.Globalization.CultureInfo]::InvariantCulture)
        $month = $d.Month
    } catch {
        $month = (Get-Date).Month
    }
    # NFLP preseason is live in August; CFB Week 0 is also August.
    $inSeason = ($month -ge 8 -or $month -le 1)
    if (-not $inSeason) {
        $tag = $Sport.ToUpper()
        Write-Host "  [$tag] off-season, skipping rankings refresh" -ForegroundColor DarkGray
        return $true
    }
    $refreshArgs = "--sport $Sport"
    if ($Sport -eq "cfb" -and $CfbSeason -gt 0) { $refreshArgs += " --season $CfbSeason" }
    return Run-Step "Refresh $($Sport.ToUpper()) Rankings" $Root ".\scripts\refresh_rankings.py" $refreshArgs
}

# -- Helper: run one step synchronously ---------------------------------------
function Run-Step {
    param(
        [string]$Label,
        [string]$Dir,
        [string]$Script,
        [string]$Arguments = "",
        [int]$TimeoutSeconds = 0
    )
    Write-Host "  --> $Label" -ForegroundColor Yellow
    Push-Location $Dir
    try {
        # Child Python inherits these; avoids UnicodeEncodeError on emoji logs (e.g. MLB step1) if the shell was cold-started without UTF-8.
        $env:PYTHONUTF8       = "1"
        $env:PYTHONIOENCODING = "utf-8"
        $argArray = @(ConvertTo-PyArgArray $Arguments)
        $cmdDisplay = if ($argArray.Count -gt 0) { "py -3.14 $Script $($argArray -join ' ')" } else { "py -3.14 $Script" }
        Write-Host "        CMD: $cmdDisplay" -ForegroundColor DarkGray
        if ($TimeoutSeconds -gt 0) {
            Write-Host "        Timeout: ${TimeoutSeconds}s" -ForegroundColor DarkGray
            $job = Start-Job -ScriptBlock {
                param($Payload)
                Set-Location $Payload.Dir
                $env:PYTHONUTF8       = "1"
                $env:PYTHONIOENCODING = "utf-8"
                $pyArgs = @($Payload.Args)
                if ($pyArgs.Count -gt 0) {
                    $output = & py -3.14 $Payload.Script @pyArgs 2>&1
                } else {
                    $output = & py -3.14 $Payload.Script 2>&1
                }
                [pscustomobject]@{
                    Output = $output
                    Exit   = $LASTEXITCODE
                }
            } -ArgumentList @{ Script = $Script; Args = $argArray; Dir = (Get-Location).Path }
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            $completed = Wait-Job -Job $job -Timeout $TimeoutSeconds
            $__stepSw.Stop()
            if (-not $completed) {
                try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode 124 } catch {}
                Stop-Job -Job $job -ErrorAction SilentlyContinue
                Remove-Job -Job $job -Force -ErrorAction SilentlyContinue
                Write-Host "      FAILED (timeout after ${TimeoutSeconds}s)" -ForegroundColor Red
                return $false
            }
            $result = Receive-Job -Job $job
            Remove-Job -Job $job -Force -ErrorAction SilentlyContinue
            $output = @($result.Output)
            $exit   = [int]$result.Exit
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
        } else {
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            if ($argArray.Count -gt 0) {
                $output = & py -3.14 $Script @argArray 2>&1
            } else {
                $output = & py -3.14 $Script 2>&1
            }
            $exit   = $LASTEXITCODE
            $__stepSw.Stop()
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
        }
        foreach ($line in $output) { Write-Host "        $line" -ForegroundColor DarkGray }
        if ($exit -ne 0) {
            # Known false-alarm case: combined_slate_tickets.py can return non-zero when
            # optional WCBB loading fails, even after writing workbook + web JSON outputs.
            if ($Label -eq "Combined Slate + Tickets") {
                $joined = ($output | ForEach-Object { "$_" }) -join "`n"
                $wcbbOptionalLoadWarn = $joined -match "Could not load WCBB file"
                $wroteWorkbook = $joined -match "\[OK\]\s+Saved ->"
                $wroteWebJson = $joined -match "\[OK\]\s+Web JSON\s+->"
                if ($wcbbOptionalLoadWarn -and $wroteWorkbook -and $wroteWebJson) {
                    Write-Host "      WARN (exit $exit): treating as success (optional WCBB load failed, artifacts written)" -ForegroundColor Yellow
                    return $true
                }
            }
            Write-Host "      FAILED (exit $exit)" -ForegroundColor Red
            return $false
        }
        Write-Host "      OK" -ForegroundColor Green; return $true
    } catch {
        Write-Host "      EXCEPTION: $_" -ForegroundColor Red; return $false
    } finally {
        Pop-Location
    }
}

# Rebuild mobile/www from ui_runner/templates (slate + tickets JSON, pipeline_status, etc.).
# Called from Run-Combined after every successful combined_slate_tickets.py -- all entry points
# (-CombinedOnly, *Only + combined, full parallel) funnel through Run-Combined.
function Invoke-PropOracleMobileBundle {
    return (Run-Step "Generate mobile bundle" $Root ".\scripts\generate_mobile_bundle.py" "")
}

function Invoke-NBAStep1Fetch {
    param(
        [string]$WorkDir,
        [string]$PipelineDate,
        [string]$OutputPath
    )
    Write-Host "  --> NBA Step 1 - Fetch PrizePicks (emergency / recovery)" -ForegroundColor Yellow
    Push-Location $WorkDir
    try {
        $env:PYTHONUTF8 = "1"
        $env:PYTHONIOENCODING = "utf-8"
        $outDir = Split-Path -Parent $OutputPath
        if ($outDir -and -not (Test-Path -LiteralPath $outDir)) {
            New-Item -ItemType Directory -Force -Path $outDir | Out-Null
        }
        $output = & py -3.14 ".\scripts\step1_fetch_prizepicks_api.py" `
            --league_id 7 --no-preseason --game_mode pickem --per_page 250 --max_pages 20 `
            --retries 2 --replace --date $PipelineDate `
            --output $OutputPath 2>&1
        $exit = $LASTEXITCODE
        foreach ($line in $output) { Write-Host "        $line" -ForegroundColor DarkGray }
        if ($exit -ne 0) { Write-Host "      FAILED (exit $exit)" -ForegroundColor Red; return $false }
        Write-Host "      OK" -ForegroundColor Green
        return $true
    } catch {
        Write-Host "      EXCEPTION: $_" -ForegroundColor Red
        return $false
    } finally {
        Pop-Location
    }
}

function Get-MlbStep1HttpArgList {
    param(
        [string]$PipelineDate,
        [string]$OutputPath,
        [switch]$Append,
        [switch]$AllowNearestFuture,
        [switch]$FailFast403
    )
    $null = $FailFast403
    $list = @(
        "--date", $PipelineDate,
        "--output", $OutputPath,
        "--per-page", "250",
        "--max-pages", "40",
        "--fail-fast",
        "--api-retries", "2",
        "--api-session-waves", "1"
    )
    if ($Append) { $list += "--append" }
    if ($AllowNearestFuture) { $list += "--allow-nearest-future" }
    $list += "--include-tomorrow"
    return $list
}

function Test-MlbCdpReachable {
    param([string]$CdpUrl = "")
    if (-not $CdpUrl) {
        $CdpUrl = if ($env:PROPORACLE_MLB_CDP_URL) { "$($env:PROPORACLE_MLB_CDP_URL)".Trim() } else { "http://127.0.0.1:9222" }
    }
    try {
        $probe = Invoke-RestMethod -Uri "$CdpUrl/json/version" -TimeoutSec 2 -ErrorAction Stop
        return [bool]$probe
    } catch {
        return $false
    }
}

function Invoke-MLBStep1Fetch {
    param(
        [string]$WorkDir,
        [string]$PipelineDate,
        [string]$OutputPath = "step1_mlb_props.csv"
    )
    Write-Host "  --> MLB Step 1 - Fetch PrizePicks (HTTP)" -ForegroundColor Yellow
    Push-Location $WorkDir
    try {
        $env:PYTHONUTF8       = "1"
        $env:PYTHONIOENCODING = "utf-8"
        $env:PROPORACLE_CURL_IMPERSONATE = "chrome131"   # match WNBA -- chrome120 hits DataDome 403

        Write-Host "      [MLB] HTTP only -- Chrome stays closed" -ForegroundColor DarkCyan
        $httpArgs = Get-MlbStep1HttpArgList -PipelineDate $PipelineDate -OutputPath $OutputPath
        $cmdHttpDisplay = "py -3.14 -u .\scripts\step1_fetch_prizepicks_mlb.py $($httpArgs -join ' ')"
        Write-Host "        CMD: $cmdHttpDisplay" -ForegroundColor DarkGray
        $output = & py -3.14 -u ".\scripts\step1_fetch_prizepicks_mlb.py" @httpArgs 2>&1
        $exit = $LASTEXITCODE
        foreach ($line in $output) { Write-Host "        $line" -ForegroundColor DarkGray }
        if ($exit -eq 0) {
            $httpHealth = Get-MLBStep1DateHealth -CsvPath $OutputPath -TargetDate $PipelineDate
            if ($httpHealth.ok) {
                Write-Host "      OK (HTTP)" -ForegroundColor Green
                return $true
            }
            if ($httpHealth.reason -in @("empty_file", "missing_file")) {
                Write-Host "      OK (HTTP, 0 props -- no slate)" -ForegroundColor DarkGray
                return $true
            }
            Write-Host "      [MLB] HTTP unhealthy ($($httpHealth.reason)) -- staying on HTTP, Chrome stays closed" -ForegroundColor Yellow
            return $false
        }

        $httpBlocked = Test-PrizePicksHttpBlockedText -Text ($output | Out-String)
        if ($httpBlocked -or (Test-PrizePicksFetchBlockedNow)) {
            Write-Host "      [MLB] HTTP 403/DataDome -- abort run (no CDP/Playwright)" -ForegroundColor Yellow
            return $false
        }
        Write-Host "      [MLB] HTTP failed (exit $exit) -- staying on HTTP, Chrome stays closed" -ForegroundColor Yellow
        return $false
    } catch {
        Write-Host "      EXCEPTION: $_" -ForegroundColor Red; return $false
    } finally {
        Pop-Location
    }
}

function Get-Step1DateHealth {
    param(
        [string]$CsvPath,
        [string]$TargetDate
    )
    if (-not (Test-Path $CsvPath)) { return @{ ok = $false; rows = 0; reason = "missing_file" } }
    try {
        $rows = Import-Csv -Path $CsvPath
    } catch {
        return @{ ok = $false; rows = 0; reason = "read_error" }
    }
    if (-not $rows -or $rows.Count -eq 0) { return @{ ok = $false; rows = 0; reason = "empty_file" } }

    $match = @()
    $nextDate = ""
    try {
        $nextDate = ([datetime]::ParseExact($TargetDate, 'yyyy-MM-dd', [System.Globalization.CultureInfo]::InvariantCulture)).AddDays(1).ToString('yyyy-MM-dd')
    } catch { $nextDate = "" }
    if ($rows[0].PSObject.Properties.Name -contains "game_date") {
        $match = $rows | Where-Object {
            $gd = ("$($_.game_date)").Trim()
            $gd -eq $TargetDate -or ($nextDate -and $gd -eq $nextDate)
        }
    } elseif ($rows[0].PSObject.Properties.Name -contains "start_time") {
        $match = $rows | Where-Object {
            $st = "$($_.start_time)"
            $st.Length -ge 10 -and ($st.Substring(0, 10) -eq $TargetDate -or ($nextDate -and $st.Substring(0, 10) -eq $nextDate))
        }
    } elseif ($rows[0].PSObject.Properties.Name -contains "game_start") {
        $match = $rows | Where-Object {
            $gs = "$($_.game_start)"
            $gs.Length -ge 10 -and ($gs.Substring(0, 10) -eq $TargetDate -or ($nextDate -and $gs.Substring(0, 10) -eq $nextDate))
        }
    } else {
        return @{ ok = $false; rows = $rows.Count; reason = "missing_date_columns" }
    }
    $reason = if ($match.Count -gt 0) { "ok" } else { "date_mismatch" }
    return @{ ok = ($match.Count -gt 0); rows = $rows.Count; reason = $reason }
}

function Get-NBAStep1DateHealth {
    param([string]$CsvPath, [string]$TargetDate)
    return (Get-Step1DateHealth -CsvPath $CsvPath -TargetDate $TargetDate)
}

function Get-MLBStep1DateHealth {
    param([string]$CsvPath, [string]$TargetDate)
    return (Get-Step1DateHealth -CsvPath $CsvPath -TargetDate $TargetDate)
}

function Resolve-PropOracleRefDb {
    Push-Location $Root
    try {
        $p = & py -3.14 -c "from utils.proporacle_ref_db import resolve_ref_db; print(resolve_ref_db(allow_missing=True))"
        return "$p".Trim()
    } finally {
        Pop-Location
    }
}

function Test-RefreshLockHeldByThisRun {
    param([int]$LockPid)
    $owner = 0
    if ("$($env:PROPORACLE_REFRESH_LOCK_OWNER_PID)" -match '^\d+$') {
        $owner = [int]$env:PROPORACLE_REFRESH_LOCK_OWNER_PID
    }
    if ($owner -gt 0 -and $LockPid -eq $owner) { return $true }
    $cur = $PID
    for ($i = 0; $i -lt 8; $i++) {
        $proc = Get-CimInstance -ClassName Win32_Process -Filter "ProcessId=$cur" -ErrorAction SilentlyContinue
        if (-not $proc) { break }
        $cur = [int]$proc.ParentProcessId
        if ($cur -eq $LockPid) { return $true }
        if ($cur -le 4) { break }
    }
    return $false
}

function Invoke-ScoreReusePy {
    param([Parameter(Mandatory)][string[]]$PyArgs)
    $scriptPath = Join-Path $Root "utils\incremental_score.py"
    if (-not (Test-Path -LiteralPath $scriptPath)) { return 1 }
    & py -3.14 -X utf8 $scriptPath @PyArgs | ForEach-Object { Write-Host $_ }
    return [int]$LASTEXITCODE
}

function Get-NbaBoxFingerprint {
    $db = Join-Path $Root "data\cache\proporacle_ref.db"
    $scriptPath = Join-Path $Root "utils\incremental_score.py"
    if (-not (Test-Path -LiteralPath $scriptPath)) { return "" }
    $fp = & py -3.14 -X utf8 $scriptPath box-fp --db $db --sport nba
    return "$fp".Trim()
}

function Save-NbaScoreSnapshot {
    param(
        [Parameter(Mandatory)][string]$Sport,
        [Parameter(Mandatory)][string]$OutDir,
        [Parameter(Mandatory)][string]$Step1,
        [Parameter(Mandatory)][string]$Step4,
        [Parameter(Mandatory)][string]$Scored,
        [string]$ScoredName = "step6e.csv"
    )
    $reuse = Join-Path $OutDir "score_reuse"
    $fp = Get-NbaBoxFingerprint
    $null = Invoke-ScoreReusePy -PyArgs @(
        "snapshot", "--reuse-dir", $reuse, "--step1", $Step1, "--box-fp", $fp,
        "--file", "step4.csv=$Step4", "--file", "$ScoredName=$Scored"
    )
    $gate = Join-Path $Root "utils\board_rebuild_gate.py"
    if (Test-Path -LiteralPath $gate) {
        & py -3.14 $gate --sport $Sport --date $Date --step1 $Step1 --repo $Root --commit | Out-Null
    }
}

function Get-NbaReusePlan {
    param(
        [Parameter(Mandatory)][string]$Step1,
        [Parameter(Mandatory)][string]$ReuseDir,
        [string]$ScoredName = "step6e.csv"
    )
    $fp = Get-NbaBoxFingerprint
    $planJson = & py -3.14 -X utf8 (Join-Path $Root "utils\incremental_score.py") plan --step1 $Step1 --reuse-dir $ReuseDir --scored-name $ScoredName --box-fp $fp
    $code = $LASTEXITCODE
    $plan = $null
    try { $plan = "$planJson".Trim() | ConvertFrom-Json } catch { $plan = $null }
    return @{ Code = $code; Plan = $plan; Text = "$planJson".Trim() }
}

function Test-SoccerDefenseReuseToday {
    $cache = Join-Path $Root "Sports\Soccer\cache\soccer_defense_summary.csv"
    if (-not (Test-Path -LiteralPath $cache)) { return $false }
    $window = "$($env:PROPORACLE_BET_WINDOW)".Trim().ToUpperInvariant()
    if ($window -notin @("10AM", "12PM")) { return $false }
    $written = (Get-Item -LiteralPath $cache).LastWriteTime
    return ($written.Date -eq (Get-Date).Date)
}

function Wait-RefreshLockForBoxfill {
    $lockFile = Join-Path $Root "data\cache\refresh.lock"
    $deadline = (Get-Date).AddMinutes(2)
    while ((Get-Date) -lt $deadline) {
        if (-not (Test-Path -LiteralPath $lockFile)) { return }
        $line = (Get-Content -LiteralPath $lockFile -ErrorAction SilentlyContinue | Select-Object -First 1)
        $lockPid = $null
        if ("$line" -match 'PID\s+(\d+)') { $lockPid = [int]$Matches[1] }
        if (-not $lockPid -or $lockPid -eq $PID) { return }
        if (Test-RefreshLockHeldByThisRun -LockPid $lockPid) { return }
        if (-not (Get-Process -Id $lockPid -ErrorAction SilentlyContinue)) { return }
        Write-Host "  waiting for refresh.lock ($line) before box backfill..." -ForegroundColor DarkGray
        Start-Sleep -Seconds 5
    }
    Write-Host "  WARN: refresh.lock still held -- proceeding with SQLite busy-timeout" -ForegroundColor Yellow
}

function Invoke-BoxscoreRefBackfill {
    param(
        [string[]]$Sports,
        [int]$Days = 3
    )
    $backfillScript = Join-Path $NBADir "scripts\build_boxscore_ref.py"
    if (-not (Test-Path $backfillScript)) {
        Write-Host "  WARNING: build_boxscore_ref.py not found -- skipping backfill" -ForegroundColor Yellow
        return
    }
    if (-not $Sports -or @($Sports).Count -eq 0) {
        Write-Host "[ DB BACKFILL ] skipped (no sports requested)" -ForegroundColor DarkGray
        return
    }
    Wait-RefreshLockForBoxfill
    $refDb = Resolve-PropOracleRefDb
    Write-Host "[ DB BACKFILL ]" -ForegroundColor Cyan
    Write-Host "  Syncing $refDb for last $Days days ($($Sports -join ' '))..." -ForegroundColor DarkGray
    $bfArgList = @("--backfill", "--days", "$Days", "--db", $refDb, "--sports") + $Sports
    $backfillOut = & py -3.14 $backfillScript @bfArgList 2>&1
    foreach ($line in $backfillOut) { Write-Host "  $line" -ForegroundColor DarkGray }
    Write-Host "  DB backfill complete ($($Sports -join ' '))." -ForegroundColor Green
}

# Test-Step1NoSlate lives in scripts\prizepicks_step1_cascade.ps1 (empty + date mismatch).

function Invoke-WcbbPipeline {
    param([string]$OutDir, [switch]$SkipFetch)
    if (-not (Test-Path $OutDir)) { New-Item -ItemType Directory -Force -Path $OutDir | Out-Null }
    $step1 = Join-Path $OutDir "step1_wcbb.csv"
    $ok = $true
    if (-not $SkipFetch) {
        $ok = Invoke-PrizePicksStep1Cascade -SportLabel "WCBB" -WorkDir $CBBDir `
            -ScriptRel ".\scripts\pipeline\step1_pp_cbb_scraper.py" `
            -OutputPath $step1 -PipelineDate $Date `
            -HttpArgs @("--league_id", "176", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--out", $step1, "--fail-fast") `
            -SkipDateHealth
    } else {
        Write-Host "  [WCBB] Skipping step1 fetch -- using existing $step1" -ForegroundColor DarkGray
    }
    if (-not $ok) { return $false }
    if (Test-Step1NoSlate -CsvPath $step1 -TargetDate $Date) {
        Write-Host "  [WCBB] no slate -- skipping steps 2-6." -ForegroundColor DarkGray
        return $true
    }
    $wbbMasterFs = Join-Path $CBBDir "data\reference\ncaa_wbb_athletes_master.csv"
    $masterRel = if (Test-Path $wbbMasterFs) {
        "data/reference/ncaa_wbb_athletes_master.csv"
    } else {
        "data/reference/ncaa_mbb_athletes_master.csv"
    }
    if ($ok) { $ok = Run-Step "WCBB Step 2 - Normalize" $CBBDir ".\scripts\pipeline\step2_normalize.py" "--input `"$step1`" --output `"$OutDir\step2_wcbb.csv`"" }
    if ($ok) { $ok = Run-Step "WCBB Step 3 - Attach Defense Rankings" $CBBDir ".\scripts\pipeline\step3b_attach_def_rankings.py" "--input `"$OutDir\step2_wcbb.csv`" --defense data\reference\cbb_def_rankings.csv --output `"$OutDir\step3b_with_def_rankings_wcbb.csv`"" }
    if ($ok) { $ok = Run-Step "WCBB Step 4 - Attach ESPN IDs" $CBBDir ".\scripts\pipeline\step5a_attach_espn_ids.py" "--input `"$OutDir\step3b_with_def_rankings_wcbb.csv`" --output `"$OutDir\step3_wcbb.csv`" --master $masterRel" }
    if ($ok) { $ok = Run-Step "WCBB Step 5 - Boxscore Stats" $CBBDir ".\scripts\pipeline\step5b_attach_boxscore_stats.py" "--input `"$OutDir\step3_wcbb.csv`" --output `"$OutDir\step5b_wcbb.csv`" --cache data\cache\wcbb_boxscore_cache.csv --days 90 --league womens-college-basketball" }
    if ($ok) { $ok = Run-Step "WCBB Step 6 - Rank Props" $CBBDir ".\scripts\pipeline\step6_rank_props_cbb.py" "--input `"$OutDir\step5b_wcbb.csv`" --output `"$OutDir\step6_ranked_wcbb.xlsx`" --cache data\cache\wcbb_boxscore_cache.csv --date $Date" }
    if ($ok) { $ok = Invoke-PropOracleStep7b "WCBB" "$OutDir\step6_ranked_wcbb.xlsx" }
    if ($ok) { $ok = Run-Step "WCBB Step 8 - Direction Context" $CBBDir ".\scripts\pipeline\step8_add_direction_context_cbb.py" "--input `"$OutDir\step6_ranked_wcbb.xlsx`" --output `"$OutDir\step8_wcbb_direction_clean.xlsx`" --date $Date --sport WCBB" }
    if ($ok) {
        Copy-DatedSlateOutput `
            -SourcePath (Join-Path $OutDir "step8_wcbb_direction_clean.xlsx") `
            -DatedFileName "step8_wcbb_direction_clean_$Date.xlsx" `
            -Label "WCBB"
    }
    return $ok
}

function Test-Step1NflSeasonOnly {
    param([string]$CsvPath)
    if (Test-Step1NoSlate -CsvPath $CsvPath -TargetDate $Date) { return $true }
    try {
        $rows = Import-Csv -LiteralPath $CsvPath
    } catch {
        return $true
    }
    $seasonBoardIds = @("163")
    $daily = @($rows | Where-Object {
        $lg = if ($_.PSObject.Properties.Name -contains "league") { ("$($_.league)").Trim().ToUpper() } else { "" }
        $lid = if ($_.PSObject.Properties.Name -contains "league_id") { ("$($_.league_id)").Trim() } else { "" }
        -not ($lg -eq "NFLSZN" -or $lid -in $seasonBoardIds)
    })
    return ($daily.Count -eq 0)
}

function Clear-NHLGeneratedOutputs {
    param([string]$BaseDir)
    foreach ($p in @(
        "step2_nhl_picktypes.csv",
        "step3_nhl_with_defense.csv",
        "step3b_nhl_with_goalies.csv",
        "step4_nhl_with_stats.csv",
        "step5_nhl_hit_rates.csv",
        "step6_nhl_role_context.csv",
        "step7_nhl_ranked.xlsx",
        "step8_nhl_direction_clean.xlsx"
    )) {
        Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
    }
}

function Clear-SoccerGeneratedOutputs {
    param([string]$BaseDir)
    foreach ($p in @(
        "step2_soccer_picktypes.csv",
        "step3_soccer_with_defense.csv",
        "step4_soccer_with_stats.csv",
        "step5_soccer_hit_rates.csv",
        "step6_soccer_role_context.csv",
        "step7_soccer_ranked.xlsx",
        "step8_soccer_direction_clean.xlsx"
    )) {
        Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
    }
}

function Clear-GolfGeneratedOutputs {
    param([string]$BaseDir)
    foreach ($p in @(
        "step2_golf_context.csv",
        "step4_golf_with_stats.csv",
        "step5_golf_hit_rates.csv",
        "step7_golf_ranked.xlsx",
        "step8_golf_direction.csv",
        "step8_golf_direction_clean.xlsx"
    )) {
        Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
    }
}

function Write-PipelineSlateStatusJson {
    param(
        [string]$RunDate,
        [hashtable]$Sports
    )
    if (-not $RunDate -or -not $Sports -or $Sports.Count -eq 0) { return }
    $outDir = $OutDir
    if (-not (Test-Path -LiteralPath $outDir)) {
        New-Item -ItemType Directory -Force -Path $outDir | Out-Null
    }
    $path = Join-Path $outDir "pipeline_slate_status.json"
    $payload = [ordered]@{
        run_date   = $RunDate
        updated_at = (Get-Date).ToString("o")
        sports     = [ordered]@{}
    }
    foreach ($key in ($Sports.Keys | Sort-Object)) {
        $payload.sports[$key] = "$($Sports[$key])"
    }
    try {
        $payload | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath $path -Encoding utf8
        Write-Host "  [slate-status] Wrote $path" -ForegroundColor DarkGray
    } catch {
        Write-Host "  [slate-status] WARN: failed to write $path ($($_.Exception.Message))" -ForegroundColor Yellow
    }
}

function Clear-NBAGeneratedOutputs {
    param([string]$BaseDir)
    foreach ($p in @(
        "step1_pp_props_today.csv",
        "step2_with_picktypes.csv",
        "step3_with_defense.csv",
        "step4_with_stats.csv",
        "step5_with_hit_rates.csv",
        "step6_with_team_role_context.csv",
        "step6a_with_opp_stats.csv",
        "step6b_with_game_context.csv",
        "step6c_with_schedule_flags.csv",
        "step6d_with_h2h.csv",
        "step6e_with_intel.csv",
        "step7_ranked_props.xlsx",
        "step8_all_direction.csv",
        "step8_all_direction_clean.xlsx"
    )) {
        Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
    }
}

function Clear-MLBGeneratedOutputs {
    param([string]$BaseDir)
    foreach ($p in @(
        "step1_mlb_props.csv",
        "step2_mlb_picktypes.csv",
        "step3_mlb_with_defense.csv",
        "step4_mlb_with_stats.csv",
        "step5_mlb_hit_rates.csv",
        "step6_mlb_role_context.csv",
        "step7_mlb_ranked.xlsx",
        "step8_mlb_direction.csv",
        "step8_mlb_direction_clean.xlsx"
    )) {
        Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
    }
}

# True when this invocation must not rebuild nba1h or nba1q.
# run_daily and late_fetch set it on the follow-up pipeline after sequential -NBAOnly
# already ran both period boards. Honored inside -NBAOnly too, so a second -NBAOnly
# (per-sport rebuild) does not redo 1H after 1Q was the only one people noticed.
function Test-SkipNbaPeriodRequested {
    if ($SkipNbaPeriod) { return $true }
    $raw = "$($env:PROPORACLE_SKIP_NBA_PERIOD)".Trim().ToLower()
    return ($raw -in @("1", "true", "yes", "on"))
}

# -- Helper: NBA period sub-slate pipelines (NBA1H / NBA1Q) -------------------
function Run-NBAPeriodPipeline {
    param(
        [string]$Tag,            # nba1h or nba1q
        [string]$LeagueId,       # PrizePicks league id
        [switch]$SkipFetchStep
    )
    $tagLower = ("$Tag").ToLowerInvariant()
    if ($tagLower -notin @("nba1h", "nba1q")) {
        Write-Host "  [NBA-PERIOD] Unknown tag '$Tag' (expected nba1h|nba1q)" -ForegroundColor Yellow
        return $false
    }

    if ($NBAOffSeason) {
        Write-Host "  [NBA] Off-season -- paused until 2026-10-01" -ForegroundColor DarkGray
        return $true
    }

    # Empty period boards: skip immediately (no PrizePicks call, no inter-sport stagger).
    # Parent full-game board with 0 slate games ⇒ period board will be empty too.
    $parentNbaStep1 = Join-Path $OutDir "nba\step1_pp_props_today.csv"
    if ((Get-Command Test-Step1NoSlate -ErrorAction SilentlyContinue) -and (Test-Step1NoSlate -CsvPath $parentNbaStep1 -TargetDate $Date)) {
        Write-Host "  [NBA-PERIOD] SKIP $tagLower -- parent NBA has 0 games on $Date (no pause)" -ForegroundColor DarkGray
        return $true
    }
    # Reuse parent ESPN/schedule/injury share when present (no extra HTTP).
    try {
        $shareHit = & py -3.14 -c "from utils.espn_http_cache import get_parent_share; import json; d=get_parent_share('NBA','injury','$Date'); print('1' if d is not None else '0')" 2>$null
        if ("$shareHit".Trim() -eq "1") {
            Write-Host "  [NBA-PERIOD] parent ESPN/injury share HIT for $Date (period Steps 4-8 reuse)" -ForegroundColor DarkGray
        }
    } catch { }
    # Fail closed when /leagues is missing/stale -- do not burn Chrome on thin period boards.
    if (-not $SkipFetchStep -and "$LeagueId".Trim() -and (Get-Command Test-PrizePicksPeriodLeagueFetchAllowed -ErrorAction SilentlyContinue)) {
        if (-not (Test-PrizePicksPeriodLeagueFetchAllowed -LeagueId "$LeagueId" -SportTag $tagLower)) {
            return $true
        }
    } elseif (-not $SkipFetchStep -and "$LeagueId".Trim() -and (Get-Command Test-PrizePicksLeagueEmptyNow -ErrorAction SilentlyContinue)) {
        if (Test-PrizePicksLeagueEmptyNow -LeagueId "$LeagueId") {
            Write-Host "  [NBA-PERIOD] SKIP $tagLower -- shared /leagues count=0 (league_id=$LeagueId, no pause)" -ForegroundColor DarkGray
            return $true
        }
    }

    Write-Host ""
    Write-Host ('[ NBA PERIOD PIPELINE: ' + $tagLower + ' ]') -ForegroundColor Magenta

    $periodOutDir = Join-Path $OutDir $tagLower
    if (-not (Test-Path $periodOutDir)) { New-Item -ItemType Directory -Force -Path $periodOutDir | Out-Null }
    $step1 = Join-Path $periodOutDir "step1_${tagLower}_props.csv"
    $step2 = Join-Path $periodOutDir "step2_${tagLower}_picktypes.csv"
    $step3 = Join-Path $periodOutDir "step3_${tagLower}_with_defense.csv"
    $step4 = Join-Path $periodOutDir "step4_${tagLower}_with_stats.csv"
    $step5 = Join-Path $periodOutDir "step5_${tagLower}_with_hit_rates.csv"
    $step6 = Join-Path $periodOutDir "step6_${tagLower}_with_team_role_context.csv"
    $step7 = Join-Path $periodOutDir "step7_${tagLower}_ranked_props.xlsx"
    $step8Csv = Join-Path $periodOutDir "step8_${tagLower}_direction.csv"
    $step8Xlsx = Join-Path $periodOutDir "step8_${tagLower}_direction_clean.xlsx"
    $datedOut = Join-Path $OutDir "step8_${tagLower}_direction_clean_${Date}.xlsx"

    $ok = $true
    if (-not $SkipFetchStep) {
        Write-Host "  --> ${tagLower} Step 1 - Fetch PrizePicks (HTTP first)" -ForegroundColor Yellow
        if ((Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue) -and (Test-PrizePicksFetchBlockedNow)) {
            Write-Host "      SKIP $tagLower -- cooldown/403 abort active" -ForegroundColor Yellow
            return $true
        }
        $periodLabel = $tagLower.ToUpperInvariant()
        $ok = Invoke-PrizePicksStep1Cascade -SportLabel $periodLabel -WorkDir $NBADir `
            -ScriptRel ".\scripts\step1_fetch_prizepicks_api.py" `
            -OutputPath $step1 -PipelineDate $Date `
            -HttpArgs @(
                "--league_id", "$LeagueId", "--no-preseason", "--game_mode", "pickem",
                "--per_page", "250", "--max_pages", "20",
                "--retries", "2", "--replace", "--output", $step1, "--date", $Date
            )
        $periodRowsOnDisk = 0
        if (Test-Path -LiteralPath $step1) {
            try { $periodRowsOnDisk = (Import-Csv -LiteralPath $step1 | Measure-Object).Count } catch { $periodRowsOnDisk = 0 }
        }
        if (-not $ok) {
            if ($periodRowsOnDisk -le 0) {
                Write-Host "      No usable $tagLower board right now -- clearing stale period files and skipping." -ForegroundColor DarkGray
                foreach ($stale in @($step1, $step2, $step3, $step4, $step5, $step6, $step7, $step8Csv, $step8Xlsx)) {
                    Remove-Item $stale -Force -ErrorAction SilentlyContinue
                }
                Remove-Item $datedOut -Force -ErrorAction SilentlyContinue
                return $true
            }
            Write-Host "      FAILED ($tagLower HTTP)" -ForegroundColor Red
            return $false
        }
    } else {
        Write-Host "  [$tagLower] Skipping step1 fetch -- using existing $step1" -ForegroundColor DarkGray
    }

    # Empty period board is normal (posts later than full-game); do not run steps 2-8.
    if (Test-Step1NoSlate -CsvPath $step1 -TargetDate $Date) {
        Write-Host "  [$tagLower] No slate today -- skipping steps 2-8." -ForegroundColor DarkGray
        foreach ($stale in @($step2, $step3, $step4, $step5, $step6, $step7, $step8Csv, $step8Xlsx)) {
            Remove-Item $stale -Force -ErrorAction SilentlyContinue
        }
        Remove-Item $datedOut -Force -ErrorAction SilentlyContinue
        return $true
    }

    if ($ok) { $ok = Run-Step "${tagLower} Step 2 - Attach Pick Types"      $NBADir ".\scripts\step2_attach_picktypes.py"               "--input $step1 --output $step2" }
    if ($ok) { $ok = Run-Step "${tagLower} Step 3 - Attach Defense"         $NBADir ".\scripts\step3_attach_defense.py"                 "--input $step2 --defense data\cache\defense_team_summary.csv --output $step3" }
    $periodSeg = if ($tagLower -eq "nba1q") { "1Q" } else { "1H" }
    if ($ok) { $ok = Run-Step "${tagLower} Step 4 - Player Stats (ESPN)"    $NBADir ".\scripts\step4_attach_player_stats_espn_cache.py" "--slate $step3 --out $step4 --date $Date --segment $periodSeg" }
    $periodReuse = $false
    $periodDirtyRows = 0
    $periodReuseDir = Join-Path $periodOutDir "score_reuse"
    $periodStep4Fresh = Join-Path $periodOutDir "step4_fresh_full.csv"
    $periodStep4Full = Join-Path $periodOutDir "step4_full.csv"
    if ($ok) {
        Copy-Item -LiteralPath $step4 -Destination $periodStep4Fresh -Force
        $periodPlan = Get-NbaReusePlan -Step1 $step1 -ReuseDir $periodReuseDir -ScoredName "step6.csv"
        if ($periodPlan.Code -eq 0 -and $periodPlan.Plan -and $periodPlan.Plan.action -eq "reuse" -and (Test-Path -LiteralPath (Join-Path $periodReuseDir "step4.csv"))) {
            $periodReuse = $true
            $periodDirtyRows = [int]$periodPlan.Plan.dirty
            Write-Host ("  [{0}] Reusing {1} unchanged rows; rescoring {2}" -f $tagLower, $periodPlan.Plan.clean, $periodDirtyRows) -ForegroundColor Cyan
        }
    }
    if ($ok -and $periodReuse) {
        $null = Invoke-ScoreReusePy -PyArgs @("split", "--scored", $periodStep4Fresh, "--dirty-keys", (Join-Path $periodReuseDir "dirty_keys.json"), "--out", $step4)
        if ($periodDirtyRows -gt 0) {
            $ok = Run-Step "${tagLower} Step 4b - Usage/Pace Context" $NBADir ".\scripts\step4b_attach_nba_context.py" "--input `"$step4`" --output `"$step4`" --season $NbaStatsSeason"
        }
        if ($ok) {
            $mergeCode = Invoke-ScoreReusePy -PyArgs @("merge", "--previous", (Join-Path $periodReuseDir "step4.csv"), "--fresh", $step4, "--board", $periodStep4Fresh, "--out", $step4)
            if ($mergeCode -ne 0) {
                Write-Host "  [$tagLower] Reuse merge failed -- falling back to full score" -ForegroundColor Yellow
                Copy-Item -LiteralPath $periodStep4Fresh -Destination $step4 -Force
                $periodReuse = $false
            }
        }
    }
    if ($ok -and -not $periodReuse) {
        $ok = Run-Step "${tagLower} Step 4b - Usage/Pace Context" $NBADir ".\scripts\step4b_attach_nba_context.py" "--input `"$step4`" --output `"$step4`" --season $NbaStatsSeason"
    }
    # Step 4d -- Injury context (team_star_out, usage_vacuum, boost flags); non-fatal
    if ($ok) {
        Write-Host "  --> ${tagLower} Step 4d - Injury Context" -ForegroundColor Cyan
        $NbaStep4d = Join-Path $NBADir "scripts\step4d_attach_injury_context.py"
        Push-Location $Root
        try {
            & py -3.14 $NbaStep4d `
                --input  "$step4" `
                --output "$step4"
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "[${tagLower}] step4d injury context failed -- continuing"
            }
        } finally {
            Pop-Location
        }
    }
    if ($ok -and $tagLower -eq "nba1h") {
        $ok = Run-Step "${tagLower} Step 4e - NBA1H context" $NBADir ".\scripts\step4e_attach_nba1h_context.py" "--input `"$step4`" --output `"$step4`""
    }
    if ($ok -and $periodReuse) {
        Copy-Item -LiteralPath $step4 -Destination $periodStep4Full -Force
        if ($periodDirtyRows -gt 0) {
            $null = Invoke-ScoreReusePy -PyArgs @("split", "--scored", $periodStep4Full, "--dirty-keys", (Join-Path $periodReuseDir "dirty_keys.json"), "--out", $step4)
        } else {
            Get-Content -LiteralPath (Join-Path $periodReuseDir "step6.csv") -TotalCount 1 | Set-Content -LiteralPath $step6 -Encoding utf8
        }
    }
    if ($ok -and (-not $periodReuse -or $periodDirtyRows -gt 0)) { $ok = Run-Step "${tagLower} Step 5 - Line Hit Rates"         $NBADir ".\scripts\step5_add_line_hit_rates.py"             "--input $step4 --output $step5 --compute10" }
    if ($ok -and (-not $periodReuse -or $periodDirtyRows -gt 0)) { $ok = Run-Step "${tagLower} Step 6 - Team Role Context"      $NBADir ".\scripts\step6_team_role_context.py"              "--input $step5 --output $step6" }
    if ($ok -and $periodReuse) {
        $fresh6 = Join-Path $periodOutDir "step6_dirty.csv"
        Copy-Item -LiteralPath $step6 -Destination $fresh6 -Force
        $mergeCode = Invoke-ScoreReusePy -PyArgs @("merge", "--previous", (Join-Path $periodReuseDir "step6.csv"), "--fresh", $fresh6, "--board", $periodStep4Full, "--out", $step6)
        if ($mergeCode -ne 0) {
            Write-Host "  [$tagLower] Step6 reuse merge failed" -ForegroundColor Red
            $ok = $false
        } else {
            $null = Invoke-ScoreReusePy -PyArgs @("overlay-injuries", "--scored", $step6, "--stats", $periodStep4Full, "--out", $step6)
            Copy-Item -LiteralPath $periodStep4Full -Destination $step4 -Force
        }
    }
    if ($ok) { $ok = Run-Step "${tagLower} Step 7 - Rank Props"             $NBADir ".\scripts\step7_rank_props.py"                     "--input $step6 --output $step7" }
    if ($ok -and -not (Test-Path -LiteralPath $step7)) {
        Write-Host "  FAILED: [${tagLower}] step7 xlsx missing after step7: $step7" -ForegroundColor Red
        $ok = $false
    }
    if ($ok) { $ok = Invoke-PropOracleStep7b ($Tag.ToUpper()) "$step7" }
    if ($ok -and $tagLower -eq "nba") { Invoke-PyNbaStatProjection -RepoRoot $Root -Step7Xlsx $step7 -PipelineDate $Date }
    if ($ok) { $ok = Run-Step "${tagLower} Step 8 - Direction Context"      $NBADir (Join-Path $SportsRoot "NBA\scripts\step8_add_direction_context.py") "--input $step7 --sheet ALL --output $step8Csv --xlsx $step8Xlsx --date $Date" }

    if ($ok -and (Test-Path $step8Xlsx)) {
        try {
            Copy-Item $step8Xlsx $datedOut -Force -ErrorAction Stop
            Write-Host "  [$tagLower] Dated copy -> $datedOut" -ForegroundColor DarkGray
        }
        catch {
            Write-Host "  [$tagLower] WARN: could not copy dated slate to $datedOut : $_" -ForegroundColor Yellow
        }
    }
    if ($ok) {
        Save-NbaScoreSnapshot -Sport $tagLower.ToUpperInvariant() -OutDir $periodOutDir -Step1 $step1 -Step4 $step4 -Scored $step6 -ScoredName "step6.csv"
    }
    if ($ok) { Write-Host "  $tagLower complete." -ForegroundColor Green } else { Write-Host "  $tagLower FAILED." -ForegroundColor Red }
    return $ok
}

# -- Helper: copy a clean slate output into dated outputs\<date>\ --------------
function Copy-DatedSlateOutput {
    param(
        [string]$SourcePath,
        [string]$DatedFileName,
        [string]$Label
    )
    if (-not (Test-Path $SourcePath)) { return }
    try {
        if (-not (Test-Path $OutDir)) {
            New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
        }
        $datedPath = Join-Path $OutDir $DatedFileName
        Copy-Item -LiteralPath $SourcePath -Destination $datedPath -Force -ErrorAction Stop
        Write-Host "  [$Label] Dated copy -> $datedPath" -ForegroundColor DarkGray
    }
    catch {
        Write-Host "  [$Label] WARN: failed dated copy from $SourcePath" -ForegroundColor Yellow
    }
}

# Windows can briefly memory-map an xlsx (Search / Defender / IDE) and fail Copy-Item
# with "user-mapped section open" even when Excel does not have that workbook open.
function Copy-ItemForceRetry {
    param(
        [Parameter(Mandatory = $true)][string]$Source,
        [Parameter(Mandatory = $true)][string]$Destination,
        [int]$Attempts = 6,
        [int]$DelayMs = 400
    )
    $last = $null
    for ($i = 1; $i -le $Attempts; $i++) {
        try {
            Copy-Item -LiteralPath $Source -Destination $Destination -Force -ErrorAction Stop
            return
        } catch {
            $last = $_
            if ($i -lt $Attempts) {
                Start-Sleep -Milliseconds $DelayMs
            }
        }
    }
    throw $last
}

# -- MLB: mirror step8 to sport root + publish slate_sport_mlb.json (Railway / Slate Explorer) --
function Test-ValidXlsx {
    param([string]$Path)
    if (-not (Test-Path -LiteralPath $Path)) { return $false }
    try {
        Add-Type -AssemblyName System.IO.Compression.FileSystem -ErrorAction Stop
        $zip = [System.IO.Compression.ZipFile]::OpenRead($Path)
        try {
            return ($zip.Entries | Where-Object { $_.FullName -like 'xl/*' }).Count -gt 0
        } finally {
            $zip.Dispose()
        }
    } catch {
        return $false
    }
}

function Publish-NbaStep8Artifacts {
    param([string]$Reason = "")
    $step8Clean = Join-Path $NBARunOutDir "step8_all_direction_clean.xlsx"
    if (-not (Test-Path -LiteralPath $step8Clean)) {
        Write-Host "  [NBA publish] skip -- no step8_all_direction_clean.xlsx ($Reason)" -ForegroundColor DarkGray
        return $false
    }
    if (-not (Test-ValidXlsx -Path $step8Clean)) {
        Write-Host "  [NBA publish] ALERT -- corrupt step8 xlsx ($Reason)" -ForegroundColor Red
        return $false
    }
    $sportOutDir = Join-Path $NBADir "data\outputs"
    $sportOut = Join-Path $sportOutDir "step8_all_direction_clean.xlsx"
    $sportRoot = Join-Path $NBADir "step8_all_direction_clean.xlsx"
    if ($script:MirrorUndatedSportStep8) {
        try {
            if (-not (Test-Path -LiteralPath $sportOutDir)) {
                New-Item -ItemType Directory -Force -Path $sportOutDir | Out-Null
            }
            Copy-ItemForceRetry -Source $step8Clean -Destination $sportOut
            Copy-ItemForceRetry -Source $step8Clean -Destination $sportRoot
            Write-Host "  [NBA publish] sport-root + data/outputs -> $sportRoot" -ForegroundColor DarkGray
        } catch {
            Write-Host "  [NBA publish] ALERT: same-day sport-root copy failed: $_" -ForegroundColor Red
            return $false
        }
    } else {
        Write-Host "  [NBA publish] skip undated sport-root mirror (day-ahead Date=$Date ET today=$EasternToday)" -ForegroundColor DarkGray
    }
    Copy-DatedSlateOutput -SourcePath $step8Clean -DatedFileName "step8_nba_direction_clean_$Date.xlsx" -Label "NBA"
    return $true
}

function Publish-MlbStep8Artifacts {
    param([string]$Reason = "")
    $step8Clean = Join-Path $MLBRunOutDir "step8_mlb_direction_clean.xlsx"
    if (-not (Test-Path -LiteralPath $step8Clean)) {
        Write-Host "  [MLB publish] skip -- no step8_mlb_direction_clean.xlsx" -ForegroundColor DarkGray
        return
    }
    if (-not (Test-ValidXlsx -Path $step8Clean)) {
        Write-Host "  [MLB publish] skip -- corrupt step8 xlsx (partial write / timeout)" -ForegroundColor Yellow
        return
    }
    $sportOutDir = Join-Path $MLBDir "outputs"
    $sportOut = Join-Path $sportOutDir "step8_mlb_direction_clean.xlsx"
    if ($script:MirrorUndatedSportStep8) {
        try {
            if (-not (Test-Path -LiteralPath $sportOutDir)) {
                New-Item -ItemType Directory -Force -Path $sportOutDir | Out-Null
            }
            Copy-ItemForceRetry -Source $step8Clean -Destination $sportOut
            Write-Host "  [MLB publish] sport outputs (canonical dated copy next) -> $sportOut" -ForegroundColor DarkGray
        } catch {
            Write-Host "  [MLB publish] WARN: could not copy to sport outputs: $_" -ForegroundColor Yellow
        }
    } else {
        Write-Host "  [MLB publish] skip undated sport-root mirror (day-ahead Date=$Date ET today=$EasternToday)" -ForegroundColor DarkGray
    }
    Copy-DatedSlateOutput -SourcePath $step8Clean -DatedFileName "step8_mlb_direction_clean_$Date.xlsx" -Label "MLB"
    $pubScript = Join-Path $Root "scripts\_publish_mlb_slate_only.py"
    if (Test-Path -LiteralPath $pubScript) {
        $tag = if ($Reason) { " ($Reason)" } else { "" }
        Write-Host "  [MLB publish] slate_sport_mlb.json$tag" -ForegroundColor DarkGray
        Push-Location $Root
        try {
            & py -3.14 $pubScript $Date
            if ($LASTEXITCODE -ne 0) {
                Write-Host "  [MLB publish] WARN: _publish_mlb_slate_only exit $LASTEXITCODE" -ForegroundColor Yellow
            }
        } finally {
            Pop-Location
        }
    }
}

# -- Soccer/Tennis: mirror step8 to Sports/*/outputs + dated outputs/<date>/ (not sport root) --
function Publish-SoccerStep8Artifacts {
    param([string]$Reason = "")
    $step8Clean = Join-Path $SoccerRunOutDir "step8_soccer_direction_clean.xlsx"
    if (-not (Test-Path -LiteralPath $step8Clean)) {
        Write-Host "  [Soccer publish] skip - no step8_soccer_direction_clean.xlsx" -ForegroundColor DarkGray
        return
    }
    if (-not (Test-ValidXlsx -Path $step8Clean)) {
        Write-Host "  [Soccer publish] skip - corrupt step8 xlsx" -ForegroundColor Yellow
        return
    }
    $sportOutDir = Join-Path $SoccerDir "outputs"
    $sportOut = Join-Path $sportOutDir "step8_soccer_direction_clean.xlsx"
    if ($script:MirrorUndatedSportStep8) {
        try {
            if (-not (Test-Path -LiteralPath $sportOutDir)) {
                New-Item -ItemType Directory -Force -Path $sportOutDir | Out-Null
            }
            Copy-ItemForceRetry -Source $step8Clean -Destination $sportOut
            $tag = if ($Reason) { " ($Reason)" } else { "" }
            Write-Host "  [Soccer publish] sport outputs$tag" -ForegroundColor DarkGray
        } catch {
            Write-Host "  [Soccer publish] WARN: could not mirror to Sports/Soccer/outputs: $_" -ForegroundColor Yellow
        }
    } else {
        Write-Host "  [Soccer publish] skip undated sport-root mirror (day-ahead Date=$Date ET today=$EasternToday)" -ForegroundColor DarkGray
    }
    Copy-DatedSlateOutput -SourcePath $step8Clean -DatedFileName "step8_soccer_direction_clean_$Date.xlsx" -Label "Soccer"
}

function Publish-TennisStep8Artifacts {
    param([string]$Reason = "")
    $step8Clean = Join-Path $TennisRunOutDir "step8_tennis_direction_clean.xlsx"
    if (-not (Test-Path -LiteralPath $step8Clean)) {
        Write-Host "  [Tennis publish] skip - no step8_tennis_direction_clean.xlsx" -ForegroundColor DarkGray
        return
    }
    if (-not (Test-ValidXlsx -Path $step8Clean)) {
        Write-Host "  [Tennis publish] skip - corrupt step8 xlsx" -ForegroundColor Yellow
        return
    }
    $sportOutDir = Join-Path $TennisDir "outputs"
    $sportOut = Join-Path $sportOutDir "step8_tennis_direction_clean.xlsx"
    $tennisDatedName = "step8_tennis_direction_clean_$TennisDate.xlsx"
    $step8Csv = Join-Path $TennisRunOutDir "step8_tennis_direction.csv"
    try {
        $runDated = Join-Path $TennisRunOutDir $tennisDatedName
        Copy-Item -LiteralPath $step8Clean -Destination $runDated -Force -ErrorAction SilentlyContinue
        if (Test-Path -LiteralPath $step8Csv) {
            Copy-Item -LiteralPath $step8Csv -Destination (Join-Path $OutDir "step8_tennis_direction.csv") -Force -ErrorAction SilentlyContinue
        }
        if ($script:MirrorUndatedSportStep8) {
            if (-not (Test-Path -LiteralPath $sportOutDir)) {
                New-Item -ItemType Directory -Force -Path $sportOutDir | Out-Null
            }
            Copy-ItemForceRetry -Source $step8Clean -Destination $sportOut
            if (Test-Path -LiteralPath $step8Csv) {
                Copy-Item -LiteralPath $step8Csv -Destination (Join-Path $sportOutDir "step8_tennis_direction.csv") -Force -ErrorAction SilentlyContinue
            }
            $tag = if ($Reason) { " ($Reason)" } else { "" }
            Write-Host "  [Tennis publish] sport outputs$tag" -ForegroundColor DarkGray
        } else {
            Write-Host "  [Tennis publish] skip undated sport-root mirror (day-ahead Date=$Date ET today=$EasternToday)" -ForegroundColor DarkGray
        }
    } catch {
        Write-Host "  [Tennis publish] WARN: could not mirror tennis step8: $_" -ForegroundColor Yellow
    }
    Copy-DatedSlateOutput -SourcePath $step8Clean -DatedFileName $tennisDatedName -Label "Tennis"
    $pubScript = Join-Path $Root "scripts\_publish_tennis_slate_only.py"
    if (Test-Path -LiteralPath $pubScript) {
        $tag = if ($Reason) { " ($Reason)" } else { "" }
        Write-Host "  [Tennis publish] slate_sport_tennis.json$tag" -ForegroundColor DarkGray
        Push-Location $Root
        try {
            & py -3.14 $pubScript $TennisDate
            if ($LASTEXITCODE -ne 0) {
                Write-Host "  [Tennis publish] WARN: _publish_tennis_slate_only exit $LASTEXITCODE" -ForegroundColor Yellow
            }
        } finally {
            Pop-Location
        }
    }
}

# -- NHL step4b-pre: slate D-pairs (pairings.php) then step4b attach --
# To import manual NST line export (Option B -- no live fetch / Cloudflare):
#   py Sports/NHL/scripts/refresh_nst_cache.py --import-csv path\to\export.csv --sit 5v5 --team VGK
function Invoke-NHLDpairsRefresh {
    param(
        [string]$RepoRoot,
        [string]$Step4Path,
        [string]$SeasonId = "20252026"
    )
    if (-not $env:NST_ACCESS_KEY) {
        Write-Host "[NHL] step4b-pre D-pairs: SKIP (NST_ACCESS_KEY not set)" -ForegroundColor Yellow
        return
    }
    if (-not (Test-Path -LiteralPath $Step4Path)) {
        Write-Host "[NHL] step4b-pre D-pairs: SKIP (no step4 at $Step4Path)" -ForegroundColor Yellow
        return
    }
    $refresh = Join-Path $RepoRoot "Sports\NHL\scripts\refresh_nst_cache.py"
    if (-not (Test-Path -LiteralPath $refresh)) {
        Write-Host "[NHL] step4b-pre D-pairs: WARN (missing refresh_nst_cache.py)" -ForegroundColor Yellow
        return
    }
    Push-Location $RepoRoot
    try {
        Write-Host "  --> NHL Step 4b-pre - NST D-pairs (slate teams)" -ForegroundColor Yellow
        $argList = @("--season", $SeasonId, "--refresh-nst", "--pairs-only", "--skip-pp", "--slate-input", $Step4Path)
        Write-Host "        CMD: py -3.14 $refresh $($argList -join ' ')" -ForegroundColor DarkGray
        $output = & py -3.14 $refresh @argList 2>&1
        $exit = $LASTEXITCODE
        foreach ($line in $output) { Write-Host "        $line" -ForegroundColor DarkGray }
        if ($exit -ne 0) {
            Write-Host "[NHL] step4b-pre D-pairs: WARN (exit $exit) -- continuing with stale cache" -ForegroundColor Yellow
        } else {
            Write-Host "[NHL] step4b-pre D-pairs: OK" -ForegroundColor Green
        }
    } catch {
        Write-Host "[NHL] step4b-pre D-pairs: WARN ($($_.Exception.Message))" -ForegroundColor Yellow
    } finally {
        Pop-Location
    }
}

function Invoke-NHLStep4b {
    param(
        [string]$NHLDir,
        [string]$Step4Path
    )
    Push-Location $NHLDir
    try {
        $sp = ".\scripts\step4b_attach_nst_context_nhl.py"
        if (-not (Test-Path $sp)) {
            Write-Host "[NHL] step4b NST: WARN (missing step4b_attach_nst_context_nhl.py)" -ForegroundColor Yellow
            return
        }
        $argList = @("--input", $Step4Path, "--output", $Step4Path, "--season", "20252026")
        Write-Host "  --> NHL Step 4b - NST Context" -ForegroundColor Yellow
        Write-Host "        CMD: py -3.14 $sp $($argList -join ' ')" -ForegroundColor DarkGray
        $output = & py -3.14 $sp @argList 2>&1
        $exit   = $LASTEXITCODE
        foreach ($line in $output) { Write-Host "        $line" -ForegroundColor DarkGray }
        if ($exit -ne 0) {
            Write-Host "[NHL] step4b NST: WARN (exit $exit)" -ForegroundColor Yellow
        } else {
            Write-Host "[NHL] step4b NST: OK" -ForegroundColor Green
        }
    } catch {
        Write-Host "[NHL] step4b NST: WARN (exit 1)" -ForegroundColor Yellow
    } finally {
        Pop-Location
    }
}

# -- step7b edge model scoring (non-fatal if model missing or script errors) ---
function Invoke-PropOracleStep7b {
    param(
        [string]$SportLabel,
        [string]$Step7Xlsx = "",
        [string]$PipelineDate = ""
    )
    $step7bExit = 0
    Push-Location $Root
    try {
        $sp = Join-Path $Root "scripts\step7b_edge_score.py"
        if (-not (Test-Path $sp)) {
            Write-Host "  FAILED: [$SportLabel] step7b missing scripts\step7b_edge_score.py" -ForegroundColor Red
            $step7bExit = 1
        } else {
            $argList = @("--sport", $SportLabel, "--repo-root", $Root)
            if ($Step7Xlsx -ne "") { $argList += @("--step7-xlsx", $Step7Xlsx) }
            if ($PipelineDate -ne "") { $argList += @("--pipeline-date", $PipelineDate) }
            Write-Host "  --> step7b ($SportLabel)" -ForegroundColor Yellow
            Write-Host "        CMD: py -3.14 $sp $($argList -join ' ')" -ForegroundColor DarkGray
            $output = & py -3.14 $sp @argList 2>&1
            $step7bExit = [int]$LASTEXITCODE
            foreach ($line in $output) { Write-Host "        $line" -ForegroundColor DarkGray }
            if ($step7bExit -ne 0) {
                # Soft-fail: missing proporacle package / model must not block step8.
                Write-Host "  WARN: [$SportLabel] step7b exit $step7bExit -- continuing to step8" -ForegroundColor Yellow
            } else {
                Write-Host "  [$SportLabel] step7b: OK" -ForegroundColor Green
            }
        }
    } catch {
        Write-Host "  WARN: [$SportLabel] step7b EXCEPTION: $_ -- continuing" -ForegroundColor Yellow
        $step7bExit = 1
    } finally {
        Pop-Location
    }
    if ($Step7Xlsx -ne "" -and -not (Test-Path -LiteralPath $Step7Xlsx)) {
        Write-Host "  FAILED: [$SportLabel] step7 xlsx missing after step7b: $Step7Xlsx" -ForegroundColor Red
        return $false
    }
    return $true
}

# -- Helper: git push live site JSON to origin/main (Railway / raw GitHub) ------
# Always publish into the worktree that has main checked out. If this repo has
# main locked in another worktree (e.g. PropORACLE_main_cp), publish there.
function Get-MainWorktreeRoot {
    param([string]$RepoRoot = $Root)
    $porcelain = git -C $RepoRoot worktree list --porcelain 2>$null
    if (-not $porcelain) { return $RepoRoot }
    $wt = $null
    foreach ($line in $porcelain) {
        if ($line -match '^worktree (.+)$') { $wt = $Matches[1].Trim() }
        elseif ($line -match '^branch refs/heads/main$' -and $wt) { return $wt }
        elseif ($line -eq "") { $wt = $null }
    }
    $br = (git -C $RepoRoot rev-parse --abbrev-ref HEAD 2>$null | Out-String).Trim()
    if ($br -eq "main") { return $RepoRoot }
    return $null
}

function Publish-LiveSiteJsonToMain {
    param(
        [string]$CommitMessage = ""
    )
    Write-Host ""
    Write-Host "[ GIT ] Publishing live tickets/slate JSON to origin/main..." -ForegroundColor Cyan

    $MainRoot = Get-MainWorktreeRoot
    if (-not $MainRoot) {
        Write-Host "  FAILED: no worktree has main checked out (add/use PropORACLE_main_cp)" -ForegroundColor Yellow
        return
    }
    if ($MainRoot -ne $Root) {
        Write-Host "  Using main worktree: $MainRoot" -ForegroundColor DarkGray
    }

    $liveRel = @(
        "ui_runner/runtime/tickets_latest.json",
        "ui_runner/templates/tickets_latest.json",
        "ui_runner/runtime/slate_latest.json",
        "ui_runner/templates/slate_latest.json",
        "ui_runner/runtime/slate_display_date.json",
        "ui_runner/templates/slate_display_date.json",
        "ui_runner/runtime/pipeline_status.json",
        "ui_runner/templates/pipeline_status.json",
        "ui_runner/runtime/tickets_winrate_latest.json",
        "ui_runner/templates/tickets_winrate_latest.json",
        "ui_runner/runtime/sport_breakdown.json",
        "ui_runner/templates/sport_breakdown.json"
    )
    Get-ChildItem -LiteralPath (Join-Path $Root "ui_runner\runtime") -Filter "slate_sport_*.json" -ErrorAction SilentlyContinue |
        ForEach-Object { $liveRel += ("ui_runner/runtime/" + $_.Name) }
    Get-ChildItem -LiteralPath (Join-Path $Root "ui_runner\templates") -Filter "slate_sport_*.json" -ErrorAction SilentlyContinue |
        ForEach-Object { $liveRel += ("ui_runner/templates/" + $_.Name) }

    $toPublish = @()
    foreach ($rel in $liveRel) {
        $full = Join-Path $Root ($rel -replace "/", "\")
        if (Test-Path -LiteralPath $full) { $toPublish += $rel }
    }
    if (-not $toPublish.Count) {
        Write-Host "  No live site JSON found -- nothing to push" -ForegroundColor DarkGray
        return
    }

    $assertPy = Join-Path $Root "scripts\assert_live_publish.py"
    $publishPs1 = Join-Path $Root "scripts\Publish-LiveSite.ps1"
    # Prefer the hardened Publish-LiveSite.ps1 gate (rebuilds dual card if needed).
    if (Test-Path -LiteralPath $publishPs1) {
        $msg = if ($CommitMessage) { $CommitMessage } else { "chore: live tickets/slate $Date $(Get-Date -Format 'HH:mm')" }
        & pwsh -NoProfile -File $publishPs1 -RepoRoot $Root -CommitMessage $msg
        if ($LASTEXITCODE -ne 0) {
            # Publish-LiveSite.ps1 already appended git_push_log.txt with the stage and reason.
            Write-Host "  FAILED: Publish-LiveSite.ps1 exit $LASTEXITCODE (see git_push_log.txt and logs\publish_alerts.log)" -ForegroundColor Yellow
        }
        return
    }
    if (Test-Path -LiteralPath $assertPy) {
        & py -3.14 $assertPy --root $Root --fix
        if ($LASTEXITCODE -ne 0) {
            Write-Host "  FAILED: dual-card assert -- not pushing mixer-only /tickets" -ForegroundColor Yellow
            return
        }
    }

    $stashed = $false
    Push-Location $MainRoot
    try {
        # Stashing while already on main removes the just-built live JSON from the
        # working tree; skip stash when Root is the main worktree.
        if (($MainRoot -ne $Root) -and (git status --porcelain)) {
            git stash push -m "proporacle-live-publish-temp" 2>&1 | Out-Null
            if ($LASTEXITCODE -eq 0) { $stashed = $true }
        }
        git pull --ff-only origin main 2>&1 | ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }

        foreach ($rel in $toPublish) {
            $src = Join-Path $Root ($rel -replace "/", "\")
            $dst = Join-Path $MainRoot ($rel -replace "/", "\")
            # When daily/pipeline already runs inside the main worktree, src==dst --
            # Copy-Item "overwrite with itself" errors and a pre-copy stash can hide
            # the fresh Jul slate until pop. Skip copy; still stage for commit.
            $samePath = $false
            try {
                if ((Test-Path -LiteralPath $src) -and (Test-Path -LiteralPath $dst)) {
                    $samePath = (
                        [IO.Path]::GetFullPath($src).TrimEnd('\') -eq
                        [IO.Path]::GetFullPath($dst).TrimEnd('\')
                    )
                }
            } catch { $samePath = ($src -eq $dst) }
            if (-not $samePath) {
                $dstDir = Split-Path $dst -Parent
                if (-not (Test-Path -LiteralPath $dstDir)) {
                    New-Item -ItemType Directory -Path $dstDir -Force | Out-Null
                }
                Copy-Item -LiteralPath $src -Destination $dst -Force
            }
            git add -- $rel 2>&1 | Out-Null
        }

        $msg = if ($CommitMessage) { $CommitMessage } else { "chore: live tickets/slate $Date $(Get-Date -Format 'HH:mm')" }
        git commit -m $msg 2>&1 | Out-Null
        if ($LASTEXITCODE -eq 0) {
            $pushOut = git push origin main 2>&1
            foreach ($line in $pushOut) { Write-Host "    $line" -ForegroundColor DarkGray }
            if ($LASTEXITCODE -eq 0) {
                Write-Host "  OK - Live site JSON pushed to origin/main" -ForegroundColor Green
                "$Date $(Get-Date -Format 'HH:mm:ss') - LIVE PUSHED: $msg" | Out-File -FilePath (Join-Path $Root "git_push_log.txt") -Append -Encoding utf8
            } else {
                Write-Host "  FAILED: git push origin main" -ForegroundColor Yellow
                "$Date $(Get-Date -Format 'HH:mm:ss') - LIVE PUSH FAILED" | Out-File -FilePath (Join-Path $Root "git_push_log.txt") -Append -Encoding utf8
            }
        } else {
            Write-Host "  (no live JSON changes vs main)" -ForegroundColor DarkGray
            "$Date $(Get-Date -Format 'HH:mm:ss') - LIVE NO CHANGES" | Out-File -FilePath (Join-Path $Root "git_push_log.txt") -Append -Encoding utf8
        }
    } finally {
        if ($stashed) { git stash pop 2>&1 | Out-Null }
        Pop-Location
    }
}

function Run-GitPush {
    # Back-compat name used by Run-Combined: always publish live tickets to main.
    Publish-LiveSiteJsonToMain
}

function Invoke-Goblin100DualCard {
    param([string]$SlateDate = $Date)
    # Last writer of tickets_latest.json before live publish.
    # Goblin-100 groups first, graded-main mixer under. Do not skip this step.
    $goblin100 = Join-Path $Root "scripts\build_goblin100_tickets.py"
    if (-not (Test-Path -LiteralPath $goblin100)) {
        Write-Host "  [goblin100] WARN: scripts\build_goblin100_tickets.py missing -- /tickets stays mixer-only" -ForegroundColor Yellow
        return $false
    }
    $okG100 = Run-Step "Goblin-100 + mixer /tickets" $Root ".\scripts\build_goblin100_tickets.py" "--date $SlateDate --write-web"
    if (-not $okG100) {
        Write-Host "  [goblin100] WARN: builder failed -- /tickets may be mixer-only" -ForegroundColor Yellow
        return $false
    }
    $TicketsLatestJson = Join-Path $WebOutDir "tickets_latest.json"
    $uiDst = Join-Path $CanonicalPlatformUiDir "tickets_latest.json"
    if ((Test-Path -LiteralPath $TicketsLatestJson) -and (Test-Path -LiteralPath (Split-Path $uiDst -Parent))) {
        Copy-Item $TicketsLatestJson $uiDst -Force -ErrorAction SilentlyContinue
    }
    return $true
}

function Run-GitPushGradeArtifacts {
    param(
        [string]$GradeDate,
        [string]$AlsoTicketEvalDate = ""
    )

    Write-Host ""
    Write-Host "[ GIT ] Pushing grade HTML for slate date $GradeDate ..." -ForegroundColor Cyan
    $candidates = @(
        "ui_runner/templates/slate_eval_$GradeDate.html",
        "ui_runner/templates/ticket_eval_$GradeDate.html",
        "ui_runner/templates/graded_props_$GradeDate.json"
    )
    if ($AlsoTicketEvalDate -and ($AlsoTicketEvalDate -ne $GradeDate) -and ($AlsoTicketEvalDate -match '^\d{4}-\d{2}-\d{2}$')) {
        $candidates += "ui_runner/templates/ticket_eval_$AlsoTicketEvalDate.html"
    }
    $toStage = @()
    foreach ($rel in $candidates) {
        $full = Join-Path $Root ($rel -replace "/", "\")
        if (Test-Path $full) { $toStage += $rel }
    }
    if (-not $toStage.Count) {
        Write-Host "  No slate_eval / ticket_eval / graded_props found for $GradeDate -- nothing to push" -ForegroundColor DarkGray
        "$Date $(Get-Date -Format 'HH:mm:ss') - GRADE PUSH SKIP (no grade artifacts for $GradeDate)" | Out-File -FilePath (Join-Path $Root "git_push_log.txt") -Append -Encoding utf8
        return
    }

    $MainRoot = Get-MainWorktreeRoot
    if (-not $MainRoot) {
        Write-Host "  FAILED: no worktree has main checked out" -ForegroundColor Yellow
        return
    }
    $stashed = $false
    Push-Location $MainRoot
    try {
        if (($MainRoot -ne $Root) -and (git status --porcelain)) {
            git stash push -m "proporacle-grade-publish-temp" 2>&1 | Out-Null
            if ($LASTEXITCODE -eq 0) { $stashed = $true }
        }
        git pull --ff-only origin main 2>&1 | Out-Null
        foreach ($rel in $toStage) {
            $src = Join-Path $Root ($rel -replace "/", "\")
            $dst = Join-Path $MainRoot ($rel -replace "/", "\")
            $samePath = $false
            try {
                if ((Test-Path -LiteralPath $src) -and (Test-Path -LiteralPath $dst)) {
                    $samePath = (
                        [IO.Path]::GetFullPath($src).TrimEnd('\') -eq
                        [IO.Path]::GetFullPath($dst).TrimEnd('\')
                    )
                }
            } catch { $samePath = ($src -eq $dst) }
            if (-not $samePath) {
                New-Item -ItemType Directory -Path (Split-Path $dst -Parent) -Force | Out-Null
                Copy-Item -LiteralPath $src -Destination $dst -Force
            }
            git add -f -- $rel 2>&1 | Out-Null
            Write-Host "    staged: $rel" -ForegroundColor DarkGray
        }
        $msg = "chore: grades $GradeDate $(Get-Date -Format 'HH:mm')"
        git commit -m $msg 2>&1 | Out-Null
        if ($LASTEXITCODE -eq 0) {
            $pushOut = git push origin main 2>&1
            foreach ($line in $pushOut) { Write-Host "    $line" -ForegroundColor DarkGray }
            Write-Host "  OK - Grade HTML pushed to origin/main" -ForegroundColor Green
            "$Date $(Get-Date -Format 'HH:mm:ss') - GRADE PUSHED: $msg" | Out-File -FilePath (Join-Path $Root "git_push_log.txt") -Append -Encoding utf8
        } else {
            Write-Host "  No git changes for grade HTML (already on main?)" -ForegroundColor DarkGray
        }
    } finally {
        if ($stashed) { git stash pop 2>&1 | Out-Null }
        Pop-Location
    }
}

# Run-PostPipelineGrader is defined in run_post_pipeline_grader.ps1 (dot-sourced above).

# -- Alt-book fetch (Underdog + DraftKings); failures are non-fatal for combined ----------
function Invoke-AltBookPy {
    param(
        [string]$Label,
        [string]$RelScript,
        [string]$Arguments,
        [int]$TimeoutSeconds = 600
    )
    Write-Host "  --> $Label" -ForegroundColor Yellow
    Push-Location $Root
    try {
        $argArray = @(ConvertTo-PyArgArray $Arguments)
        Write-Host "        CMD: py -3.14 $RelScript $($argArray -join ' ')" -ForegroundColor DarkGray
        Write-Host "        Timeout: ${TimeoutSeconds}s (hard)" -ForegroundColor DarkGray
        $job = Start-Job -ScriptBlock {
            param($Payload)
            Set-Location $Payload.Dir
            $env:PYTHONUTF8 = "1"
            $env:PYTHONIOENCODING = "utf-8"
            if ($Payload.Args.Count -gt 0) {
                $output = & py -3.14 $Payload.Script @($Payload.Args) 2>&1
            } else {
                $output = & py -3.14 $Payload.Script 2>&1
            }
            [pscustomobject]@{ Output = $output; Exit = [int]$LASTEXITCODE }
        } -ArgumentList @{ Dir = (Get-Location).Path; Script = $RelScript; Args = $argArray }
        $completed = Wait-Job -Job $job -Timeout $TimeoutSeconds
        if (-not $completed) {
            Stop-Job -Job $job -ErrorAction SilentlyContinue
            Remove-Job -Job $job -Force -ErrorAction SilentlyContinue
            Write-Host "      [alt-books] WARN timeout after ${TimeoutSeconds}s (continuing)" -ForegroundColor Yellow
            return
        }
        $result = Receive-Job -Job $job
        Remove-Job -Job $job -Force -ErrorAction SilentlyContinue
        $output = @($result.Output)
        $exit = [int]$result.Exit
        foreach ($line in $output) { Write-Host "        $line" -ForegroundColor DarkGray }
        if ($exit -ne 0) {
            Write-Host "      [alt-books] WARN exit $exit (continuing)" -ForegroundColor Yellow
        } else {
            Write-Host "      OK" -ForegroundColor Green
        }
    } catch {
        Write-Host "      [alt-books] WARN: $_" -ForegroundColor Yellow
    } finally {
        Pop-Location
    }
}

function Invoke-AltBookFetches {
    $skipEnv = "$($env:PROPORACLE_SKIP_ALT_BOOKS)".Trim().ToLowerInvariant()
    $skipAlt = $SkipAltBooks -or ($skipEnv -in @("1", "true", "yes"))
    $skipVegasEnv = "$($env:PROPORACLE_SKIP_VEGAS)".Trim().ToLowerInvariant()
    $skipVegas = $SkipVegas -or ($skipVegasEnv -in @("1", "true", "yes"))
    if ($skipVegas) {
        Write-Host "  [alt-books] -SkipVegas set. Odds API player-prop fetch is not called." -ForegroundColor DarkGray
    } else {
        Write-Host "  [alt-books] scripts/fetch_vegas_player_props.py is not in the repo -- not called. An existing vegas_props.csv is still passed through." -ForegroundColor DarkGray
    }
    $UdScript    = Join-Path $Root "scripts\fetch_underdog_pickem.py"
    $DkScript    = Join-Path $Root "scripts\fetch_draftkings_player_props.py"
    $MergeScript = Join-Path $Root "scripts\merge_draftkings_pickem_csvs.py"
    if (-not (Test-Path $OutDir)) { New-Item -ItemType Directory -Force -Path $OutDir | Out-Null }

    if ($skipAlt) {
        Write-Host "  [alt-books] Underdog/DraftKings skipped (-SkipAltBooks or PROPORACLE_SKIP_ALT_BOOKS)" -ForegroundColor DarkGray
    } else {
        Write-Host "  [alt-books] Fetching Underdog + DraftKings for cross-book columns..." -ForegroundColor Cyan
        $UdOut = Join-Path $OutDir "underdog_props.csv"
        if (Test-Path $UdScript) {
            Invoke-AltBookPy "Underdog pick'em (ALL sports)" ".\scripts\fetch_underdog_pickem.py" "--sport ALL --output `"$UdOut`" --min-rows 0"
        } else {
            Write-Host "  [alt-books] WARN missing scripts\fetch_underdog_pickem.py" -ForegroundColor Yellow
        }

        $dkFiles = [System.Collections.Generic.List[string]]::new()
        if (Test-Path $DkScript) {
            foreach ($row in @(
                @{ league = "mlb"; name = "dk_props_mlb.csv" },
                @{ league = "wnba"; name = "dk_props_wnba.csv" },
                @{ league = "soccer"; name = "dk_props_soccer.csv" },
                @{ league = "tennis"; name = "dk_props_tennis.csv" },
                @{ league = "nba"; name = "dk_props_nba.csv" },
                @{ league = "nhl"; name = "dk_props_nhl.csv" },
                @{ league = "cbb"; name = "dk_props_cbb.csv" },
                @{ league = "nfl"; name = "dk_props_nfl.csv" },
                @{ league = "cfb"; name = "dk_props_cfb.csv" }
            )) {
                if (-not (Test-SportOn $row.league)) {
                    Write-Host "  [alt-books] SKIP DraftKings $($row.league.ToUpper()) (inactive sport)" -ForegroundColor DarkGray
                    continue
                }
                $part = Join-Path $OutDir $row.name
                Invoke-AltBookPy "DraftKings $($row.league.ToUpper())" ".\scripts\fetch_draftkings_player_props.py" "--league $($row.league) -o `"$part`""
                if (Test-Path $part) { [void]$dkFiles.Add($part) }
                # One 403 blocks every league; the fetcher writes this marker and later runs skip until it expires.
                $dkBlock = Join-Path $Root "data\cache\draftkings_blocked.json"
                $dkUntil = 0
                if (Test-Path $dkBlock) { try { $dkUntil = [double]((Get-Content $dkBlock -Raw | ConvertFrom-Json).until_epoch) } catch { $dkUntil = 0 } }
                if ($dkUntil -gt [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()) {
                    Write-Host "  [alt-books] DraftKings blocked (403) -- skipping remaining leagues" -ForegroundColor Yellow
                    break
                }
            }
            $DkAll = Join-Path $OutDir "draftkings_props_all.csv"
            if ($dkFiles.Count -gt 0 -and (Test-Path $MergeScript)) {
                $inList = ($dkFiles | ForEach-Object { "`"$_`"" }) -join " "
                Invoke-AltBookPy "Merge DraftKings CSVs" ".\scripts\merge_draftkings_pickem_csvs.py" "--inputs $inList -o `"$DkAll`""
            } elseif ($dkFiles.Count -gt 0 -and -not (Test-Path $MergeScript)) {
                Write-Host "  [alt-books] WARN missing merge_draftkings_pickem_csvs.py -- using first league file only" -ForegroundColor Yellow
                Copy-Item $dkFiles[0] $DkAll -Force -ErrorAction SilentlyContinue
            }
        } else {
            Write-Host "  [alt-books] WARN missing scripts\fetch_draftkings_player_props.py" -ForegroundColor Yellow
        }
    }

}

# -- Helper: run combined, auto-detect all sports on disk ---------------------
function Run-Combined {
    param([string]$Reason = "")
    if ($SkipCombined) {
        Write-Host "  [pipeline] Skipping combined (-SkipCombined)" -ForegroundColor DarkGray
        return $true
    }
    if ($script:CombinedRanThisSession) {
        Write-Host "  [pipeline] Skipping duplicate Run-Combined call" -ForegroundColor DarkGray
        return $true
    }
    $script:CombinedRanThisSession = $true
    $env:PYTHONUNBUFFERED = "1"
    Write-Host ""
    $label = if ($Reason) { "[ COMBINED SLATE -- $Reason ]" } else { "[ COMBINED SLATE ]" }
    Write-Host $label -ForegroundColor Magenta
    Write-Host ""

    # Clean up any stale root-level combined_slate_tickets files from previous runs
    Get-ChildItem -Path $Root -Filter "combined_slate_tickets_*.xlsx" | Remove-Item -Force -ErrorAction SilentlyContinue

    Write-Host "  [combined] Step8 inputs: auto-resolve in combined_slate_tickets.py (outputs\$Date\ + Sports\...)" -ForegroundColor DarkGray

    # Board first: publish the explorer as soon as dated step8 exists.
    # Ticket search and Goblin-100 must not hold the live site.
    $slateOutDir = if ($WebOutDir) { $WebOutDir } else { Join-Path $Root "ui_runner\templates" }
    $slateOnlyArgs = "--date $Date --tennis-date $TennisDate --soccer-date $Date --wnba-date $WnbaMlbExtraDate --mlb-date $WnbaMlbExtraDate --write-slate-web-only --web-outdir `"$slateOutDir`""
    $okSlate = Run-Step "Slate web JSON (board first)" $Root ".\scripts\combined_slate_tickets.py" $slateOnlyArgs
    if ($okSlate) {
        if ($SkipPush) {
            Write-Host "  [git] Board JSON written; skipping live publish (-SkipPush)" -ForegroundColor DarkGray
        } else {
            Publish-LiveSiteJsonToMain -CommitMessage "chore: live slate $Date $(Get-Date -Format 'HH:mm')"
        }
    } else {
        Write-Host "  [combined] WARN: board-first slate write failed; continuing to tickets" -ForegroundColor Yellow
    }

    Invoke-AltBookFetches

    $CombinedOut  = Join-Path $Root "combined_slate_tickets_$Date.xlsx"
    $CombinedArgs = ""

    if (-not $SkipAltBooks) {
        $UdCsv = Join-Path $OutDir "underdog_props.csv"
        $DkAll = Join-Path $OutDir "draftkings_props_all.csv"
        $DkNba = Join-Path $OutDir "draftkings_props_nba.csv"
        if (Test-Path $UdCsv) {
            $CombinedArgs += " --underdog-csv `"$UdCsv`""
            Write-Host "  [alt-books] Passing Underdog CSV" -ForegroundColor DarkGray
        }
        if (Test-Path $DkAll) {
            $CombinedArgs += " --draftkings-csv `"$DkAll`""
            Write-Host "  [alt-books] Passing DraftKings merged CSV" -ForegroundColor DarkGray
        } elseif (Test-Path $DkNba) {
            $CombinedArgs += " --draftkings-csv `"$DkNba`""
            Write-Host "  [alt-books] Passing DraftKings NBA CSV" -ForegroundColor DarkGray
        }
    }
    $LvCsv = Join-Path $OutDir "vegas_props.csv"
    if (Test-Path $LvCsv) {
        $CombinedArgs += " --vegas-csv `"$LvCsv`""
        Write-Host "  [alt-books] Passing Vegas CSV" -ForegroundColor DarkGray
    }

    # Keep strict date checks for NBA-family slates so /tickets never shows yesterday as today.
    # --also-win-rate: emit tickets_winrate_latest.json in the same process (no 2nd Python launch).
    # TicketGenStarts: 0 → env PROPORACLE_TICKET_GEN_STARTS → default 64 (AM). Mid-day: pass 8-16.
    $ticketStarts = 64
    if ($TicketGenStarts -gt 0) {
        $ticketStarts = [Math]::Max(1, $TicketGenStarts)
    } elseif ($env:PROPORACLE_TICKET_GEN_STARTS -match '^\d+$' -and [int]$env:PROPORACLE_TICKET_GEN_STARTS -gt 0) {
        $ticketStarts = [int]$env:PROPORACLE_TICKET_GEN_STARTS
    }
    Write-Host "  [combined] ticket-gen-starts=$ticketStarts" -ForegroundColor DarkGray
    # Strict slate date only. Tennis uses --tennis-date (ET today+2 window inside
    # tennis loaders); soccer uses --soccer-date. Do NOT pass
    # --allow-cross-date-fallback -- that pulled prior-day NFL/CBB/CFB onto /tickets.
    $CombinedArgs += " --date $Date --tennis-date $TennisDate --soccer-date $Date --wnba-date $WnbaMlbExtraDate --mlb-date $WnbaMlbExtraDate --output `"$CombinedOut`" --tiers A,B --min-hit-rate 0.65 --min-edge -0.25 --max-tickets 15 --max-ticket-legs 4 --ticket-gen-starts $ticketStarts --nba-structured-variants 8 --ticket-candidate-sort l5_gap --prioritize-ticket-hit --write-web --merge-web-latest --web-outdir `"$WebOutDir`" --max-legs 4 --min-leg-prob 0.62"
    $middayRebuild = ($TicketGenStarts -gt 0 -and $TicketGenStarts -le 32)
    $skipWinRate = $middayRebuild -or ("$($env:SKIP_TICKET_SIDECARS)".Trim() -in @("1", "true", "yes")) -or ("$($env:PROPORACLE_CORE_PATH)".Trim() -eq "1")
    if ($skipWinRate) {
        Write-Host "  [combined] skipping --also-win-rate (mid-day TicketGenStarts or SKIP_TICKET_SIDECARS)" -ForegroundColor DarkGray
    } else {
        $CombinedArgs += " --also-win-rate --win-rate-output `"$(Join-Path $OutDir "winrate_tickets_$Date.xlsx")`""
    }
    if (-not $WebEvOnly) {
        $CombinedArgs += " --no-web-ev-gate"
    }
    $CombinedArgs = $CombinedArgs.Trim()

    $okC = Run-Step "Combined Slate + Tickets" $Root ".\scripts\combined_slate_tickets.py" $CombinedArgs

    if ($okC) {
        $WinrateJson = Join-Path $WebOutDir "tickets_winrate_latest.json"
        $HighLegDatedJson = Join-Path $UiDataDir "combined_slate_tickets_high_leg_$Date.json"
        if (Test-Path $WinrateJson) {
            if (-not (Test-Path $HighLegDatedJson)) {
                Copy-Item $WinrateJson $HighLegDatedJson -Force -ErrorAction SilentlyContinue
            }
            Write-Host "  [win-rate] OK (same-process) -> $WinrateJson" -ForegroundColor Green
            if (Test-Path $HighLegDatedJson) {
                Write-Host "  Saved -> $HighLegDatedJson (win-rate panel; separate from main 2-4 leg + long 5-6 leg tracks)" -ForegroundColor Green
            }
        } else {
            Write-Host "  [win-rate] WARN: tickets_winrate_latest.json missing after combined pass." -ForegroundColor Yellow
        }
        $LongParlayDatedJson = Join-Path $UiDataDir "combined_slate_tickets_long_parlay_$Date.json"
        if (Test-Path $LongParlayDatedJson) {
            Write-Host "  Long-parlay JSON (5-6 leg): $LongParlayDatedJson" -ForegroundColor Green
        }
        # Keep Matchup Edge JSON in lockstep with combined slate/ticket publish.
        # Includes WNBA (slate_sport_wnba.json) -- must run after --write-web writes all slate_sport_*.json.
        # Per-sport failures (e.g. NHL off-season) must not abort MLB/WNBA/Tennis publish.
        # Hard timeout: a wedged --sport all (CPU-idle py launcher) previously blocked
        # mid-day refresh from ever reaching post-pipeline payout UPDATE → empty /tickets.
        $matchupEdgeTimeoutSec = 600
        if ($env:PROPORACLE_MATCHUP_EDGE_TIMEOUT_SEC -match '^\d+$' -and [int]$env:PROPORACLE_MATCHUP_EDGE_TIMEOUT_SEC -gt 0) {
            $matchupEdgeTimeoutSec = [int]$env:PROPORACLE_MATCHUP_EDGE_TIMEOUT_SEC
        }
        $skipMatchupEdge = $SkipFetch.IsPresent -or $middayRebuild -or ("$($env:SKIP_MATCHUP_EDGE)".Trim() -in @("1", "true", "yes")) -or ("$($env:PROPORACLE_CORE_PATH)".Trim() -eq "1")
        if ($skipMatchupEdge) {
            Write-Host "  [matchup-edge] skipped (SkipFetch / mid-day TicketGenStarts; 1AM still rebuilds)" -ForegroundColor DarkGray
        } else {
        $okMatchupEdge = Run-Step "Build Matchup Edge JSON (all sports)" $Root ".\scripts\build_matchup_edge_json.py" "--sport all" -TimeoutSeconds $matchupEdgeTimeoutSec
        if (-not $okMatchupEdge) {
            Write-Host "  [matchup-edge] WARN: full build failed/timed out -- retrying active summer sports individually..." -ForegroundColor Yellow
            foreach ($meSport in @("mlb", "wnba", "soccer", "tennis")) {
                if (-not (Test-SportOn $meSport)) { continue }
                if ($meSport -eq "wnba" -and $WNBAOffSeason -and -not $ForceWNBA.IsPresent) {
                    Write-Host "  [matchup-edge] SKIP wnba (All-Star pause until $WNBA_SEASON_RESUME)" -ForegroundColor DarkGray
                    continue
                }
                $meOk = Run-Step "Build Matchup Edge ($meSport)" $Root ".\scripts\build_matchup_edge_json.py" "--sport $meSport" -TimeoutSeconds ([Math]::Max(180, [int]($matchupEdgeTimeoutSec / 2)))
                if (-not $meOk) {
                    Write-Host "  [matchup-edge] WARN: $meSport still failed; panel may be stale." -ForegroundColor Yellow
                }
            }
        }
        }
        $datedCombinedPath = Join-Path $OutDir "combined_slate_tickets_$Date.xlsx"
        # REMOVED: HHmmss snapshot caused resolver ambiguity in build_ticket_eval.py.
        # No downstream consumer used this file. Use --slate override if a specific
        # snapshot is needed for debugging.
        Copy-Item $CombinedOut $datedCombinedPath -Force -ErrorAction SilentlyContinue
        $toGradeTomorrowPath = Join-Path $OutDir "combined_slate_tickets_${Date}_to_grade_tomorrow.xlsx"
        Copy-Item $CombinedOut $toGradeTomorrowPath -Force -ErrorAction SilentlyContinue
        $canonicalCombinedPath = Join-Path $CanonicalOutDir "combined_slate_tickets_$Date.xlsx"
        $canonicalFrozenPath = Join-Path $CanonicalOutDir "combined_slate_tickets_${Date}_to_grade_tomorrow.xlsx"
        Copy-Item $CombinedOut $canonicalCombinedPath -Force -ErrorAction SilentlyContinue
        Copy-Item $CombinedOut $canonicalFrozenPath -Force -ErrorAction SilentlyContinue
        # Grade pool is owned by ticket_run_archive (union of runs). Do NOT overwrite it
        # with pruned live tickets_latest.json -- that would erase historical slips needed to grade.
        $TicketsLatestJson = Join-Path $WebOutDir "tickets_latest.json"
        $DatedTicketsJson  = Join-Path $UiDataDir "combined_slate_tickets_$Date.json"
        if (Test-Path $TicketsLatestJson) {
            if (Test-Path $DatedTicketsJson) {
                $stamp = Get-Date -Format "yyyyMMdd_HHmmss"
                $backupPath = Join-Path $UiDataBackupsDir "combined_slate_tickets_${Date}.bak_$stamp.json"
                Copy-Item $DatedTicketsJson $backupPath -Force -ErrorAction SilentlyContinue
                Write-Host "  [ticket-run] kept grade pool $DatedTicketsJson (backup -> $backupPath)" -ForegroundColor DarkGray
            } else {
                # First emit of the day: seed grade pool from live if archive helper missed it.
                Copy-Item $TicketsLatestJson $DatedTicketsJson -Force -ErrorAction SilentlyContinue
                Write-Host "  Saved grade pool seed -> $DatedTicketsJson" -ForegroundColor Green
            }
            # Always archive the live emit as its own run (idempotent merge into grade pool).
            try {
                py -3.14 -X utf8 (Join-Path $Root "scripts\ticket_run_archive.py") `
                    --archive $TicketsLatestJson --date $Date --source "pipeline_live_snapshot" | Out-Host
            } catch {
                Write-Host "  [ticket-run] WARN: archive from tickets_latest failed: $($_.Exception.Message)" -ForegroundColor Yellow
            }
        } else {
            Write-Host "  [warn] Missing tickets_latest.json; skipped ticket-run archive." -ForegroundColor Yellow
        }
        # Canonical platform UI snapshots (templates consumed by web app).
        foreach ($uiName in @(
            "tickets_latest.html",
            "tickets_latest.json",
            "slate_latest.json",
            "ticket_eval_$Date.html",
            "slate_eval_$Date.html",
            "graded_props_$Date.json"
        )) {
            $uiSrc = Join-Path $WebOutDir $uiName
            $uiDst = Join-Path $CanonicalPlatformUiDir $uiName
            if (Test-Path $uiSrc) {
                Copy-Item $uiSrc $uiDst -Force -ErrorAction SilentlyContinue
                Write-Host "  Saved -> $uiDst" -ForegroundColor Green
            }
        }
        # Mobile bundle: skip inside Combined. STEP D-MOBILE runs it right after the card.
        Write-Host "  [mobile] skipped inside Combined -- STEP D-MOBILE runs after the card." -ForegroundColor DarkGray
        $bundleOk = $true
        # Canonical mobile app snapshots (bundled mobile/www artifacts).
        foreach ($mobileName in @(
            "index.html",
            "tickets.html",
            "grades.html",
            "income.html",
            "payout.html",
            "slate_latest.json",
            "tickets_latest.json",
            "pipeline_status.json",
            "slate_display_date.json"
        )) {
            $mobileSrc = Join-Path $MobileWwwDir $mobileName
            $mobileDst = Join-Path $CanonicalMobileAppDir $mobileName
            if (Test-Path $mobileSrc) {
                Copy-Item $mobileSrc $mobileDst -Force -ErrorAction SilentlyContinue
                Write-Host "  Saved -> $mobileDst" -ForegroundColor Green
            }
        }
        # REMOVED: depended on HHmmss snapshot (see above). Re-implement using
        # tickets_latest.json diff if count-compare is needed in future.

        Remove-Item $CombinedOut -Force -ErrorAction SilentlyContinue
        Write-Host "  Saved -> $datedCombinedPath" -ForegroundColor Green
        Write-Host "  Saved -> $toGradeTomorrowPath" -ForegroundColor Green
        Write-Host "  Saved -> $canonicalCombinedPath" -ForegroundColor Green
        Write-Host "  Saved -> $canonicalFrozenPath" -ForegroundColor Green
        $g100Ok = Invoke-Goblin100DualCard -SlateDate $Date
        if (-not $g100Ok) {
            Write-Host "  [goblin100] WARN: Goblin-100 rebuild failed; publishing mixer /tickets" -ForegroundColor Yellow
        }
        # Scrape the live tickets card so N-correct floors come from PrizePicks.
        $skipLivePay = $SkipLivePayoutCapture -or ($env:PROPORACLE_SKIP_LIVE_PAYOUT -eq "1")
        if ($skipLivePay) {
            Write-Host "  [PAYOUT] Skipping live CDP capture (-SkipLivePayoutCapture / PROPORACLE_SKIP_LIVE_PAYOUT=1)" -ForegroundColor DarkGray
        } else {
            $livePayScript = Join-Path $Root "scripts\run_live_payout_capture.ps1"
            $TicketsLatestJson = Join-Path $WebOutDir "tickets_latest.json"
            $cdpTickets = if (Test-Path -LiteralPath $TicketsLatestJson) { $TicketsLatestJson } else { $DatedTicketsJson }
            if (Test-Path -LiteralPath $livePayScript) {
                try {
                    & $livePayScript -Date $Date -Root $Root -TicketsPath $cdpTickets
                } catch {
                    Write-Host "  [PAYOUT] WARN: live payout capture error (non-blocking): $_" -ForegroundColor Yellow
                }
            } else {
                Write-Host "  [PAYOUT] WARN: run_live_payout_capture.ps1 missing" -ForegroundColor Yellow
            }
        }
        if ($RunPayoutEngine -and $ppCooldown.Active) {
            Write-Host ("[PAYOUT ENGINE] {0}" -f $ppCooldown.Message) -ForegroundColor Yellow
        } elseif ($RunPayoutEngine) {
            Write-Host "[PAYOUT ENGINE] Fetching exact multipliers from PrizePicks..." -ForegroundColor Magenta
            try {
                Push-Location $Root
                $payoutOut = py -3.14 ".\scripts\fetch_prizepicks_payouts.py" --date $Date 2>&1
                $payoutExit = $LASTEXITCODE
                foreach ($line in $payoutOut) { Write-Host "    $line" -ForegroundColor DarkGray }
                if ($payoutExit -ne 0) {
                    Write-Host "[PAYOUT ENGINE] WARN: exited $payoutExit" -ForegroundColor Yellow
                }
            } catch {
                Write-Host "[PAYOUT ENGINE] WARN: $_" -ForegroundColor Yellow
            } finally {
                Pop-Location
            }
        }
        if ($SkipPush) {
            Write-Host "  [git] Skipping push (-SkipPush)" -ForegroundColor DarkGray
        } else {
            Run-GitPush
        }
        try {
            Run-PostPipelineGrader
        } catch {
            Write-Host "[PostGrader] WARN: $_" -ForegroundColor Yellow
        }
    } else {
        Write-Host "  Combined FAILED" -ForegroundColor Red
    }
    Write-Host ""
    return $okC
}

# -- Helper: print elapsed + done banner --------------------------------------
function Print-Done {
    $Elapsed = (Get-Date) - $StartTime
    Write-Host "======================================================" -ForegroundColor Cyan
    $elapsedText = "{0:00}:{1:00}:{2:00}" -f [int]$Elapsed.TotalHours, $Elapsed.Minutes, $Elapsed.Seconds
    Write-Host ("  DONE  -- Elapsed: {0}" -f $elapsedText) -ForegroundColor Cyan
    Write-Host "======================================================" -ForegroundColor Cyan
    Write-Host ""
}

# =============================================================================
#  COMBINED ONLY  -- picks up every sport already on disk
# =============================================================================
if ($CombinedOnly) {
    $okCombined = Run-Combined "from existing outputs"
    Print-Done
    if (-not $okCombined) { exit 1 }
    exit 0
}

# =============================================================================
#  WNBA ONLY
# =============================================================================
if ($WNBAOnly) {
    if ($WNBAOffSeason -and -not $ForceWNBA.IsPresent) {
        Write-Host "  [WNBA] All-Star pause -- paused until $WNBA_SEASON_RESUME (use -ForceWNBA to run)" -ForegroundColor DarkGray
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{
            wnba = "off_season"
            wnba1h = "off_season"
            wnba1q = "off_season"
        }
        Run-Combined "after WNBA (all-star pause)"
        Print-Done
        exit 0
    }
    Write-Host "[ WNBA PIPELINE ]" -ForegroundColor Magenta
    Write-Host "  Delegating to scripts\run_wnba_pipeline.ps1 ..." -ForegroundColor DarkGray
    $wnbaPs1 = Join-Path $Root "scripts\run_wnba_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $wnbaPs1)) {
        Write-Host "  ERROR: WNBA runner not found: $wnbaPs1" -ForegroundColor Red
        exit 1
    }
    $wnbaInvoke = @{
        Date = $Date
    }
    # WNBA cache wipe only via scripts\run_wnba_pipeline.ps1 -RefreshCache (not NBA -RefreshCache).
    if ($SkipFetch) { $wnbaInvoke["SkipFetch"] = $true }
    $wnbaInvoke["HttpOnly"] = $true
    & $wnbaPs1 @wnbaInvoke
    $wnbaOk = ($LASTEXITCODE -eq 0)
    if ($wnbaOk) {
        Run-Combined "after WNBA"
    } else {
        Write-Host "  [WNBA] Skipping combined (pipeline reported failure)." -ForegroundColor Yellow
    }
    Print-Done
    if (-not $wnbaOk) { exit 1 }
    exit
}

# =============================================================================
#  NFL ONLY
# =============================================================================
if ($NFLOnly) {
    if ($NFLOffSeason) {
        Write-Host "  [NFL] Off-season -- paused until $NFL_SEASON_RESUME (preseason week 1; use -ForceNFL to run)" -ForegroundColor DarkGray
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ nfl = "off_season" }
        Run-Combined "after NFL (off-season)"
        Print-Done
        exit 0
    }
    Write-Host "[ NFL PIPELINE ]" -ForegroundColor Magenta
    $nflPs1 = Join-Path $Root "scripts\run_nfl_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $nflPs1)) {
        Write-Host "  ERROR: NFL runner not found: $nflPs1" -ForegroundColor Red
        exit 1
    }
    if ($SkipFetch) {
        & $nflPs1 -Date $Date -SkipFetch
    } else {
        & $nflPs1 -Date $Date
    }
    $nflOk = ($LASTEXITCODE -eq 0)
    if ($nflOk) {
        Run-Combined "after NFL"
    }
    Print-Done
    exit
}

# =============================================================================
#  NHL ONLY
# =============================================================================
if ($NHLOnly) {
    if ($NHLOffSeason) {
        Write-Host "  [NHL] Off-season -- paused until $NHL_SEASON_RESUME" -ForegroundColor DarkGray
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ nhl = "off_season" }
        Run-Combined "after NHL (off-season)"
        Print-Done
        exit 0
    }
    Write-Host "[ NHL PIPELINE ]" -ForegroundColor Magenta
    Write-Host ""
    $ok = $true
    if (-not $SkipFetch) { if ($ok) { $ok = Invoke-PrizePicksStep1Cascade -SportLabel "NHL" -WorkDir $NHLDir -ScriptRel ".\scripts\step1_fetch_prizepicks_nhl.py" -OutputPath "$NHLRunOutDir\step1_nhl_props.csv" -PipelineDate $Date -HttpArgs @("--league_id", "8", "--date", $Date, "--output", "$NHLRunOutDir\step1_nhl_props.csv", "--per-page", "250", "--max-pages", "20", "--api-retries", "2", "--fail-fast") } } else { Write-Host "  [NHL] Skipping step1 fetch -- using existing $NHLRunOutDir\step1_nhl_props.csv" -ForegroundColor DarkGray }
    if ($ok -and (Test-Step1NoSlate -CsvPath "$NHLRunOutDir\step1_nhl_props.csv" -TargetDate $Date)) {
        Write-Host "  [NHL] No slate today -- skipping steps 2-8." -ForegroundColor DarkGray
        Clear-NHLGeneratedOutputs -BaseDir $NHLRunOutDir
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ nhl = "no_slate" }
        Run-Combined "after NHL (no slate)"
        Print-Done
        exit 0
    }
    if ($ok) { $ok = Run-Step "NHL Step 2 - Attach Pick Types"  $NHLDir ".\scripts\step2_attach_picktypes_nhl.py"       "--input `"$NHLRunOutDir\step1_nhl_props.csv`" --output `"$NHLRunOutDir\step2_nhl_picktypes.csv`"" }
    if ($ok) { $ok = Run-Step "NHL Step 3 - Attach Defense"     $NHLDir ".\scripts\step3_attach_defense_nhl.py"         "--input `"$NHLRunOutDir\step2_nhl_picktypes.csv`" --output `"$NHLRunOutDir\step3_nhl_with_defense.csv`"" }
    if ($ok) { $ok = Run-Step "NHL Step 3b - Attach Goalies"    $NHLDir ".\scripts\step3b_attach_goalie_nhl.py"         "--input `"$NHLRunOutDir\step3_nhl_with_defense.csv`" --output `"$NHLRunOutDir\step3b_nhl_with_goalies.csv`"" }
    if ($ok) { $ok = Run-Step "NHL Step 4 - Player Stats"       $NHLDir ".\scripts\step4_attach_player_stats_nhl.py"    "--input `"$NHLRunOutDir\step3b_nhl_with_goalies.csv`" --output `"$NHLRunOutDir\step4_nhl_with_stats.csv`"" }
    if ($ok) { Invoke-NHLDpairsRefresh $Root "$NHLRunOutDir\step4_nhl_with_stats.csv" }
    if ($ok) { Invoke-NHLStep4b $NHLDir "$NHLRunOutDir\step4_nhl_with_stats.csv" }
    # Step 4d -- Injury context (ESPN); non-fatal
    if ($ok) {
        Write-Host "  --> NHL Step 4d - Injury Context" -ForegroundColor Cyan
        $NhlStep4d = Join-Path $NHLDir "scripts\step4d_attach_injury_context.py"
        Push-Location $Root
        try {
            & py -3.14 $NhlStep4d `
                --input  "$NHLRunOutDir\step4_nhl_with_stats.csv" `
                --output "$NHLRunOutDir\step4_nhl_with_stats.csv" `
                --date   $Date
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "[NHL] step4d injury context failed -- continuing without injury flags"
            }
        } finally {
            Pop-Location
        }
    }
    if ($ok) { $ok = Run-Step "NHL Step 5 - Line Hit Rates"     $NHLDir ".\scripts\step5_add_line_hit_rates_nhl.py"     "--input `"$NHLRunOutDir\step4_nhl_with_stats.csv`" --output `"$NHLRunOutDir\step5_nhl_hit_rates.csv`" --gamelog-cache cache\nhl_gamelog_cache.json" }
    if ($ok) { $ok = Run-Step "NHL Step 6 - Team Role Context"  $NHLDir ".\scripts\step6_team_role_context_nhl.py"      "--input `"$NHLRunOutDir\step5_nhl_hit_rates.csv`" --output `"$NHLRunOutDir\step6_nhl_role_context.csv`"" }
    if ($ok) {
        $NhlTop3Script = Join-Path $NHLDir "scripts\analyze_top_players_vs_defense.py"
        if (Test-Path -LiteralPath $NhlTop3Script) {
            Write-Host "  --> NHL Top-3 vs defense analysis (step7 input)" -ForegroundColor Yellow
            Push-Location $Root
            try {
                & py -3.14 $NhlTop3Script
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "      top3-vs-defense WARN (exit $LASTEXITCODE) -- continuing" -ForegroundColor Yellow
                } else {
                    Write-Host "      OK" -ForegroundColor Green
                }
            } finally { Pop-Location }
        }
    }
    if ($ok) { $ok = Run-Step "NHL Step 7 - Rank Props"         $NHLDir ".\scripts\step7_rank_props_nhl.py"             "--input `"$NHLRunOutDir\step6_nhl_role_context.csv`" --output `"$NHLRunOutDir\step7_nhl_ranked.xlsx`"" }
    if ($ok) { $ok = Invoke-PropOracleStep7b "NHL" "$NHLRunOutDir\step7_nhl_ranked.xlsx" }
    if ($ok) { $ok = Run-Step "NHL Step 8 - Direction Context"  $NHLDir (Join-Path $SportsRoot "NHL\scripts\step8_add_direction_context_nhl.py")  "--input `"$NHLRunOutDir\step7_nhl_ranked.xlsx`" --output `"$NHLRunOutDir\step8_nhl_direction_clean.xlsx`" --date $Date" }
    if ($ok) {
        $NhlMeScript = Join-Path $NHLDir "scripts\build_nhl_matchup_edge_json.py"
        $NhlStep8Csv = Join-Path $NHLDir "step8_nhl_direction_clean.csv"
        $NhlStep8Xlsx = Join-Path $NHLRunOutDir "step8_nhl_direction_clean.xlsx"
        if (Test-Path -LiteralPath $NhlMeScript) {
            Write-Host "  --> NHL -- Rebuild matchup edge JSON (dedicated builder, post-step8)" -ForegroundColor Yellow
            Push-Location $Root
            try {
                $meArgs = @($NhlMeScript)
                if (Test-Path -LiteralPath $NhlStep8Xlsx) {
                    $meArgs += @("--slate", $NhlStep8Xlsx)
                } elseif (Test-Path -LiteralPath $NhlStep8Csv) {
                    $meArgs += @("--slate", $NhlStep8Csv)
                }
                & py -3.14 @meArgs
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "      matchup-edge WARN (exit $LASTEXITCODE) -- continuing" -ForegroundColor Yellow
                } else {
                    Write-Host "      OK" -ForegroundColor Green
                }
            } finally { Pop-Location }
        }
    }
    Write-Host ""
    if ($ok) { Write-Host "  NHL complete." -ForegroundColor Green } else { Write-Host "  NHL FAILED." -ForegroundColor Red }
    if ($ok) { Run-Combined "after NHL" }
    Print-Done
    exit
}

# =============================================================================
#  MLB ONLY
# =============================================================================
if ($MLBOnly) {
    Write-Host "[ MLB PIPELINE ]" -ForegroundColor Magenta
    Write-Host ""
    $ok = $true
    if (-not $SkipFetch) {
        Clear-MLBGeneratedOutputs -BaseDir $MLBRunOutDir
        if ($ok) { $ok = Invoke-MLBStep1Fetch -WorkDir $MLBDir -PipelineDate $Date -OutputPath "$MLBRunOutDir\step1_mlb_props.csv" }
        if ($ok) {
            $mlbStep1Health = Get-MLBStep1DateHealth -CsvPath (Join-Path $MLBRunOutDir "step1_mlb_props.csv") -TargetDate $Date
            if (-not $mlbStep1Health.ok -and $mlbStep1Health.reason -notin @('empty_file', 'missing_file')) {
                Write-Host "  [MLB] Step1 date health failed ($($mlbStep1Health.reason)); clearing MLB outputs to avoid stale carry-over." -ForegroundColor Yellow
                Clear-MLBGeneratedOutputs -BaseDir $MLBRunOutDir
                $ok = $false
            }
        }
    } else {
        Write-Host "  [MLB] Skipping step1 fetch -- using existing $MLBRunOutDir\step1_mlb_props.csv" -ForegroundColor DarkGray
    }
    $mlbStep1Solo = Join-Path $MLBRunOutDir "step1_mlb_props.csv"
    if (Test-Step1NoSlate -CsvPath $mlbStep1Solo -TargetDate $Date) {
        Write-Host "  [MLB] step1 empty (0 props) -- skipping steps 2-8" -ForegroundColor DarkGray
        Clear-MLBGeneratedOutputs -BaseDir $MLBRunOutDir
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ mlb = "no_slate" }
        Run-Combined "after MLB (no slate)"
        Print-Done
        exit 0
    }
    if ($ok) { $ok = Run-Step "MLB Step 2 - Attach Pick Types"  $MLBDir ".\scripts\step2_attach_picktypes_mlb.py"       "--input `"$MLBRunOutDir\step1_mlb_props.csv`" --output `"$MLBRunOutDir\step2_mlb_picktypes.csv`" --id_lookup_timeout_s 6 --id_lookup_retries 2 --id_lookup_budget_s 180" }
    if ($ok) { $ok = Run-Step "MLB Step 3 - Attach Defense"     $MLBDir ".\scripts\step3_attach_defense_mlb.py"         "--input `"$MLBRunOutDir\step2_mlb_picktypes.csv`" --defense mlb_defense_summary.csv --output `"$MLBRunOutDir\step3_mlb_with_defense.csv`"" }
    # Large boards (8k+ props) routinely exceed 20m when Stats API is slow; keep headroom.
    if ($ok) { $ok = Run-Step "MLB Step 4 - Player Stats"       $MLBDir ".\scripts\step4_attach_player_stats_mlb.py"    "--input `"$MLBRunOutDir\step3_mlb_with_defense.csv`" --cache mlb_stats_cache.csv --output `"$MLBRunOutDir\step4_mlb_with_stats.csv`" --season $MLBSeasonYear" -TimeoutSeconds 3600 }
    # Step 4b -- Lineup context (batting order, confirmed starters); non-fatal
    if ($ok) {
        Write-Host "  --> MLB Step 4a - Pitching staff cache" -ForegroundColor Cyan
        $MlbPitchCtx = Join-Path $MLBDir "scripts\build_mlb_pitching_context.py"
        Push-Location $MLBDir
        try {
            & py -3.14 $MlbPitchCtx --date $Date --rotation-days 14
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "[MLB] pitching context cache failed -- step4b will run with stale/missing staff data"
            }
        } finally {
            Pop-Location
        }
    }
    if ($ok) {
        Write-Host "  --> MLB Step 4b - Lineup Context" -ForegroundColor Cyan
        $MlbStep4b = Join-Path $MLBDir "scripts\step4b_attach_lineup_context.py"
        Push-Location $Root
        try {
            & py -3.14 $MlbStep4b `
                --input  "$MLBRunOutDir\step4_mlb_with_stats.csv" `
                --output "$MLBRunOutDir\step4_mlb_with_stats.csv"
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "[MLB] step4b lineup context failed -- continuing without lineup flags"
            }
        } finally {
            Pop-Location
        }
    }
    # Step 4c -- Open-Meteo weather at first pitch (wind/temp); non-fatal
    if ($ok) {
        Write-Host "  --> MLB Step 4c - Weather Context" -ForegroundColor Cyan
        $MlbStep4c = Join-Path $MLBDir "scripts\step4c_attach_weather.py"
        Push-Location $Root
        try {
            & py -3.14 $MlbStep4c `
                --input  "$MLBRunOutDir\step4_mlb_with_stats.csv" `
                --output "$MLBRunOutDir\step4_mlb_with_stats.csv"
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "[MLB] step4c weather context failed -- continuing without weather flags"
            }
        } finally {
            Pop-Location
        }
    }
    # Step 4d -- Injury / IL context (ESPN); non-fatal
    if ($ok) {
        Write-Host "  --> MLB Step 4d - Injury Context" -ForegroundColor Cyan
        $MlbStep4d = Join-Path $MLBDir "scripts\step4d_attach_injury_context.py"
        Push-Location $Root
        try {
            & py -3.14 $MlbStep4d `
                --input  "$MLBRunOutDir\step4_mlb_with_stats.csv" `
                --output "$MLBRunOutDir\step4_mlb_with_stats.csv" `
                --date   $Date
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "[MLB] step4d injury context failed -- continuing without injury flags"
            }
        } finally {
            Pop-Location
        }
    }
    if ($ok -and $MLBVerify) {
        Write-Host ""
        Write-Host "  [MLBVerify] Step 1-4 completed. Health summary:" -ForegroundColor Cyan
        foreach ($name in @("step1_mlb_props.csv", "step2_mlb_picktypes.csv", "step3_mlb_with_defense.csv", "step4_mlb_with_stats.csv")) {
            $p = Join-Path $MLBRunOutDir $name
            if (Test-Path $p) {
                $rows = 0
                try { $rows = (Import-Csv -Path $p).Count } catch { $rows = -1 }
                $rowsText = if ($rows -ge 0) { "$rows rows" } else { "rows=unreadable" }
                Write-Host "    OK  $name  ($rowsText)" -ForegroundColor DarkGray
            } else {
                Write-Host "    MISS $name" -ForegroundColor Yellow
            }
        }
        Write-Host ""
        Write-Host "  MLB verify complete (stopped after Step 4)." -ForegroundColor Green
        Print-Done
        exit
    }
    if ($ok) { $ok = Run-Step "MLB Step 5 - Line Hit Rates"     $MLBDir ".\scripts\step5_add_line_hit_rates_mlb.py"     "--input `"$MLBRunOutDir\step4_mlb_with_stats.csv`" --output `"$MLBRunOutDir\step5_mlb_hit_rates.csv`" --compute10" }
    if ($ok) { $ok = Run-Step "MLB Step 6 - Team Role Context"  $MLBDir ".\scripts\step6_team_role_context_mlb.py"      "--input `"$MLBRunOutDir\step5_mlb_hit_rates.csv`" --output `"$MLBRunOutDir\step6_mlb_role_context.csv`"" }
    if ($ok) {
        $MlbTop3Script = Join-Path $MLBDir "scripts\analyze_top_hitters_vs_defense.py"
        if (Test-Path -LiteralPath $MlbTop3Script) {
            Write-Host "  --> MLB Top-3 vs pitching analysis (step7 input)" -ForegroundColor Yellow
            Push-Location $Root
            try {
                & py -3.14 $MlbTop3Script
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "      top3-vs-defense WARN (exit $LASTEXITCODE) -- continuing" -ForegroundColor Yellow
                } else {
                    Write-Host "      OK" -ForegroundColor Green
                }
            } finally { Pop-Location }
        }
    }
    if ($ok) { $ok = Run-Step "MLB Step 7 - Rank Props"         $MLBDir ".\scripts\step7_rank_props_mlb.py"             "--input `"$MLBRunOutDir\step6_mlb_role_context.csv`" --output `"$MLBRunOutDir\step7_mlb_ranked.xlsx`"" }
    if ($ok) { $ok = Invoke-PropOracleStep7b "MLB" "$MLBRunOutDir\step7_mlb_ranked.xlsx" }
    if ($ok) { $ok = Run-Step "MLB Step 8 - Direction Context"  $MLBDir (Join-Path $SportsRoot "MLB\scripts\step8_add_direction_context_mlb.py")  "--input `"$MLBRunOutDir\step7_mlb_ranked.xlsx`" --output `"$MLBRunOutDir\step8_mlb_direction.csv`" --xlsx `"$MLBRunOutDir\step8_mlb_direction_clean.xlsx`" --date $Date" }
    if ($ok) {
        $MlbMeScript = Join-Path $MLBDir "scripts\build_mlb_hitter_matchup_edge_json.py"
        $MlbStep8Csv = Join-Path $MLBDir "step8_mlb_direction.csv"
        $MlbStep8Xlsx = Join-Path $MLBRunOutDir "step8_mlb_direction_clean.xlsx"
        if (Test-Path -LiteralPath $MlbMeScript) {
            Write-Host "  --> MLB -- Rebuild hitter matchup edge JSON (dedicated builder, post-step8)" -ForegroundColor Yellow
            Push-Location $Root
            try {
                $meArgs = @($MlbMeScript)
                if (Test-Path -LiteralPath $MlbStep8Xlsx) {
                    $meArgs += @("--slate", $MlbStep8Xlsx)
                } elseif (Test-Path -LiteralPath $MlbStep8Csv) {
                    $meArgs += @("--slate", $MlbStep8Csv)
                }
                & py -3.14 @meArgs
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "      matchup-edge WARN (exit $LASTEXITCODE) -- continuing" -ForegroundColor Yellow
                } else {
                    Write-Host "      OK" -ForegroundColor Green
                }
            } finally { Pop-Location }
        }
    }
    if ($ok) { Publish-MlbStep8Artifacts -Reason "MLB-only" }
    Write-Host ""
    if ($ok) { Write-Host "  MLB complete." -ForegroundColor Green } else { Write-Host "  MLB FAILED." -ForegroundColor Red }
    if ($ok) { Run-Combined "after MLB" }
    Print-Done
    exit
}

# =============================================================================
#  SOCCER ONLY
# =============================================================================
if ($SoccerOnly) {
    Write-Host "[ SOCCER PIPELINE ]" -ForegroundColor Magenta
    Write-Host ""
    $ok = $true
    if (-not $SkipFetch) {
        if ($ok) {
            $ok = Invoke-PrizePicksStep1Cascade -SportLabel "Soccer" -WorkDir $SoccerDir `
                -ScriptRel ".\scripts\step1_fetch_prizepicks_soccer.py" `
                -OutputPath "$SoccerRunOutDir\step1_soccer_props.csv" `
                -PipelineDate $Date `
                -HttpArgs @("--league_id", "82", "--output", "$SoccerRunOutDir\step1_soccer_props.csv", "--date", $Date, "--include-tomorrow", "--max-retries", "2", "--fail-fast", "--no-world-cup")
        }
    } else {
        Write-Host "  [Soccer] Skipping step1 fetch -- using existing $SoccerRunOutDir\step1_soccer_props.csv" -ForegroundColor DarkGray
    }
    if ($ok -and (Test-Step1NoSlate -CsvPath "$SoccerRunOutDir\step1_soccer_props.csv" -TargetDate $Date)) {
        Write-Host "  [Soccer] No slate today -- skipping steps 2-8." -ForegroundColor DarkGray
        Clear-SoccerGeneratedOutputs -BaseDir $SoccerRunOutDir
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ soccer = "no_slate" }
        Run-Combined "after Soccer (no slate)"
        Print-Done
        exit 0
    }
    if ($ok) { $ok = Run-Step "Soccer Step 2 - Attach Pick Types"  $SoccerDir ".\scripts\step2_attach_picktypes_soccer.py"       "--input `"$SoccerRunOutDir\step1_soccer_props.csv`" --output `"$SoccerRunOutDir\step2_soccer_picktypes.csv`"" }
    if ($ok) {
        if ($SkipDefenseRefresh) {
            Write-Host "  [Soccer] Skipping defense refresh (-SkipDefenseRefresh) -- using cache\\soccer_defense_summary.csv" -ForegroundColor DarkGray
        } elseif (Test-SoccerDefenseReuseToday) {
            Write-Host "  [Soccer] Reusing today's defense summary -- skipping ESPN refresh" -ForegroundColor DarkGray
        } else {
            $ok = Run-Step "Soccer Defense Refresh"             $SoccerDir ".\scripts\soccer_defense_report.py"               "--out cache\soccer_defense_summary.csv"
        }
    }
    if ($ok) { $ok = Run-Step "Soccer Step 3 - Attach Defense"     $SoccerDir ".\scripts\step3_attach_defense_soccer.py"         "--input `"$SoccerRunOutDir\step2_soccer_picktypes.csv`" --defense cache\soccer_defense_summary.csv --output `"$SoccerRunOutDir\step3_soccer_with_defense.csv`"" }
    if ($ok) { $ok = Run-Step "Soccer Step 4 - Player Stats"       $SoccerDir ".\scripts\step4_attach_player_stats_soccer.py"    "--input `"$SoccerRunOutDir\step3_soccer_with_defense.csv`" --output `"$SoccerRunOutDir\step4_soccer_with_stats.csv`"" }
    if ($ok) { $ok = Run-Step "Soccer Step 5 - Line Hit Rates"     $SoccerDir ".\scripts\step5_add_line_hit_rates_soccer.py"     "--input `"$SoccerRunOutDir\step4_soccer_with_stats.csv`" --output `"$SoccerRunOutDir\step5_soccer_hit_rates.csv`" --compute10" }
    if ($ok) { $ok = Run-Step "Soccer Step 6 - Team Role Context"  $SoccerDir ".\scripts\step6_team_role_context_soccer.py"      "--input `"$SoccerRunOutDir\step5_soccer_hit_rates.csv`" --output `"$SoccerRunOutDir\step6_soccer_role_context.csv`"" }
    if ($ok) {
        $SoccerTop3Script = Join-Path $SoccerDir "scripts\analyze_top_players_vs_defense.py"
        if (Test-Path -LiteralPath $SoccerTop3Script) {
            Write-Host "  --> Soccer Top-3 vs defense analysis (step7 input)" -ForegroundColor Yellow
            Push-Location $Root
            try {
                & py -3.14 $SoccerTop3Script --slate-date $Date
                if ($LASTEXITCODE -ne 0) {
                    Write-Warning "[Soccer] top-3 defense analysis failed -- continuing"
                } else {
                    Write-Host "      OK" -ForegroundColor Green
                }
            } finally { Pop-Location }
        }
    }
    if ($ok) { $ok = Run-Step "Soccer Step 7 - Rank Props"         $SoccerDir ".\scripts\step7_rank_props_soccer.py"             "--input `"$SoccerRunOutDir\step6_soccer_role_context.csv`" --output `"$SoccerRunOutDir\step7_soccer_ranked.xlsx`"" }
    if ($ok) { $ok = Invoke-PropOracleStep7b "Soccer" "$SoccerRunOutDir\step7_soccer_ranked.xlsx" }
    if ($ok) { $ok = Run-Step "Soccer Step 8 - Direction Context"  $SoccerDir (Join-Path $SportsRoot "Soccer\scripts\step8_add_direction_context_soccer.py")  "--input `"$SoccerRunOutDir\step7_soccer_ranked.xlsx`" --sheet ALL --output `"$SoccerRunOutDir\step8_soccer_direction.csv`" --xlsx `"$SoccerRunOutDir\step8_soccer_direction_clean.xlsx`" --date $Date" }
    if ($ok) { Publish-SoccerStep8Artifacts -Reason "Soccer-only" }
    Write-Host ""
    if ($ok) { Write-Host "  Soccer complete." -ForegroundColor Green } else { Write-Host "  Soccer FAILED." -ForegroundColor Red }
    if ($ok) { Run-Combined "after Soccer" }
    Print-Done
    exit
}

# =============================================================================
#  GOLF ONLY  (PGA 1 + EUROGOLF 131 -- step1 fetch → step7 rank → step8 direction)
# =============================================================================
if ($GolfOnly) {
    Write-Host "[ GOLF PIPELINE ]" -ForegroundColor Magenta
    Write-Host ""
    function Invoke-GolfOnlyBoard {
        param(
            [string]$LeagueId,
            [string]$BoardOutDir,
            [string]$Label,
            [string]$DatedStep8Name
        )
        if (-not (Test-Path -LiteralPath $BoardOutDir)) {
            New-Item -ItemType Directory -Force -Path $BoardOutDir | Out-Null
        }
        Write-Host "  [$Label] Slate day (step8 filter): $Date ET  |  Bundle folder: $BoardOutDir" -ForegroundColor DarkGray
        $boardOk = $true
        $step1 = Join-Path $BoardOutDir "step1_golf_props.csv"
        if (-not $SkipFetch) {
            $boardOk = Invoke-PrizePicksStep1Cascade -SportLabel $Label -WorkDir $GolfDir `
                -ScriptRel ".\scripts\step1_fetch_prizepicks_golf.py" `
                -OutputPath $step1 `
                -SkipDateHealth `
                -HttpArgs @("--league_id", $LeagueId, "--per_page", "250", "--max_pages", "20", "--replace", "--output", $step1, "--retries", "2", "--fail-fast")
        } else {
            Write-Host "  [$Label] Skipping step1 fetch -- using existing $step1" -ForegroundColor DarkGray
        }
        if ($boardOk -and (Test-Step1NoSlate -CsvPath $step1 -SkipDateMatch)) {
            Write-Host "  [$Label] step1 empty (0 props) -- skipping steps 2-8" -ForegroundColor DarkGray
            Clear-GolfGeneratedOutputs -BaseDir $BoardOutDir
            return $true
        }
        if ($boardOk) {
            $boardOk = Run-Step "$Label Step 2 - Attach Context" $GolfDir ".\scripts\step2_attach_golf_context.py" "--input `"$step1`" --output `"$BoardOutDir\step2_golf_context.csv`""
        }
        if ($boardOk) {
            Push-Location $Root
            try {
                Write-Host "  --> $Label Step 4 - Player Round Stats" -ForegroundColor Yellow
                & py -3.14 "Sports\Golf\scripts\step4_attach_player_stats_golf.py" `
                    --input  "$BoardOutDir\step2_golf_context.csv" `
                    --output "$BoardOutDir\step4_golf_with_stats.csv" `
                    --cache  "Sports\Golf\cache\golf_round_cache.csv"
                if ($LASTEXITCODE -ne 0) {
                    Write-Warning "[$Label] step4 failed -- continuing without round history"
                }
                Write-Host "  --> $Label Step 5 - Line Hit Rates" -ForegroundColor Yellow
                & py -3.14 "Sports\Golf\scripts\step5_add_line_hit_rates_golf.py" `
                    --input  "$BoardOutDir\step4_golf_with_stats.csv" `
                    --output "$BoardOutDir\step5_golf_hit_rates.csv"
                if ($LASTEXITCODE -ne 0) {
                    Write-Warning "[$Label] step5 failed -- continuing without hit rates"
                }
            } finally {
                Pop-Location
            }
        }
        $step7Input = if (Test-Path -LiteralPath "$BoardOutDir\step5_golf_hit_rates.csv") {
            "$BoardOutDir\step5_golf_hit_rates.csv"
        } elseif (Test-Path -LiteralPath "$BoardOutDir\step4_golf_with_stats.csv") {
            "$BoardOutDir\step4_golf_with_stats.csv"
        } else {
            "$BoardOutDir\step2_golf_context.csv"
        }
        if ($boardOk) {
            $boardOk = Run-Step "$Label Step 7 - Rank Props" $GolfDir ".\scripts\step7_rank_props_golf.py" "--input `"$step7Input`" --output `"$BoardOutDir\step7_golf_ranked.xlsx`""
        }
        if ($boardOk) { $boardOk = Invoke-PropOracleStep7b $Label "$BoardOutDir\step7_golf_ranked.xlsx" $Date }
        if ($boardOk) {
            $boardOk = Run-Step "$Label Step 8 - Direction Context" $GolfDir ".\scripts\step8_add_direction_context_golf.py" "--input `"$BoardOutDir\step7_golf_ranked.xlsx`" --sheet ALL --output `"$BoardOutDir\step8_golf_direction.csv`" --xlsx `"$BoardOutDir\step8_golf_direction_clean.xlsx`" --date $Date"
        }
        if ($boardOk -and $DatedStep8Name) {
            Copy-DatedSlateOutput `
                -SourcePath (Join-Path $BoardOutDir "step8_golf_direction_clean.xlsx") `
                -DatedFileName $DatedStep8Name `
                -Label $Label
        }
        return $boardOk
    }
    $ok = Invoke-GolfOnlyBoard -LeagueId "1" -BoardOutDir $GolfRunOutDir -Label "Golf" -DatedStep8Name "step8_golf_direction_clean_$Date.xlsx"
    [void](Invoke-GolfOnlyBoard -LeagueId "131" -BoardOutDir $EuroGolfRunOutDir -Label "EuroGolf" -DatedStep8Name "step8_eurogolf_direction_clean_$Date.xlsx")
    $pgaEmpty = Test-Step1NoSlate -CsvPath (Join-Path $GolfRunOutDir "step1_golf_props.csv") -SkipDateMatch
    if ($pgaEmpty -and -not (Test-Path (Join-Path $GolfRunOutDir "step8_golf_direction_clean.xlsx"))) {
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ golf = "no_slate" }
        Run-Combined "after Golf (no slate)"
        Print-Done
        exit 0
    }
    Write-Host ""
    if ($ok) { Write-Host "  Golf complete." -ForegroundColor Green } else { Write-Host "  Golf FAILED." -ForegroundColor Red }
    if ($ok) { Run-Combined "after Golf" }
    Print-Done
    exit
}

# =============================================================================
#  TENNIS ONLY  (steps 1-8 + step7b)
# =============================================================================
if ($TennisOnly) {
    Write-Host "[ TENNIS PIPELINE ]" -ForegroundColor Magenta
    Write-Host ""
    Write-Host "  [Tennis] Slate day (step8 filter): $TennisDate ET  |  Bundle folder: outputs\$Date" -ForegroundColor DarkGray
    Write-Host "  [Tennis] Step1 loads the full PrizePicks tennis board (often spans several days). Step8 --date keeps only rows for $TennisDate." -ForegroundColor DarkGray
    $ok = $true
    if (-not $SkipFetch) {
        if ($ok) {
            $ok = Invoke-PrizePicksStep1Cascade -SportLabel "Tennis" -WorkDir $TennisDir `
                -ScriptRel ".\scripts\step1_fetch_prizepicks_tennis.py" `
                -OutputPath "$TennisRunOutDir\step1_tennis_props.csv" `
                -PipelineDate $TennisDate `
                -SkipDateHealth `
                -HttpArgs @("--league_id", "5", "--per_page", "250", "--max_pages", "20", "--replace", "--output", "$TennisRunOutDir\step1_tennis_props.csv", "--retries", "2", "--fail-fast")
        }
    } else {
        Write-Host "  [Tennis] Skipping step1 fetch -- using existing $TennisRunOutDir\step1_tennis_props.csv" -ForegroundColor DarkGray
    }
    $tennisStep1 = Join-Path $TennisRunOutDir "step1_tennis_props.csv"
    if ($ok -and ((-not (Test-Path -LiteralPath $tennisStep1)) -or (Test-Step1NoSlate -CsvPath $tennisStep1 -SkipDateMatch))) {
        Write-Host "  [Tennis] no slate -- skipping steps 2-8." -ForegroundColor DarkGray
        exit 0
    }
    $tennisStep2Args = "--input `"$TennisRunOutDir\step1_tennis_props.csv`" --output `"$TennisRunOutDir\step2_tennis_picktypes.csv`" --writeback-step1"
    if ($SkipFetch) {
        $tennisStep2Args += " --skip-pp-backfill"
        Write-Host "  [Tennis] Step2 uses doubles opp cache only (-SkipFetch; no PP API backfill)" -ForegroundColor DarkGray
    }
    if ($ok) { $ok = Run-Step "Tennis Step 2 - Attach Pick Types" $TennisDir ".\scripts\step2_attach_picktypes_tennis.py" $tennisStep2Args }
    if ($ok) { $ok = Run-Step "Tennis Step 3 - Defense Stub" $TennisDir ".\scripts\step3_defense_rankings_tennis.py" "--input `"$TennisRunOutDir\step2_tennis_picktypes.csv`" --output `"$TennisRunOutDir\step3_tennis_with_defense.csv`"" }
    if ($ok) { $ok = Run-Step "Tennis Step 4 - Player Stats + History" $TennisDir ".\scripts\step4_attach_player_stats_tennis.py" "--input `"$TennisRunOutDir\step3_tennis_with_defense.csv`" --output `"$TennisRunOutDir\step4_tennis_with_stats.csv`" --history-source both --history-n 20 --date $TennisDate" }
    if ($ok) {
        $ok = Run-Step "Tennis Step 4b - Surface context (Sackmann)" $TennisDir ".\scripts\step4b_attach_surface_context.py" "--input `"$TennisRunOutDir\step4_tennis_with_stats.csv`" --output `"$TennisRunOutDir\step4_tennis_with_stats.csv`" --date $TennisDate"
    }
    if ($ok) { $ok = Run-Step "Tennis Step 5 - Hit Rates" $TennisDir ".\scripts\step5_compute_hitrates_tennis.py" "--input `"$TennisRunOutDir\step4_tennis_with_stats.csv`" --output `"$TennisRunOutDir\step5_tennis_hit_rates.csv`" --compute10" }
    if ($ok) { $ok = Run-Step "Tennis Step 6 - Context" $TennisDir ".\scripts\step6_add_context_tennis.py" "--input `"$TennisRunOutDir\step5_tennis_hit_rates.csv`" --output `"$TennisRunOutDir\step6_tennis_role_context.csv`"" }
    if ($ok) { $ok = Run-Step "Tennis Step 7 - Rank Props" $TennisDir ".\scripts\step7_rank_props_tennis.py" "--input `"$TennisRunOutDir\step6_tennis_role_context.csv`" --output `"$TennisRunOutDir\step7_tennis_ranked.xlsx`"" }
    if ($ok) {
        $tennisStep7 = Join-Path $TennisRunOutDir "step7_tennis_ranked.xlsx"
        if (-not (Test-Path -LiteralPath $tennisStep7)) {
            Write-Host "  FAILED: [Tennis] step7 xlsx missing after step7: $tennisStep7" -ForegroundColor Red
            $ok = $false
        } else {
            $ok = Invoke-PropOracleStep7b "Tennis" $tennisStep7 $Date
        }
    }
    if ($ok) { $ok = Run-Step "Tennis Step 8 - Direction Context" $TennisDir (Join-Path $SportsRoot "Tennis\scripts\step8_add_direction_context_tennis.py") "--input `"$TennisRunOutDir\step7_tennis_ranked.xlsx`" --sheet ALL --output `"$TennisRunOutDir\step8_tennis_direction.csv`" --xlsx `"$TennisRunOutDir\step8_tennis_direction_clean.xlsx`" --date $TennisDate" }
    if ($ok) {
        Publish-TennisStep8Artifacts -Reason "Tennis-only"
    }
    Write-Host ""
    if ($ok) { Write-Host "  Tennis complete." -ForegroundColor Green } else { Write-Host "  Tennis FAILED." -ForegroundColor Red }
    if ($ok) { Run-Combined "after Tennis" }
    Print-Done
    exit
}

# =============================================================================
#  CFB ONLY  (College Football -- CBB-style steps 1-6)
# =============================================================================
if ($CFBOnly) {
    if ($CFBOffSeason) {
        Write-Host "  [CFB] Off-season -- paused until $CFB_SEASON_RESUME (Week 0; use -ForceCFB to run)" -ForegroundColor DarkGray
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ cfb = "off_season" }
        Run-Combined "after CFB (off-season)"
        Print-Done
        exit 0
    }
    Write-Host "[ CFB PIPELINE ]" -ForegroundColor Magenta
    Write-Host ""
    $ok = $true
    if (-not $SkipFetch) {
        if ($ok) {
            $ok = Invoke-PrizePicksStep1Cascade -SportLabel "CFB" -WorkDir $CFBDir `
                -ScriptRel ".\scripts\pipeline\step1_pp_cfb_scraper.py" `
                -OutputPath "$CFBRunOutDir\step1_cfb.csv" -PipelineDate $Date `
                -HttpArgs @("--league_id", "15", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--out", "$CFBRunOutDir\step1_cfb.csv", "--fail-fast") `
                -SkipDateHealth
        }
    } else { Write-Host "  [CFB] Skipping step1 fetch -- using existing $CFBRunOutDir\step1_cfb.csv" -ForegroundColor DarkGray }
    if ($ok) { $ok = Run-Step "CFB Step 2 - Normalize"               $CFBDir ".\scripts\pipeline\step2_normalize.py"                            "--input `"$CFBRunOutDir\step1_cfb.csv`" --output `"$CFBRunOutDir\step2_cfb.csv`"" }
    if ($ok) { $ok = Invoke-RankingsRefresh -Sport cfb -PipelineDate $Date -CfbSeason $CFBSeasonYear }
    if ($ok) { $ok = Run-Step "CFB Step 3b - Attach Pass/Run Ranks"    $CFBDir ".\scripts\pipeline\step3_attach_unit_rankings.py"               "--input `"$CFBRunOutDir\step2_cfb.csv`" --rankings data\reference\cfb_team_unit_rankings.csv --season $CFBSeasonYear --output `"$CFBRunOutDir\step3_with_unit_rankings_cfb.csv`"" }
    if ($ok) { $ok = Run-Step "CFB Step 4 - Attach ESPN IDs"         $CFBDir ".\scripts\pipeline\step5a_attach_espn_ids.py"                     "--input `"$CFBRunOutDir\step3_with_unit_rankings_cfb.csv`" --output `"$CFBRunOutDir\step3_cfb.csv`" --master data/reference/ncaa_football_athletes_master.csv" }
    if ($ok) { $ok = Run-Step "CFB Step 5 - Boxscore Stats"          $CFBDir ".\scripts\pipeline\step5b_attach_boxscore_stats.py"               "--input `"$CFBRunOutDir\step3_cfb.csv`" --output `"$CFBRunOutDir\step5b_cfb.csv`" --date $Date --days 200 --cache data\cache\cfb_boxscore_cache.csv" }
    if ($ok) { $null = Run-Step "CFB Player Game Log (by athlete id)" $PSScriptRoot ".\scripts\build_cfb_player_games.py" }
    if ($ok) { $ok = Run-Step "CFB Step 6 - Rank Props"              $CFBDir ".\scripts\pipeline\step6_rank_props_cfb.py"                       "--input `"$CFBRunOutDir\step5b_cfb.csv`" --output `"$CFBRunOutDir\step6_ranked_cfb.xlsx`" --cache data\cache\cfb_boxscore_cache.csv --date $Date" }
    if ($ok) { $ok = Invoke-PropOracleStep7b "CFB" "$CFBRunOutDir\step6_ranked_cfb.xlsx" }
    if ($ok) { $ok = Run-Step "CFB Step 8 - Direction Context"       $CFBDir ".\scripts\pipeline\step8_add_direction_context_cfb.py"          "--input `"$CFBRunOutDir\step6_ranked_cfb.xlsx`" --output `"$CFBRunOutDir\step8_cfb_direction_clean.xlsx`" --date $Date" }
    if ($ok) {
        Copy-DatedSlateOutput `
            -SourcePath (Join-Path $CFBRunOutDir "step8_cfb_direction_clean.xlsx") `
            -DatedFileName "step8_cfb_direction_clean_$Date.xlsx" `
            -Label "CFB"
    }
    Write-Host ""
    Write-Host "[ CFB1H PIPELINE ]" -ForegroundColor Magenta
    $ok1h = $true
    if (-not (Test-Path $CFB1HRunOutDir)) { New-Item -ItemType Directory -Force -Path $CFB1HRunOutDir | Out-Null }
    # Empty period board: skip immediately when parent CFB has 0 games or /leagues says empty.
    $skipCfb1h = $false
    if ((Get-Command Test-Step1NoSlate -ErrorAction SilentlyContinue) -and (Test-Step1NoSlate -CsvPath "$CFBRunOutDir\step1_cfb.csv" -TargetDate $Date -DateWindowDays 7)) {
        Write-Host "  [CFB1H] SKIP -- parent CFB has 0 games on slate (no pause)" -ForegroundColor DarkGray
        $skipCfb1h = $true
    } elseif ((Get-Command Test-PrizePicksLeagueEmptyNow -ErrorAction SilentlyContinue) -and (Test-PrizePicksLeagueEmptyNow -LeagueId "184")) {
        Write-Host "  [CFB1H] SKIP -- shared /leagues count=0 (league_id=184, no pause)" -ForegroundColor DarkGray
        $skipCfb1h = $true
    }
    if ($skipCfb1h) {
        $ok1h = $true
    } elseif (-not $SkipFetch) {
        $ok1h = Invoke-PrizePicksStep1Cascade -SportLabel "CFB1H" -WorkDir $CFBDir `
            -ScriptRel ".\scripts\pipeline\step1_pp_cfb_scraper.py" `
            -OutputPath "$CFB1HRunOutDir\step1_cfb1h.csv" -PipelineDate $Date `
            -HttpArgs @("--league_id", "184", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--out", "$CFB1HRunOutDir\step1_cfb1h.csv", "--fail-fast") `
            -SkipDateHealth
    } else { Write-Host "  [CFB1H] Skipping step1 fetch -- using existing $CFB1HRunOutDir\step1_cfb1h.csv" -ForegroundColor DarkGray }
    if (-not $skipCfb1h) {
        if ($ok1h -and (Test-Step1NoSlate -CsvPath "$CFB1HRunOutDir\step1_cfb1h.csv" -TargetDate $Date -DateWindowDays 7)) {
            Write-Host "  [CFB1H] No slate -- skipping remaining 1H steps." -ForegroundColor DarkGray
            $ok1h = $true
        } elseif ($ok1h) {
            if ($ok1h) { $ok1h = Run-Step "CFB1H Step 2 - Normalize" $CFBDir ".\scripts\pipeline\step2_normalize.py" "--input `"$CFB1HRunOutDir\step1_cfb1h.csv`" --output `"$CFB1HRunOutDir\step2_cfb1h.csv`"" }
            if ($ok1h) { $ok1h = Run-Step "CFB1H Step 3b - Attach Pass/Run Ranks" $CFBDir ".\scripts\pipeline\step3_attach_unit_rankings.py" "--input `"$CFB1HRunOutDir\step2_cfb1h.csv`" --rankings data\reference\cfb_team_unit_rankings.csv --season $CFBSeasonYear --output `"$CFB1HRunOutDir\step3_with_unit_rankings_cfb1h.csv`"" }
            if ($ok1h) { $ok1h = Run-Step "CFB1H Step 4 - Attach ESPN IDs" $CFBDir ".\scripts\pipeline\step5a_attach_espn_ids.py" "--input `"$CFB1HRunOutDir\step3_with_unit_rankings_cfb1h.csv`" --output `"$CFB1HRunOutDir\step3_cfb1h.csv`" --master data/reference/ncaa_football_athletes_master.csv" }
            if ($ok1h) { $ok1h = Run-Step "CFB1H Step 5 - First-half PBP" $CFBDir ".\scripts\pipeline\step5b_attach_boxscore_stats.py" "--input `"$CFB1HRunOutDir\step3_cfb1h.csv`" --output `"$CFB1HRunOutDir\step5b_cfb1h.csv`" --date $Date --days 200 --cache data\cache\cfb1h_boxscore_cache.csv --workers 8" }
            if ($ok1h) { $ok1h = Run-Step "CFB1H Step 6 - Rank Props" $CFBDir ".\scripts\pipeline\step6_rank_props_cfb.py" "--input `"$CFB1HRunOutDir\step5b_cfb1h.csv`" --output `"$CFB1HRunOutDir\step6_ranked_cfb1h.xlsx`" --cache data\cache\cfb1h_boxscore_cache.csv --date $Date" }
            if ($ok1h) { $ok1h = Invoke-PropOracleStep7b "CFB1H" "$CFB1HRunOutDir\step6_ranked_cfb1h.xlsx" }
            if ($ok1h) { $ok1h = Run-Step "CFB1H Step 8 - Direction Context" $CFBDir ".\scripts\pipeline\step8_add_direction_context_cfb.py" "--input `"$CFB1HRunOutDir\step6_ranked_cfb1h.xlsx`" --output `"$CFB1HRunOutDir\step8_cfb1h_direction_clean.xlsx`" --date $Date" }
            if ($ok1h) {
                Copy-DatedSlateOutput `
                    -SourcePath (Join-Path $CFB1HRunOutDir "step8_cfb1h_direction_clean.xlsx") `
                    -DatedFileName "step8_cfb1h_direction_clean_$Date.xlsx" `
                    -Label "CFB1H"
            }
        }
    }
    Write-Host ""
    if ($ok) { Write-Host "  CFB complete." -ForegroundColor Green } else { Write-Host "  CFB FAILED." -ForegroundColor Red }
    if ($ok1h) { Write-Host "  CFB1H complete." -ForegroundColor Green } else { Write-Host "  CFB1H FAILED (full-game CFB still used)." -ForegroundColor Yellow }
    if ($ok) { Run-Combined "after CFB" }
    Print-Done
    exit
}

# =============================================================================
#  CBB ONLY
# =============================================================================
if ($CBBOnly) {
    if ($CBBOffSeason) {
        Write-Host "  [CBB] Off-season -- paused until $CBB_SEASON_RESUME (NCAABB Mens/Women tipoff; use -ForceCBB to run)" -ForegroundColor DarkGray
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ cbb = "off_season"; wcbb = "off_season" }
        Run-Combined "after CBB (off-season)"
        Print-Done
        exit 0
    }
    Write-Host "[ CBB PIPELINE ]" -ForegroundColor Magenta
    Write-Host ""
    $ok = $true
    if (-not $SkipFetch) {
        if ($ok) {
            $ok = Invoke-PrizePicksStep1Cascade -SportLabel "CBB" -WorkDir $CBBDir `
                -ScriptRel ".\scripts\pipeline\step1_pp_cbb_scraper.py" `
                -OutputPath "$CBBRunOutDir\step1_cbb.csv" -PipelineDate $Date `
                -HttpArgs @("--league_id", "20", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--out", "$CBBRunOutDir\step1_cbb.csv", "--fail-fast") `
                -SkipDateHealth
        }
    } else { Write-Host "  [CBB] Skipping step1 fetch -- using existing $CBBRunOutDir\step1_cbb.csv" -ForegroundColor DarkGray }
    if ($ok -and (Test-Step1NoSlate -CsvPath "$CBBRunOutDir\step1_cbb.csv" -TargetDate $Date)) {
        Write-Host "  [CBB] no slate -- skipping steps 2-6." -ForegroundColor DarkGray
        $ok = $true
    } elseif ($ok) {
        if ($ok) { $ok = Run-Step "CBB Step 2 - Normalize"               $CBBDir ".\scripts\pipeline\step2_normalize.py"                            "--input `"$CBBRunOutDir\step1_cbb.csv`" --output `"$CBBRunOutDir\step2_cbb.csv`"" }
        if ($ok) { $ok = Run-Step "CBB Step 3 - Attach Defense Rankings" $CBBDir ".\scripts\pipeline\step3b_attach_def_rankings.py"                 "--input `"$CBBRunOutDir\step2_cbb.csv`" --defense data\reference\cbb_def_rankings.csv --output `"$CBBRunOutDir\step3b_with_def_rankings_cbb.csv`"" }
        if ($ok) { $ok = Run-Step "CBB Step 4 - Attach ESPN IDs"         $CBBDir ".\scripts\pipeline\step5a_attach_espn_ids.py"                     "--input `"$CBBRunOutDir\step3b_with_def_rankings_cbb.csv`" --output `"$CBBRunOutDir\step3_cbb.csv`" --master data/reference/ncaa_mbb_athletes_master.csv" }
        if ($ok) { $ok = Run-Step "CBB Step 5 - Boxscore Stats"          $CBBDir ".\scripts\pipeline\step5b_attach_boxscore_stats.py"               "--input `"$CBBRunOutDir\step3_cbb.csv`" --output `"$CBBRunOutDir\step5b_cbb.csv`"" }
        if ($ok) { $ok = Run-Step "CBB Step 6 - Rank Props"              $CBBDir ".\scripts\pipeline\step6_rank_props_cbb.py"                       "--input `"$CBBRunOutDir\step5b_cbb.csv`" --output `"$CBBRunOutDir\step6_ranked_cbb.xlsx`" --date $Date" }
        if ($ok) { $ok = Invoke-PropOracleStep7b "CBB" "$CBBRunOutDir\step6_ranked_cbb.xlsx" }
        if ($ok) { $ok = Run-Step "CBB Step 8 - Direction Context"       $CBBDir ".\scripts\pipeline\step8_add_direction_context_cbb.py"          "--input `"$CBBRunOutDir\step6_ranked_cbb.xlsx`" --output `"$CBBRunOutDir\step8_cbb_direction_clean.xlsx`" --date $Date --sport CBB" }
        if ($ok) {
            Copy-DatedSlateOutput `
                -SourcePath (Join-Path $CBBRunOutDir "step8_cbb_direction_clean.xlsx") `
                -DatedFileName "step8_cbb_direction_clean_$Date.xlsx" `
                -Label "CBB"
        }
    }
    $wcbbOk = Invoke-WcbbPipeline -OutDir $WCBBRunOutDir -SkipFetch:$SkipFetch
    Write-Host ""
    if ($ok) { Write-Host "  CBB (NCAABB Mens) complete." -ForegroundColor Green } else { Write-Host "  CBB (NCAABB Mens) FAILED." -ForegroundColor Red }
    if ($wcbbOk) { Write-Host "  WCBB (NCAABB Women) complete." -ForegroundColor Green } else { Write-Host "  WCBB (NCAABB Women) FAILED." -ForegroundColor Red }
    if ($ok -and $wcbbOk) {
        if ($SkipCombined) {
            # Late-fetch uses -CBBOnly -SkipCombined; still publish tonight's board so
            # Prop Explorer / props board are not left on a morning slate.
            $cbbPub = Join-Path $Root "scripts\_publish_cbb_slate_only.py"
            if (Test-Path -LiteralPath $cbbPub) {
                Write-Host "  [CBB publish] slate_sport_cbb.json (SkipCombined)" -ForegroundColor DarkGray
                Push-Location $Root
                try {
                    & py -3.14 $cbbPub $Date
                    if ($LASTEXITCODE -ne 0) {
                        Write-Host "  [CBB publish] FAIL: _publish_cbb_slate_only exit $LASTEXITCODE" -ForegroundColor Red
                        $ok = $false
                    }
                } finally {
                    Pop-Location
                }
            }
        } else {
            Run-Combined "after CBB"
        }
    }
    Print-Done
    if (-not ($ok -and $wcbbOk)) { exit 1 }
    exit
}

# =============================================================================
#  NBA PERIOD ONLY  (one board, own time limit in run_daily)
# =============================================================================
if ($NBA1HOnly -or $NBA1QOnly) {
    $periodTag = if ($NBA1QOnly) { "nba1q" } else { "nba1h" }
    $periodLeague = if ($NBA1QOnly) { "192" } else { "84" }
    $periodSport = $periodTag.ToUpperInvariant()
    Write-Host "[ NBA PERIOD ONLY: $periodTag ]" -ForegroundColor Magenta
    if ($NBAOffSeason) {
        Write-Host "  [$periodSport] Off-season -- paused until 2026-10-01" -ForegroundColor DarkGray
        Print-Done
        exit 0
    }
    $periodSkipFetch = $SkipFetch -or (Get-SoftPullSkipFetch $periodSport)
    $periodOk = Run-NBAPeriodPipeline -Tag $periodTag -LeagueId $periodLeague -SkipFetchStep:$periodSkipFetch
    Print-Done
    if ($periodOk) { exit 0 } else { exit 1 }
}

# =============================================================================
#  NBA ONLY
# =============================================================================
if ($NBAOnly) {
    Write-Host "[ NBA PIPELINE ]" -ForegroundColor Magenta
    Write-Host ""
    # Sequential NBA must not wait on the parallel soft-pull fetch queue.
    $env:PROPORACLE_PP_FETCH_ORDER_ACTIVE = ""

    if (-not (Test-SoftPullAllowJob "NBA")) {
        Write-Host "  [NBA] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
        Print-Done
        exit 0
    }

    if ($NBAOffSeason) {
        Write-Host "  [NBA] Off-season -- paused until 2026-10-01" -ForegroundColor DarkGray
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ nba = "off_season"; nba1h = "off_season"; nba1q = "off_season" }
        Run-Combined "after NBA (off-season)"
        Print-Done
        exit 0
    }

    if (Test-Path (Join-Path $NBADir "RUN_COMPLETE.flag")) { Remove-Item (Join-Path $NBADir "RUN_COMPLETE.flag") -Force }

    # Daily STEP C runs -NBAOnly first, then ForceAll with SKIP_NBA_JOB. This
    # attach is the one that writes tonight's NBA board, so the box DB has to
    # be current *before* step4. Backfill-after-exit left L5 one night behind.
    Invoke-BoxscoreRefBackfill -Sports @("nba")

    if ($RefreshCache) {
        Write-Host "  [Cache] Wiping ESPN cache files..." -ForegroundColor Yellow
        Remove-Item (Join-Path $NBADir "nba_espn_boxscore_cache.csv") -Force -ErrorAction SilentlyContinue
        Remove-Item (Join-Path $NBADir "nba_to_espn_id_map.csv")      -Force -ErrorAction SilentlyContinue
        Write-Host "  [Cache] Done." -ForegroundColor Green
        Write-Host ""
    } else {
        Check-AutoRefreshCache
    }

    $ok = $true
    $nbaStep1Solo = Join-Path $NBARunOutDir "step1_pp_props_today.csv"
    $nbaNextDayStep1 = Join-Path $Root ("outputs\{0}\nba_next\step1_pp_props_today.csv" -f ([datetime]::ParseExact($Date, 'yyyy-MM-dd', [Globalization.CultureInfo]::InvariantCulture)).AddDays(1).ToString('yyyy-MM-dd'))
    $nbaSkipFetch = Get-SoftPullSkipFetch "NBA"
    if (-not $nbaSkipFetch) {
        if ($ok) {
            $ok = Invoke-PrizePicksStep1Cascade -SportLabel "NBA" -WorkDir $NBADir `
                -ScriptRel ".\scripts\step1_fetch_prizepicks_api.py" `
                -OutputPath $nbaStep1Solo `
                -PipelineDate $Date `
                -HttpArgs @("--league_id", "7", "--no-preseason", "--game_mode", "pickem", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--replace", "--output", $nbaStep1Solo, "--date", $Date, "--next-day-output", $nbaNextDayStep1)
        }
    } else {
        Write-Host "  [NBA] Skipping step1 fetch -- using existing $nbaStep1Solo" -ForegroundColor DarkGray
        $nbaHealth = Get-NBAStep1DateHealth -CsvPath $nbaStep1Solo -TargetDate $Date
        if (-not $nbaHealth.ok) {
            $legacy = Join-Path $NBADir "data\outputs\step1_pp_props_today.csv"
            $legHealth = Get-NBAStep1DateHealth -CsvPath $legacy -TargetDate $Date
            if ($legHealth.ok) {
                Copy-Item -LiteralPath $legacy -Destination $nbaStep1Solo -Force
                Write-Host "  [NBA] Synced step1 from legacy data/outputs" -ForegroundColor Cyan
            } else {
                Write-Host "  [NBA] step1 unhealthy ($($nbaHealth.reason)) -- emergency fetch" -ForegroundColor Yellow
                $ok = Invoke-NBAStep1Fetch -WorkDir $NBADir -PipelineDate $Date -OutputPath $nbaStep1Solo
            }
        }
    }
    if ($ok -and (Test-Step1NoSlate -CsvPath $nbaStep1Solo -TargetDate $Date)) {
        Write-Host "  [NBA] No slate today -- skipping full-game steps 2-8." -ForegroundColor DarkGray
        Clear-NBAGeneratedOutputs -BaseDir $NBARunOutDir
        # Period boards post on their own schedule -- still try 1H/1Q (do not stamp them no_slate blindly).
        # Skip both when a prior -NBAOnly in this daily already wrote them.
        if (Test-SkipNbaPeriodRequested) {
            Write-Host "  [NBA period] skip -- nba1h and nba1q already built this run" -ForegroundColor DarkGray
            $p1h = Test-Path (Join-Path $OutDir "nba1h\step8_nba1h_direction_clean.xlsx")
            $p1q = Test-Path (Join-Path $OutDir "nba1q\step8_nba1q_direction_clean.xlsx")
        } else {
            $p1h = Run-NBAPeriodPipeline -Tag "nba1h" -LeagueId "84" -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1H"))
            $p1q = Run-NBAPeriodPipeline -Tag "nba1q" -LeagueId "192" -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1Q"))
        }
        $nba1hStatus = if (-not $p1h) { "failed" } elseif (Test-Path (Join-Path $OutDir "nba1h\step8_nba1h_direction_clean.xlsx")) { "complete" } else { "no_slate" }
        $nba1qStatus = if (-not $p1q) { "failed" } elseif (Test-Path (Join-Path $OutDir "nba1q\step8_nba1q_direction_clean.xlsx")) { "complete" } else { "no_slate" }
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ nba = "no_slate"; nba1h = $nba1hStatus; nba1q = $nba1qStatus }
        Run-Combined "after NBA (no slate)"
        Print-Done
        exit 0
    }
    $nbaHealthGate = Get-NBAStep1DateHealth -CsvPath $nbaStep1Solo -TargetDate $Date
    if (-not $nbaHealthGate.ok) {
        Write-Host "  [NBA] Aborting: no valid step1 for $Date ($($nbaHealthGate.reason))" -ForegroundColor Red
        $ok = $false
    }
    $nbaStep8Solo = Join-Path $NBARunOutDir "step8_all_direction_clean.xlsx"
    if ($ok -and (Test-PropOracleSkipRebuildAfterStep1 -Sport "NBA" -Step1Path $nbaStep1Solo -Step8Path $nbaStep8Solo -Persist)) {
        Write-Host "  [NBA] Unchanged/empty board hash -- skipping steps 2-8 (keeping existing step8)" -ForegroundColor Cyan
        if (Test-SkipNbaPeriodRequested) {
            Write-Host "  [NBA period] skip -- nba1h and nba1q already built this run" -ForegroundColor DarkGray
            $p1h = Test-Path (Join-Path $OutDir "nba1h\step8_nba1h_direction_clean.xlsx")
            $p1q = Test-Path (Join-Path $OutDir "nba1q\step8_nba1q_direction_clean.xlsx")
        } else {
            $p1h = Run-NBAPeriodPipeline -Tag "nba1h" -LeagueId "84" -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1H"))
            $p1q = Run-NBAPeriodPipeline -Tag "nba1q" -LeagueId "192" -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1Q"))
        }
        $nba1hStatus = if (-not $p1h) { "failed" } elseif (Test-Path (Join-Path $OutDir "nba1h\step8_nba1h_direction_clean.xlsx")) { "complete" } else { "no_slate" }
        $nba1qStatus = if (-not $p1q) { "failed" } elseif (Test-Path (Join-Path $OutDir "nba1q\step8_nba1q_direction_clean.xlsx")) { "complete" } else { "no_slate" }
        Write-PipelineSlateStatusJson -RunDate $Date -Sports @{ nba = "unchanged_skip"; nba1h = $nba1hStatus; nba1q = $nba1qStatus }
        Run-Combined "after NBA (unchanged board)"
        Print-Done
        exit 0
    }
    if ($ok) { $ok = Run-Step "NBA Step 2 - Attach Pick Types"       $NBADir ".\scripts\step2_attach_picktypes.py"               "--input `"$nbaStep1Solo`" --output `"$NBARunOutDir\step2_with_picktypes.csv`"" }
    if (-not $ok) { Write-Host "  [NBA] STOPPED after step 2 -- steps 3-8 will not run" -ForegroundColor Red; }
    # Soft refresh: current-season defense from the nightly box DB (stats.nba.com blocks/time-outs left this frozen at Aug 23).
    if ($ok -and -not $SkipDefenseRefresh) { $null = Run-Step "NBA Defense Refresh (box DB)" $NBADir ".\scripts\defense_report.py" "--from-box-db --out data\cache\defense_team_summary.csv --top 0" }
    if ($ok -and -not $SkipDefenseRefresh) { $null = Run-Step "NBA Team Prop Ranks (box DB)" $NBADir ".\scripts\build_team_prop_ranks.py" "" }
    if ($ok) { $ok = Run-Step "NBA Step 3 - Attach Defense"          $NBADir ".\scripts\step3_attach_defense.py"                 "--input `"$NBARunOutDir\step2_with_picktypes.csv`" --defense data\cache\defense_team_summary.csv --output `"$NBARunOutDir\step3_with_defense.csv`"" }
    if (-not $ok) { Write-Host "  [NBA] STOPPED after step 3 -- steps 4-8 will not run" -ForegroundColor Red; }
    if ($ok) { $ok = Run-Step "NBA Step 4 - Player Stats (ESPN)"     $NBADir ".\scripts\step4_attach_player_stats_espn_cache.py" "--slate `"$NBARunOutDir\step3_with_defense.csv`" --out `"$NBARunOutDir\step4_with_stats.csv`"" }
    if (-not $ok) { Write-Host "  [NBA] STOPPED after step 4 -- steps 4b-8 will not run" -ForegroundColor Red; }
    $nbaReuse = $false
    $nbaDirtyRows = 0
    $nbaReuseDir = Join-Path $NBARunOutDir "score_reuse"
    $nbaStep4Fresh = Join-Path $NBARunOutDir "step4_fresh_full.csv"
    $nbaStep4Full = Join-Path $NBARunOutDir "step4_with_stats_full.csv"
    if ($ok) {
        Copy-Item -LiteralPath "$NBARunOutDir\step4_with_stats.csv" -Destination $nbaStep4Fresh -Force
        $planInfo = Get-NbaReusePlan -Step1 $nbaStep1Solo -ReuseDir $nbaReuseDir -ScoredName "step6e.csv"
        if ($planInfo.Code -eq 0 -and $planInfo.Plan -and $planInfo.Plan.action -eq "reuse" -and (Test-Path -LiteralPath (Join-Path $nbaReuseDir "step4.csv"))) {
            $nbaReuse = $true
            $nbaDirtyRows = [int]$planInfo.Plan.dirty
            Write-Host ("  [NBA] Reusing {0} unchanged rows; rescoring {1}" -f $planInfo.Plan.clean, $nbaDirtyRows) -ForegroundColor Cyan
        } else {
            Write-Host ("  [NBA] Full score ({0})" -f $(if ($planInfo.Text) { $planInfo.Text } else { "no reuse plan" })) -ForegroundColor DarkGray
        }
    }
    if ($ok -and $nbaReuse) {
        $dirtyKeys = Join-Path $nbaReuseDir "dirty_keys.json"
        $null = Invoke-ScoreReusePy -PyArgs @("split", "--scored", $nbaStep4Fresh, "--dirty-keys", $dirtyKeys, "--out", "$NBARunOutDir\step4_with_stats.csv")
        if ($nbaDirtyRows -gt 0) {
            $ok = Run-Step "NBA Step 4b - Usage/Pace Context" $NBADir ".\scripts\step4b_attach_nba_context.py" "--input `"$NBARunOutDir\step4_with_stats.csv`" --output `"$NBARunOutDir\step4_with_stats.csv`" --season $NbaStatsSeason"
        }
        if ($ok) {
            $mergeCode = Invoke-ScoreReusePy -PyArgs @("merge", "--previous", (Join-Path $nbaReuseDir "step4.csv"), "--fresh", "$NBARunOutDir\step4_with_stats.csv", "--board", $nbaStep4Fresh, "--out", "$NBARunOutDir\step4_with_stats.csv")
            if ($mergeCode -ne 0) {
                Write-Host "  [NBA] Reuse merge failed -- falling back to full score" -ForegroundColor Yellow
                Copy-Item -LiteralPath $nbaStep4Fresh -Destination "$NBARunOutDir\step4_with_stats.csv" -Force
                $nbaReuse = $false
            }
        }
    }
    if ($ok -and -not $nbaReuse) { $ok = Run-Step "NBA Step 4b - Usage/Pace Context"      $NBADir ".\scripts\step4b_attach_nba_context.py"              "--input `"$NBARunOutDir\step4_with_stats.csv`" --output `"$NBARunOutDir\step4_with_stats.csv`" --season $NbaStatsSeason" }
    if (-not $ok) { Write-Host "  [NBA] STOPPED after step 4b -- steps 4d-8 will not run" -ForegroundColor Red; }
    if ($ok) {
        $nbaStep4Csv = "$NBARunOutDir\step4_with_stats.csv"
        if (-not (Test-Path -LiteralPath $nbaStep4Csv)) {
            Write-Host "  FAILED: [NBA] step4_with_stats.csv missing before step4d: $nbaStep4Csv" -ForegroundColor Red
            $ok = $false
        } else {
            Write-Host "  --> NBA Step 4d - Injury Context" -ForegroundColor Cyan
            $NbaStep4d = Join-Path $NBADir "scripts\step4d_attach_injury_context.py"
            Push-Location $Root
            try {
                & py -3.14 $NbaStep4d `
                    --input  $nbaStep4Csv `
                    --output $nbaStep4Csv
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "  FAILED: [NBA] step4d injury context (exit $LASTEXITCODE)" -ForegroundColor Red
                    $ok = $false
                } else {
                    # Share parent injury/schedule stamp for nba1h/nba1q Steps 4-8 (no re-fetch).
                    $env:PROPORACLE_REPO = $Root
                    & py -3.14 -c "from utils.espn_http_cache import put_parent_share; put_parent_share('NBA','injury','$Date',{'slate':'$Date','ok':1})" 2>$null | Out-Null
                }
            } finally {
                Pop-Location
            }
        }
    }
    if ($ok -and $nbaReuse) {
        Copy-Item -LiteralPath "$NBARunOutDir\step4_with_stats.csv" -Destination $nbaStep4Full -Force
        $dirtyKeys = Join-Path $nbaReuseDir "dirty_keys.json"
        if ($nbaDirtyRows -gt 0) {
            $null = Invoke-ScoreReusePy -PyArgs @("split", "--scored", $nbaStep4Full, "--dirty-keys", $dirtyKeys, "--out", "$NBARunOutDir\step4_with_stats.csv")
        } else {
            # No dirty rows: keep a header-only fresh file so merge copies the previous scores.
            Get-Content -LiteralPath (Join-Path $nbaReuseDir "step6e.csv") -TotalCount 1 | Set-Content -LiteralPath "$NBARunOutDir\step6e_with_intel.csv" -Encoding utf8
        }
    }
    if ($ok -and (-not $nbaReuse -or $nbaDirtyRows -gt 0)) { $ok = Run-Step "NBA Step 5 - Line Hit Rates"          $NBADir ".\scripts\step5_add_line_hit_rates.py"             "--input `"$NBARunOutDir\step4_with_stats.csv`" --output `"$NBARunOutDir\step5_with_hit_rates.csv`" --compute10" }
    if ($ok -and (-not $nbaReuse -or $nbaDirtyRows -gt 0)) { $ok = Run-Step "NBA Step 6 - Team Role Context"       $NBADir ".\scripts\step6_team_role_context.py"              "--input `"$NBARunOutDir\step5_with_hit_rates.csv`" --output `"$NBARunOutDir\step6_with_team_role_context.csv`"" }
    if ($ok -and (-not $nbaReuse -or $nbaDirtyRows -gt 0)) { $ok = Run-Step "NBA Step 6a - Opponent H2H Stats"     $NBADir ".\scripts\step6a_attach_opponent_stats_NBA.py"     "--input `"$NBARunOutDir\step6_with_team_role_context.csv`" --output `"$NBARunOutDir\step6a_with_opp_stats.csv`"" }
    if ($ok -and (-not $nbaReuse -or $nbaDirtyRows -gt 0)) { $ok = Run-Step "NBA Step 6b - Game Context (Vegas)"   $NBADir ".\scripts\step6b_attach_game_context.py"          "--input `"$NBARunOutDir\step6a_with_opp_stats.csv`" --output `"$NBARunOutDir\step6b_with_game_context.csv`" --api_key `"$OddsApiKey`" --date $Date --cache `"game_context_cache_$Date.csv`"" }
    if ($ok -and (-not $nbaReuse -or $nbaDirtyRows -gt 0)) { $ok = Run-Step "NBA Step 6c - Schedule Flags (B2B)"   $NBADir ".\scripts\step6c_schedule_flags.py"               "--input `"$NBARunOutDir\step6b_with_game_context.csv`" --output `"$NBARunOutDir\step6c_with_schedule_flags.csv`" --date $Date --cache `"schedule_cache_$Date.csv`"" }
    if ($ok -and (-not $nbaReuse -or $nbaDirtyRows -gt 0)) { $ok = Run-Step "NBA Step 6d - H2H Matchup Stats"      $NBADir ".\scripts\step6d_attach_h2h_matchups.py"          "--input `"$NBARunOutDir\step6c_with_schedule_flags.csv`" --output `"$NBARunOutDir\step6d_with_h2h.csv`"" }
    if ($ok -and (-not $nbaReuse -or $nbaDirtyRows -gt 0)) { $ok = Run-Step "NBA Step 6e - Attach Intel"           $NBADir ".\scripts\step6e_attach_intel.py"                 "--input `"$NBARunOutDir\step6d_with_h2h.csv`" --output `"$NBARunOutDir\step6e_with_intel.csv`"" }
    if ($ok -and $nbaReuse) {
        $fresh6e = "$NBARunOutDir\step6e_dirty.csv"
        Copy-Item -LiteralPath "$NBARunOutDir\step6e_with_intel.csv" -Destination $fresh6e -Force
        $mergeCode = Invoke-ScoreReusePy -PyArgs @("merge", "--previous", (Join-Path $nbaReuseDir "step6e.csv"), "--fresh", $fresh6e, "--board", $nbaStep4Full, "--out", "$NBARunOutDir\step6e_with_intel.csv")
        if ($mergeCode -ne 0) {
            Write-Host "  [NBA] Step6e reuse merge failed" -ForegroundColor Red
            $ok = $false
        } else {
            $null = Invoke-ScoreReusePy -PyArgs @("overlay-injuries", "--scored", "$NBARunOutDir\step6e_with_intel.csv", "--stats", $nbaStep4Full, "--out", "$NBARunOutDir\step6e_with_intel.csv")
            Copy-Item -LiteralPath $nbaStep4Full -Destination "$NBARunOutDir\step4_with_stats.csv" -Force
        }
    }
    # Top/bottom-3 team leaders vs opponent defense (feeds step7 top3_def_context / top3_under_context)
    if ($ok) {
        $NbaTop3Script = Join-Path $NBADir "scripts\analyze_top_players_vs_defense.py"
        if (Test-Path -LiteralPath $NbaTop3Script) {
            Write-Host "  --> NBA Top-3 vs defense analysis (step7 input)" -ForegroundColor Yellow
            Push-Location $Root
            try {
                & py -3.14 $NbaTop3Script
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "      top3-vs-defense WARN (exit $LASTEXITCODE) -- continuing" -ForegroundColor Yellow
                } else {
                    Write-Host "      OK" -ForegroundColor Green
                }
            } finally { Pop-Location }
        }
    }
    if ($ok) { $ok = Run-Step "NBA Step 7 - Rank Props"              $NBADir ".\scripts\step7_rank_props.py"                    "--input `"$NBARunOutDir\step6e_with_intel.csv`" --output `"$NBARunOutDir\step7_ranked_props.xlsx`"" }
    if ($ok -and -not (Test-Path -LiteralPath "$NBARunOutDir\step7_ranked_props.xlsx")) {
        Write-Host "  FAILED: [NBA] step7_ranked_props.xlsx missing after step7: $NBARunOutDir\step7_ranked_props.xlsx" -ForegroundColor Red
        $ok = $false
    }
    if ($ok) { $ok = Invoke-PropOracleStep7b "NBA" "$NBARunOutDir\step7_ranked_props.xlsx" }
    if ($ok) { Invoke-PyNbaStatProjection -RepoRoot $Root -Step7Xlsx "$NBARunOutDir\step7_ranked_props.xlsx" -PipelineDate $Date }
    if ($ok) { $ok = Run-Step "NBA Step 8 - Direction Context"       $NBADir (Join-Path $SportsRoot "NBA\scripts\step8_add_direction_context.py")         "--input `"$NBARunOutDir\step7_ranked_props.xlsx`" --sheet ALL --output `"$NBARunOutDir\step8_all_direction.csv`" --date $Date" }
    if ($ok) {
        if (-not (Publish-NbaStep8Artifacts -Reason "sequential")) {
            Write-Host "  FAILED: [NBA] same-day sport-root / dated step8 publish" -ForegroundColor Red
            $ok = $false
        }
    }
    if ($ok) {
        Save-NbaScoreSnapshot -Sport "NBA" -OutDir $NBARunOutDir -Step1 $nbaStep1Solo -Step4 "$NBARunOutDir\step4_with_stats.csv" -Scored "$NBARunOutDir\step6e_with_intel.csv" -ScoredName "step6e.csv"
    }
    # Matchup edge JSON -- dedicated NBA builder (top/bottom-3, UNDER edges). Run after step8.
    if ($ok) {
        $NbaMeScript = Join-Path $NBADir "scripts\build_nba_matchup_edge_json.py"
        $NbaStep8Csv = Join-Path $NBARunOutDir "step8_all_direction.csv"
        if (Test-Path -LiteralPath $NbaMeScript) {
            Write-Host "  --> NBA -- Rebuild matchup edge JSON (dedicated builder, post-step8)" -ForegroundColor Yellow
            Push-Location $Root
            try {
                $meArgs = @($NbaMeScript)
                if (Test-Path -LiteralPath $NbaStep8Csv) {
                    $meArgs += @("--slate", $NbaStep8Csv)
                } else {
                    $SlateJson = Join-Path $Root "ui_runner\templates\slate_sport_nba.json"
                    if (Test-Path -LiteralPath $SlateJson) { $meArgs += @("--slate", $SlateJson) }
                }
                & py -3.14 @meArgs
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "      matchup-edge WARN (exit $LASTEXITCODE) -- continuing" -ForegroundColor Yellow
                } else {
                    Write-Host "      OK" -ForegroundColor Green
                }
            } finally { Pop-Location }
        }
    }
    # Period boards are soft-fail: do not demote full-game NBA when 1H/1Q dies at step4.
    # -SkipNbaPeriod covers both tags. A 1Q-only skip left 1H to run a second time
    # once the 1H board had rows (1AM and 5AM, Dec 10).
    if ($ok) {
        if (Test-SkipNbaPeriodRequested) {
            Write-Host "  [NBA period] skip -- nba1h and nba1q already built this run" -ForegroundColor DarkGray
            $p1h = Test-Path (Join-Path $OutDir "nba1h\step8_nba1h_direction_clean.xlsx")
            $p1q = Test-Path (Join-Path $OutDir "nba1q\step8_nba1q_direction_clean.xlsx")
        } else {
            $p1h = Run-NBAPeriodPipeline -Tag "nba1h" -LeagueId "84"  -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1H"))
            $p1q = Run-NBAPeriodPipeline -Tag "nba1q" -LeagueId "192" -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1Q"))
        }
        if (-not $p1h -or -not $p1q) {
            Write-Host "  [NBA period] WARN -- period board failure (soft); full-game still OK" -ForegroundColor Yellow
        }
    }

    if ($ok) { New-Item -ItemType File -Force -Path (Join-Path $NBADir "RUN_COMPLETE.flag") | Out-Null }
    Write-Host ""
    if ($ok) { Write-Host "  NBA complete." -ForegroundColor Green } else { Write-Host "  NBA FAILED." -ForegroundColor Red }
    if ($ok) { Run-Combined "after NBA" }
    Print-Done
    exit
}

# =============================================================================
#  FULL PARALLEL RUN  (active: Soccer + Tennis + MLB + Golf [+ WNBA when in season]
#  Off-season scaffolding kept for NBA/NHL/NFL/CFB/CBB -- date-gated)
# =============================================================================
# Active in-season set: MLB, Soccer, Tennis, Golf, WNBA, NBA, NHL (date-gated).
# Box DB backfill: NBA/NHL always (SkipFetch too); soccer on the overnight fetch.
if ($RefreshCache -and -not $NBAOffSeason) {
    Write-Host "  [Cache] Wiping ESPN cache files..." -ForegroundColor Yellow
    Remove-Item (Join-Path $NBADir "nba_espn_boxscore_cache.csv") -Force -ErrorAction SilentlyContinue
    Remove-Item (Join-Path $NBADir "nba_to_espn_id_map.csv")      -Force -ErrorAction SilentlyContinue
    Write-Host "  [Cache] Done." -ForegroundColor Green
    Write-Host ""
} elseif (-not $NBAOffSeason) {
    Check-AutoRefreshCache
} else {
    Write-Host "  [SKIP] NBA off-season -- skipping NBA cache refresh" -ForegroundColor DarkGray
}

# -- Backfill boxscore DB. NBA/NHL stay on even for -SkipFetch so mid-day
# refreshes do not keep last night's boxes off the card-window L5. Soccer
# (many leagues) stays on the full overnight fetch only.
$bfSports = @()
if (-not $SkipFetch) { $bfSports += "soccer" }
if (-not $NBAOffSeason) { $bfSports += "nba" }
if (-not $NHLOffSeason) { $bfSports += "nhl" }
Invoke-BoxscoreRefBackfill -Sports $bfSports
Write-Host ""

if (Test-Path (Join-Path $NBADir "RUN_COMPLETE.flag")) { Remove-Item (Join-Path $NBADir "RUN_COMPLETE.flag") -Force }
$wnbaParallel = ($ForceWNBA.IsPresent -or -not $WNBAOffSeason)
if ($WNBAOffSeason -and -not $ForceWNBA.IsPresent) {
    if ($Date -ge $WNBA_SEASON_END) {
        Write-Host "  [WNBA] Off-season -- skipped until next opener (season ended $WNBA_SEASON_END; use -ForceWNBA)." -ForegroundColor DarkGray
    } elseif ($Date -lt $WNBA_SEASON_START) {
        Write-Host "  [WNBA] Parallel job skipped until $WNBA_SEASON_START (use -ForceWNBA to run early)." -ForegroundColor DarkGray
    } else {
        Write-Host "  [WNBA] All-Star pause -- skipped until $WNBA_SEASON_RESUME (pause start $WNBA_ALLSTAR_PAUSE_START; use -ForceWNBA)." -ForegroundColor DarkGray
    }
}

# Men's + women's CBB: skip Apr 7 through day before resume. Resume 2026-10-20 (use -ForceCBB).
$CBB_PARALLEL_ACTIVE = -not $CBBOffSeason
if (-not $CBB_PARALLEL_ACTIVE) {
    Write-Host "  [CBB] Parallel job skipped until $CBB_SEASON_RESUME (NCAABB Mens/Women; use -ForceCBB)." -ForegroundColor DarkGray
}

# NFL: skip until preseason week 1 (and Mar-Jul after the season). Not "any August date".
$NFL_PARALLEL_ACTIVE = -not $NFLOffSeason
if (-not $NFL_PARALLEL_ACTIVE) {
    Write-Host "  [NFL] Parallel job skipped until $NFL_SEASON_RESUME (preseason; use -ForceNFL)." -ForegroundColor DarkGray
}

# CFB: skip until Week 0. Not "any August date".
$CFB_PARALLEL_ACTIVE = -not $CFBOffSeason
if (-not $CFB_PARALLEL_ACTIVE) {
    Write-Host "  [CFB] Parallel job skipped until $CFB_SEASON_RESUME (Week 0; use -ForceCFB)." -ForegroundColor DarkGray
}

# Golf: year-round when PrizePicks posts a tournament slate (empty step1 is a
# clean no-slate skip, same as Tennis).
$GOLF_PARALLEL_ACTIVE = $true

if ($NBAOffSeason) {
    Write-Host "  [NBA] Off-season -- paused until 2026-10-01" -ForegroundColor DarkGray
}
if ($NHLOffSeason) {
    Write-Host "  [NHL] Off-season -- paused until $NHL_SEASON_RESUME" -ForegroundColor DarkGray
}

$parallelLabel = if ($wnbaParallel) {
    "[ PARALLEL PIPELINE: NBA + CBB + CFB + NHL + Soccer + Tennis + Golf + MLB + NFL + WNBA ]"
} else {
    "[ PARALLEL PIPELINE: NBA + CBB + CFB + NHL + Soccer + Tennis + Golf + MLB + NFL ]"
}
Write-Host $parallelLabel -ForegroundColor Magenta
Write-Host ""
if ($SkipFetch -or $FetchStaggerSeconds -le 0) {
    Write-Host "  Starting all pipelines simultaneously..." -ForegroundColor Cyan
} else {
    Write-Host "  Starting sport pipelines with ${FetchStaggerSeconds}s fetch stagger..." -ForegroundColor Cyan
}
Write-Host ""
if (Get-Command Initialize-PropOraclePpFetchOrder -ErrorAction SilentlyContinue) {
    Initialize-PropOraclePpFetchOrder -RepoRoot $Root
    $fetchOrder = @(Get-PropOraclePpFetchOrderList)
    if ($fetchOrder.Count -gt 0) {
        Write-Host ("  [fetch-order] " + ($fetchOrder -join " -> ")) -ForegroundColor DarkCyan
    }
}

# -- NBA Job ------------------------------------------------------------------
$NBAJob = $null
$skipNbaJob = ("$($env:PROPORACLE_SKIP_NBA_JOB)".Trim().ToLower() -in @("1", "true", "yes", "on"))
if ($skipNbaJob) {
    Write-Host "  [NBA] skip parallel job (PROPORACLE_SKIP_NBA_JOB) -- sequential runner already rebuilt step8" -ForegroundColor Cyan
    # Day-ahead runs NBA after the other sports; leave NBA pending until that pull.
    if ("$($env:PROPORACLE_NBA_FETCH_LAST)".Trim() -ne "1") {
        Complete-SoftPullFetchTurn -Sport "NBA"
    }
} elseif (-not (Test-SoftPullAllowJob "NBA")) {
    Write-Host "  [NBA] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "NBA"
} elseif ($NBAOffSeason) {
    Write-Host "  [NBA] Off-season -- paused" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "NBA"
} elseif (-not $NBAOffSeason) {
Wait-FetchStagger
$nbaJobSkipFetch = Get-SoftPullSkipFetch "NBA"
$NBAJob = Start-Job -ScriptBlock {
    param($NBADir, $Date, $OddsApiKey, $SkipFetch, $RepoRoot, $NBARunOutDir, $OffSeason)
    $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
    Set-Location $RepoRoot
    . (Join-Path $RepoRoot "scripts\prizepicks_step1_cascade.ps1")
    if ($OffSeason) {
        Write-Output "[NBA] Off-season -- paused until 2026-10-01"
        return $true
    }
    function Run-Step-Job {
        param([string]$Label,[string]$Dir,[string]$Script,[string]$Arguments="")
        Write-Output "[NBA] --> $Label"
        Push-Location $Dir
        try {
            $argArray = @(ConvertTo-PyArgArray $Arguments)
            Write-Output "        CMD: py -3.14 $Script $($argArray -join ' ')"
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            if ($argArray.Count -gt 0) {
                $output = & py -3.14 $Script @argArray 2>&1
            } else {
                $output = & py -3.14 $Script 2>&1
            }
            $exit = $LASTEXITCODE
            $__stepSw.Stop()
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[NBA] FAILED: $Label (exit $exit)"; return $false }
            Write-Output "[NBA] OK: $Label"; return $true
        } catch { Write-Output "[NBA] EXCEPTION in $Label`: $_"; return $false
        } finally { Pop-Location }
    }
    function Get-Step1DateHealth-Job {
        param([string]$CsvPath, [string]$TargetDate)
        if (-not (Test-Path $CsvPath)) { return @{ ok = $false; reason = "missing_file" } }
        try { $rows = Import-Csv -Path $CsvPath } catch { return @{ ok = $false; reason = "read_error" } }
        if (-not $rows -or $rows.Count -eq 0) { return @{ ok = $false; reason = "empty_file" } }
        $match = @()
        $nextDate = ""
        try {
            $nextDate = ([datetime]::ParseExact($TargetDate, 'yyyy-MM-dd', [System.Globalization.CultureInfo]::InvariantCulture)).AddDays(1).ToString('yyyy-MM-dd')
        } catch { $nextDate = "" }
        if ($rows[0].PSObject.Properties.Name -contains "game_date") {
            $match = $rows | Where-Object {
                $gd = ("$($_.game_date)").Trim()
                $gd -eq $TargetDate -or ($nextDate -and $gd -eq $nextDate)
            }
        } elseif ($rows[0].PSObject.Properties.Name -contains "start_time") {
            $match = $rows | Where-Object {
                $st = "$($_.start_time)"
                $st.Length -ge 10 -and ($st.Substring(0, 10) -eq $TargetDate -or ($nextDate -and $st.Substring(0, 10) -eq $nextDate))
            }
        } elseif ($rows[0].PSObject.Properties.Name -contains "game_start") {
            $match = $rows | Where-Object {
                $gs = "$($_.game_start)"
                $gs.Length -ge 10 -and ($gs.Substring(0, 10) -eq $TargetDate -or ($nextDate -and $gs.Substring(0, 10) -eq $nextDate))
            }
        } else {
            return @{ ok = $false; reason = "missing_date_columns" }
        }
        $reason = if ($match.Count -gt 0) { "ok" } else { "date_mismatch" }
        return @{ ok = ($match.Count -gt 0); reason = $reason }
    }
    function Test-Step1NoSlate-Job {
        param([string]$CsvPath)
        return (Test-Step1NoSlate -CsvPath $CsvPath -TargetDate $Date)
    }
    function Clear-NBAGeneratedOutputs-Job {
        param([string]$BaseDir)
        foreach ($p in @(
            "step2_with_picktypes.csv", "step3_with_defense.csv", "step4_with_stats.csv",
            "step5_with_hit_rates.csv", "step6_with_team_role_context.csv", "step6a_with_opp_stats.csv",
            "step6b_with_game_context.csv", "step6c_with_schedule_flags.csv", "step6d_with_h2h.csv",
            "step6e_with_intel.csv", "step7_ranked_props.xlsx", "step8_all_direction.csv",
            "step8_all_direction_clean.xlsx"
        )) {
            Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
        }
    }
    function Invoke-NBAStep1Fetch-Job {
        param([string]$Dir, [string]$PipelineDate, [string]$OutputPath)
        Write-Output "[NBA] --> NBA Step 1 - Fetch PrizePicks (emergency / recovery)"
        Push-Location $Dir
        try {
            $outDir = Split-Path -Parent $OutputPath
            if ($outDir -and -not (Test-Path -LiteralPath $outDir)) {
                New-Item -ItemType Directory -Force -Path $outDir | Out-Null
            }
            $output = & py -3.14 ".\scripts\step1_fetch_prizepicks_api.py" `
                --league_id 7 --no-preseason --game_mode pickem --per_page 250 --max_pages 20 `
                --retries 2 --replace --date $PipelineDate `
                --output $OutputPath 2>&1
            $exit = $LASTEXITCODE
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[NBA] FAILED: NBA Step 1 (exit $exit)"; return $false }
            Write-Output "[NBA] OK: NBA Step 1"; return $true
        } catch {
            Write-Output "[NBA] EXCEPTION: NBA Step 1: $_"; return $false
        } finally {
            Pop-Location
        }
    }
    function Invoke-Step7b-Job {
        param([string]$SportLabel, [string]$R, [string]$Step7Xlsx = "", [string]$PipelineDate = "")
        Invoke-PyStep7b -SportLabel $SportLabel -RepoRoot $R -Step7Xlsx $Step7Xlsx -PipelineDate $PipelineDate
    }
    $ok = $true
    $nbaStep1 = Join-Path $NBARunOutDir "step1_pp_props_today.csv"
    $nbaNextDayStep1 = Join-Path $RepoRoot ("outputs\{0}\nba_next\step1_pp_props_today.csv" -f ([datetime]::ParseExact($Date, 'yyyy-MM-dd', [Globalization.CultureInfo]::InvariantCulture)).AddDays(1).ToString('yyyy-MM-dd'))
    if (-not $SkipFetch) {
        if ($ok) {
            $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel "NBA" -WorkDir $NBADir `
                -ScriptRel ".\scripts\step1_fetch_prizepicks_api.py" `
                -OutputPath $nbaStep1 -PipelineDate $Date `
                -HttpArgs @("--league_id", "7", "--no-preseason", "--game_mode", "pickem", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--replace", "--output", $nbaStep1, "--date", $Date, "--next-day-output", $nbaNextDayStep1))
            Write-PrizePicksCascadeJobLines -CascadeOutput $cascadeOut
            $ok = Get-PrizePicksCascadeJobOk -CascadeOutput $cascadeOut
        }
    } else {
        Write-Output "[NBA] Skipping step1 fetch"
        if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "NBA" }
        $health = Get-Step1DateHealth-Job -CsvPath $nbaStep1 -TargetDate $Date
        if (-not $health.ok) {
            $legacy = Join-Path $NBADir "data\outputs\step1_pp_props_today.csv"
            $legHealth = Get-Step1DateHealth-Job -CsvPath $legacy -TargetDate $Date
            if ($legHealth.ok) {
                Copy-Item -LiteralPath $legacy -Destination $nbaStep1 -Force
                Write-Output "[NBA] Synced step1 from legacy data/outputs -> $nbaStep1"
            } else {
                Write-Output "[NBA] step1 unhealthy ($($health.reason)) -- emergency fetch"
                $ok = Invoke-NBAStep1Fetch-Job -Dir $NBADir -PipelineDate $Date -OutputPath $nbaStep1
            }
        }
    }
    if ($ok -and (Test-Step1NoSlate-Job -CsvPath $nbaStep1)) {
        Write-Output "[NBA] No slate today -- skipping steps 2-8."
        Clear-NBAGeneratedOutputs-Job -BaseDir $NBARunOutDir
        return $true
    }
    $health = Get-Step1DateHealth-Job -CsvPath $nbaStep1 -TargetDate $Date
    if (-not $health.ok) {
        Write-Output "[NBA] Aborting steps 2-8: no valid step1 for $Date ($($health.reason))"
        return $false
    }
    $nbaStep8Job = Join-Path $NBARunOutDir "step8_all_direction_clean.xlsx"
    # Board-hash gate (python CLI) -- skip rebuild when lines unchanged and step8 exists.
    $gatePy = Join-Path $RepoRoot "utils\board_rebuild_gate.py"
    if ($ok -and (Test-Path -LiteralPath $gatePy)) {
        & py -3.14 $gatePy --sport NBA --date $Date --step1 $nbaStep1 --step8 $nbaStep8Job --repo $RepoRoot --persist | Out-Null
        if ($LASTEXITCODE -eq 0) {
            Write-Output "[NBA] Unchanged/empty board hash -- skipping steps 2-8"
            return $true
        }
    }
    if ($ok) { $ok = Run-Step-Job "NBA Step 2 - Attach Pick Types"       $NBADir ".\scripts\step2_attach_picktypes.py"               "--input `"$nbaStep1`" --output `"$NBARunOutDir\step2_with_picktypes.csv`"" }
    # Soft refresh: current-season defense from the nightly box DB (stats.nba.com blocks/time-outs left this frozen at Aug 23).
    if ($ok -and -not $SkipDefenseRefresh) { $null = Run-Step-Job "NBA Defense Refresh (box DB)" $NBADir ".\scripts\defense_report.py" "--from-box-db --out data\cache\defense_team_summary.csv --top 0" }
    if ($ok -and -not $SkipDefenseRefresh) { $null = Run-Step-Job "NBA Team Prop Ranks (box DB)" $NBADir ".\scripts\build_team_prop_ranks.py" "" }
    if ($ok) { $ok = Run-Step-Job "NBA Step 3 - Attach Defense"          $NBADir ".\scripts\step3_attach_defense.py"                 "--input `"$NBARunOutDir\step2_with_picktypes.csv`" --defense data\cache\defense_team_summary.csv --output `"$NBARunOutDir\step3_with_defense.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NBA Step 4 - Player Stats (ESPN)"     $NBADir ".\scripts\step4_attach_player_stats_espn_cache.py" "--slate `"$NBARunOutDir\step3_with_defense.csv`" --out `"$NBARunOutDir\step4_with_stats.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NBA Step 4b - Usage/Pace Context"    $NBADir ".\scripts\step4b_attach_nba_context.py"              "--input `"$NBARunOutDir\step4_with_stats.csv`" --output `"$NBARunOutDir\step4_with_stats.csv`" --season $NbaStatsSeason" }
    if ($ok) {
        $nbaStep4Csv = "$NBARunOutDir\step4_with_stats.csv"
        if (-not (Test-Path -LiteralPath $nbaStep4Csv)) {
            Write-Output "[NBA] FAILED: step4_with_stats.csv missing before step4d: $nbaStep4Csv"
            $ok = $false
        } else {
            Write-Output "[NBA] Step 4d - Injury Context"
            $NbaStep4d = Join-Path $NBADir "scripts\step4d_attach_injury_context.py"
            Push-Location $RepoRoot
            try {
                & py -3.14 $NbaStep4d `
                    --input  $nbaStep4Csv `
                    --output $nbaStep4Csv
                if ($LASTEXITCODE -ne 0) {
                    Write-Output "[NBA] FAILED: step4d injury context (exit $LASTEXITCODE)"
                    $ok = $false
                }
            } finally {
                Pop-Location
            }
        }
    }
    if ($ok) { $ok = Run-Step-Job "NBA Step 5 - Line Hit Rates"          $NBADir ".\scripts\step5_add_line_hit_rates.py"             "--input `"$NBARunOutDir\step4_with_stats.csv`" --output `"$NBARunOutDir\step5_with_hit_rates.csv`" --compute10" }
    if ($ok) { $ok = Run-Step-Job "NBA Step 6 - Team Role Context"       $NBADir ".\scripts\step6_team_role_context.py"              "--input `"$NBARunOutDir\step5_with_hit_rates.csv`" --output `"$NBARunOutDir\step6_with_team_role_context.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NBA Step 6a - Opponent H2H Stats"     $NBADir ".\scripts\step6a_attach_opponent_stats_NBA.py"     "--input `"$NBARunOutDir\step6_with_team_role_context.csv`" --output `"$NBARunOutDir\step6a_with_opp_stats.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NBA Step 6b - Game Context (Vegas)"   $NBADir ".\scripts\step6b_attach_game_context.py"          "--input `"$NBARunOutDir\step6a_with_opp_stats.csv`" --output `"$NBARunOutDir\step6b_with_game_context.csv`" --api_key `"$OddsApiKey`" --date $Date --cache `"game_context_cache_$Date.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NBA Step 6c - Schedule Flags (B2B)"   $NBADir ".\scripts\step6c_schedule_flags.py"               "--input `"$NBARunOutDir\step6b_with_game_context.csv`" --output `"$NBARunOutDir\step6c_with_schedule_flags.csv`" --date $Date --cache `"schedule_cache_$Date.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NBA Step 6d - H2H Matchup Stats"      $NBADir ".\scripts\step6d_attach_h2h_matchups.py"          "--input `"$NBARunOutDir\step6c_with_schedule_flags.csv`" --output `"$NBARunOutDir\step6d_with_h2h.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NBA Step 6e - Attach Intel"           $NBADir ".\scripts\step6e_attach_intel.py"                 "--input `"$NBARunOutDir\step6d_with_h2h.csv`" --output `"$NBARunOutDir\step6e_with_intel.csv`"" }
    if ($ok) {
        $NbaTop3Script = Join-Path $NBADir "scripts\analyze_top_players_vs_defense.py"
        if (Test-Path -LiteralPath $NbaTop3Script) {
            Write-Host "  --> NBA Top-3 vs defense analysis (step7 input)" -ForegroundColor Yellow
            Push-Location $RepoRoot
            try {
                & py -3.14 $NbaTop3Script
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "      top3-vs-defense WARN (exit $LASTEXITCODE) -- continuing" -ForegroundColor Yellow
                } else {
                    Write-Host "      OK" -ForegroundColor Green
                }
            } finally { Pop-Location }
        }
    }
    if ($ok) { $ok = Run-Step-Job "NBA Step 7 - Rank Props"              $NBADir ".\scripts\step7_rank_props.py"                    "--input `"$NBARunOutDir\step6e_with_intel.csv`" --output `"$NBARunOutDir\step7_ranked_props.xlsx`"" }
    if ($ok -and -not (Test-Path -LiteralPath "$NBARunOutDir\step7_ranked_props.xlsx")) {
        Write-Output "[NBA] FAILED: step7_ranked_props.xlsx missing after step7: $NBARunOutDir\step7_ranked_props.xlsx"
        $ok = $false
    }
    if ($ok) { $ok = Invoke-Step7b-Job "NBA" $RepoRoot "$NBARunOutDir\step7_ranked_props.xlsx" }
    if ($ok) { Invoke-PyNbaStatProjection -RepoRoot $RepoRoot -Step7Xlsx "$NBARunOutDir\step7_ranked_props.xlsx" -PipelineDate $Date }
    if ($ok) { $ok = Run-Step-Job "NBA Step 8 - Direction Context"       $NBADir (Join-Path $RepoRoot "Sports\NBA\scripts\step8_add_direction_context.py")         "--input `"$NBARunOutDir\step7_ranked_props.xlsx`" --sheet ALL --output `"$NBARunOutDir\step8_all_direction.csv`" --date $Date" }
    return $ok
} -ArgumentList $NBADir, $Date, $OddsApiKey, $nbaJobSkipFetch, $Root, $NBARunOutDir, $NBAOffSeason
}

# -- CBB Job ------------------------------------------------------------------
$CBBJob = $null
if ($CBB_PARALLEL_ACTIVE -and ((Test-SoftPullAllowJob "CBB") -or (Test-SoftPullAllowJob "WCBB"))) {
Wait-FetchStagger
$cbbJobSkipFetch = Get-SoftPullSkipFetch "CBB"
$wcbbJobSkipFetch = Get-SoftPullSkipFetch "WCBB"
$cbbJobSkipMens = -not (Test-SoftPullAllowJob "CBB")
$CBBJob = Start-Job -ScriptBlock {
    param($CBBDir, $Date, $SkipFetch, $RepoRoot, $CBBRunOutDir, $WCBBRunOutDir, $SkipWcbbFetch, $SkipMensCbb)
    $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
    . (Join-Path $RepoRoot "scripts\prizepicks_step1_cascade.ps1")
    function Run-Step-Job {
        param([string]$Label,[string]$Dir,[string]$Script,[string]$Arguments="")
        Write-Output "[CBB] --> $Label"
        Push-Location $Dir
        try {
            $argArray = @(ConvertTo-PyArgArray $Arguments)
            Write-Output "        CMD: py -3.14 $Script $($argArray -join ' ')"
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            if ($argArray.Count -gt 0) {
                $output = & py -3.14 $Script @argArray 2>&1
            } else {
                $output = & py -3.14 $Script 2>&1
            }
            $exit = $LASTEXITCODE
            $__stepSw.Stop()
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[CBB] FAILED: $Label (exit $exit)"; return $false }
            Write-Output "[CBB] OK: $Label"; return $true
        } catch { Write-Output "[CBB] EXCEPTION: $_"; return $false
        } finally { Pop-Location }
    }
    function Invoke-Step7b-Job {
        param([string]$SportLabel, [string]$R, [string]$Step7Xlsx = "", [string]$PipelineDate = "")
        Invoke-PyStep7b -SportLabel $SportLabel -RepoRoot $R -Step7Xlsx $Step7Xlsx -PipelineDate $PipelineDate
    }
    function Test-Step1NoSlate-Job {
        param([string]$CsvPath)
        return (Test-Step1NoSlate -CsvPath $CsvPath -TargetDate $Date)
    }
    $ok = $true
    if ([bool]$SkipMensCbb) {
        Write-Output "[CBB] soft-pull skip -- men's board not in this window"
        if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "CBB" }
    } elseif (-not $SkipFetch) {
        if ($ok) {
            $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel "CBB" -WorkDir $CBBDir `
                -ScriptRel ".\scripts\pipeline\step1_pp_cbb_scraper.py" `
                -OutputPath "$CBBRunOutDir\step1_cbb.csv" -PipelineDate $Date `
                -HttpArgs @("--league_id", "20", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--out", "$CBBRunOutDir\step1_cbb.csv", "--fail-fast") `
                -SkipDateHealth)
            Write-PrizePicksCascadeJobLines -CascadeOutput $cascadeOut
            $ok = Get-PrizePicksCascadeJobOk -CascadeOutput $cascadeOut
        }
        if ($ok -and (Test-Step1NoSlate-Job -CsvPath "$CBBRunOutDir\step1_cbb.csv")) {
            Write-Output "[CBB] no slate -- skipping steps 2-6"
        } elseif ($ok) {
            if ($ok) { $ok = Run-Step-Job "CBB Step 2 - Normalize"               $CBBDir ".\scripts\pipeline\step2_normalize.py"                            "--input `"$CBBRunOutDir\step1_cbb.csv`" --output `"$CBBRunOutDir\step2_cbb.csv`"" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 3 - Attach Defense Rankings" $CBBDir ".\scripts\pipeline\step3b_attach_def_rankings.py"                 "--input `"$CBBRunOutDir\step2_cbb.csv`" --defense data\reference\cbb_def_rankings.csv --output `"$CBBRunOutDir\step3b_with_def_rankings_cbb.csv`"" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 4 - Attach ESPN IDs"         $CBBDir ".\scripts\pipeline\step5a_attach_espn_ids.py"                     "--input `"$CBBRunOutDir\step3b_with_def_rankings_cbb.csv`" --output `"$CBBRunOutDir\step3_cbb.csv`" --master data/reference/ncaa_mbb_athletes_master.csv" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 5 - Boxscore Stats"          $CBBDir ".\scripts\pipeline\step5b_attach_boxscore_stats.py"               "--input `"$CBBRunOutDir\step3_cbb.csv`" --output `"$CBBRunOutDir\step5b_cbb.csv`"" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 6 - Rank Props"              $CBBDir ".\scripts\pipeline\step6_rank_props_cbb.py"                       "--input `"$CBBRunOutDir\step5b_cbb.csv`" --output `"$CBBRunOutDir\step6_ranked_cbb.xlsx`" --date $Date" }
            if ($ok) { $ok = Invoke-Step7b-Job "CBB" $RepoRoot "$CBBRunOutDir\step6_ranked_cbb.xlsx" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 8 - Direction Context"       $CBBDir ".\scripts\pipeline\step8_add_direction_context_cbb.py"          "--input `"$CBBRunOutDir\step6_ranked_cbb.xlsx`" --output `"$CBBRunOutDir\step8_cbb_direction_clean.xlsx`" --date $Date --sport CBB" }
        }
    } else {
        Write-Output "[CBB] Skipping step1 fetch"
        if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "CBB" }
        if ($ok -and (Test-Step1NoSlate-Job -CsvPath "$CBBRunOutDir\step1_cbb.csv")) {
            Write-Output "[CBB] no slate -- skipping steps 2-6"
        } elseif ($ok) {
            if ($ok) { $ok = Run-Step-Job "CBB Step 2 - Normalize"               $CBBDir ".\scripts\pipeline\step2_normalize.py"                            "--input `"$CBBRunOutDir\step1_cbb.csv`" --output `"$CBBRunOutDir\step2_cbb.csv`"" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 3 - Attach Defense Rankings" $CBBDir ".\scripts\pipeline\step3b_attach_def_rankings.py"                 "--input `"$CBBRunOutDir\step2_cbb.csv`" --defense data\reference\cbb_def_rankings.csv --output `"$CBBRunOutDir\step3b_with_def_rankings_cbb.csv`"" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 4 - Attach ESPN IDs"         $CBBDir ".\scripts\pipeline\step5a_attach_espn_ids.py"                     "--input `"$CBBRunOutDir\step3b_with_def_rankings_cbb.csv`" --output `"$CBBRunOutDir\step3_cbb.csv`" --master data/reference/ncaa_mbb_athletes_master.csv" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 5 - Boxscore Stats"          $CBBDir ".\scripts\pipeline\step5b_attach_boxscore_stats.py"               "--input `"$CBBRunOutDir\step3_cbb.csv`" --output `"$CBBRunOutDir\step5b_cbb.csv`"" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 6 - Rank Props"              $CBBDir ".\scripts\pipeline\step6_rank_props_cbb.py"                       "--input `"$CBBRunOutDir\step5b_cbb.csv`" --output `"$CBBRunOutDir\step6_ranked_cbb.xlsx`" --date $Date" }
            if ($ok) { $ok = Invoke-Step7b-Job "CBB" $RepoRoot "$CBBRunOutDir\step6_ranked_cbb.xlsx" }
            if ($ok) { $ok = Run-Step-Job "CBB Step 8 - Direction Context"       $CBBDir ".\scripts\pipeline\step8_add_direction_context_cbb.py"          "--input `"$CBBRunOutDir\step6_ranked_cbb.xlsx`" --output `"$CBBRunOutDir\step8_cbb_direction_clean.xlsx`" --date $Date --sport CBB" }
        }
    }
    if (-not (Test-Path $WCBBRunOutDir)) { New-Item -ItemType Directory -Force -Path $WCBBRunOutDir | Out-Null }
    $wcbb1 = Join-Path $WCBBRunOutDir "step1_wcbb.csv"
    $wcbbOk = $true
    $skipWcbb = [bool]$SkipWcbbFetch
    if ($skipWcbb -and -not (Test-Path -LiteralPath $wcbb1)) {
        Write-Output "[WCBB] soft-pull skip -- no fetch this window"
        $wcbbOk = $true
        if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "WCBB" }
    } elseif (-not $skipWcbb) {
        $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel "WCBB" -WorkDir $CBBDir `
            -ScriptRel ".\scripts\pipeline\step1_pp_cbb_scraper.py" `
            -OutputPath $wcbb1 -PipelineDate $Date `
            -HttpArgs @("--league_id", "176", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--out", $wcbb1, "--fail-fast") `
            -SkipDateHealth)
        Write-PrizePicksCascadeJobLines -CascadeOutput $cascadeOut
        $wcbbOk = Get-PrizePicksCascadeJobOk -CascadeOutput $cascadeOut
    } else {
        Write-Output "[WCBB] Skipping step1 fetch"
        if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "WCBB" }
    }
    if ($skipWcbb -and -not (Test-Path -LiteralPath $wcbb1)) {
        # Window intentionally skipped WCBB (e.g. 9PM) -- do not fail the CBB job.
    } elseif ($wcbbOk -and (Test-Step1NoSlate-Job -CsvPath $wcbb1)) {
        Write-Output "[WCBB] no slate -- skipping steps 2-6"
    } elseif ($wcbbOk -and (Test-Path -LiteralPath $wcbb1)) {
        $wbbMasterFs = Join-Path $CBBDir "data\reference\ncaa_wbb_athletes_master.csv"
        $masterRel = if (Test-Path $wbbMasterFs) { "data/reference/ncaa_wbb_athletes_master.csv" } else { "data/reference/ncaa_mbb_athletes_master.csv" }
        if ($wcbbOk) { $wcbbOk = Run-Step-Job "WCBB Step 2 - Normalize" $CBBDir ".\scripts\pipeline\step2_normalize.py" "--input `"$wcbb1`" --output `"$WCBBRunOutDir\step2_wcbb.csv`"" }
        if ($wcbbOk) { $wcbbOk = Run-Step-Job "WCBB Step 3 - Attach Defense Rankings" $CBBDir ".\scripts\pipeline\step3b_attach_def_rankings.py" "--input `"$WCBBRunOutDir\step2_wcbb.csv`" --defense data\reference\cbb_def_rankings.csv --output `"$WCBBRunOutDir\step3b_with_def_rankings_wcbb.csv`"" }
        if ($wcbbOk) { $wcbbOk = Run-Step-Job "WCBB Step 4 - Attach ESPN IDs" $CBBDir ".\scripts\pipeline\step5a_attach_espn_ids.py" "--input `"$WCBBRunOutDir\step3b_with_def_rankings_wcbb.csv`" --output `"$WCBBRunOutDir\step3_wcbb.csv`" --master $masterRel" }
        if ($wcbbOk) { $wcbbOk = Run-Step-Job "WCBB Step 5 - Boxscore Stats" $CBBDir ".\scripts\pipeline\step5b_attach_boxscore_stats.py" "--input `"$WCBBRunOutDir\step3_wcbb.csv`" --output `"$WCBBRunOutDir\step5b_wcbb.csv`" --cache data\cache\wcbb_boxscore_cache.csv --days 90 --league womens-college-basketball" }
        if ($wcbbOk) { $wcbbOk = Run-Step-Job "WCBB Step 6 - Rank Props" $CBBDir ".\scripts\pipeline\step6_rank_props_cbb.py" "--input `"$WCBBRunOutDir\step5b_wcbb.csv`" --output `"$WCBBRunOutDir\step6_ranked_wcbb.xlsx`" --cache data\cache\wcbb_boxscore_cache.csv --date $Date" }
        if ($wcbbOk) { $wcbbOk = Invoke-Step7b-Job "WCBB" $RepoRoot "$WCBBRunOutDir\step6_ranked_wcbb.xlsx" }
        if ($wcbbOk) { $wcbbOk = Run-Step-Job "WCBB Step 8 - Direction Context" $CBBDir ".\scripts\pipeline\step8_add_direction_context_cbb.py" "--input `"$WCBBRunOutDir\step6_ranked_wcbb.xlsx`" --output `"$WCBBRunOutDir\step8_wcbb_direction_clean.xlsx`" --date $Date --sport WCBB" }
    }
    return ($ok -and $wcbbOk)
} -ArgumentList $CBBDir, $Date, $cbbJobSkipFetch, $Root, $CBBRunOutDir, $WCBBRunOutDir, $wcbbJobSkipFetch, $cbbJobSkipMens
} elseif ($CBB_PARALLEL_ACTIVE) {
    Write-Host "  [CBB/WCBB] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "CBB"
    Complete-SoftPullFetchTurn -Sport "WCBB"
} else {
    Complete-SoftPullFetchTurn -Sport "CBB"
    Complete-SoftPullFetchTurn -Sport "WCBB"
}

# -- CFB Job ------------------------------------------------------------------
$CFBJob = $null
if ($CFB_PARALLEL_ACTIVE -and (Test-SoftPullAllowJob "CFB")) {
Wait-FetchStagger
$cfbJobSkipFetch = Get-SoftPullSkipFetch "CFB"
$CFBJob = Start-Job -ScriptBlock {
    param($CFBDir, $Date, $SkipFetch, $RepoRoot, $CFBRunOutDir, $cfbSeason, $CFB1HRunOutDir)
    $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
    . (Join-Path $RepoRoot "scripts\prizepicks_step1_cascade.ps1")
    function Run-Step-Job {
        param([string]$Label,[string]$Dir,[string]$Script,[string]$Arguments="")
        Write-Output "[CFB] --> $Label"
        Push-Location $Dir
        try {
            $argArray = @(ConvertTo-PyArgArray $Arguments)
            Write-Output "        CMD: py -3.14 $Script $($argArray -join ' ')"
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            if ($argArray.Count -gt 0) {
                $output = & py -3.14 $Script @argArray 2>&1
            } else {
                $output = & py -3.14 $Script 2>&1
            }
            $exit = $LASTEXITCODE
            $__stepSw.Stop()
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[CFB] FAILED: $Label (exit $exit)"; return $false }
            Write-Output "[CFB] OK: $Label"; return $true
        } catch { Write-Output "[CFB] EXCEPTION: $_"; return $false
        } finally { Pop-Location }
    }
    function Invoke-Step7b-Job {
        param([string]$SportLabel, [string]$R, [string]$Step7Xlsx = "", [string]$PipelineDate = "")
        Invoke-PyStep7b -SportLabel $SportLabel -RepoRoot $R -Step7Xlsx $Step7Xlsx -PipelineDate $PipelineDate
    }
    function Test-Step1NoSlate-Job {
        param([string]$CsvPath)
        return (Test-Step1NoSlate -CsvPath $CsvPath -TargetDate $Date -DateWindowDays 7)
    }
    $ok = $true
    $cfbStep1 = Join-Path $CFBRunOutDir "step1_cfb.csv"
    if (-not $SkipFetch) {
        if ($ok) {
            $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel "CFB" -WorkDir $CFBDir `
                -ScriptRel ".\scripts\pipeline\step1_pp_cfb_scraper.py" `
                -OutputPath $cfbStep1 -PipelineDate $Date `
                -HttpArgs @("--league_id", "15", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--out", $cfbStep1, "--fail-fast") `
                -SkipDateHealth)
            Write-PrizePicksCascadeJobLines -CascadeOutput $cascadeOut
            $ok = Get-PrizePicksCascadeJobOk -CascadeOutput $cascadeOut
        }
    } else {
        Write-Output "[CFB] Skipping step1 fetch"
        if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "CFB" }
    }
    if ($ok -and (Test-Step1NoSlate-Job -CsvPath $cfbStep1)) {
        Write-Output "[CFB] No slate today -- skipping remaining CFB steps."
        $ok = $true
    } else {
    if ($ok) { $ok = Run-Step-Job "CFB Step 2 - Normalize"               $CFBDir ".\scripts\pipeline\step2_normalize.py"                            "--input `"$cfbStep1`" --output `"$CFBRunOutDir\step2_cfb.csv`"" }
    try {
        $cfbMonth = ([datetime]::ParseExact($Date, "yyyy-MM-dd", [System.Globalization.CultureInfo]::InvariantCulture)).Month
    } catch {
        $cfbMonth = (Get-Date).Month
    }
    if ($cfbMonth -ge 8 -or $cfbMonth -le 1) {
        if ($ok) { $ok = Run-Step-Job "CFB Refresh Rankings" $RepoRoot ".\scripts\refresh_rankings.py" "--sport cfb --season $cfbSeason" }
    } else {
        Write-Output "[CFB] off-season, skipping rankings refresh"
    }
    if ($ok) { $ok = Run-Step-Job "CFB Step 3b - Attach Pass/Run Ranks"    $CFBDir ".\scripts\pipeline\step3_attach_unit_rankings.py"               "--input `"$CFBRunOutDir\step2_cfb.csv`" --rankings data\reference\cfb_team_unit_rankings.csv --season $cfbSeason --output `"$CFBRunOutDir\step3_with_unit_rankings_cfb.csv`"" }
    if ($ok) { $ok = Run-Step-Job "CFB Step 4 - Attach ESPN IDs"         $CFBDir ".\scripts\pipeline\step5a_attach_espn_ids.py"                     "--input `"$CFBRunOutDir\step3_with_unit_rankings_cfb.csv`" --output `"$CFBRunOutDir\step3_cfb.csv`" --master data/reference/ncaa_football_athletes_master.csv" }
    if ($ok) { $ok = Run-Step-Job "CFB Step 5 - Boxscore Stats"          $CFBDir ".\scripts\pipeline\step5b_attach_boxscore_stats.py"               "--input `"$CFBRunOutDir\step3_cfb.csv`" --output `"$CFBRunOutDir\step5b_cfb.csv`" --date $Date --days 200 --cache data\cache\cfb_boxscore_cache.csv" }
        if ($ok) { $null = Run-Step-Job "CFB Player Game Log (by athlete id)" $RepoRoot ".\scripts\build_cfb_player_games.py" }
    if ($ok) { $ok = Run-Step-Job "CFB Step 6 - Rank Props"              $CFBDir ".\scripts\pipeline\step6_rank_props_cfb.py"                       "--input `"$CFBRunOutDir\step5b_cfb.csv`" --output `"$CFBRunOutDir\step6_ranked_cfb.xlsx`" --cache data\cache\cfb_boxscore_cache.csv --date $Date" }
    if ($ok) { $ok = Invoke-Step7b-Job "CFB" $RepoRoot "$CFBRunOutDir\step6_ranked_cfb.xlsx" }
    if ($ok) { $ok = Run-Step-Job "CFB Step 8 - Direction Context"       $CFBDir ".\scripts\pipeline\step8_add_direction_context_cfb.py"          "--input `"$CFBRunOutDir\step6_ranked_cfb.xlsx`" --output `"$CFBRunOutDir\step8_cfb_direction_clean.xlsx`" --date $Date" }
    }
    if (-not (Test-Path $CFB1HRunOutDir)) { New-Item -ItemType Directory -Force -Path $CFB1HRunOutDir | Out-Null }
    $cfb1h1 = Join-Path $CFB1HRunOutDir "step1_cfb1h.csv"
    $ok1h = $true
    if (-not $SkipFetch) {
        $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel "CFB1H" -WorkDir $CFBDir `
            -ScriptRel ".\scripts\pipeline\step1_pp_cfb_scraper.py" `
            -OutputPath $cfb1h1 -PipelineDate $Date `
            -HttpArgs @("--league_id", "184", "--per_page", "250", "--max_pages", "20", "--retries", "2", "--out", $cfb1h1, "--fail-fast") `
            -SkipDateHealth)
        Write-PrizePicksCascadeJobLines -CascadeOutput $cascadeOut
        $ok1h = Get-PrizePicksCascadeJobOk -CascadeOutput $cascadeOut
    } else { Write-Output "[CFB1H] Skipping step1 fetch" }
    if ($ok1h -and (Test-Step1NoSlate-Job -CsvPath $cfb1h1)) {
        Write-Output "[CFB1H] No slate today -- skipping remaining 1H steps."
    } elseif ($ok1h) {
        if ($ok1h) { $ok1h = Run-Step-Job "CFB1H Step 2 - Normalize" $CFBDir ".\scripts\pipeline\step2_normalize.py" "--input `"$cfb1h1`" --output `"$CFB1HRunOutDir\step2_cfb1h.csv`"" }
        if ($ok1h) { $ok1h = Run-Step-Job "CFB1H Step 3b - Attach Pass/Run Ranks" $CFBDir ".\scripts\pipeline\step3_attach_unit_rankings.py" "--input `"$CFB1HRunOutDir\step2_cfb1h.csv`" --rankings data\reference\cfb_team_unit_rankings.csv --season $cfbSeason --output `"$CFB1HRunOutDir\step3_with_unit_rankings_cfb1h.csv`"" }
        if ($ok1h) { $ok1h = Run-Step-Job "CFB1H Step 4 - Attach ESPN IDs" $CFBDir ".\scripts\pipeline\step5a_attach_espn_ids.py" "--input `"$CFB1HRunOutDir\step3_with_unit_rankings_cfb1h.csv`" --output `"$CFB1HRunOutDir\step3_cfb1h.csv`" --master data/reference/ncaa_football_athletes_master.csv" }
        if ($ok1h) { $ok1h = Run-Step-Job "CFB1H Step 5 - First-half PBP" $CFBDir ".\scripts\pipeline\step5b_attach_boxscore_stats.py" "--input `"$CFB1HRunOutDir\step3_cfb1h.csv`" --output `"$CFB1HRunOutDir\step5b_cfb1h.csv`" --date $Date --days 200 --cache data\cache\cfb1h_boxscore_cache.csv --workers 8" }
        if ($ok1h) { $ok1h = Run-Step-Job "CFB1H Step 6 - Rank Props" $CFBDir ".\scripts\pipeline\step6_rank_props_cfb.py" "--input `"$CFB1HRunOutDir\step5b_cfb1h.csv`" --output `"$CFB1HRunOutDir\step6_ranked_cfb1h.xlsx`" --cache data\cache\cfb1h_boxscore_cache.csv --date $Date" }
        if ($ok1h) { $ok1h = Invoke-Step7b-Job "CFB1H" $RepoRoot "$CFB1HRunOutDir\step6_ranked_cfb1h.xlsx" }
        if ($ok1h) { $ok1h = Run-Step-Job "CFB1H Step 8 - Direction Context" $CFBDir ".\scripts\pipeline\step8_add_direction_context_cfb.py" "--input `"$CFB1HRunOutDir\step6_ranked_cfb1h.xlsx`" --output `"$CFB1HRunOutDir\step8_cfb1h_direction_clean.xlsx`" --date $Date" }
        if ($ok1h) { Write-Output "[CFB1H] OK" } else { Write-Output "[CFB1H] FAILED (full-game CFB still used)" }
    }
    return $ok
} -ArgumentList $CFBDir, $Date, $cfbJobSkipFetch, $Root, $CFBRunOutDir, $CFBSeasonYear, $CFB1HRunOutDir
} elseif ($CFB_PARALLEL_ACTIVE) {
    Write-Host "  [CFB] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "CFB"
} else {
    Complete-SoftPullFetchTurn -Sport "CFB"
}

# -- NHL Job ------------------------------------------------------------------
$NHLJob = $null
if ($NHLOffSeason) {
    Write-Host "  [NHL] Off-season -- paused until $NHL_SEASON_RESUME" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "NHL"
} elseif (-not (Test-SoftPullAllowJob "NHL")) {
    Write-Host "  [NHL] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "NHL"
} else {
Wait-FetchStagger
$nhlJobSkipFetch = Get-SoftPullSkipFetch "NHL"
$NHLJob = Start-Job -ScriptBlock {
    param($NHLDir, $SkipFetch, $RepoRoot, $Date, $NHLRunOutDir, $NHL1PRunOutDir)
    $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
    . (Join-Path $RepoRoot "scripts\prizepicks_step1_cascade.ps1")
    function Run-Step-Job {
        param([string]$Label,[string]$Dir,[string]$Script,[string]$Arguments="")
        Write-Output "[NHL] --> $Label"
        Push-Location $Dir
        try {
            $argArray = @(ConvertTo-PyArgArray $Arguments)
            Write-Output "        CMD: py -3.14 $Script $($argArray -join ' ')"
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            if ($argArray.Count -gt 0) {
                $output = & py -3.14 $Script @argArray 2>&1
            } else {
                $output = & py -3.14 $Script 2>&1
            }
            $exit = $LASTEXITCODE
            $__stepSw.Stop()
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[NHL] FAILED: $Label (exit $exit)"; return $false }
            Write-Output "[NHL] OK: $Label"; return $true
        } catch { Write-Output "[NHL] EXCEPTION: $_"; return $false
        } finally { Pop-Location }
    }
    function Invoke-Step7b-Job {
        param([string]$SportLabel, [string]$R, [string]$Step7Xlsx = "", [string]$PipelineDate = "")
        Invoke-PyStep7b -SportLabel $SportLabel -RepoRoot $R -Step7Xlsx $Step7Xlsx -PipelineDate $PipelineDate
    }
    function Invoke-NHLDpairsRefresh-Job {
        param([string]$Step4Path)
        if (-not $env:NST_ACCESS_KEY) {
            Write-Output "[NHL] step4b-pre D-pairs: SKIP (NST_ACCESS_KEY not set)"
            return
        }
        if (-not (Test-Path -LiteralPath $Step4Path)) {
            Write-Output "[NHL] step4b-pre D-pairs: SKIP (no step4 at $Step4Path)"
            return
        }
        $refresh = Join-Path $RepoRoot "Sports\NHL\scripts\refresh_nst_cache.py"
        if (-not (Test-Path -LiteralPath $refresh)) {
            Write-Output "[NHL] step4b-pre D-pairs: WARN (missing refresh_nst_cache.py)"
            return
        }
        Push-Location $RepoRoot
        try {
            $argList = @("--season", "20252026", "--refresh-nst", "--pairs-only", "--skip-pp", "--slate-input", $Step4Path)
            Write-Output "[NHL] --> NHL Step 4b-pre - NST D-pairs (slate teams)"
            Write-Output "        CMD: py -3.14 $refresh $($argList -join ' ')"
            $output = & py -3.14 $refresh @argList 2>&1
            $exit = $LASTEXITCODE
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[NHL] step4b-pre D-pairs: WARN (exit $exit)" } else { Write-Output "[NHL] step4b-pre D-pairs: OK" }
        } catch { Write-Output "[NHL] step4b-pre D-pairs: WARN ($($_.Exception.Message))" }
        finally { Pop-Location }
    }
    function Invoke-NHLStep4b-Job {
        param([string]$Step4Path)
        Push-Location $NHLDir
        try {
            $sp = ".\scripts\step4b_attach_nst_context_nhl.py"
            if (-not (Test-Path $sp)) {
                Write-Output "[NHL] step4b NST: WARN (missing step4b_attach_nst_context_nhl.py)"
                return
            }
            $argList = @("--input", $Step4Path, "--output", $Step4Path, "--season", "20252026")
            Write-Output "[NHL] --> NHL Step 4b - NST Context"
            Write-Output "        CMD: py -3.14 $sp $($argList -join ' ')"
            $output = & py -3.14 $sp @argList 2>&1
            $exit = $LASTEXITCODE
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[NHL] step4b NST: WARN (exit $exit)" } else { Write-Output "[NHL] step4b NST: OK" }
        } catch { Write-Output "[NHL] step4b NST: WARN (exit 1)" }
        finally { Pop-Location }
    }
    function Test-Step1NoSlate-Job {
        param([string]$CsvPath)
        return (Test-Step1NoSlate -CsvPath $CsvPath -TargetDate $Date)
    }
    function Clear-NHLGeneratedOutputs-Job {
        param([string]$BaseDir)
        foreach ($p in @(
            "step2_nhl_picktypes.csv", "step3_nhl_with_defense.csv", "step3b_nhl_with_goalies.csv",
            "step4_nhl_with_stats.csv", "step5_nhl_hit_rates.csv", "step6_nhl_role_context.csv",
            "step7_nhl_ranked.xlsx", "step8_nhl_direction_clean.xlsx"
        )) {
            Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
        }
    }
    $ok = $true
    $nhlStep1 = Join-Path $NHLRunOutDir "step1_nhl_props.csv"
    if (-not $SkipFetch) { if ($ok) { $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel "NHL" -WorkDir $NHLDir -ScriptRel ".\scripts\step1_fetch_prizepicks_nhl.py" -OutputPath $nhlStep1 -PipelineDate $Date -HttpArgs @("--league_id", "8", "--date", $Date, "--output", $nhlStep1, "--per-page", "250", "--max-pages", "20", "--api-retries", "2", "--fail-fast")); Write-PrizePicksCascadeJobLines -CascadeOutput $cascadeOut; $ok = Get-PrizePicksCascadeJobOk -CascadeOutput $cascadeOut } } else { Write-Output "[NHL] Skipping step1 fetch"; if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "NHL" } }
    # NHL1P (227) -- always pull with the morning NHL job (empty board is fine).
    if (-not $SkipFetch) {
        if (-not (Test-Path -LiteralPath $NHL1PRunOutDir)) { New-Item -ItemType Directory -Force -Path $NHL1PRunOutDir | Out-Null }
        $nhl1pStep1 = Join-Path $NHL1PRunOutDir "step1_nhl1p_props.csv"
        Write-Output "[NHL1P] Fetching 1st-period board (league_id=227)"
        $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel "NHL1P" -WorkDir $NHLDir `
            -ScriptRel ".\scripts\step1_fetch_prizepicks_nhl.py" `
            -OutputPath $nhl1pStep1 -PipelineDate $Date -SkipDateHealth `
            -HttpArgs @("--league_id", "227", "--date", $Date, "--output", $nhl1pStep1, "--per-page", "250", "--max-pages", "20", "--api-retries", "2", "--fail-fast"))
        Write-PrizePicksCascadeJobLines -CascadeOutput $cascadeOut
        $nhl1pOk = Get-PrizePicksCascadeJobOk -CascadeOutput $cascadeOut
        if (-not $nhl1pOk) {
            Write-Output "[NHL1P] WARN step1 failed -- continuing full-game NHL"
        } elseif (Test-Step1NoSlate -CsvPath $nhl1pStep1 -SkipDateMatch) {
            Write-Output "[NHL1P] step1 empty (no 1P board) -- ok"
        } else {
            Write-Output "[NHL1P] step1 saved → $nhl1pStep1"
        }
    } else {
        Write-Output "[NHL1P] Skipping step1 fetch"
    }
    if (-not $ok) {
        Write-Output "[NHL] Step1 fetch FAILED -- not no_slate."
        return $false
    }
    if ($ok -and (Test-Step1NoSlate-Job -CsvPath $nhlStep1)) {
        Write-Output "[NHL] No slate today -- skipping steps 2-8."
        Write-Step1FetchStatus -OutputPath $nhlStep1 -Status no_slate -SportLabel "NHL" -Reason "empty_after_ok_fetch" -PipelineDate $Date
        Clear-NHLGeneratedOutputs-Job -BaseDir $NHLRunOutDir
        return $true
    }
    if ($ok) { $ok = Run-Step-Job "NHL Step 2 - Attach Pick Types"  $NHLDir ".\scripts\step2_attach_picktypes_nhl.py"       "--input `"$nhlStep1`" --output `"$NHLRunOutDir\step2_nhl_picktypes.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NHL Step 3 - Attach Defense"     $NHLDir ".\scripts\step3_attach_defense_nhl.py"         "--input `"$NHLRunOutDir\step2_nhl_picktypes.csv`" --output `"$NHLRunOutDir\step3_nhl_with_defense.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NHL Step 3b - Attach Goalies"    $NHLDir ".\scripts\step3b_attach_goalie_nhl.py"         "--input `"$NHLRunOutDir\step3_nhl_with_defense.csv`" --output `"$NHLRunOutDir\step3b_nhl_with_goalies.csv`"" }
    if ($ok) { $ok = Run-Step-Job "NHL Step 4 - Player Stats"       $NHLDir ".\scripts\step4_attach_player_stats_nhl.py"    "--input `"$NHLRunOutDir\step3b_nhl_with_goalies.csv`" --output `"$NHLRunOutDir\step4_nhl_with_stats.csv`"" }
    if ($ok) { Invoke-NHLDpairsRefresh-Job "$NHLRunOutDir\step4_nhl_with_stats.csv" }
    if ($ok) { Invoke-NHLStep4b-Job "$NHLRunOutDir\step4_nhl_with_stats.csv" }
    if ($ok) {
        Write-Output "[NHL] Step 4d - Injury Context"
        $NhlStep4d = Join-Path $NHLDir "scripts\step4d_attach_injury_context.py"
        Push-Location $RepoRoot
        try {
            & py -3.14 $NhlStep4d `
                --input  "$NHLRunOutDir\step4_nhl_with_stats.csv" `
                --output "$NHLRunOutDir\step4_nhl_with_stats.csv" `
                --date   $Date
            if ($LASTEXITCODE -ne 0) {
                Write-Output "[NHL] step4d injury context WARN (exit $LASTEXITCODE) -- continuing"
            }
        } finally { Pop-Location }
    }
    if ($ok) { $ok = Run-Step-Job "NHL Step 5 - Line Hit Rates"     $NHLDir ".\scripts\step5_add_line_hit_rates_nhl.py"     "--input `"$NHLRunOutDir\step4_nhl_with_stats.csv`" --output `"$NHLRunOutDir\step5_nhl_hit_rates.csv`" --gamelog-cache cache\nhl_gamelog_cache.json" }
    if ($ok) { $ok = Run-Step-Job "NHL Step 6 - Team Role Context"  $NHLDir ".\scripts\step6_team_role_context_nhl.py"      "--input `"$NHLRunOutDir\step5_nhl_hit_rates.csv`" --output `"$NHLRunOutDir\step6_nhl_role_context.csv`"" }
    if ($ok) {
        $NhlTop3Script = Join-Path $NHLDir "scripts\analyze_top_players_vs_defense.py"
        if (Test-Path -LiteralPath $NhlTop3Script) {
            Write-Host "  --> NHL Top-3 vs defense analysis (step7 input)" -ForegroundColor Yellow
            Push-Location $Root
            try {
                & py -3.14 $NhlTop3Script
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "      top3-vs-defense WARN (exit $LASTEXITCODE) -- continuing" -ForegroundColor Yellow
                } else {
                    Write-Host "      OK" -ForegroundColor Green
                }
            } finally { Pop-Location }
        }
    }
    if ($ok) { $ok = Run-Step-Job "NHL Step 7 - Rank Props"         $NHLDir ".\scripts\step7_rank_props_nhl.py"             "--input `"$NHLRunOutDir\step6_nhl_role_context.csv`" --output `"$NHLRunOutDir\step7_nhl_ranked.xlsx`"" }
    if ($ok) { $ok = Invoke-Step7b-Job "NHL" $RepoRoot "$NHLRunOutDir\step7_nhl_ranked.xlsx" }
    if ($ok) { $ok = Run-Step-Job "NHL Step 8 - Direction Context"  $NHLDir (Join-Path $RepoRoot "Sports\NHL\scripts\step8_add_direction_context_nhl.py")  "--input `"$NHLRunOutDir\step7_nhl_ranked.xlsx`" --output `"$NHLRunOutDir\step8_nhl_direction_clean.xlsx`" --date $Date" }
    if ($ok) {
        $NhlMeScript = Join-Path $NHLDir "scripts\build_nhl_matchup_edge_json.py"
        $NhlStep8Xlsx = Join-Path $NHLRunOutDir "step8_nhl_direction_clean.xlsx"
        if (Test-Path -LiteralPath $NhlMeScript) {
            Write-Output "[NHL] --> Rebuild matchup edge JSON (post-step8)"
            Push-Location $RepoRoot
            try {
                $meArgs = @($NhlMeScript)
                if (Test-Path -LiteralPath $NhlStep8Xlsx) { $meArgs += @("--slate", $NhlStep8Xlsx) }
                & py -3.14 @meArgs
                if ($LASTEXITCODE -ne 0) { Write-Output "[NHL] matchup-edge WARN (exit $LASTEXITCODE)" }
                else { Write-Output "[NHL] matchup-edge OK" }
            } finally { Pop-Location }
        }
    }
    return $ok
} -ArgumentList $NHLDir, $nhlJobSkipFetch, $Root, $Date, $NHLRunOutDir, $NHL1PRunOutDir
}

# -- Soccer Job ---------------------------------------------------------------
$SoccerJob = $null
if (-not (Test-SoftPullAllowJob "SOCCER")) {
    Write-Host "  [Soccer] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "SOCCER"
} else {
Wait-FetchStagger
$soccerJobSkipFetch = Get-SoftPullSkipFetch "SOCCER"
$SoccerJob = Start-Job -ScriptBlock {
    param($SoccerDir, $Date, $SkipFetch, $RepoRoot, $SkipDefenseRefresh, $SoccerRunOutDir)
    $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
    . (Join-Path $RepoRoot "scripts\prizepicks_step1_cascade.ps1")
    function Run-Step-Job {
        param([string]$Label,[string]$Dir,[string]$Script,[string]$Arguments="")
        Write-Output "[SOCCER] --> $Label"
        Push-Location $Dir
        try {
            $argArray = @(ConvertTo-PyArgArray $Arguments)
            Write-Output "        CMD: py -3.14 $Script $($argArray -join ' ')"
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            if ($argArray.Count -gt 0) {
                $output = & py -3.14 $Script @argArray 2>&1
            } else {
                $output = & py -3.14 $Script 2>&1
            }
            $exit = $LASTEXITCODE
            $__stepSw.Stop()
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[SOCCER] FAILED: $Label (exit $exit)"; return $false }
            Write-Output "[SOCCER] OK: $Label"; return $true
        } catch { Write-Output "[SOCCER] EXCEPTION: $_"; return $false
        } finally { Pop-Location }
    }
    function Invoke-Step7b-Job {
        param([string]$SportLabel, [string]$R, [string]$Step7Xlsx = "", [string]$PipelineDate = "")
        Invoke-PyStep7b -SportLabel $SportLabel -RepoRoot $R -Step7Xlsx $Step7Xlsx -PipelineDate $PipelineDate
    }
    function Test-Step1NoSlate-Job {
        param([string]$CsvPath)
        return (Test-Step1NoSlate -CsvPath $CsvPath -TargetDate $Date)
    }
    function Clear-SoccerGeneratedOutputs-Job {
        param([string]$BaseDir)
        foreach ($p in @(
            "step2_soccer_picktypes.csv", "step3_soccer_with_defense.csv", "step4_soccer_with_stats.csv",
            "step5_soccer_hit_rates.csv", "step6_soccer_role_context.csv", "step7_soccer_ranked.xlsx",
            "step8_soccer_direction_clean.xlsx"
        )) {
            Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
        }
    }
    $ok = $true
    $soccerStep1 = Join-Path $SoccerRunOutDir "step1_soccer_props.csv"
        if (-not $SkipFetch) {
        if ($ok) {
            $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel "Soccer" -WorkDir $SoccerDir `
                -ScriptRel ".\scripts\step1_fetch_prizepicks_soccer.py" `
                -OutputPath $soccerStep1 -PipelineDate $Date `
                -HttpArgs @("--league_id", "82", "--output", $soccerStep1, "--date", $Date, "--include-tomorrow", "--max-retries", "2", "--fail-fast", "--no-world-cup"))
            Write-PrizePicksCascadeJobLines -CascadeOutput $cascadeOut
            $ok = Get-PrizePicksCascadeJobOk -CascadeOutput $cascadeOut
        }
    } else {
        Write-Output "[Soccer] Skipping step1 fetch"
        if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "SOCCER" }
    }
    if (-not $ok) {
        Write-Output "[Soccer] Step1 fetch FAILED -- not no_slate."
        return $false
    }
    if ($ok -and (Test-Step1NoSlate-Job -CsvPath $soccerStep1)) {
        Write-Output "[Soccer] No slate today -- skipping steps 2-8."
        Write-Step1FetchStatus -OutputPath $soccerStep1 -Status no_slate -SportLabel "Soccer" -Reason "empty_after_ok_fetch" -PipelineDate $Date
        Clear-SoccerGeneratedOutputs-Job -BaseDir $SoccerRunOutDir
        return $true
    }
    if ($ok) { $ok = Run-Step-Job "Soccer Step 2 - Attach Pick Types"  $SoccerDir ".\scripts\step2_attach_picktypes_soccer.py"       "--input `"$soccerStep1`" --output `"$SoccerRunOutDir\step2_soccer_picktypes.csv`"" }
    if ($ok) {
        if ($SkipDefenseRefresh) {
            Write-Output "[Soccer] Skipping defense refresh (-SkipDefenseRefresh)"
        } else {
            $soccerDefCache = Join-Path $RepoRoot "Sports\Soccer\cache\soccer_defense_summary.csv"
            $soccerWindow = "$($env:PROPORACLE_BET_WINDOW)".Trim().ToUpperInvariant()
            $reuseSoccerDef = $false
            if (($soccerWindow -in @("10AM", "12PM")) -and (Test-Path -LiteralPath $soccerDefCache)) {
                $reuseSoccerDef = ((Get-Item -LiteralPath $soccerDefCache).LastWriteTime.Date -eq (Get-Date).Date)
            }
            if ($reuseSoccerDef) {
                Write-Output "[Soccer] Reusing today's defense summary -- skipping ESPN refresh"
            } else {
                $ok = Run-Step-Job "Soccer Defense Refresh"             $SoccerDir ".\scripts\soccer_defense_report.py"               "--out cache\soccer_defense_summary.csv"
            }
        }
    }
    if ($ok) { $ok = Run-Step-Job "Soccer Step 3 - Attach Defense"     $SoccerDir ".\scripts\step3_attach_defense_soccer.py"         "--input `"$SoccerRunOutDir\step2_soccer_picktypes.csv`" --defense cache\soccer_defense_summary.csv --output `"$SoccerRunOutDir\step3_soccer_with_defense.csv`"" }
    if ($ok) { $ok = Run-Step-Job "Soccer Step 4 - Player Stats"       $SoccerDir ".\scripts\step4_attach_player_stats_soccer.py"    "--input `"$SoccerRunOutDir\step3_soccer_with_defense.csv`" --output `"$SoccerRunOutDir\step4_soccer_with_stats.csv`"" }
    if ($ok) { $ok = Run-Step-Job "Soccer Step 5 - Line Hit Rates"     $SoccerDir ".\scripts\step5_add_line_hit_rates_soccer.py"     "--input `"$SoccerRunOutDir\step4_soccer_with_stats.csv`" --output `"$SoccerRunOutDir\step5_soccer_hit_rates.csv`" --compute10" }
    if ($ok) { $ok = Run-Step-Job "Soccer Step 6 - Team Role Context"  $SoccerDir ".\scripts\step6_team_role_context_soccer.py"      "--input `"$SoccerRunOutDir\step5_soccer_hit_rates.csv`" --output `"$SoccerRunOutDir\step6_soccer_role_context.csv`"" }
    if ($ok) {
        $SoccerTop3Script = Join-Path $SoccerDir "scripts\analyze_top_players_vs_defense.py"
        if (Test-Path -LiteralPath $SoccerTop3Script) {
            Write-Output "[Soccer] --> Top-3 vs defense analysis (step7 input)"
            Push-Location $RepoRoot
            try {
                & py -3.14 $SoccerTop3Script --slate-date $Date
                if ($LASTEXITCODE -ne 0) {
                    Write-Output "[Soccer] top-3 defense analysis WARN (exit $LASTEXITCODE) -- continuing"
                } else {
                    Write-Output "[Soccer] top-3 defense OK"
                }
            } finally { Pop-Location }
        }
    }
    if ($ok) { $ok = Run-Step-Job "Soccer Step 7 - Rank Props"         $SoccerDir ".\scripts\step7_rank_props_soccer.py"             "--input `"$SoccerRunOutDir\step6_soccer_role_context.csv`" --output `"$SoccerRunOutDir\step7_soccer_ranked.xlsx`"" }
    if ($ok) { $ok = Invoke-Step7b-Job "Soccer" $RepoRoot "$SoccerRunOutDir\step7_soccer_ranked.xlsx" }
    if ($ok) { $ok = Run-Step-Job "Soccer Step 8 - Direction Context"  $SoccerDir (Join-Path $RepoRoot "Sports\Soccer\scripts\step8_add_direction_context_soccer.py")  "--input `"$SoccerRunOutDir\step7_soccer_ranked.xlsx`" --sheet ALL --output `"$SoccerRunOutDir\step8_soccer_direction.csv`" --xlsx `"$SoccerRunOutDir\step8_soccer_direction_clean.xlsx`" --date $Date" }
    return $ok
} -ArgumentList $SoccerDir, $Date, $soccerJobSkipFetch, $Root, ([bool]$SkipDefenseRefresh), $SoccerRunOutDir
}

# -- Tennis Job ---------------------------------------------------------------
$TennisJob = $null
if (-not (Test-SoftPullAllowJob "TENNIS")) {
    Write-Host "  [Tennis] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "TENNIS"
} else {
Wait-FetchStagger
$TennisCdpUrl = if ($env:PROPORACLE_MLB_CDP_URL) { "$($env:PROPORACLE_MLB_CDP_URL)".Trim() } else { "http://127.0.0.1:9222" }
$TennisCdpReachable = Test-MlbCdpReachable -CdpUrl $TennisCdpUrl
$tennisJobSkipFetch = Get-SoftPullSkipFetch "TENNIS"
$TennisJob = Start-Job -ScriptBlock {
    param($TennisDir, $TennisDate, $PipelineDate, $SkipFetch, $RepoRoot, $TennisRunOutDir, $CdpUrl, $CdpReachable)
    $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
    . (Join-Path $RepoRoot "scripts\prizepicks_step1_cascade.ps1")
    function Run-Step-Job {
        param([string]$Label,[string]$Dir,[string]$Script,[string[]]$ArgList = @())
        Write-Output "[TENNIS] --> $Label"
        Push-Location $Dir
        try {
            $argArray = @($ArgList | Where-Object { $_ -ne $null -and "$_" -ne "" })
            Write-Output "        CMD: py -3.14 $Script $($argArray -join ' ')"
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            if ($argArray.Count -gt 0) {
                $output = & py -3.14 $Script @argArray 2>&1
            } else {
                $output = & py -3.14 $Script 2>&1
            }
            $exit = $LASTEXITCODE
            $__stepSw.Stop()
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
            foreach ($line in $output) { Write-Output "        $line" }
            $script:LastTennisStepOk = ($exit -eq 0)
            if (-not $script:LastTennisStepOk) { Write-Output "[TENNIS] FAILED: $Label (exit $exit)" }
            else { Write-Output "[TENNIS] OK: $Label" }
        } catch {
            Write-Output "[TENNIS] EXCEPTION: $_"
            $script:LastTennisStepOk = $false
        } finally { Pop-Location }
    }
    function Invoke-Step7b-Job {
        param([string]$SportLabel, [string]$R, [string]$Step7Xlsx = "", [string]$PipelineDate = "")
        Invoke-PyStep7b -SportLabel $SportLabel -RepoRoot $R -Step7Xlsx $Step7Xlsx -PipelineDate $PipelineDate
    }
    Write-Output "[TENNIS] Step8 filters to ET date $TennisDate; step1 loads full PrizePicks tennis board (may include several calendar days)"
    $ok = $true
    if (-not $SkipFetch) {
        $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel "Tennis" -WorkDir $TennisDir `
            -ScriptRel ".\scripts\step1_fetch_prizepicks_tennis.py" `
            -OutputPath (Join-Path $TennisRunOutDir "step1_tennis_props.csv") `
            -SkipDateHealth `
            -HttpArgs @("--league_id", "5", "--per_page", "250", "--max_pages", "20", "--replace", "--output", (Join-Path $TennisRunOutDir "step1_tennis_props.csv"), "--retries", "2", "--fail-fast"))
        foreach ($line in $cascadeOut) {
            if ($line -is [bool]) { continue }
            Write-Output $line
        }
        $cascadeBool = @($cascadeOut | Where-Object { $_ -is [bool] })
        $ok = if ($cascadeBool.Count) { [bool]$cascadeBool[-1] } else { $true }
    } else {
        Write-Output "[Tennis] Skipping step1 fetch"
        if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "TENNIS" }
    }
    $script:LastTennisStepOk = $true
    $t1 = Join-Path $TennisRunOutDir "step1_tennis_props.csv"
    if ($ok -and ((-not (Test-Path -LiteralPath $t1)) -or (Test-Step1NoSlate -CsvPath $t1 -SkipDateMatch))) {
        Write-Output "[Tennis] no slate -- skipping steps 2-8"
        return $true
    }
    $t2 = Join-Path $TennisRunOutDir "step2_tennis_picktypes.csv"
    $t3 = Join-Path $TennisRunOutDir "step3_tennis_with_defense.csv"
    $t4 = Join-Path $TennisRunOutDir "step4_tennis_with_stats.csv"
    $t5 = Join-Path $TennisRunOutDir "step5_tennis_hit_rates.csv"
    $t6 = Join-Path $TennisRunOutDir "step6_tennis_role_context.csv"
    $t7 = Join-Path $TennisRunOutDir "step7_tennis_ranked.xlsx"
    $t8csv = Join-Path $TennisRunOutDir "step8_tennis_direction.csv"
    $t8xlsx = Join-Path $TennisRunOutDir "step8_tennis_direction_clean.xlsx"
    $step2Args = @("--input", $t1, "--output", $t2, "--writeback-step1")
    if ($SkipFetch) { $step2Args += "--skip-pp-backfill" }
    if ($ok) { Run-Step-Job "Tennis Step 2 - Attach Pick Types" $TennisDir ".\scripts\step2_attach_picktypes_tennis.py" $step2Args; $ok = $script:LastTennisStepOk }
    if ($ok) { Run-Step-Job "Tennis Step 3 - Defense Stub" $TennisDir ".\scripts\step3_defense_rankings_tennis.py" @("--input", $t2, "--output", $t3); $ok = $script:LastTennisStepOk }
    if ($ok) { Run-Step-Job "Tennis Step 4 - Player Stats + History" $TennisDir ".\scripts\step4_attach_player_stats_tennis.py" @("--input", $t3, "--output", $t4, "--history-source", "both", "--history-n", "20", "--date", $TennisDate); $ok = $script:LastTennisStepOk }
    if ($ok) { Run-Step-Job "Tennis Step 4b - Surface context" $TennisDir ".\scripts\step4b_attach_surface_context.py" @("--input", $t4, "--output", $t4, "--date", $TennisDate); $ok = $script:LastTennisStepOk }
    if ($ok) { Run-Step-Job "Tennis Step 5 - Hit Rates" $TennisDir ".\scripts\step5_compute_hitrates_tennis.py" @("--input", $t4, "--output", $t5, "--compute10"); $ok = $script:LastTennisStepOk }
    if ($ok) { Run-Step-Job "Tennis Step 6 - Context" $TennisDir ".\scripts\step6_add_context_tennis.py" @("--input", $t5, "--output", $t6); $ok = $script:LastTennisStepOk }
    if ($ok) { Run-Step-Job "Tennis Step 7 - Rank Props" $TennisDir ".\scripts\step7_rank_props_tennis.py" @("--input", $t6, "--output", $t7); $ok = $script:LastTennisStepOk }
    if ($ok) {
        if (-not (Test-Path -LiteralPath $t7)) {
            Write-Output "[TENNIS] FAILED: step7 xlsx missing after step7: $t7"
            $ok = $false
        } else {
            $ok = Invoke-Step7b-Job "Tennis" $RepoRoot $t7 $PipelineDate
        }
    }
    $s8 = Join-Path $RepoRoot "Sports\Tennis\scripts\step8_add_direction_context_tennis.py"
    if ($ok) { Run-Step-Job "Tennis Step 8 - Direction Context" $TennisDir $s8 @("--input", $t7, "--sheet", "ALL", "--output", $t8csv, "--xlsx", $t8xlsx, "--date", $TennisDate); $ok = $script:LastTennisStepOk }
    return $ok
} -ArgumentList $TennisDir, $TennisDate, $Date, $tennisJobSkipFetch, $Root, $TennisRunOutDir, $TennisCdpUrl, $TennisCdpReachable
}

# -- Golf Job (PGA 1 + EUROGOLF 131 -- step1 → step2 → step4 → step5 → step7 → step8) -----------
$GolfJob = $null
if ($GOLF_PARALLEL_ACTIVE -and (Test-SoftPullAllowJob "GOLF")) {
Wait-FetchStagger
$golfJobSkipFetch = Get-SoftPullSkipFetch "GOLF"
$GolfJob = Start-Job -ScriptBlock {
    param($GolfDir, $Date, $SkipFetch, $GolfRunOutDir, $RepoRoot, $EuroGolfRunOutDir)
    $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
    . (Join-Path $RepoRoot "scripts\prizepicks_step1_cascade.ps1")
    function Run-Step-Job {
        param([string]$Label,[string]$Dir,[string]$Script,[string]$Arguments="")
        Write-Output "[GOLF] --> $Label"
        Push-Location $Dir
        try {
            $argArray = @(ConvertTo-PyArgArray $Arguments)
            Write-Output "        CMD: py -3.14 $Script $($argArray -join ' ')"
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            if ($argArray.Count -gt 0) {
                $output = & py -3.14 $Script @argArray 2>&1
            } else {
                $output = & py -3.14 $Script 2>&1
            }
            $exit = $LASTEXITCODE
            $__stepSw.Stop()
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[GOLF] FAILED: $Label (exit $exit)"; return $false }
            Write-Output "[GOLF] OK: $Label"; return $true
        } catch { Write-Output "[GOLF] EXCEPTION: $_"; return $false
        } finally { Pop-Location }
    }
    $ok = $true
    function Test-Step1NoSlate-Job {
        param([string]$CsvPath)
        return (Test-Step1NoSlate -CsvPath $CsvPath -SkipDateMatch)
    }
    function Clear-GolfGeneratedOutputs-Job {
        param([string]$BaseDir)
        foreach ($p in @(
            "step2_golf_context.csv",
            "step4_golf_with_stats.csv",
            "step5_golf_hit_rates.csv",
            "step7_golf_ranked.xlsx",
            "step8_golf_direction.csv",
            "step8_golf_direction_clean.xlsx"
        )) {
            Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
        }
    }
    function Invoke-GolfBoardJob {
        param(
            [string]$LeagueId,
            [string]$BoardOutDir,
            [string]$Label
        )
        if (-not (Test-Path -LiteralPath $BoardOutDir)) {
            New-Item -ItemType Directory -Force -Path $BoardOutDir | Out-Null
        }
        $boardOk = $true
        $step1 = Join-Path $BoardOutDir "step1_golf_props.csv"
        if (-not $SkipFetch) {
            $cascadeOut = @(Invoke-PrizePicksStep1Cascade -AsJobOutput -SportLabel $Label -WorkDir $GolfDir `
                -ScriptRel ".\scripts\step1_fetch_prizepicks_golf.py" `
                -OutputPath $step1 -SkipDateHealth `
                -HttpArgs @("--league_id", $LeagueId, "--per_page", "250", "--max_pages", "20", "--replace", "--output", $step1, "--retries", "2", "--fail-fast"))
            Write-PrizePicksCascadeJobLines -CascadeOutput $cascadeOut
            $boardOk = Get-PrizePicksCascadeJobOk -CascadeOutput $cascadeOut
        } else {
            Write-Output "[$Label] Skipping step1 fetch"
            if ("$Label" -eq "Golf" -and (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue)) { Complete-PropOraclePpFetchTurn -Sport "GOLF" }
        }
        if ($boardOk -and (Test-Step1NoSlate-Job -CsvPath $step1)) {
            Write-Output "[$Label] step1 empty (0 props) -- skipping steps 2-8"
            Clear-GolfGeneratedOutputs-Job -BaseDir $BoardOutDir
            return $true
        }
        if ($boardOk) {
            $boardOk = Run-Step-Job "$Label Step 2 - Attach Context" $GolfDir ".\scripts\step2_attach_golf_context.py" "--input `"$step1`" --output `"$BoardOutDir\step2_golf_context.csv`""
        }
        if ($boardOk) {
            Push-Location $RepoRoot
            try {
                Write-Output "[$Label] --> Step 4 - Player Round Stats"
                $output = & py -3.14 "Sports\Golf\scripts\step4_attach_player_stats_golf.py" `
                    --input  "$BoardOutDir\step2_golf_context.csv" `
                    --output "$BoardOutDir\step4_golf_with_stats.csv" `
                    --cache  "Sports\Golf\cache\golf_round_cache.csv" 2>&1
                foreach ($line in $output) { Write-Output "        $line" }
                if ($LASTEXITCODE -ne 0) { Write-Output "[$Label] WARN: step4 failed -- continuing without round history" }
                Write-Output "[$Label] --> Step 5 - Line Hit Rates"
                $output = & py -3.14 "Sports\Golf\scripts\step5_add_line_hit_rates_golf.py" `
                    --input  "$BoardOutDir\step4_golf_with_stats.csv" `
                    --output "$BoardOutDir\step5_golf_hit_rates.csv" 2>&1
                foreach ($line in $output) { Write-Output "        $line" }
                if ($LASTEXITCODE -ne 0) { Write-Output "[$Label] WARN: step5 failed -- continuing without hit rates" }
            } finally { Pop-Location }
        }
        $step7Input = if (Test-Path -LiteralPath "$BoardOutDir\step5_golf_hit_rates.csv") {
            "$BoardOutDir\step5_golf_hit_rates.csv"
        } elseif (Test-Path -LiteralPath "$BoardOutDir\step4_golf_with_stats.csv") {
            "$BoardOutDir\step4_golf_with_stats.csv"
        } else {
            "$BoardOutDir\step2_golf_context.csv"
        }
        if ($boardOk) {
            $boardOk = Run-Step-Job "$Label Step 7 - Rank Props" $GolfDir ".\scripts\step7_rank_props_golf.py" "--input `"$step7Input`" --output `"$BoardOutDir\step7_golf_ranked.xlsx`""
        }
        if ($boardOk) {
            Invoke-PyStep7b -SportLabel $Label -RepoRoot $RepoRoot -Step7Xlsx "$BoardOutDir\step7_golf_ranked.xlsx" -PipelineDate $Date
        }
        if ($boardOk) {
            $boardOk = Run-Step-Job "$Label Step 8 - Direction Context" $GolfDir ".\scripts\step8_add_direction_context_golf.py" "--input `"$BoardOutDir\step7_golf_ranked.xlsx`" --sheet ALL --output `"$BoardOutDir\step8_golf_direction.csv`" --xlsx `"$BoardOutDir\step8_golf_direction_clean.xlsx`" --date $Date"
        }
        return $boardOk
    }
    # PGA (1) then EUROGOLF (131). Empty EUROGOLF is fine; PGA still gates GolfSuccess.
    $ok = Invoke-GolfBoardJob -LeagueId "1" -BoardOutDir $GolfRunOutDir -Label "Golf"
    [void](Invoke-GolfBoardJob -LeagueId "131" -BoardOutDir $EuroGolfRunOutDir -Label "EuroGolf")
    return $ok
} -ArgumentList $GolfDir, $Date, $golfJobSkipFetch, $GolfRunOutDir, $Root, $EuroGolfRunOutDir
} elseif ($GOLF_PARALLEL_ACTIVE) {
    Write-Host "  [Golf] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "GOLF"
} else {
    Complete-SoftPullFetchTurn -Sport "GOLF"
} # end GOLF_PARALLEL_ACTIVE

# -- MLB Job ------------------------------------------------------------------
# MLB regular season roughly Apr-early Nov (same window as late_fetch WNBAMLBOffSeason).
$MLB_SEASON_START = "2026-03-15"
$MLB_SEASON_END = "2026-11-06"
if ($env:PROPORACLE_MLB_SEASON_START) { $MLB_SEASON_START = $env:PROPORACLE_MLB_SEASON_START.Trim() }
if ($env:PROPORACLE_MLB_SEASON_END) { $MLB_SEASON_END = $env:PROPORACLE_MLB_SEASON_END.Trim() }
$MLBOffSeason = ($Date -lt $MLB_SEASON_START) -or ($Date -ge $MLB_SEASON_END)
if (Test-ActiveSportsConfigLoaded) { $MLBOffSeason = -not (Test-SportOn "MLB") }
# Do not let daily -ForceAll re-enable MLB PP pulls in winter; use PROPORACLE_FORCE_ALL_SPORTS=1.
$MLBForceFetch = ("$($env:PROPORACLE_FORCE_ALL_SPORTS)" -eq "1")
$MLBJob = $null
if ($MLBOffSeason -and -not $MLBForceFetch) {
    Write-Host "  [MLB] Off-season -- skipped PrizePicks fetch ($MLB_SEASON_START .. $MLB_SEASON_END; set PROPORACLE_FORCE_ALL_SPORTS=1 to force)." -ForegroundColor DarkGray
} elseif (-not (Test-SoftPullAllowJob "MLB")) {
    Write-Host "  [MLB] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
} else {
Wait-FetchStagger
$mlbJobSkipFetch = Get-SoftPullSkipFetch "MLB"
$MLBJob = Start-Job -ScriptBlock {
    param($MLBDir, $Date, $SkipFetch, $RepoRoot, $MLBRunOutDir, $MlbSeasonYear)
    $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
    . (Join-Path $RepoRoot "scripts\prizepicks_step1_cascade.ps1")
    function Run-Step-Job {
        param([string]$Label,[string]$Dir,[string]$Script,[string]$Arguments="")
        Write-Output "[MLB] --> $Label"
        Push-Location $Dir
        try {
            $argArray = @(ConvertTo-PyArgArray $Arguments)
            Write-Output "        CMD: py -3.14 $Script $($argArray -join ' ')"
            $__stepSw = [Diagnostics.Stopwatch]::StartNew()
            if ($argArray.Count -gt 0) {
                $output = & py -3.14 $Script @argArray 2>&1
            } else {
                $output = & py -3.14 $Script 2>&1
            }
            $exit = $LASTEXITCODE
            $__stepSw.Stop()
            try { Add-PropOracleStepTiming -Label $Label -Script $Script -Seconds ([math]::Round($__stepSw.Elapsed.TotalSeconds, 2)) -ExitCode $exit } catch {}
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) { Write-Output "[MLB] FAILED: $Label (exit $exit)"; return $false }
            Write-Output "[MLB] OK: $Label"; return $true
        } catch { Write-Output "[MLB] EXCEPTION: $_"; return $false
        } finally { Pop-Location }
    }
    function Get-MLBStep1DateHealth-Job {
        param([string]$CsvPath, [string]$TargetDate)
        if (-not (Test-Path $CsvPath)) { return @{ ok = $false; reason = "missing_file" } }
        try { $rows = Import-Csv -Path $CsvPath } catch { return @{ ok = $false; reason = "read_error" } }
        if (-not $rows -or $rows.Count -eq 0) { return @{ ok = $false; reason = "empty_file" } }
        $match = @()
        $nextDate = ""
        try {
            $nextDate = ([datetime]::ParseExact($TargetDate, 'yyyy-MM-dd', [System.Globalization.CultureInfo]::InvariantCulture)).AddDays(1).ToString('yyyy-MM-dd')
        } catch { $nextDate = "" }
        if ($rows[0].PSObject.Properties.Name -contains "game_date") {
            $match = $rows | Where-Object {
                $gd = ("$($_.game_date)").Trim()
                $gd -eq $TargetDate -or ($nextDate -and $gd -eq $nextDate)
            }
        } elseif ($rows[0].PSObject.Properties.Name -contains "start_time") {
            $match = $rows | Where-Object {
                $st = "$($_.start_time)"
                $st.Length -ge 10 -and ($st.Substring(0, 10) -eq $TargetDate -or ($nextDate -and $st.Substring(0, 10) -eq $nextDate))
            }
        } else {
            return @{ ok = $false; reason = "missing_date_columns" }
        }
        $reason = if ($match.Count -gt 0) { "ok" } else { "date_mismatch" }
        return @{ ok = ($match.Count -gt 0); reason = $reason }
    }
    function Get-MlbStep1HttpArgList-Job {
        param(
            [string]$PipelineDate,
            [string]$OutputPath,
            [switch]$Append,
            [switch]$AllowNearestFuture,
            [switch]$FailFast403
        )
        $null = $FailFast403
        $list = @(
            "--date", $PipelineDate,
            "--output", $OutputPath,
            "--per-page", "250",
            "--max-pages", "40",
            "--fail-fast",
            "--api-retries", "2",
            "--api-session-waves", "1"
        )
        if ($Append) { $list += "--append" }
        if ($AllowNearestFuture) { $list += "--allow-nearest-future" }
        $list += "--include-tomorrow"
        return $list
    }
    function Invoke-MLBStep1Fetch-Job {
        param([string]$Dir, [string]$PipelineDate, [string]$OutputPath)
        Write-Output "[MLB] --> MLB Step 1 - Fetch PrizePicks (HTTP)"
        Push-Location $Dir
        try {
            $env:PYTHONUTF8 = "1"
            $env:PYTHONIOENCODING = "utf-8"
            $env:PROPORACLE_CURL_IMPERSONATE = "chrome131"

            Write-Output "[MLB] HTTP only -- Chrome stays closed"
            $httpArgs = Get-MlbStep1HttpArgList-Job -PipelineDate $PipelineDate -OutputPath $OutputPath
            Write-Output "        CMD: py -3.14 -u .\scripts\step1_fetch_prizepicks_mlb.py $($httpArgs -join ' ')"
            $output = & py -3.14 -u ".\scripts\step1_fetch_prizepicks_mlb.py" @httpArgs 2>&1
            $exit = $LASTEXITCODE
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -eq 0) {
                $httpHealth = Get-MLBStep1DateHealth-Job -CsvPath $OutputPath -TargetDate $PipelineDate
                if ($httpHealth.ok) {
                    Write-Output "[MLB] OK: MLB Step 1 (HTTP)"
                    return $true
                }
                if ($httpHealth.reason -in @("empty_file", "missing_file")) {
                    Write-Output "[MLB] OK: MLB Step 1 (HTTP, 0 props -- no slate)"
                    return $true
                }
                Write-Output "[MLB] HTTP unhealthy ($($httpHealth.reason)) -- staying on HTTP, Chrome stays closed"
                return $false
            }

            $httpBlocked = Test-PrizePicksHttpBlockedText -Text ($output | Out-String)
            if ($httpBlocked -or (Test-PrizePicksFetchBlockedNow)) {
                Write-Output "[MLB] HTTP 403/DataDome -- abort run (no CDP/Playwright)"
                return $false
            }
            Write-Output "[MLB] HTTP failed (exit $exit) -- staying on HTTP, Chrome stays closed"
            return $false
        } catch {
            Write-Output "[MLB] EXCEPTION: $_"; return $false
        } finally {
            Pop-Location
        }
    }
    function Invoke-Step7b-Job {
        param([string]$SportLabel, [string]$R, [string]$Step7Xlsx = "", [string]$PipelineDate = "")
        Invoke-PyStep7b -SportLabel $SportLabel -RepoRoot $R -Step7Xlsx $Step7Xlsx -PipelineDate $PipelineDate
    }
    function Clear-MLBGeneratedOutputs-Job {
        param([string]$BaseDir)
        foreach ($p in @(
            "step1_mlb_props.csv",
            "step2_mlb_picktypes.csv",
            "step3_mlb_with_defense.csv",
            "step4_mlb_with_stats.csv",
            "step5_mlb_hit_rates.csv",
            "step6_mlb_role_context.csv",
            "step7_mlb_ranked.xlsx",
            "step8_mlb_direction.csv",
            "step8_mlb_direction_clean.xlsx"
        )) {
            Remove-Item (Join-Path $BaseDir $p) -Force -ErrorAction SilentlyContinue
        }
    }
    function Test-Step1NoSlate-Job {
        param([string]$CsvPath)
        return (Test-Step1NoSlate -CsvPath $CsvPath -TargetDate $Date)
    }
    $ok = $true
    if (-not $SkipFetch) {
        Clear-MLBGeneratedOutputs-Job -BaseDir $MLBRunOutDir
        if ($ok) { $ok = Invoke-MLBStep1Fetch-Job -Dir $MLBDir -PipelineDate $Date -OutputPath "$MLBRunOutDir\step1_mlb_props.csv" }
        if ($ok) {
            $health = Get-MLBStep1DateHealth-Job -CsvPath (Join-Path $MLBRunOutDir "step1_mlb_props.csv") -TargetDate $Date
            if (-not $health.ok -and $health.reason -notin @('empty_file', 'missing_file')) {
                Write-Output "[MLB] Step1 date health failed ($($health.reason)); clearing MLB outputs to avoid stale carry-over."
                Clear-MLBGeneratedOutputs-Job -BaseDir $MLBRunOutDir
                $ok = $false
            }
        }
    } else {
        Write-Output "[MLB] Skipping step1 fetch"
        $mlbStep1 = Join-Path $MLBRunOutDir "step1_mlb_props.csv"
        $health = Get-MLBStep1DateHealth-Job -CsvPath $mlbStep1 -TargetDate $Date
        if (-not $health.ok) {
            $legacy = Join-Path $MLBDir "data\outputs\step1_mlb_props.csv"
            $legHealth = Get-MLBStep1DateHealth-Job -CsvPath $legacy -TargetDate $Date
            if ($legHealth.ok) {
                Copy-Item -LiteralPath $legacy -Destination $mlbStep1 -Force
                Write-Output "[MLB] Synced step1 from legacy data/outputs -> $mlbStep1"
            } else {
                Write-Output "[MLB] step1 unhealthy ($($health.reason)) -- emergency fetch"
                $ok = Invoke-MLBStep1Fetch-Job -Dir $MLBDir -PipelineDate $Date -OutputPath $mlbStep1
            }
        }
    }
    $mlbStep1Check = Join-Path $MLBRunOutDir "step1_mlb_props.csv"
    if (Test-Step1NoSlate-Job -CsvPath $mlbStep1Check) {
        Write-Output "[MLB] step1 empty (0 props) -- skipping steps 2-8"
        Clear-MLBGeneratedOutputs-Job -BaseDir $MLBRunOutDir
        return $true
    }
    $mlbHealth = Get-MLBStep1DateHealth-Job -CsvPath $mlbStep1Check -TargetDate $Date
    if (-not $mlbHealth.ok) {
        Write-Output "[MLB] Aborting steps 2-8: no valid step1 for $Date ($($mlbHealth.reason))"
        $ok = $false
    }
    if ($ok) { $ok = Run-Step-Job "MLB Step 2 - Attach Pick Types"  $MLBDir ".\scripts\step2_attach_picktypes_mlb.py"       "--input `"$MLBRunOutDir\step1_mlb_props.csv`" --output `"$MLBRunOutDir\step2_mlb_picktypes.csv`" --id_lookup_timeout_s 6 --id_lookup_retries 2 --id_lookup_budget_s 180" }
    if ($ok) { $ok = Run-Step-Job "MLB Step 3 - Attach Defense"     $MLBDir ".\scripts\step3_attach_defense_mlb.py"         "--input `"$MLBRunOutDir\step2_mlb_picktypes.csv`" --defense mlb_defense_summary.csv --output `"$MLBRunOutDir\step3_mlb_with_defense.csv`"" }
    if ($ok) { $ok = Run-Step-Job "MLB Step 4 - Player Stats"       $MLBDir ".\scripts\step4_attach_player_stats_mlb.py"    "--input `"$MLBRunOutDir\step3_mlb_with_defense.csv`" --cache mlb_stats_cache.csv --output `"$MLBRunOutDir\step4_mlb_with_stats.csv`" --season $MlbSeasonYear" }
    if ($ok) {
        Write-Output "[MLB] Step 4a - Pitching staff cache"
        $MlbPitchCtx = Join-Path $MLBDir "scripts\build_mlb_pitching_context.py"
        Push-Location $MLBDir
        try {
            & py -3.14 $MlbPitchCtx --date $Date --rotation-days 14
            if ($LASTEXITCODE -ne 0) {
                Write-Output "[MLB] pitching context cache WARN (exit $LASTEXITCODE) -- continuing"
            }
        } finally { Pop-Location }
    }
    if ($ok) {
        Write-Output "[MLB] Step 4b - Lineup Context"
        $MlbStep4b = Join-Path $MLBDir "scripts\step4b_attach_lineup_context.py"
        Push-Location $RepoRoot
        try {
            & py -3.14 $MlbStep4b `
                --input  "$MLBRunOutDir\step4_mlb_with_stats.csv" `
                --output "$MLBRunOutDir\step4_mlb_with_stats.csv"
            if ($LASTEXITCODE -ne 0) {
                Write-Output "[MLB] step4b lineup context WARN (exit $LASTEXITCODE) -- continuing"
            }
        } finally { Pop-Location }
    }
    if ($ok) {
        Write-Output "[MLB] Step 4c - Weather Context"
        $MlbStep4c = Join-Path $MLBDir "scripts\step4c_attach_weather.py"
        Push-Location $RepoRoot
        try {
            & py -3.14 $MlbStep4c `
                --input  "$MLBRunOutDir\step4_mlb_with_stats.csv" `
                --output "$MLBRunOutDir\step4_mlb_with_stats.csv"
            if ($LASTEXITCODE -ne 0) {
                Write-Output "[MLB] step4c weather context WARN (exit $LASTEXITCODE) -- continuing"
            }
        } finally { Pop-Location }
    }
    if ($ok) {
        Write-Output "[MLB] Step 4d - Injury Context"
        $MlbStep4d = Join-Path $MLBDir "scripts\step4d_attach_injury_context.py"
        Push-Location $RepoRoot
        try {
            & py -3.14 $MlbStep4d `
                --input  "$MLBRunOutDir\step4_mlb_with_stats.csv" `
                --output "$MLBRunOutDir\step4_mlb_with_stats.csv" `
                --date   $Date
            if ($LASTEXITCODE -ne 0) {
                Write-Output "[MLB] step4d injury context WARN (exit $LASTEXITCODE) -- continuing"
            }
        } finally { Pop-Location }
    }
    if ($ok) { $ok = Run-Step-Job "MLB Step 5 - Line Hit Rates"     $MLBDir ".\scripts\step5_add_line_hit_rates_mlb.py"     "--input `"$MLBRunOutDir\step4_mlb_with_stats.csv`" --output `"$MLBRunOutDir\step5_mlb_hit_rates.csv`" --compute10" }
    if ($ok) { $ok = Run-Step-Job "MLB Step 6 - Team Role Context"  $MLBDir ".\scripts\step6_team_role_context_mlb.py"      "--input `"$MLBRunOutDir\step5_mlb_hit_rates.csv`" --output `"$MLBRunOutDir\step6_mlb_role_context.csv`"" }
    if ($ok) {
        $MlbTop3Script = Join-Path $MLBDir "scripts\analyze_top_hitters_vs_defense.py"
        if (Test-Path -LiteralPath $MlbTop3Script) {
            Write-Output "[MLB] Top-3 vs pitching analysis (step7 input)"
            Push-Location $RepoRoot
            try {
                & py -3.14 $MlbTop3Script
                if ($LASTEXITCODE -ne 0) {
                    Write-Output "[MLB] top3-vs-defense WARN (exit $LASTEXITCODE) -- continuing"
                }
            } finally { Pop-Location }
        }
    }
    if ($ok) { $ok = Run-Step-Job "MLB Step 7 - Rank Props"         $MLBDir ".\scripts\step7_rank_props_mlb.py"             "--input `"$MLBRunOutDir\step6_mlb_role_context.csv`" --output `"$MLBRunOutDir\step7_mlb_ranked.xlsx`"" }
    if ($ok) { $ok = Invoke-Step7b-Job "MLB" $RepoRoot "$MLBRunOutDir\step7_mlb_ranked.xlsx" }
    if ($ok) { $ok = Run-Step-Job "MLB Step 8 - Direction Context"  $MLBDir (Join-Path $RepoRoot "Sports\MLB\scripts\step8_add_direction_context_mlb.py")  "--input `"$MLBRunOutDir\step7_mlb_ranked.xlsx`" --output `"$MLBRunOutDir\step8_mlb_direction.csv`" --xlsx `"$MLBRunOutDir\step8_mlb_direction_clean.xlsx`" --date $Date" }
    return $ok
} -ArgumentList $MLBDir, $Date, $mlbJobSkipFetch, $Root, $MLBRunOutDir, $MLBSeasonYear
} # end MLB in-season / -ForceAll

# -- WNBA Job (parallel full run from $WNBA_SEASON_START; optional -ForceWNBA) ---
$WNBAJob = $null
if ($wnbaParallel -and (Test-SoftPullAllowJob "WNBA")) {
    Wait-FetchStagger
    $wnbaJobSkipFetch = Get-SoftPullSkipFetch "WNBA"
    $WNBAJob = Start-Job -ScriptBlock {
        param($RepoRoot, $PipelineDate, $SkipFetchFlag, $WnbaCdp)
        $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
        . (Join-Path $RepoRoot "scripts\pp_fetch_stagger.ps1")
        $wnbaPs1 = Join-Path $RepoRoot "scripts\run_wnba_pipeline.ps1"
        if (-not (Test-Path -LiteralPath $wnbaPs1)) {
            Write-Output "[WNBA] ERROR missing runner: $wnbaPs1"
            return $false
        }
        Push-Location $RepoRoot
        try {
            $wnbaInvoke = @{
                Date = $PipelineDate
            }
            # WNBA ESPN cache is independent of NBA -RefreshCache (do not wipe 6297-row backfill on full runs).
            if ($SkipFetchFlag -eq $true) {
                $wnbaInvoke["SkipFetch"] = $true
                if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "WNBA" }
            }
            $wnbaInvoke["HttpOnly"] = $true
            & $wnbaPs1 @wnbaInvoke
            if ($LASTEXITCODE -ne 0) {
                Write-Output "[WNBA] WARN runner exit $LASTEXITCODE"
            }
            return ($LASTEXITCODE -eq 0)
        } catch {
            Write-Output "[WNBA] EXCEPTION: $_"
            return $false
        } finally {
            Pop-Location
        }
    } -ArgumentList $Root, $Date, ([bool]$wnbaJobSkipFetch), $WNBACdp
} elseif ($wnbaParallel) {
    Write-Host "  [WNBA] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "WNBA"
}

# -- NFL Job (NFL 9 + NFLP 44 share scripts\run_nfl_pipeline.ps1 dated I/O) ---
$NFLJob = $null
if ($NFL_PARALLEL_ACTIVE -and (Test-SoftPullAllowJob "NFL")) {
Wait-FetchStagger
$nflJobSkipFetch = Get-SoftPullSkipFetch "NFL"
$NFLJob = Start-Job -ScriptBlock {
    param($RepoRoot, $PipelineDate, $SkipFetchFlag)
    $env:PYTHONUTF8 = "1"; $env:PYTHONIOENCODING = "utf-8"
    . (Join-Path $RepoRoot "scripts\pp_fetch_stagger.ps1")
    $nflPs1 = Join-Path $RepoRoot "scripts\run_nfl_pipeline.ps1"
    if (-not (Test-Path -LiteralPath $nflPs1)) {
        Write-Output "[NFL] ERROR missing runner: $nflPs1"
        return $false
    }
    Push-Location $RepoRoot
    try {
        $nflInvoke = @{ Date = $PipelineDate }
        if ($SkipFetchFlag -eq $true) {
            $nflInvoke["SkipFetch"] = $true
            if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) { Complete-PropOraclePpFetchTurn -Sport "NFL" }
        }
        & $nflPs1 @nflInvoke
        $fullOk = ($LASTEXITCODE -eq 0)
        if (-not $fullOk) {
            Write-Output "[NFL] WARN runner exit $LASTEXITCODE"
        }
        # Period boards (same as late-fetch): NFL1Q=245, NFL1H=35.
        foreach ($period in @(
            @{ Tag = "nfl1q"; LeagueId = "245" },
            @{ Tag = "nfl1h"; LeagueId = "35" }
        )) {
            $tag = [string]$period.Tag
            $lid = [string]$period.LeagueId
            Write-Output "[$($tag.ToUpper())] Running period pipeline (league_id=$lid)"
            $pInvoke = @{ Date = $PipelineDate; PeriodTag = $tag; LeagueId = $lid }
            if ($SkipFetchFlag -eq $true) { $pInvoke["SkipFetch"] = $true }
            & $nflPs1 @pInvoke
            if ($LASTEXITCODE -ne 0) {
                Write-Output "[$($tag.ToUpper())] WARN period pipeline exit $LASTEXITCODE -- continuing"
            }
        }
        return $fullOk
    } catch {
        Write-Output "[NFL] EXCEPTION: $_"
        return $false
    } finally {
        Pop-Location
    }
} -ArgumentList $Root, $Date, ([bool]$nflJobSkipFetch)
} elseif ($NFL_PARALLEL_ACTIVE) {
    Write-Host "  [NFL] soft-pull skip -- not in this window's pipeline list" -ForegroundColor DarkGray
    Complete-SoftPullFetchTurn -Sport "NFL"
} else {
    Complete-SoftPullFetchTurn -Sport "NFL"
}

# -- Wait + stream output -----------------------------------------------------
$allJobs = @($NBAJob, $CBBJob, $CFBJob, $NHLJob, $SoccerJob, $TennisJob, $GolfJob, $MLBJob, $NFLJob, $WNBAJob) | Where-Object { $_ -ne $null }

Write-Host "  [Waiting for all pipelines to finish...]" -ForegroundColor DarkGray
Write-Host ""

$waitStart = Get-Date
$lastHeartbeat = $waitStart
$maxParallelMinutes = 120

while (($allJobs | Where-Object { $_.State -eq 'Running' }).Count -gt 0) {
    foreach ($job in $allJobs) {
        $out = Receive-Job $job -ErrorAction SilentlyContinue
        foreach ($line in $out) {
            Write-Host "    $line" -ForegroundColor DarkGray
        }
    }

    $now = Get-Date
    if ((New-TimeSpan -Start $lastHeartbeat -End $now).TotalSeconds -ge 30) {
        $states = $allJobs | ForEach-Object { "$($_.Name):$($_.State)" }
        Write-Host ("  [parallel status] " + ($states -join " | ")) -ForegroundColor DarkGray
        $lastHeartbeat = $now
    }

    if ((New-TimeSpan -Start $waitStart -End $now).TotalMinutes -ge $maxParallelMinutes) {
        Write-Host "  [parallel] Timeout waiting for jobs. Stopping remaining running jobs..." -ForegroundColor Yellow
        foreach ($rj in ($allJobs | Where-Object { $_.State -eq 'Running' })) {
            Write-Host "    stopping job $($rj.Name) ($($rj.Id))" -ForegroundColor Yellow
            Stop-Job -Job $rj -ErrorAction SilentlyContinue
        }
        break
    }

    Start-Sleep -Milliseconds 500
}

foreach ($job in $allJobs) {
    $out = Receive-Job $job -ErrorAction SilentlyContinue
    foreach ($line in $out) {
        Write-Host "    $line" -ForegroundColor DarkGray
    }
}

$failedJobs = $allJobs | Where-Object { $_.State -eq 'Failed' }
foreach ($job in $failedJobs) {
    $jobErr = $job.ChildJobs[0].JobStateInfo.Reason.Message
    Write-Host "  [JOB FAILED] $($job.Name): $jobErr" -ForegroundColor Red
}

# -- Results ------------------------------------------------------------------
$NBASuccess    = if ($NBAOffSeason) { $true } else { Test-Path (Join-Path $NBARunOutDir "step8_all_direction_clean.xlsx") }
$nbaDeferredLast = ("$($env:PROPORACLE_NBA_FETCH_LAST)".Trim() -eq "1") -and ("$($env:PROPORACLE_SKIP_NBA_JOB)".Trim().ToLower() -in @("1", "true", "yes", "on"))
if ($nbaDeferredLast -and -not $NBAOffSeason) {
    # Pending, not success. The sequential NBA pass owns the real publish check
    # and the exit code after this other-sports pass.
    Write-Host "  [NBA] pending until the sequential pass -- publish check waits." -ForegroundColor DarkGray
    $NBASuccess = $true
}
$CBBSuccess    = if (-not $CBB_PARALLEL_ACTIVE) { $true } else { Test-Path (Join-Path $CBBRunOutDir "step6_ranked_cbb.xlsx") }
$cbbNoSlate = $false
$cbbStep1Csv = Join-Path $CBBRunOutDir "step1_cbb.csv"
$cbbFetchSt = Read-Step1FetchStatus -OutputPathOrDir $cbbStep1Csv
if ($CBB_PARALLEL_ACTIVE -and -not $CBBSuccess) {
    if ($null -ne $cbbFetchSt -and "$($cbbFetchSt.status)" -eq "failed") {
        Write-Host "  [CBB] fetch FAILED ($($cbbFetchSt.reason)) -- not no_slate." -ForegroundColor Yellow
    } elseif (($null -ne $cbbFetchSt -and "$($cbbFetchSt.status)" -in @("no_slate", "not_posted_yet")) -or ($null -eq $cbbFetchSt -and (Test-Step1NoSlate -CsvPath $cbbStep1Csv -TargetDate $Date))) {
        Write-Host "  [CBB] no slate for $Date -- not a failure." -ForegroundColor DarkGray
        $CBBSuccess = $true
        $cbbNoSlate = $true
        if ($null -eq $cbbFetchSt) {
            Write-Step1FetchStatus -OutputPath $cbbStep1Csv -Status no_slate -SportLabel "CBB" -Reason "legacy_empty" -PipelineDate $Date
        }
    }
}
$WCBBSuccess = if (-not $CBB_PARALLEL_ACTIVE) { $true } else { Test-Path (Join-Path $WCBBRunOutDir "step6_ranked_wcbb.xlsx") }
$wcbbNoSlate = $false
$wcbbStep1Csv = Join-Path $WCBBRunOutDir "step1_wcbb.csv"
$wcbbFetchSt = Read-Step1FetchStatus -OutputPathOrDir $wcbbStep1Csv
if ($CBB_PARALLEL_ACTIVE -and -not $WCBBSuccess) {
    if ($null -ne $wcbbFetchSt -and "$($wcbbFetchSt.status)" -eq "failed") {
        Write-Host "  [WCBB] fetch FAILED ($($wcbbFetchSt.reason)) -- not no_slate." -ForegroundColor Yellow
    } elseif (($null -ne $wcbbFetchSt -and "$($wcbbFetchSt.status)" -in @("no_slate", "not_posted_yet")) -or ($null -eq $wcbbFetchSt -and (Test-Step1NoSlate -CsvPath $wcbbStep1Csv -TargetDate $Date))) {
        Write-Host "  [WCBB] no slate for $Date -- not a failure." -ForegroundColor DarkGray
        $WCBBSuccess = $true
        $wcbbNoSlate = $true
        if ($null -eq $wcbbFetchSt) {
            Write-Step1FetchStatus -OutputPath $wcbbStep1Csv -Status no_slate -SportLabel "WCBB" -Reason "legacy_empty" -PipelineDate $Date
        }
    }
}
$CFBSuccess    = if (-not $CFB_PARALLEL_ACTIVE) { $true } else { (Test-Path (Join-Path $CFBRunOutDir "step8_cfb_direction_clean.xlsx")) -or (Test-Path (Join-Path $CFBRunOutDir "step6_ranked_cfb.xlsx")) }
$cfbNoSlate = $false
$cfbStep1Csv = Join-Path $CFBRunOutDir "step1_cfb.csv"
$cfbFetchSt = Read-Step1FetchStatus -OutputPathOrDir $cfbStep1Csv
if ($CFB_PARALLEL_ACTIVE -and -not $CFBSuccess) {
    if ($null -ne $cfbFetchSt -and "$($cfbFetchSt.status)" -eq "failed") {
        Write-Host "  [CFB] fetch FAILED ($($cfbFetchSt.reason)) -- not no_slate." -ForegroundColor Yellow
    } elseif (($null -ne $cfbFetchSt -and "$($cfbFetchSt.status)" -in @("no_slate", "not_posted_yet")) -or ($null -eq $cfbFetchSt -and (Test-Step1NoSlate -CsvPath $cfbStep1Csv -TargetDate $Date -DateWindowDays 7))) {
        Write-Host "  [CFB] no slate for $Date -- not a failure." -ForegroundColor DarkGray
        $CFBSuccess = $true
        $cfbNoSlate = $true
        if ($null -eq $cfbFetchSt) {
            Write-Step1FetchStatus -OutputPath $cfbStep1Csv -Status no_slate -SportLabel "CFB" -Reason "legacy_empty" -PipelineDate $Date
        }
    }
}
$NHLSuccess    = if ($NHLOffSeason) { $true } else { Test-Path (Join-Path $NHLRunOutDir "step8_nhl_direction_clean.xlsx") }
$SoccerSuccess = Test-Path (Join-Path $SoccerRunOutDir "step8_soccer_direction_clean.xlsx")
$nhlFetchSt = Read-Step1FetchStatus -OutputPathOrDir (Join-Path $NHLRunOutDir "step1_nhl_props.csv")
if (-not $NHLSuccess) {
    if ($null -ne $nhlFetchSt -and "$($nhlFetchSt.status)" -eq "failed") {
        Write-Host "  [NHL] fetch FAILED ($($nhlFetchSt.reason)) -- not no_slate." -ForegroundColor Yellow
    } elseif (($null -ne $nhlFetchSt -and "$($nhlFetchSt.status)" -in @("no_slate", "not_posted_yet")) -or ($null -eq $nhlFetchSt -and (Test-Step1NoSlate -CsvPath (Join-Path $NHLRunOutDir "step1_nhl_props.csv") -TargetDate $Date))) {
        Write-Host "  [NHL] no slate for $Date -- not a failure." -ForegroundColor DarkGray
        Clear-NHLGeneratedOutputs -BaseDir $NHLRunOutDir
        $NHLSuccess = $true
        if ($null -eq $nhlFetchSt) {
            Write-Step1FetchStatus -OutputPath (Join-Path $NHLRunOutDir "step1_nhl_props.csv") -Status no_slate -SportLabel "NHL" -Reason "legacy_empty" -PipelineDate $Date
        }
    }
}
$soccerFetchSt = Read-Step1FetchStatus -OutputPathOrDir (Join-Path $SoccerRunOutDir "step1_soccer_props.csv")
if (-not $SoccerSuccess) {
    if ($null -ne $soccerFetchSt -and "$($soccerFetchSt.status)" -eq "failed") {
        Write-Host "  [Soccer] fetch FAILED ($($soccerFetchSt.reason)) -- not no_slate." -ForegroundColor Yellow
    } elseif (($null -ne $soccerFetchSt -and "$($soccerFetchSt.status)" -in @("no_slate", "not_posted_yet")) -or ($null -eq $soccerFetchSt -and (Test-Step1NoSlate -CsvPath (Join-Path $SoccerRunOutDir "step1_soccer_props.csv") -TargetDate $Date))) {
        Write-Host "  [Soccer] no slate for $Date -- not a failure." -ForegroundColor DarkGray
        Clear-SoccerGeneratedOutputs -BaseDir $SoccerRunOutDir
        $SoccerSuccess = $true
        if ($null -eq $soccerFetchSt) {
            Write-Step1FetchStatus -OutputPath (Join-Path $SoccerRunOutDir "step1_soccer_props.csv") -Status no_slate -SportLabel "Soccer" -Reason "legacy_empty" -PipelineDate $Date
        }
    }
}
$GolfSuccess   = if (-not $GOLF_PARALLEL_ACTIVE) { $true } else { Test-Path (Join-Path $GolfRunOutDir "step8_golf_direction_clean.xlsx") }
$golfFetchSt = Read-Step1FetchStatus -OutputPathOrDir (Join-Path $GolfRunOutDir "step1_golf_props.csv")
if (-not $GolfSuccess) {
    if ($null -ne $golfFetchSt -and "$($golfFetchSt.status)" -eq "failed") {
        Write-Host "  [Golf] fetch FAILED ($($golfFetchSt.reason)) -- not no_slate." -ForegroundColor Yellow
    } elseif (($null -ne $golfFetchSt -and "$($golfFetchSt.status)" -in @("no_slate", "not_posted_yet")) -or ($null -eq $golfFetchSt -and (Test-Step1NoSlate -CsvPath (Join-Path $GolfRunOutDir "step1_golf_props.csv") -SkipDateMatch))) {
        Write-Host "  [Golf] no slate for $Date -- not a failure." -ForegroundColor DarkGray
        Clear-GolfGeneratedOutputs -BaseDir $GolfRunOutDir
        $GolfSuccess = $true
        if ($null -eq $golfFetchSt) {
            Write-Step1FetchStatus -OutputPath (Join-Path $GolfRunOutDir "step1_golf_props.csv") -Status no_slate -SportLabel "Golf" -Reason "legacy_empty" -PipelineDate $Date
        }
    }
}
$mlbStep1Path = Join-Path $MLBRunOutDir "step1_mlb_props.csv"
if ($MLBOffSeason -and -not $MLBForceFetch) {
    Write-Host "  [MLB] off-season for $Date -- not a failure." -ForegroundColor DarkGray
    $MLBSuccess = $true
} else {
$MLBSuccess    = Test-Path (Join-Path $MLBRunOutDir "step8_mlb_direction_clean.xlsx")
if (-not $MLBSuccess -and (Test-Step1NoSlate -CsvPath $mlbStep1Path -TargetDate $Date)) {
    Write-Host "  [MLB] no slate for $Date -- not a failure." -ForegroundColor DarkGray
    Clear-MLBGeneratedOutputs -BaseDir $MLBRunOutDir
    $MLBSuccess = $true
} else {
    $mlbStep1Health = Get-MLBStep1DateHealth -CsvPath $mlbStep1Path -TargetDate $Date
    if (-not $mlbStep1Health.ok) {
        Write-Host "  [MLB] stale/invalid step1 for $Date ($($mlbStep1Health.reason)); clearing MLB outputs from this run." -ForegroundColor Yellow
        Clear-MLBGeneratedOutputs -BaseDir $MLBRunOutDir
        $MLBSuccess = $false
    } else {
        $MLBSuccess = $MLBSuccess -and $true
    }
}
}
$TennisSuccess = Test-Path (Join-Path $TennisRunOutDir "step8_tennis_direction_clean.xlsx")
$tennisStep1ForStatus = Join-Path $TennisRunOutDir "step1_tennis_props.csv"
if (-not $TennisSuccess -and ((-not (Test-Path -LiteralPath $tennisStep1ForStatus)) -or (Test-Step1NoSlate -CsvPath $tennisStep1ForStatus -SkipDateMatch))) {
    Write-Host "  [Tennis] no slate for $TennisDate -- not a failure." -ForegroundColor DarkGray
    $TennisSuccess = $true
}
$NFLSuccess    = if (-not $NFL_PARALLEL_ACTIVE) { $true } else { Test-Path (Join-Path $NFLRunOutDir "step8_nfl_direction_clean.xlsx") }
$nflNoSlate = $false
$nflStep1Path = Join-Path $NFLRunOutDir "step1_pp_props_today.csv"
$nflFetchSt = Read-Step1FetchStatus -OutputPathOrDir $nflStep1Path
if ($NFL_PARALLEL_ACTIVE -and -not $NFLSuccess) {
    if ($null -ne $nflFetchSt -and "$($nflFetchSt.status)" -eq "failed") {
        Write-Host "  [NFL] fetch FAILED ($($nflFetchSt.reason)) -- not no_slate." -ForegroundColor Yellow
    } elseif (($null -ne $nflFetchSt -and "$($nflFetchSt.status)" -in @("no_slate", "not_posted_yet")) -or ($null -eq $nflFetchSt -and ((Test-Step1NoSlate -CsvPath $nflStep1Path -TargetDate $Date -DateWindowDays 7) -or (Test-Step1NflSeasonOnly -CsvPath $nflStep1Path)))) {
        Write-Host "  [NFL] no daily slate for $Date (NFLSZN-only or empty) -- not a failure." -ForegroundColor DarkGray
        $NFLSuccess = $true
        $nflNoSlate = $true
        if ($null -eq $nflFetchSt) {
            Write-Step1FetchStatus -OutputPath $nflStep1Path -Status no_slate -SportLabel "NFL" -Reason "legacy_empty" -PipelineDate $Date
        }
    }
}
$WNBASuccess = $false
if ($wnbaParallel) {
    $wnbaStep8Clean = Join-Path $OutDir "wnba\step8_wnba_direction_clean.xlsx"
    $wnbaStep8Legacy = Join-Path $WNBADir "step8_wnba_direction_clean.xlsx"
    $WNBASuccess = (Test-Path -LiteralPath $wnbaStep8Clean) -or (Test-Path -LiteralPath $wnbaStep8Legacy)
}
if ($MLBSuccess -and -not (Test-Step1NoSlate -CsvPath $mlbStep1Path -TargetDate $Date)) { Publish-MlbStep8Artifacts -Reason "parallel" }

$nbaStep1Path = Join-Path $NBARunOutDir "step1_pp_props_today.csv"
$nbaNoSlate = $false
$nba1hNoSlate = $false
$nba1qNoSlate = $false
$NBA1HSuccess = $false
$NBA1QSuccess = $false
# When run_daily / late_fetch already finished sequential -NBAOnly (with 1H and 1Q),
# skip a second period rebuild here (~9 min of duplicate nba1q/nba1h step4+).
$skipNbaPeriod = Test-SkipNbaPeriodRequested
if ($NBAOffSeason) {
    $NBASuccess = $true
    $NBA1HSuccess = $true
    $NBA1QSuccess = $true
} elseif ($nbaDeferredLast) {
    Write-Host "  [NBA] pending -- skip step8 publish check until after the sequential pass." -ForegroundColor DarkGray
    $NBASuccess = $true
    $NBA1HSuccess = $true
    $NBA1QSuccess = $true
} elseif (Test-Step1NoSlate -CsvPath $nbaStep1Path -TargetDate $Date) {
    $nbaNoSlate = $true
    Write-Host "  [NBA] no slate for $Date -- not a failure." -ForegroundColor DarkGray
    Clear-NBAGeneratedOutputs -BaseDir $NBARunOutDir
    $NBASuccess = $true
    # Period boards are independent of full-game -- still fetch/build 1H/1Q
    # unless sequential NBAOnly already wrote them this run.
    if ($skipNbaPeriod) {
        Write-Host "  [NBA period] skip -- sequential NBAOnly already built 1H/1Q" -ForegroundColor DarkGray
        $NBA1HSuccess = Test-Path (Join-Path $OutDir "nba1h\step8_nba1h_direction_clean.xlsx")
        $NBA1QSuccess = Test-Path (Join-Path $OutDir "nba1q\step8_nba1q_direction_clean.xlsx")
    } else {
        $NBA1HSuccess = Run-NBAPeriodPipeline -Tag "nba1h" -LeagueId "84" -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1H"))
        $NBA1QSuccess = Run-NBAPeriodPipeline -Tag "nba1q" -LeagueId "192" -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1Q"))
    }
    $nba1hNoSlate = $NBA1HSuccess -and -not (Test-Path (Join-Path $OutDir "nba1h\step8_nba1h_direction_clean.xlsx"))
    $nba1qNoSlate = $NBA1QSuccess -and -not (Test-Path (Join-Path $OutDir "nba1q\step8_nba1q_direction_clean.xlsx"))
} else {
    $nbaStep1Health = Get-NBAStep1DateHealth -CsvPath $nbaStep1Path -TargetDate $Date
    if (-not $nbaStep1Health.ok) {
        Write-Host "  [NBA] stale/invalid step1 for $Date ($($nbaStep1Health.reason)); clearing NBA outputs from this run." -ForegroundColor Yellow
        Clear-NBAGeneratedOutputs -BaseDir $NBARunOutDir
        $NBASuccess = $false
    }

    # Dated NBA main step8 + same-day sport-root (Railway / combined read sport-root).
    if ($NBASuccess) {
        if (-not (Publish-NbaStep8Artifacts -Reason "parallel")) {
            Write-Host "  FAILED: [NBA] same-day sport-root / dated step8 publish" -ForegroundColor Red
            $NBASuccess = $false
        }
    }

    # NBA period sub-slates (soft-fail): full-game NBASuccess stays true if 1H/1Q die.
    if ($NBASuccess) {
        if ($skipNbaPeriod) {
            Write-Host "  [NBA period] skip -- sequential NBAOnly already built 1H/1Q" -ForegroundColor DarkGray
            $NBA1HSuccess = Test-Path (Join-Path $OutDir "nba1h\step8_nba1h_direction_clean.xlsx")
            $NBA1QSuccess = Test-Path (Join-Path $OutDir "nba1q\step8_nba1q_direction_clean.xlsx")
        } else {
            $NBA1HSuccess = Run-NBAPeriodPipeline -Tag "nba1h" -LeagueId "84"  -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1H"))
            $NBA1QSuccess = Run-NBAPeriodPipeline -Tag "nba1q" -LeagueId "192" -SkipFetchStep:($SkipFetch -or (Get-SoftPullSkipFetch "NBA1Q"))
            if (-not $NBA1HSuccess -or -not $NBA1QSuccess) {
                Write-Host "  [NBA period] WARN -- period board failure (soft); full-game still OK" -ForegroundColor Yellow
            }
        }
    }
    $nba1hNoSlate = $NBA1HSuccess -and -not (Test-Path (Join-Path $OutDir "nba1h\step8_nba1h_direction_clean.xlsx"))
    $nba1qNoSlate = $NBA1QSuccess -and -not (Test-Path (Join-Path $OutDir "nba1q\step8_nba1q_direction_clean.xlsx"))
}

if ($TennisSuccess -and -not (Test-Step1NoSlate -CsvPath (Join-Path $TennisRunOutDir "step1_tennis_props.csv") -SkipDateMatch)) {
    Publish-TennisStep8Artifacts -Reason "parallel"
}
if ($SoccerSuccess -and -not (Test-Step1NoSlate -CsvPath (Join-Path $SoccerRunOutDir "step1_soccer_props.csv") -TargetDate $Date)) {
    Publish-SoccerStep8Artifacts -Reason "parallel"
}
if ($GolfSuccess) {
    Copy-DatedSlateOutput `
        -SourcePath (Join-Path $GolfRunOutDir "step8_golf_direction_clean.xlsx") `
        -DatedFileName "step8_golf_direction_clean_$Date.xlsx" `
        -Label "Golf"
}
if ($CFBSuccess -and (Test-Path (Join-Path $CFBRunOutDir "step8_cfb_direction_clean.xlsx"))) {
    Copy-DatedSlateOutput `
        -SourcePath (Join-Path $CFBRunOutDir "step8_cfb_direction_clean.xlsx") `
        -DatedFileName "step8_cfb_direction_clean_$Date.xlsx" `
        -Label "CFB"
}
if ((Test-Path (Join-Path $CFB1HRunOutDir "step8_cfb1h_direction_clean.xlsx"))) {
    Copy-DatedSlateOutput `
        -SourcePath (Join-Path $CFB1HRunOutDir "step8_cfb1h_direction_clean.xlsx") `
        -DatedFileName "step8_cfb1h_direction_clean_$Date.xlsx" `
        -Label "CFB1H"
}
# WNBA dated step8 mirror: scripts/run_wnba_pipeline.ps1 Publish-WnbaStep8CleanArtifacts (clean only).

Remove-Job $allJobs -Force -ErrorAction SilentlyContinue
if ($NBASuccess) { New-Item -ItemType File -Force -Path (Join-Path $NBADir "RUN_COMPLETE.flag") | Out-Null }

Write-Host ""
# Prefer step1_fetch_status.json so a blocked/failed fetch is never labeled no_slate.
$nhlStep1Csv = Join-Path $NHLRunOutDir "step1_nhl_props.csv"
$soccerStep1Csv = Join-Path $SoccerRunOutDir "step1_soccer_props.csv"
$mlbStep1Csv = Join-Path $MLBRunOutDir "step1_mlb_props.csv"
$tennisStep1Csv = Join-Path $TennisRunOutDir "step1_tennis_props.csv"
$golfStep1Csv = Join-Path $GolfRunOutDir "step1_golf_props.csv"
$nhlNoSlate = $false
$soccerNoSlate = $false
$mlbNoSlate = $false
$tennisNoSlate = $false
$golfNoSlate = $false
$wnbaNoSlate = $false
if ($wnbaParallel) {
    $wnbaSt = Read-Step1FetchStatus -OutputPathOrDir (Join-Path $OutDir "wnba\step1_wnba_props.csv")
    if ($null -ne $wnbaSt -and "$($wnbaSt.status)" -in @("no_slate", "not_posted_yet")) {
        $wnbaNoSlate = $true
        $WNBASuccess = $true
    } elseif ($null -eq $wnbaSt -and (Test-Step1NoSlate -CsvPath (Join-Path $OutDir "wnba\step1_wnba_props.csv") -TargetDate $Date)) {
        # Legacy path only when no fetch-status sidecar exists.
        $wnbaNoSlate = $true
        $WNBASuccess = $true
    }
}
function Get-SlateHint([bool]$noSlate, [bool]$ok) {
    if ($noSlate) { return "no_slate" }
    if ($ok) { return "complete" }
    return "failed"
}
$cfb1hHint = "failed"
if (-not $CFB_PARALLEL_ACTIVE) {
    $cfb1hHint = "off_season"
} elseif (Test-Path (Join-Path $CFB1HRunOutDir "step8_cfb1h_direction_clean.xlsx")) {
    $cfb1hHint = "complete"
} elseif (Test-Step1NoSlate -CsvPath (Join-Path $CFB1HRunOutDir "step1_cfb1h.csv") -TargetDate $Date -DateWindowDays 7) {
    $cfb1hHint = "no_slate"
}
$slateStatusSports = @{
    nba    = Resolve-SportSlateStatus -Step1Csv $nbaStep1Path -SuccessFlag (Get-SlateHint $nbaNoSlate $NBASuccess) -OffSeason:$NBAOffSeason
    nba1h  = Resolve-SportSlateStatus -Step1Csv (Join-Path $OutDir "nba1h\step1_nba1h_props.csv") -SuccessFlag (Get-SlateHint $nba1hNoSlate $NBA1HSuccess) -OffSeason:$NBAOffSeason
    nba1q  = Resolve-SportSlateStatus -Step1Csv (Join-Path $OutDir "nba1q\step1_nba1q_props.csv") -SuccessFlag (Get-SlateHint $nba1qNoSlate $NBA1QSuccess) -OffSeason:$NBAOffSeason
    nhl    = Resolve-SportSlateStatus -Step1Csv $nhlStep1Csv -SuccessFlag (Get-SlateHint $false $NHLSuccess) -OffSeason:$NHLOffSeason
    soccer = Resolve-SportSlateStatus -Step1Csv $soccerStep1Csv -SuccessFlag (Get-SlateHint $false $SoccerSuccess)
    mlb    = Resolve-SportSlateStatus -Step1Csv $mlbStep1Csv -SuccessFlag (Get-SlateHint $false $MLBSuccess) -OffSeason:($MLBOffSeason -and -not $MLBForceFetch)
    tennis = Resolve-SportSlateStatus -Step1Csv $tennisStep1Csv -SuccessFlag (Get-SlateHint $false $TennisSuccess)
    golf   = if (-not $GOLF_PARALLEL_ACTIVE) { "off_season" } else { Resolve-SportSlateStatus -Step1Csv $golfStep1Csv -SuccessFlag (Get-SlateHint $false $GolfSuccess) }
    cbb    = if (-not $CBB_PARALLEL_ACTIVE) { "off_season" } else { Resolve-SportSlateStatus -Step1Csv (Join-Path $CBBRunOutDir "step1_cbb.csv") -SuccessFlag (Get-SlateHint $cbbNoSlate $CBBSuccess) }
    wcbb   = if (-not $CBB_PARALLEL_ACTIVE) { "off_season" } else { Resolve-SportSlateStatus -Step1Csv (Join-Path $WCBBRunOutDir "step1_wcbb.csv") -SuccessFlag (Get-SlateHint $wcbbNoSlate $WCBBSuccess) }
    cfb    = if (-not $CFB_PARALLEL_ACTIVE) { "off_season" } else { Resolve-SportSlateStatus -Step1Csv (Join-Path $CFBRunOutDir "step1_cfb.csv") -SuccessFlag (Get-SlateHint $cfbNoSlate $CFBSuccess) }
    cfb1h  = if (-not $CFB_PARALLEL_ACTIVE) { "off_season" } else { Resolve-SportSlateStatus -Step1Csv (Join-Path $CFB1HRunOutDir "step1_cfb1h.csv") -SuccessFlag $cfb1hHint }
    nfl    = if (-not $NFL_PARALLEL_ACTIVE) { "off_season" } else { Resolve-SportSlateStatus -Step1Csv $nflStep1Path -SuccessFlag (Get-SlateHint $nflNoSlate $NFLSuccess) }
}
if ($WNBAOffSeason -and -not $ForceWNBA.IsPresent) {
    $slateStatusSports["wnba"] = "off_season"
    $slateStatusSports["wnba1h"] = "off_season"
    $slateStatusSports["wnba1q"] = "off_season"
} elseif ($wnbaParallel) {
    $slateStatusSports["wnba"] = if ($wnbaNoSlate) { "no_slate" } elseif ($WNBASuccess) { "complete" } else { "failed" }
    $wnba1hStep8 = Join-Path $OutDir "wnba1h\step8_wnba1h_direction_clean.xlsx"
    $wnba1qStep8 = Join-Path $OutDir "wnba1q\step8_wnba1q_direction_clean.xlsx"
    $slateStatusSports["wnba1h"] = if ($wnbaNoSlate -or -not (Test-Path -LiteralPath $wnba1hStep8)) { "no_slate" } else { "complete" }
    $slateStatusSports["wnba1q"] = if ($wnbaNoSlate -or -not (Test-Path -LiteralPath $wnba1qStep8)) { "no_slate" } else { "complete" }
}
Write-PipelineSlateStatusJson -RunDate $Date -Sports $slateStatusSports

@(
    @{ Name="NBA";    Ok=$NBASuccess; Skip=$NBAOffSeason; NoSlate=$nbaNoSlate },
    @{ Name="CBB";    Ok=$CBBSuccess; Skip=(-not $CBB_PARALLEL_ACTIVE); NoSlate=$cbbNoSlate },
    @{ Name="WCBB";   Ok=$WCBBSuccess; Skip=(-not $CBB_PARALLEL_ACTIVE); NoSlate=$wcbbNoSlate },
    @{ Name="CFB";    Ok=$CFBSuccess; Skip=(-not $CFB_PARALLEL_ACTIVE); NoSlate=$cfbNoSlate },
    @{ Name="NHL";    Ok=$NHLSuccess; Skip=$NHLOffSeason; NoSlate=$nhlNoSlate },
    @{ Name="Soccer"; Ok=$SoccerSuccess; Skip=$false; NoSlate=$soccerNoSlate },
    @{ Name="MLB";    Ok=$MLBSuccess; Skip=($MLBOffSeason -and -not $MLBForceFetch); NoSlate=$mlbNoSlate },
    @{ Name="Tennis"; Ok=$TennisSuccess; Skip=$false },
    @{ Name="Golf";   Ok=$GolfSuccess; Skip=(-not $GOLF_PARALLEL_ACTIVE); NoSlate=$golfNoSlate },
    @{ Name="NFL";    Ok=$NFLSuccess; Skip=(-not $NFL_PARALLEL_ACTIVE); NoSlate=$nflNoSlate }
) | ForEach-Object {
    if ($_.Skip) {
        Write-Host "  $($_.Name) skipped (off-season / not required)." -ForegroundColor DarkGray
    } elseif ($_.Ok -and $_.NoSlate) {
        Write-Host "  $($_.Name) no slate today (skipped)." -ForegroundColor DarkGray
    } elseif ($_.Ok) {
        Write-Host "  $($_.Name) complete." -ForegroundColor Green
    } else {
        Write-Host "  $($_.Name) FAILED."  -ForegroundColor Red
    }
}
if ($WNBAOffSeason -and -not $ForceWNBA.IsPresent) {
    Write-Host "  WNBA skipped (All-Star pause until $WNBA_SEASON_RESUME)." -ForegroundColor DarkGray
} elseif ($wnbaParallel) {
    if ($wnbaNoSlate) { Write-Host "  WNBA no slate today (skipped)." -ForegroundColor DarkGray }
    elseif ($WNBASuccess) { Write-Host "  WNBA complete." -ForegroundColor Green }
    else { Write-Host "  WNBA FAILED." -ForegroundColor Red }
}

Run-Combined "full parallel run"
Print-Done

$sportsFailed = @($NBASuccess, $MLBSuccess, $NHLSuccess, $SoccerSuccess) | Where-Object { $_ -eq $false }
if ($wnbaParallel -and -not $WNBASuccess -and -not $wnbaNoSlate) {
    $sportsFailed = @($sportsFailed) + @($false)
}
if ($sportsFailed.Count -gt 0) {
    Write-Host "  [$($sportsFailed.Count) sport(s) failed -- see above]" -ForegroundColor Red
    exit 1
}
exit 0
