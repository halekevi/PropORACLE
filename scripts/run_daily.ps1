#requires -Version 7.2
<#
.SYNOPSIS
  Daily PropOracle run: grade yesterday, archive dated outputs, run today's full pipeline, combined slate, git push.

.NOTES
  Order: (A1) Refresh historical game logs → (A) Grader for yesterday → (A1b) build_ticket_eval for yesterday → (A1b-sync) grade_history → templates → (A1c) optional CLV Excel columns → (A2) consistency
         → (B) Archive outputs\<yesterday>\ step8 copies → (C0) fetch game lines → (C0b) rolling NBA 1Q/2Q DB sync
         → (D) combined_slate (-SkipLivePayoutCapture) → (D-G100) Goblin-100 dual card
         → (D-ME) matchup edge → (D-MOBILE) → (E) git commit/push → (E1) optional payout hand CSV
         → (D-payout) live CDP on dual card (AFTER publish so tickets go live first; updates write-back)
         → (F) optional night poll of historical actuals.
         Board floors require exact per-ticket live_cdp (peer SG-Δ rate cards off by default).
         STEP D-payout: after STEP E; first scrape of the day is full Force; later windows re-scrape
         missing live_cdp + tickets whose lines/types moved. 9PM day-ahead scrapes after its G100 rebuild.
         Every cadence window (9PM / 1AM / 8AM / 9AM / 9:45 / 10:30 / 1PM / 4:30) writes scrape logs.
         A1 + grader run at Grader 3AM (run_grader_evening.ps1); 9PM is initial fetch + live publish for tomorrow; Daily 1AM and 5AM both run this daily path.
         Disk preflight logs to run_daily_<date>.log first and only aborts if C: AND the repo drive are both critical.
         11:00 / 15:00 Payout CDP tasks are catchup only.
         Tennis: -TennisDate defaults to same day as -Date (9PM day-ahead + 1AM/8AM+ refreshes); override when needed.
         Set env PROPORACLE_PAYOUT_EXPORT_URL (e.g. https://<app>.up.railway.app/api/payout/export-log-hand) to merge Railway volume logs into data\payout_samples\payout_log_hand.csv after STEP E.
         Combined slate (STEP D via run_pipeline.ps1) fetches Underdog + DraftKings by default. The missing Odds API player-prop script is not called. Set PROPORACLE_SKIP_ALT_BOOKS=1 or -SkipAltBooks to skip UD/DK. -SkipVegas is kept so old callers do not fail.
         Use -SkipFetch to skip A1 and C0b. -SkipGameLines skips C0. -SkipPeriodHistorySync skips C0b only.
         Use -PollHistoricalActuals to re-run fetch_historical_actuals.py every 90 min (4 passes) after 21:00 ET (see -PollSkip9pmWait).
         -WeeklyAnalysis runs synthetic + full consistency rebuild after analyze_grader.
         -MonthlyRetrain after STEP E runs all four prop ML trainers + full consistency rebuild (logs OK/FAILED, continues on failure).
  NCAA 2026: CBB/WCBB not required from season end through $CBB_SEASON_RESUME (2026-10-20); CFB required from $CFB_SEASON_RESUME (see Get-MissingTodaySlateOutputs).
  $Root = parent of scripts\ (repo root).
  STEP C calls repo-root run_pipeline.ps1; step 8 Python entrypoints live under each sport's scripts\ folder (see run_pipeline.ps1 for Join-Path $Root "<Sport>\scripts\step8_*.py").
#>
param(
    [switch]$SkipGrader,
    [switch]$SkipPipeline,
    [switch]$SkipPush,
    [switch]$SkipConsistency,
    [switch]$SkipFetch,
    [switch]$SkipGameLines,
    [switch]$WeeklyAnalysis,
    [switch]$MonthlyRetrain,
    [string]$Date = "",
    [string]$GradeDate = "",
    [string]$TennisDate = "",
    [string]$OddsApiKey = "",
    [switch]$ForceAll,
    [switch]$AllowMissingSlates,
    [switch]$SkipPeriodHistorySync,
    [int]$PeriodHistoryLookbackDays = 10,
    [int]$A1TimeoutMinutes = 90,
    [switch]$PollHistoricalActuals,
    [int]$PollPasses = 4,
    [int]$PollIntervalSeconds = 5400,
    [switch]$PollSkip9pmWait,
    [switch]$NoOverwrite,
    [string]$TicketModelMode = "",
    [double]$TicketModelWeight = 0.35,
    [int]$TicketModelTopN = 10,
    # When set, run STEP D1 ticket-model dataset/train/eval (default off -- use on retrain days).
    [switch]$RunTicketModels,
    # Legacy alias: live CDP runs after STEP E publish when not skipped (exact live_cdp required).
    [switch]$RunLivePayout,
    # Skip STEP D-payout live CDP scrape (board floors stay pending until mid-day / Payout CDP task).
    [switch]$SkipLivePayout,
    # Skip STEP A1 historical actuals (owned overnight by run_grader_evening.ps1 when stamp exists).
    [switch]$SkipHistoricalActuals,
    # Per-sport wall timeout for STEP D-ME (seconds). Soft-fail and continue so publish is not blocked.
    [int]$MatchupEdgeTimeoutSec = 180
)

$ErrorActionPreference = "Continue"
$Root = Split-Path $PSScriptRoot -Parent
$env:PROPORACLE_REPO = $Root
. (Join-Path $Root "scripts\Test-PrizePicksCooldown.ps1")
$ppCooldown = Get-PrizePicksCooldown -Root $Root
$script:PpCooldownActive = [bool]$ppCooldown.Active
# Core path: tickets use boards already on disk. Alt-books, Chrome payout,
# matchup-edge, and the mobile bundle run in the free-window job after publish.
$env:PROPORACLE_CORE_PATH = "1"
$env:PROPORACLE_SKIP_ALT_BOOKS = "1"
$env:SKIP_TICKET_SIDECARS = "1"
$env:SKIP_MATCHUP_EDGE = "1"
$SkipLivePayout = $true
if ($script:PpCooldownActive) {
    Write-Host $ppCooldown.Message -ForegroundColor Yellow
    $SkipLivePayout = $true
    $env:PROPORACLE_PP_COOLDOWN_ACTIVE = "1"
    $env:PROPORACLE_SKIP_LIVE_PAYOUT = "1"
}
if ("$($env:PROPORACLE_COOLDOWN_PROBE)".Trim() -eq "1") {
    Write-Host ("cooldown_probe script=run_daily active={0} skip_live_payout={1} message={2}" -f $ppCooldown.Active, [bool]$SkipLivePayout, $ppCooldown.Message)
    exit 0
}
$inheritedRunId = "$($env:PROPORACLE_RUN_ID)".Trim()
# Fail before STEP A grader if live-tree utils are missing (role_from_snap class).
& (Join-Path $Root "scripts\Invoke-SmokeImport.ps1") -Root $Root -Label "smoke-import/daily"
$envFile = Join-Path $Root ".env"
if (Test-Path $envFile) {
    Get-Content $envFile | ForEach-Object {
        if ($_ -match '^\s*([^#][^=]+)=(.*)$') {
            [System.Environment]::SetEnvironmentVariable($Matches[1].Trim(), $Matches[2].Trim())
        }
    }
}
# A parent run id wins. A value loaded from .env does not. A new window gets a new id.
if ($inheritedRunId) { $env:PROPORACLE_RUN_ID = $inheritedRunId }
else { $env:PROPORACLE_RUN_ID = (Get-Date).ToString("yyyyMMdd-HHmmss") }
$SportsRoot = Join-Path $Root "Sports"
# WNBA: must match $WNBA_SEASON_START / All-Star pause in repo-root run_pipeline.ps1.
$WNBA_SEASON_START = "2026-05-01"
$WNBA_SEASON_RESUME = "2026-07-28"
if ($env:WNBA_RESUME_DATE) { $WNBA_SEASON_RESUME = $env:WNBA_RESUME_DATE.Trim() }
elseif ($env:PROPORACLE_WNBA_RESUME) { $WNBA_SEASON_RESUME = $env:PROPORACLE_WNBA_RESUME.Trim() }
$WNBA_ALLSTAR_PAUSE_START = "2026-07-19"
if ($env:WNBA_PAUSE_START) { $WNBA_ALLSTAR_PAUSE_START = $env:WNBA_PAUSE_START.Trim() }
elseif ($env:PROPORACLE_WNBA_PAUSE_START) { $WNBA_ALLSTAR_PAUSE_START = $env:PROPORACLE_WNBA_PAUSE_START.Trim() }
# NBA / NBA1H / NBA1Q grading: must match run_pipeline.ps1 $NBA_SEASON_RESUME.
$NBA_SEASON_RESUME = "2026-10-01"
$NHL_SEASON_RESUME = "2026-09-01"
# CBB/WCBB / CFB: must match run_pipeline.ps1 resume gates (daily catchup + late-fetch).
$CBB_SEASON_RESUME = "2026-10-20"
if ($env:PROPORACLE_CBB_RESUME) { $CBB_SEASON_RESUME = $env:PROPORACLE_CBB_RESUME.Trim() }
$CBB_SEASON_END = "2026-04-07"
$CFB_SEASON_RESUME = "2026-08-18"
if ($env:PROPORACLE_CFB_RESUME) { $CFB_SEASON_RESUME = $env:PROPORACLE_CFB_RESUME.Trim() }

function Test-WnbaAllStarPause {
    param([string]$SlateDate)
    return ($SlateDate -ge $WNBA_ALLSTAR_PAUSE_START) -and ($SlateDate -lt $WNBA_SEASON_RESUME)
}

# The season dates above are one-season fallbacks; config/active_sports.json (ESPN calendar sync) wins.
. (Join-Path $Root "scripts\_active_sports.ps1")
Read-ActiveSportsConfig -RepoRoot $Root

function Test-PpCdpReachable {
    param([string]$CdpBaseUrl = "http://127.0.0.1:9222")
    try {
        $u = ($CdpBaseUrl.TrimEnd("/")) + "/json/version"
        $null = Invoke-RestMethod -Uri $u -TimeoutSec 2 -ErrorAction Stop
        return $true
    }
    catch {
        return $false
    }
}

# Ensure local cache folder exists
# (excluded from OneDrive, must be created locally)
$CacheDir = Join-Path $Root "data\cache"
if (!(Test-Path $CacheDir)) {
    New-Item -ItemType Directory -Path $CacheDir -Force | Out-Null
    Write-Host "Created local cache directory: $CacheDir" `
      -ForegroundColor DarkGray
}

# Disk preflight runs after Write-Log exists (see below). Do not abort here:
# a silent `exit 1` before logs made 1AM/5AM look like 16-second no-ops.

$script:DailyStart = Get-Date
$script:PipelineFailed = $false
$script:KeepLastTickets = $false
$script:ActiveSportsFreshFailed = $false
$script:ActiveSportsFreshChecked = $false
$script:WeeklyAnalysisReport = ""
function Get-TimeStamp { return Get-Date -Format "HH:mm:ss" }

$Today = if ($Date.Trim()) { $Date.Trim() } else { (Get-Date).ToString("yyyy-MM-dd") }
$Yesterday = if ($GradeDate.Trim()) { $GradeDate.Trim() } else { (Get-Date).AddDays(-1).ToString("yyyy-MM-dd") }
# Tennis: early-AM board → same calendar day as -Date (same rule as run_pipeline.ps1).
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
$TennisDate = if ($TennisDate -and $TennisDate.Trim()) {
    $TennisDate.Trim()
} else {
    try {
        [datetime]::ParseExact($Today, 'yyyy-MM-dd', [System.Globalization.CultureInfo]::InvariantCulture).ToString('yyyy-MM-dd')
    } catch {
        Get-PropOracleEasternTodayYmd
    }
}
# Ticket-model train/eval is opt-in via -RunTicketModels (or TICKET_MODEL_MODE when that switch is set).
$TicketModelModeEffective = "off"
if ($RunTicketModels) {
    $TicketModelModeEffective = if ($TicketModelMode.Trim()) {
        $TicketModelMode.Trim().ToLowerInvariant()
    } elseif ([string]$env:TICKET_MODEL_MODE) {
        ([string]$env:TICKET_MODEL_MODE).Trim().ToLowerInvariant()
    } else {
        "shadow"
    }
    if (@("off", "shadow", "on") -notcontains $TicketModelModeEffective) {
        Write-Warning "Invalid TicketModelMode '$TicketModelModeEffective' (expected off|shadow|on); defaulting to shadow"
        $TicketModelModeEffective = "shadow"
    }
}
$PqControlPercent = 10
if ([string]$env:PROPORACLE_PQ_CONTROL_PERCENT) {
    $tmpPct = 0
    if ([int]::TryParse(([string]$env:PROPORACLE_PQ_CONTROL_PERCENT).Trim(), [ref]$tmpPct)) {
        $PqControlPercent = [Math]::Max(0, [Math]::Min(100, $tmpPct))
    }
}
$PqControlMaxTickets = 4
if ([string]$env:PROPORACLE_PQ_CONTROL_MAX_TICKETS) {
    $tmpCap = 0
    if ([int]::TryParse(([string]$env:PROPORACLE_PQ_CONTROL_MAX_TICKETS).Trim(), [ref]$tmpCap)) {
        $PqControlMaxTickets = [Math]::Max(1, $tmpCap)
    }
}

$LogsDir = Join-Path $Root "logs"
if (!(Test-Path $LogsDir)) {
    New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null
}
$LogFile = Join-Path $LogsDir "run_daily_$Today.log"

function Write-Log([string]$Message) {
    $line = "[$(Get-TimeStamp)] $Message"
    # Add-Content + Write-Host: Tee-Object leaks into the success stream, so callers
    # like Get-MissingTodaySlateOutputs treated repair logs as missing filenames.
    Add-Content -LiteralPath $LogFile -Value $line
    Write-Host $line
}

function Write-DailyScorecard {
    $scorecard = Join-Path $Root "scripts\run_job_scorecard.py"
    if (-not (Test-Path -LiteralPath $scorecard)) { return }
    $job = "$($env:PROPORACLE_BET_WINDOW)".Trim()
    if (-not $job) { $job = "daily" }
    Write-Log "STEP D-scorecard: START job=$job"
    & py -3.14 -X utf8 $scorecard --root $Root --date $Today --job $job
    Write-Log "STEP D-scorecard: exit $LASTEXITCODE"
}

function Get-DriveFreeGb([string]$Name) {
    try {
        $d = Get-PSDrive -Name $Name -ErrorAction Stop
        if ($null -eq $d -or $null -eq $d.Free) { return $null }
        return [math]::Round([double]$d.Free / 1GB, 1)
    } catch {
        return $null
    }
}

function Invoke-DailyDiskPreflight {
    $cFree = Get-DriveFreeGb "C"
    $repoLetter = ""
    $repoRootPath = [System.IO.Path]::GetPathRoot($Root)
    if ($repoRootPath -match '^([A-Za-z]):') { $repoLetter = $Matches[1] }
    $repoFree = if ($repoLetter) { Get-DriveFreeGb $repoLetter } else { $null }

    Write-Log "Preflight disk: C=$cFree GB; ${repoLetter}:=$repoFree GB (repo $Root)"
    Write-Host ("[preflight] C:={0} GB  {1}:={2} GB" -f $cFree, $repoLetter, $repoFree) -ForegroundColor DarkGray

    if ($null -eq $cFree) {
        Write-Log "Preflight disk: WARN -- could not read C: free space (not treating as 0 GB)"
        Write-Warning "Could not read C: free space -- continuing (repo drive ${repoFree} GB)"
    }
    elseif ($cFree -lt 10) {
        Write-Log "Preflight disk: C: only ${cFree} GB -- considering cleanup"
        Write-Warning "C: drive has only ${cFree} GB free -- daily run may fail on xlsx writes"
        $cleanup = Join-Path $Root "scripts\cleanup_c_drive.ps1"
        if ($cFree -lt 5 -and (Test-Path -LiteralPath $cleanup)) {
            Write-Log "Preflight disk: running cleanup_c_drive.ps1"
            try {
                & pwsh -NoProfile -File $cleanup
            } catch {
                Write-Log "Preflight disk: cleanup failed ($($_.Exception.Message))"
            }
            $cFree = Get-DriveFreeGb "C"
            Write-Log "Preflight disk: C: after cleanup = $cFree GB"
        }
    }

    $tmpPath = Join-Path $Root ".tmp"
    $needRepoTemp = ($null -ne $cFree -and $cFree -lt 5) -or ($null -eq $cFree)
    if ($needRepoTemp -and $repoFree -ne $null -and $repoFree -ge 5) {
        New-Item -ItemType Directory -Force -Path $tmpPath | Out-Null
        $env:TEMP = $tmpPath
        $env:TMP = $tmpPath
        Write-Log "Preflight disk: Python TEMP redirected to $tmpPath"
        Write-Warning "C: low/unknown -- Python temp redirected to $tmpPath"
    }

    $cCritical = ($null -ne $cFree -and $cFree -lt 2)
    $repoOk = ($null -ne $repoFree -and $repoFree -ge 5)
    if ($cCritical -and -not $repoOk) {
        $msg = "C: drive critically low (${cFree} GB) and repo drive ${repoLetter}: ${repoFree} GB -- aborting daily run"
        Write-Log "Preflight disk: ABORT -- $msg"
        Write-Error $msg
        exit 1
    }
    if ($cCritical -and $repoOk) {
        Write-Log "Preflight disk: C: ${cFree} GB is below 2 GB, but ${repoLetter}: has ${repoFree} GB -- continuing with repo TEMP"
        Write-Warning "C: ${cFree} GB -- not aborting because repo drive ${repoLetter}: has ${repoFree} GB"
    }
}

Invoke-DailyDiskPreflight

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
    # Sport-root live pointers: archive NoOverwrite baks under data/historical
    # instead of stacking GB of *.bak_* beside Railway/combined loaders.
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
        Write-Log "NO-OVERWRITE - Preserved '$Path' -> '$backup' ($Reason)"
    }
    else {
        Write-Log "NO-OVERWRITE - Preserved '$Path' -> '$backup'"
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

function Get-PipelineSlateStatus {
    param([string]$RunDate)
    $path = Join-Path $Root "outputs\$RunDate\pipeline_slate_status.json"
    if (-not (Test-Path -LiteralPath $path)) { return $null }
    try {
        $raw = Get-Content -LiteralPath $path -Raw -Encoding utf8 | ConvertFrom-Json
        if (-not $raw -or -not $raw.sports) { return $null }
        $sports = @{}
        foreach ($prop in $raw.sports.PSObject.Properties) {
            $sports[$prop.Name] = "$($prop.Value)"
        }
        return @{ path = $path; sports = $sports }
    } catch {
        return $null
    }
}

function Test-SportStep1NoSlate {
    param([string]$CsvPath)
    return (Get-CsvDataRowCount -CsvPath $CsvPath) -eq 0
}

function Get-MissingTodaySlateOutputs {
    param(
        [string]$RunDate,
        # Dated tennis step8 under outputs\<RunDate>\ uses match-day filename (see run_pipeline.ps1 $TennisDate).
        [string]$TennisSlateDate = ""
    )
    $outDir = Join-Path $Root "outputs\$RunDate"
    $tennisDated = if ($TennisSlateDate -and $TennisSlateDate.Trim()) { $TennisSlateDate.Trim() } else { $RunDate }
    $slateStatus = Get-PipelineSlateStatus -RunDate $RunDate
    $noSlateExempt = @{
        "step8_nba_direction_clean_$RunDate.xlsx"     = @{ key = "nba";    step1 = (Join-Path $outDir "nba\step1_pp_props_today.csv") }
        "step8_nba1h_direction_clean_$RunDate.xlsx"   = @{ key = "nba1h";  step1 = (Join-Path $outDir "nba1h\step1_nba1h_props.csv") }
        "step8_nba1q_direction_clean_$RunDate.xlsx"   = @{ key = "nba1q";  step1 = (Join-Path $outDir "nba1q\step1_nba1q_props.csv") }
        "step8_nhl_direction_clean_$RunDate.xlsx"     = @{ key = "nhl";    step1 = (Join-Path $outDir "nhl\step1_nhl_props.csv") }
        "step8_soccer_direction_clean_$RunDate.xlsx"  = @{ key = "soccer"; step1 = (Join-Path $outDir "soccer\step1_soccer_props.csv") }
        "step8_mlb_direction_clean_$RunDate.xlsx"     = @{ key = "mlb";    step1 = (Join-Path $outDir "mlb\step1_mlb_props.csv") }
        "step8_tennis_direction_clean_$tennisDated.xlsx" = @{ key = "tennis"; step1 = (Join-Path $outDir "tennis\step1_tennis_props.csv") }
        "step8_golf_direction_clean_$RunDate.xlsx" = @{ key = "golf"; step1 = (Join-Path $outDir "golf\step1_golf_props.csv") }
        "step8_wnba_direction_clean_$RunDate.xlsx"    = @{ key = "wnba";   step1 = (Join-Path $outDir "wnba\step1_wnba_props.csv") }
        "step8_cbb_direction_clean_$RunDate.xlsx"     = @{ key = "cbb";    step1 = (Join-Path $outDir "cbb\step1_cbb.csv") }
        "step8_wcbb_direction_clean_$RunDate.xlsx"    = @{ key = "wcbb";   step1 = (Join-Path $outDir "wcbb\step1_wcbb.csv") }
        "step8_cfb_direction_clean_$RunDate.xlsx"     = @{ key = "cfb";    step1 = (Join-Path $outDir "cfb\step1_cfb.csv") }
        "step6_ranked_cbb_$RunDate.xlsx"              = @{ key = "cbb";    step1 = (Join-Path $outDir "cbb\step1_cbb.csv") }
        "step6_ranked_wcbb_$RunDate.xlsx"             = @{ key = "wcbb";   step1 = (Join-Path $outDir "wcbb\step1_wcbb.csv") }
    }
    $required = @(
        "step8_soccer_direction_clean_$RunDate.xlsx",
        "step8_tennis_direction_clean_$tennisDated.xlsx",
        "step8_golf_direction_clean_$RunDate.xlsx"
    )
    if (Test-SportOn "MLB") {
        $required = @($required) + @("step8_mlb_direction_clean_$RunDate.xlsx")
    }
    # NBA / NHL / period boards: keep exemption wiring, but do not require during off-season.
    if (Test-SportOn "NBA" ($RunDate -ge $NBA_SEASON_RESUME)) {
        $required = @(
            "step8_nba_direction_clean_$RunDate.xlsx",
            "step8_nba1h_direction_clean_$RunDate.xlsx",
            "step8_nba1q_direction_clean_$RunDate.xlsx"
        ) + @($required)
    }
    if (Test-SportOn "NHL" ($RunDate -ge $NHL_SEASON_RESUME)) {
        $required = @("step8_nhl_direction_clean_$RunDate.xlsx") + @($required)
    }
    # WNBA: run_wnba_pipeline.ps1 publishes outputs/<date>/step8_wnba_direction_clean_<date>.xlsx
    # (same basename pattern as other sports' step8_*_direction_clean_<date>.xlsx).
    if ((Test-SportOn "WNBA" ($RunDate -ge $WNBA_SEASON_START)) -and -not (Test-WnbaAllStarPause -SlateDate $RunDate)) {
        $required = @($required) + @("step8_wnba_direction_clean_$RunDate.xlsx")
    }
    # CBB/WCBB: same resume as run_pipeline.ps1 (early DI 2026-10-20). Required through season end.
    if (Test-SportOn "CBB" ($RunDate -lt $CBB_SEASON_END -or $RunDate -ge $CBB_SEASON_RESUME)) {
        $required = @($required) + @(
            "step8_cbb_direction_clean_$RunDate.xlsx",
            "step8_wcbb_direction_clean_$RunDate.xlsx"
        )
    }
    # CFB: Week 0+ boards -- was missing from daily completeness, so catchup never fetched it.
    if (Test-SportOn "CFB" ($RunDate -ge $CFB_SEASON_RESUME)) {
        $required = @($required) + @("step8_cfb_direction_clean_$RunDate.xlsx")
    }
    # Some sports can intentionally skip writing dated copies while still producing
    # valid root clean files used by combined + Railway.
    $fallbackRoots = @{
        # NBA: run_pipeline + step8 also copy dated slates, but a silent Copy-Item miss should not
        # hard-fail the daily if the clean root xlsx in Sports\NBA is present (grader/combined use it).
        "step8_nba_direction_clean_$RunDate.xlsx" = @(
            (Join-Path $SportsRoot "NBA\data\outputs\step8_all_direction_clean.xlsx"),
            (Join-Path $SportsRoot "NBA\step8_all_direction_clean.xlsx")
        )
        # Period boards: never repair date-root from undated Sports/NBA copies
        # (those create stale-date-root alerts and fake boards after BOARD_TOO_SMALL).
        "step8_nhl_direction_clean_$RunDate.xlsx" = @(
            (Join-Path $SportsRoot "NHL\outputs\step8_nhl_direction_clean.xlsx"),
            (Join-Path $SportsRoot "NHL\step8_nhl_direction_clean.xlsx")
        )
        "step8_soccer_direction_clean_$RunDate.xlsx" = @(
            (Join-Path $outDir "soccer\step8_soccer_direction_clean.xlsx"),
            (Join-Path $SportsRoot "Soccer\outputs\step8_soccer_direction_clean.xlsx"),
            (Join-Path $SportsRoot "Soccer\step8_soccer_direction_clean.xlsx")
        )
        "step8_mlb_direction_clean_$RunDate.xlsx" = @(
            (Join-Path $outDir "mlb\step8_mlb_direction_clean.xlsx"),
            (Join-Path $SportsRoot "MLB\outputs\step8_mlb_direction_clean.xlsx"),
            (Join-Path $SportsRoot "MLB\step8_mlb_direction_clean.xlsx")
        )
        "step8_tennis_direction_clean_$tennisDated.xlsx" = @(
            (Join-Path $outDir "tennis\step8_tennis_direction_clean_$tennisDated.xlsx"),
            (Join-Path $outDir "tennis\step8_tennis_direction_clean.xlsx"),
            (Join-Path $SportsRoot "Tennis\outputs\step8_tennis_direction_clean.xlsx"),
            (Join-Path $SportsRoot "Tennis\step8_tennis_direction_clean.xlsx")
        )
        "step8_golf_direction_clean_$RunDate.xlsx" = @(
            (Join-Path $outDir "golf\step8_golf_direction_clean.xlsx"),
            (Join-Path $outDir "golf\step8_golf_direction_clean_$RunDate.xlsx"),
            (Join-Path $SportsRoot "Golf\outputs\step8_golf_direction_clean.xlsx")
        )
        "step8_wnba_direction_clean_$RunDate.xlsx" = @(
            (Join-Path $SportsRoot "WNBA\step8_wnba_direction_clean.xlsx"),
            (Join-Path $SportsRoot "WNBA\outputs\step8_wnba_direction_clean.xlsx")
        )
        "step8_cbb_direction_clean_$RunDate.xlsx" = @(
            (Join-Path $outDir "cbb\step8_cbb_direction_clean.xlsx"),
            (Join-Path $outDir "cbb\step8_cbb_direction_clean_$RunDate.xlsx"),
            (Join-Path $outDir "cbb\step6_ranked_cbb.xlsx"),
            (Join-Path $SportsRoot "CBB\step8_cbb_direction_clean.xlsx"),
            (Join-Path $SportsRoot "CBB\step6_ranked_cbb.xlsx")
        )
        "step8_wcbb_direction_clean_$RunDate.xlsx" = @(
            (Join-Path $outDir "wcbb\step8_wcbb_direction_clean.xlsx"),
            (Join-Path $outDir "wcbb\step8_wcbb_direction_clean_$RunDate.xlsx"),
            (Join-Path $outDir "wcbb\step6_ranked_wcbb.xlsx"),
            (Join-Path $SportsRoot "CBB\step8_wcbb_direction_clean.xlsx"),
            (Join-Path $SportsRoot "CBB\step6_ranked_wcbb.xlsx")
        )
        "step8_cfb_direction_clean_$RunDate.xlsx" = @(
            (Join-Path $outDir "cfb\step8_cfb_direction_clean.xlsx"),
            (Join-Path $outDir "cfb\step8_cfb_direction_clean_$RunDate.xlsx"),
            (Join-Path $outDir "cfb\step6_ranked_cfb.xlsx"),
            (Join-Path $SportsRoot "CFB\step8_cfb_direction_clean.xlsx"),
            (Join-Path $SportsRoot "CFB\step6_ranked_cfb.xlsx")
        )
        "step6_ranked_cbb_$RunDate.xlsx" = @(
            (Join-Path $outDir "cbb\step6_ranked_cbb.xlsx"),
            (Join-Path $SportsRoot "CBB\step6_ranked_cbb.xlsx")
        )
        "step6_ranked_wcbb_$RunDate.xlsx" = @(
            (Join-Path $outDir "wcbb\step6_ranked_wcbb.xlsx"),
            (Join-Path $SportsRoot "CBB\step6_ranked_wcbb.xlsx")
        )
    }
    $missing = @()
    foreach ($name in $required) {
        if ($noSlateExempt.ContainsKey($name)) {
            $ex = $noSlateExempt[$name]
            $sportKey = $ex.key
            $status = if ($slateStatus -and $slateStatus.sports.ContainsKey($sportKey)) { $slateStatus.sports[$sportKey] } else { "" }
            # failed / no_slate / off_season: never invent a dated root from undated Sports/*
            if ($status -in @("no_slate", "off_season", "failed")) { continue }
            if (-not $status -and (Test-SportStep1NoSlate -CsvPath $ex.step1)) { continue }
        }
        $p = Join-Path $outDir $name
        if (Test-Path $p) { continue }
        if ($fallbackRoots.ContainsKey($name)) {
            $resolved = $false
            foreach ($fallback in @($fallbackRoots[$name])) {
                if (Test-Path $fallback) {
                    try {
                        if (-not (Test-Path $outDir)) { New-Item -ItemType Directory -Force -Path $outDir | Out-Null }
                        Copy-Item -LiteralPath $fallback -Destination $p -Force -ErrorAction Stop
                        $null = Write-Log "  [dated-step8] repaired $name from $fallback"
                        $resolved = $true
                        break
                    } catch {
                        Write-Log "  [dated-step8] WARN: could not repair $name from $fallback ($($_.Exception.Message))"
                    }
                }
            }
            if ($resolved) { continue }
        }
        $missing += $name
    }
    return $missing
}

# Python / UTF-8
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
if (-not "$($env:PROPORACLE_CURL_IMPERSONATE)".Trim()) {
    $env:PROPORACLE_CURL_IMPERSONATE = "chrome131"
}
try { [Console]::OutputEncoding = [System.Text.Encoding]::UTF8 } catch { }

Write-Log "======== Daily run start (Today=$Today, Yesterday=$Yesterday) ========"
Write-Log "  [Tennis] Using TennisDate: $TennisDate (Today=$Today)"
Write-Log "Ticket model mode: $TicketModelModeEffective (weight=$TicketModelWeight, top_n=$TicketModelTopN)"
Write-Log "PQS control slice: ${PqControlPercent}% (cap=$PqControlMaxTickets, pq=0.0, artifacts only)"
if ($NoOverwrite) {
    Write-Log "NO-OVERWRITE mode enabled (existing files are preserved to *.bak_YYYYMMDD_HHMMSS before updates)"
}

# =============================================================================
# STEP A1 -- Refresh current season game logs (historical actuals)
# =============================================================================
$a1StampPath = Join-Path $Root "data\cache\historical_actuals_ok_$Today.flag"
$a1SkipOvernight = $SkipHistoricalActuals -or (Test-Path -LiteralPath $a1StampPath)
if ($SkipFetch) {
    Write-Log "STEP A1 - Historical actuals refresh: SKIPPED (-SkipFetch)"
}
elseif ($a1SkipOvernight) {
    $why = if ($SkipHistoricalActuals) { "-SkipHistoricalActuals" } else { "overnight stamp $a1StampPath" }
    Write-Log "STEP A1 - Historical actuals refresh: SKIPPED ($why)"
}
else {
    Write-Log "STEP A1 - Historical actuals refresh: START"
    $fetchScript = Join-Path $Root "scripts\fetch_historical_actuals.py"
    # NOTE: historical_actuals.db can be locked by OneDrive sync since this repo lives under OneDrive.
    # scripts\fetch_historical_actuals.py currently does NOT accept a --db override, so we can't redirect
    # the DB path from here without changing that script. If you hit "database is locked", pause OneDrive
    # or move the repo / DB to a non-synced location.
    Push-Location $Root
    try {
        # Run in a child process so daily cannot hang forever in A1.
        # Incremental: past seasons stay in SQLite; only current season is re-fetched per player.
        # (Do not pass legacy --refresh-current -- it forced a full multi-season re-download and was very slow.)
        $a1Proc = Start-Process -FilePath "py" `
            -ArgumentList @(
                "-3.14", "-u", $fetchScript,
                "--active-slate-days", "3",
                "--workers", "20"
            ) `
            -NoNewWindow -PassThru

        $waitSec = [Math]::Max(60, $A1TimeoutMinutes * 60)
        $a1Finished = $a1Proc.WaitForExit($waitSec * 1000)
        if (-not $a1Finished) {
            Write-Warning "fetch_historical_actuals.py exceeded timeout (${A1TimeoutMinutes}m) -- continuing"
            Write-Log "STEP A1 - Historical actuals refresh: WARN (timeout ${A1TimeoutMinutes}m)"
            try {
                Stop-Process -Id $a1Proc.Id -Force -ErrorAction SilentlyContinue
            }
            catch { }
        }
        else {
            $fe = $a1Proc.ExitCode
            if ($fe -ne 0) {
                Write-Warning "fetch_historical_actuals.py exited $fe -- continuing (see logs\fetch_errors.log)"
                Write-Log "STEP A1 - Historical actuals refresh: WARN (exit $fe)"
            }
            else {
                Write-Log "STEP A1 - Historical actuals refresh: OK"
                try {
                    $stampDir = Split-Path $a1StampPath -Parent
                    if (-not (Test-Path -LiteralPath $stampDir)) {
                        New-Item -ItemType Directory -Path $stampDir -Force | Out-Null
                    }
                    Set-Content -LiteralPath $a1StampPath -Value ("ok {0:o}" -f (Get-Date)) -Encoding utf8
                }
                catch { }
            }
        }
    }
    catch {
        Write-Warning "fetch_historical_actuals failed -- continuing"
        Write-Log "STEP A1 - Historical actuals refresh: FAILED (exception: $($_.Exception.Message))"
    }
    finally {
        Pop-Location
    }
}

# --- Odds API key: explicit param > env ---
$EffectiveOddsKey = $OddsApiKey.Trim()
if (-not $EffectiveOddsKey -and $env:ODDS_API_KEY) {
    $EffectiveOddsKey = $env:ODDS_API_KEY.Trim()
}

# =============================================================================
# STEP A -- Grader for yesterday
# =============================================================================
$yesterdayCombinedXlsx = Join-Path $Root "outputs\$Yesterday\combined_slate_tickets_$Yesterday.xlsx"
$yesterdayCombinedJson = Join-Path $Root "outputs\$Yesterday\combined_slate_tickets_$Yesterday.json"
$yesterdayCombinedXlsxRoot = Join-Path $Root "combined_slate_tickets_$Yesterday.xlsx"
$yesterdayHasTickets = (Test-Path $yesterdayCombinedXlsx) -or (Test-Path $yesterdayCombinedJson) -or (Test-Path $yesterdayCombinedXlsxRoot)
$yesterdayTixGraded = Join-Path $Root "outputs\$Yesterday\combined_tickets_graded_$Yesterday.xlsx"
if (-not $SkipGrader) {
    $gradedExpected = @(
        (Join-Path $Root "outputs\$Yesterday\graded_cbb_$Yesterday.xlsx"),
        (Join-Path $Root "outputs\$Yesterday\graded_nhl_$Yesterday.xlsx"),
        (Join-Path $Root "outputs\$Yesterday\graded_soccer_$Yesterday.xlsx"),
        (Join-Path $Root "outputs\$Yesterday\graded_mlb_$Yesterday.xlsx")
    )
    if ($Yesterday -ge $NBA_SEASON_RESUME) {
        $gradedExpected = @(
            (Join-Path $Root "outputs\$Yesterday\graded_nba_$Yesterday.xlsx")
        ) + @($gradedExpected)
    }
    # Sports that live under outputs/<date>/<sport>/ (or a dated root copy).
    # STEP A used to skip when CBB/NHL/soccer/MLB xlsx existed even if a
    # sibling sport never graded -- Saturday 2026-09-12 CFB left the tape that way.
    # Gate on step8 presence, same shape as WNBA. CFB1H has no slate_grader path
    # yet, so it is not in this list (requiring graded_cfb1h would never skip).
    $yesterdayOutForStep8 = Join-Path $Root "outputs\$Yesterday"
    if (Test-Path $yesterdayOutForStep8) {
        $step8GradePairs = @(
            @{ Filter = "step8_wnba_direction_clean*.xlsx"; Graded = "graded_wnba_$Yesterday.xlsx" },
            @{ Filter = "step8_wnba1h*.xlsx"; Graded = "graded_wnba1h_$Yesterday.xlsx" },
            @{ Filter = "step8_wnba1q*.xlsx"; Graded = "graded_wnba1q_$Yesterday.xlsx" },
            @{ Filter = "step8_nba1h*.xlsx"; Graded = "graded_nba1h_$Yesterday.xlsx" },
            @{ Filter = "step8_nba1q*.xlsx"; Graded = "graded_nba1q_$Yesterday.xlsx" },
            @{ Filter = "step8_cfb_direction_clean*.xlsx"; Graded = "graded_cfb_$Yesterday.xlsx" },
            @{ Filter = "step8_nfl*.xlsx"; Graded = "graded_nfl_$Yesterday.xlsx" },
            @{ Filter = "step8_golf*.xlsx"; Graded = "graded_golf_$Yesterday.xlsx" },
            @{ Filter = "step8_wcbb*.xlsx"; Graded = "graded_wcbb_$Yesterday.xlsx" },
            @{ Filter = "step8_tennis*.xlsx"; Graded = "graded_tennis_$Yesterday.xlsx" }
        )
        foreach ($pair in $step8GradePairs) {
            $hasStep8 = @(
                Get-ChildItem -LiteralPath $yesterdayOutForStep8 -Recurse -Filter $pair.Filter -File -ErrorAction SilentlyContinue
            ).Count -gt 0
            if ($hasStep8) {
                $gradedExpected = @($gradedExpected) + @(
                    (Join-Path $Root "outputs\$Yesterday\$($pair.Graded)")
                )
            }
        }
    }
    $missingGraded = @($gradedExpected | Where-Object { -not (Test-Path $_) })
    # If we have a ticket slate but never ran combined_ticket_grader, do not skip -- otherwise legs stay UNGRADED in ticket_eval HTML.
    $needCombinedTicketWorkbook = $yesterdayHasTickets -and -not (Test-Path $yesterdayTixGraded)
    if ($missingGraded.Count -eq 0 -and -not $needCombinedTicketWorkbook) {
        Write-Host "Grader outputs already present for $Yesterday -- skipping" -ForegroundColor DarkYellow
        Write-Log "STEP A - Grader ($Yesterday): SKIPPED (all graded outputs present; combined ticket workbook OK)"
    }
    else {
        if ($needCombinedTicketWorkbook -and $missingGraded.Count -eq 0) {
            Write-Host "Re-running grader for ${Yesterday}: combined ticket graded workbook missing" -ForegroundColor DarkYellow
            Write-Log "STEP A - Grader ($Yesterday): START (combined_tickets_graded missing)"
        }
        else {
            Write-Host "Grader rerun for $Yesterday (missing: $($missingGraded.Count))" -ForegroundColor DarkYellow
            foreach ($m in $missingGraded) {
                Write-Host "  missing -> $m" -ForegroundColor DarkYellow
            }
            Write-Log "STEP A - Grader ($Yesterday): START"
        }
        $graderScript = Join-Path $Root "scripts\run_grader.ps1"
        # Grader -Date is the slate/match day; run_grader.ps1 resolves step8 from outputs/(Date - 1) for Tennis.
        $graderDate = $Yesterday
        $graderSw = [Diagnostics.Stopwatch]::StartNew()
        $graderExit = 0
        try {
            & pwsh -NoProfile -File $graderScript -Date $graderDate
            $graderExit = $LASTEXITCODE
            if ($graderExit -ne 0) {
                Write-Warning "Grader failed for $graderDate -- check logs (exit $graderExit)"
                Write-Log "STEP A - Grader ($graderDate): FAILED (exit $graderExit)"
                $script:PipelineFailed = $true
            }
            else {
                Write-Log "STEP A - Grader ($graderDate): OK"
                $hotTrackerScript = Join-Path $Root "scripts\hot_players_tracker.py"
                if (Test-Path $hotTrackerScript) {
                    & py -3.14 $hotTrackerScript grade --date $graderDate
                    $htg = $LASTEXITCODE
                    if ($htg -ne 0) {
                        Write-Warning "Hot Players grade failed for $graderDate (non-fatal, exit $htg)"
                        Write-Log "STEP A1 - Hot Players grade ($graderDate): FAILED (py exit $htg)"
                    }
                else {
                    Write-Log "STEP A1 - Hot Players grade ($graderDate): OK"
                }
                $consTrackScript = Join-Path $Root "scripts\slate_consistency_tracker.py"
                if (Test-Path $consTrackScript) {
                    & py -3.14 $consTrackScript grade --date $graderDate
                    $ctg = $LASTEXITCODE
                    if ($ctg -ne 0) {
                        Write-Warning "Slate consistency grade failed for $graderDate (non-fatal, exit $ctg)"
                        Write-Log "STEP A1d - Slate consistency grade ($graderDate): FAILED (py exit $ctg)"
                    }
                    else {
                        Write-Log "STEP A1d - Slate consistency grade ($graderDate): OK"
                    }
                }
                $d2xScript = Join-Path $Root "scripts\diamond_2x_tickets.py"
                if (Test-Path $d2xScript) {
                    & py -3.14 -X utf8 $d2xScript --mode grade --date $graderDate
                    if ($LASTEXITCODE -ne 0) {
                        Write-Warning "Diamond 2x grade failed for $graderDate (non-fatal, exit $LASTEXITCODE)"
                        Write-Log "STEP A1e - Diamond 2x grade ($graderDate): FAILED"
                    }
                    else {
                        Write-Log "STEP A1e - Diamond 2x grade ($graderDate): OK"
                    }
                }
            }
            }
        }
        catch {
            $graderExit = 1
            Write-Warning "Grader failed for $graderDate -- check logs"
            Write-Log "STEP A - Grader ($graderDate): FAILED (exception: $($_.Exception.Message))"
            $script:PipelineFailed = $true
        }
        finally {
            $graderSw.Stop()
            try {
                . (Join-Path $Root "scripts\prizepicks_step1_cascade.ps1")
                Add-PropOracleStepTiming -Label "Grader" -Script $graderScript -Seconds ([math]::Round($graderSw.Elapsed.TotalSeconds, 2)) -ExitCode ([int]$graderExit)
            } catch { }
        }
    }
}
else {
    Write-Log "STEP A - Grader ($Yesterday): SKIPPED (-SkipGrader)"
}

# =============================================================================
# STEP A-track -- Model performance + shadow comparison
# Runs even when -SkipGrader (overnight 1AM already graded; tracking still useful at 5AM).
# =============================================================================
Write-Host "=== STEP: Model Performance Tracking ===" -ForegroundColor Cyan
Write-Log "STEP A-track - Model performance: START"
Push-Location $Root
try {
    $trackAcc = Join-Path $Root "scripts\track_prediction_accuracy.py"
    $trackPerf = Join-Path $Root "scripts\track_model_performance.py"
    $compareShadow = Join-Path $Root "scripts\compare_shadow_vs_live.py"
    if (Test-Path $trackAcc) {
        & py -3.14 -X utf8 $trackAcc --days 30
        if ($LASTEXITCODE -ne 0) { Write-Warning "track_prediction_accuracy.py exited $LASTEXITCODE" }
    }
    if (Test-Path $trackPerf) {
        & py -3.14 -X utf8 $trackPerf
        if ($LASTEXITCODE -ne 0) { Write-Warning "track_model_performance.py exited $LASTEXITCODE" }
        Write-Host "  [A-track] NBA1H AUC monitor (post-tracker)" -ForegroundColor DarkGray
        & py -3.14 -X utf8 $trackPerf --nba1h-monitor --date $Yesterday
        if ($LASTEXITCODE -ne 0) { Write-Warning "NBA1H monitor exited $LASTEXITCODE" }
    }
    if (Test-Path $compareShadow) {
        & py -3.14 -X utf8 $compareShadow --days 7
        if ($LASTEXITCODE -ne 0) { Write-Warning "compare_shadow_vs_live.py exited $LASTEXITCODE" }
    }
    Write-Log "STEP A-track - Model performance: OK"
}
catch {
    Write-Warning "Model performance tracking failed: $($_.Exception.Message)"
    Write-Log "STEP A-track - Model performance: WARN ($($_.Exception.Message))"
}
finally {
    Pop-Location
}

# =============================================================================
# STEP A1b -- Ticket eval HTML for yesterday (always when slate exists)
# Grades are merged from outputs/<Yesterday>/graded_*.xlsx in build_ticket_eval.py.
# Step D only rebuilds ticket_eval for $Today, so without this pass yesterday's
# ticket_eval_*.html can stay all-UNGRADED if STEP A skipped run_grader or the
# eval step failed inside it.
# =============================================================================
$buildTicketEvalScript = Join-Path $Root "scripts\build_ticket_eval.py"
if ($yesterdayHasTickets) {
    if (Test-Path $buildTicketEvalScript) {
        Write-Log "STEP A1b - Ticket eval HTML ($Yesterday): START"
        Push-Location $Root
        try {
            & py -3.14 -X utf8 $buildTicketEvalScript --date $Yesterday
            $be = $LASTEXITCODE
            if ($be -ne 0) {
                Write-Warning "build_ticket_eval.py ($Yesterday) exited $be -- yesterday's Grades tickets tab may be stale"
                Write-Log "STEP A1b - Ticket eval HTML ($Yesterday): WARN (exit $be)"
            }
            else {
                Write-Log "STEP A1b - Ticket eval HTML ($Yesterday): OK"
            }
        }
        catch {
            Write-Warning "build_ticket_eval.py ($Yesterday) threw: $_"
            Write-Log "STEP A1b - Ticket eval HTML ($Yesterday): FAILED (exception: $($_.Exception.Message))"
        }
        finally {
            Pop-Location
        }
    }
    else {
        Write-Log "STEP A1b - Ticket eval HTML ($Yesterday): SKIP (build_ticket_eval.py not found)"
    }
}
else {
    Write-Log "STEP A1b - Ticket eval HTML ($Yesterday): SKIP (no combined_slate under outputs\$Yesterday\ or repo root)"
}

# =============================================================================
# STEP A1b-sync -- grade_history.json → ui_runner/templates (Railway /income fallback)
# build_ticket_eval appends to data/ only; git push (STEP E) must include templates copy.
# =============================================================================
$syncGradeHistoryScript = Join-Path $Root "scripts\sync_grade_history_to_templates.py"
if (Test-Path $syncGradeHistoryScript) {
    Write-Log "STEP A1b-sync - grade_history → templates: START"
    Push-Location $Root
    try {
        & py -3.14 -X utf8 $syncGradeHistoryScript
        $sg = $LASTEXITCODE
        if ($sg -ne 0) {
            Write-Log "STEP A1b-sync - grade_history → templates: WARN (exit $sg; run build_ticket_eval first)"
        }
        else {
            Write-Log "STEP A1b-sync - grade_history → templates: OK"
        }
    }
    catch {
        Write-Log "STEP A1b-sync - grade_history → templates: WARN ($($_.Exception.Message))"
    }
    finally {
        Pop-Location
    }
}
else {
    Write-Log "STEP A1b-sync - grade_history → templates: SKIP (sync_grade_history_to_templates.py missing)"
}

# =============================================================================
# STEP A1b-mlb -- MAIN MLB construction expected vs actual (non-blocking)
# =============================================================================
$mlbConstructionCheck = Join-Path $Root "scripts\daily_main_mlb_construction_check.py"
if (Test-Path $mlbConstructionCheck) {
    Write-Log "STEP A1b-mlb - MAIN MLB construction check: START"
    Push-Location $Root
    try {
        $from7 = (Get-Date).AddDays(-7).ToString("yyyy-MM-dd")
        $toToday = (Get-Date).ToString("yyyy-MM-dd")
        & py -3.14 -X utf8 $mlbConstructionCheck --from $from7 --to $toToday
        $mc = $LASTEXITCODE
        if ($mc -ne 0) {
            Write-Log "STEP A1b-mlb - MAIN MLB construction check: WARN (exit $mc)"
        }
        else {
            Write-Log "STEP A1b-mlb - MAIN MLB construction check: OK → data/reports/main_mlb_construction_daily_latest.json"
        }
    }
    catch {
        Write-Log "STEP A1b-mlb - MAIN MLB construction check: WARN ($($_.Exception.Message))"
    }
    finally {
        Pop-Location
    }
}
else {
    Write-Log "STEP A1b-mlb - MAIN MLB construction check: SKIP (script missing)"
}

# =============================================================================
# STEP A1c -- Add CLV columns to graded workbooks (when odds columns exist)
# =============================================================================
$enrichClvScript = Join-Path $Root "scripts\enrich_graded_workbook_clv.py"
$yesterdayOutDir = Join-Path $Root "outputs\$Yesterday"
if ((Test-Path $enrichClvScript) -and (Test-Path $yesterdayOutDir)) {
    Write-Log "STEP A1c - CLV column enrich ($Yesterday): START"
    Push-Location $Root
    try {
        & py -3.14 -X utf8 $enrichClvScript --scan-dir $yesterdayOutDir
        Write-Log "STEP A1c - CLV column enrich ($Yesterday): OK (see script log for per-file skips)"
    }
    catch {
        Write-Log "STEP A1c - CLV column enrich ($Yesterday): WARN ($($_.Exception.Message))"
    }
    finally {
        Pop-Location
    }
}
else {
    Write-Log "STEP A1c - CLV column enrich: SKIP (no script or outputs\$Yesterday)"
}

# =============================================================================
# STEP A1d -- Goblin/Demon payout curve fit + combo reference JSON
# =============================================================================
$fitPayoutScript = Join-Path $Root "utils\fit_payout_curve.py"
$comboTableScript = Join-Path $Root "scripts\write_combo_table_latest.py"
Write-Log "STEP A1d - Payout curve / combo table: START"
Push-Location $Root
try {
    if (Test-Path $fitPayoutScript) {
        & py -3.14 -X utf8 $fitPayoutScript --min-obs 10
        $fe = $LASTEXITCODE
        if ($fe -eq 2) {
            Write-Log "STEP A1d - fit_payout_curve: SKIP (not enough observations yet)"
        }
        elseif ($fe -ne 0) {
            Write-Log "STEP A1d - fit_payout_curve: WARN (exit $fe)"
        }
        else {
            Write-Log "STEP A1d - fit_payout_curve: OK"
        }
    }
    else {
        Write-Log "STEP A1d - fit_payout_curve: SKIP (script missing)"
    }
    if (Test-Path $comboTableScript) {
        & py -3.14 -X utf8 $comboTableScript
        $ce = $LASTEXITCODE
        if ($ce -ne 0) {
            Write-Log "STEP A1d - write_combo_table_latest: WARN (exit $ce)"
        }
        else {
            Write-Log "STEP A1d - write_combo_table_latest: OK"
        }
    }
    else {
        Write-Log "STEP A1d - write_combo_table_latest: SKIP (script missing)"
    }
}
catch {
    Write-Log "STEP A1d - Payout curve / combo table: WARN ($($_.Exception.Message))"
}
finally {
    Pop-Location
}

# =============================================================================
# STEP A1e -- Graded-prop slice analysis (ticket builder JSON)
# =============================================================================
$gradedAnalysisScript = Join-Path $Root "scripts\analyze_graded_history.py"
if (Test-Path $gradedAnalysisScript) {
    Write-Log "STEP A1e - Graded analysis refresh: START"
    Push-Location $Root
    try {
        & py -3.14 $gradedAnalysisScript
        $gae = $LASTEXITCODE
        if ($gae -ne 0) {
            Write-Log "STEP A1e - Graded analysis refresh: WARN (exit $gae)"
            Write-Warning "analyze_graded_history.py failed (exit $gae)"
        }
        else {
            Write-Log "STEP A1e - Graded analysis refresh: OK"
        }
    }
    catch {
        Write-Log "STEP A1e - Graded analysis refresh: WARN ($($_.Exception.Message))"
        Write-Warning "analyze_graded_history.py error: $_"
    }
    finally {
        Pop-Location
    }
}
else {
    Write-Log "STEP A1e - Graded analysis refresh: SKIP (script missing)"
}

# =============================================================================
# STEP A2 -- Build player consistency after grading
# =============================================================================
if ($SkipConsistency) {
    Write-Log "STEP A2 - Player consistency build: SKIPPED (-SkipConsistency)"
}
else {
    Write-Log "STEP A2 - Player consistency build: START"
    $consistencyScript = Join-Path $Root "scripts\build_player_consistency.py"
    $consistencyDb = Join-Path $Root "data\cache\player_consistency.db"
    $consistencyStamp = Join-Path $Root "data\cache\player_consistency_stamp.json"
    $reuseConsistency = $false
    if ((Test-Path -LiteralPath $consistencyDb) -and (Test-Path -LiteralPath $consistencyStamp)) {
        try {
            $stamp = Get-Content -LiteralPath $consistencyStamp -Raw | ConvertFrom-Json
            $built = [datetime]::Parse("$($stamp.built_at)", $null, [System.Globalization.DateTimeStyles]::RoundtripKind)
            $builtEt = [System.TimeZoneInfo]::ConvertTimeBySystemTimeZoneId($built.ToUniversalTime(), "Eastern Standard Time")
            if ($builtEt.ToString("yyyy-MM-dd") -eq $Today -and $builtEt.Hour -ge 4) {
                $reuseConsistency = $true
            }
        } catch { $reuseConsistency = $false }
    }
    Push-Location $Root
    try {
        if ($reuseConsistency) {
            Write-Host "[consistency] Reusing today's post-grader player consistency build" -ForegroundColor DarkGray
            Write-Log "STEP A2 - Player consistency build: REUSE (built after 4 AM ET)"
            $ce = 0
        } else {
            & py -3.14 $consistencyScript
            $ce = $LASTEXITCODE
        }
        if ($ce -ne 0) {
            Write-Warning "Player consistency build failed -- grades may be stale"
            Write-Log "STEP A2 - Player consistency build: FAILED (py exit $ce)"
        }
        else {
            Write-Log "STEP A2 - Player consistency build: OK"
        }
        $uiConsistencyScript = Join-Path $Root "scripts\build_player_consistency_ui.py"
        if (Test-Path $uiConsistencyScript) {
            & py -3.14 $uiConsistencyScript --min-props 10 --top-n 50
            $cue = $LASTEXITCODE
            if ($cue -ne 0) {
                Write-Warning "Player consistency UI JSON build failed (non-fatal)"
                Write-Log "STEP A2b - Player consistency UI JSON: FAILED (py exit $cue)"
            }
            else {
                Write-Log "STEP A2b - Player consistency UI JSON: OK"
            }
        }
        $hotTrackerScript = Join-Path $Root "scripts\hot_players_tracker.py"
        if (Test-Path $hotTrackerScript) {
            & py -3.14 $hotTrackerScript snapshot --date $Today --limit 8
            $hte = $LASTEXITCODE
            if ($hte -ne 0) {
                Write-Warning "Hot Players snapshot failed (non-fatal, exit $hte)"
                Write-Log "STEP A2c - Hot Players snapshot: FAILED (py exit $hte)"
            }
            else {
                Write-Log "STEP A2c - Hot Players snapshot ($Today): OK"
            }
        }
        $consTrackScript = Join-Path $Root "scripts\slate_consistency_tracker.py"
        if (Test-Path $consTrackScript) {
            & py -3.14 $consTrackScript snapshot --date $Today
            $cts = $LASTEXITCODE
            if ($cts -ne 0) {
                Write-Warning "Slate consistency snapshot failed (non-fatal, exit $cts)"
                Write-Log "STEP A2d - Slate consistency snapshot: FAILED (py exit $cts)"
            }
            else {
                Write-Log "STEP A2d - Slate consistency snapshot ($Today): OK"
            }
        }
    }
    catch {
        Write-Warning "Player consistency build failed -- grades may be stale"
        Write-Log "STEP A2 - Player consistency build: FAILED (exception: $($_.Exception.Message))"
    }
    finally {
        Pop-Location
    }
}

# =============================================================================
# STEP B -- Archive yesterday's dated outputs (copy-only; keep originals)
# =============================================================================
$YesterdayOut = Join-Path $Root "outputs\$Yesterday"
$ArchiveDir = Join-Path $YesterdayOut "archive"
$archiveFiles = @(
    (Join-Path $YesterdayOut "step8_nba_direction_clean_$Yesterday.xlsx"),
    (Join-Path $YesterdayOut "step8_nba1h_direction_clean_$Yesterday.xlsx"),
    (Join-Path $YesterdayOut "step8_nba1q_direction_clean_$Yesterday.xlsx"),
    (Join-Path $YesterdayOut "step8_soccer_direction_clean_$Yesterday.xlsx"),
    (Join-Path $YesterdayOut "step8_nhl_direction_clean_$Yesterday.xlsx"),
    (Join-Path $YesterdayOut "step6_ranked_wcbb_$Yesterday.xlsx")
)
if (-not (Test-Path $YesterdayOut)) {
    Write-Log "STEP B - Archive yesterday: SKIP (no folder outputs\$Yesterday)"
}
else {
    if (-not (Test-Path $ArchiveDir)) {
        New-Item -ItemType Directory -Path $ArchiveDir -Force | Out-Null
    }
    foreach ($src in $archiveFiles) {
        if (Test-Path $src) {
            $name = Split-Path $src -Leaf
            $archiveTarget = Join-Path $ArchiveDir $name
            if ($NoOverwrite -and (Test-Path $archiveTarget)) {
                $archiveTarget = Get-VersionedPath -Path $archiveTarget
            }
            Copy-Item -LiteralPath $src -Destination $archiveTarget -Force -ErrorAction SilentlyContinue
        }
    }
    # CBB: anything under outputs\<yesterday>\ matching step6_ranked_cbb*.xlsx
    Get-ChildItem -Path $YesterdayOut -Filter "step6_ranked_cbb*.xlsx" -File -ErrorAction SilentlyContinue | ForEach-Object {
        $archiveTarget = Join-Path $ArchiveDir $_.Name
        if ($NoOverwrite -and (Test-Path $archiveTarget)) {
            $archiveTarget = Get-VersionedPath -Path $archiveTarget
        }
        Copy-Item -LiteralPath $_.FullName -Destination $archiveTarget -Force -ErrorAction SilentlyContinue
    }
    Write-Log "STEP B - Archive yesterday ($Yesterday): OK"
}

# =============================================================================
# STEP B1 -- STRONG builder rolling leg HR (after grader; before combined slate)
# =============================================================================
$strongHrScript = Join-Path $Root "scripts\update_strong_player_rolling_hr.py"
if (Test-Path $strongHrScript) {
    try {
        Write-Log "STEP B1 - STRONG rolling HR: START"
        & py -3.14 -X utf8 $strongHrScript
        if ($LASTEXITCODE -eq 0) {
            Write-Log "STEP B1 - STRONG rolling HR: OK"
        }
        else {
            Write-Log "STEP B1 - STRONG rolling HR: WARN (exit $LASTEXITCODE)"
        }
    }
    catch {
        Write-Log "STEP B1 - STRONG rolling HR: WARN ($($_.Exception.Message))"
    }
}
else {
    Write-Log "STEP B1 - STRONG rolling HR: SKIP (script missing)"
}

# =============================================================================
# STEP B-inj -- Injury collect (Phase 1 OUT hard-drop feed; before tickets)
# =============================================================================
$InjuriesPs1 = Join-Path $Root "scripts\run_injuries.ps1"
if (Test-Path -LiteralPath $InjuriesPs1) {
    Write-Log "STEP B-inj - Injuries collect: START"
    try {
        & py -3.14 (Join-Path $Root "scripts\collect_injuries_daily.py") --date $Today --root $Root
        if ($LASTEXITCODE -ne 0) {
            Write-Log "STEP B-inj - Injuries collect: WARN (exit $LASTEXITCODE)"
        } else {
            Write-Log "STEP B-inj - Injuries collect: OK"
        }
    } catch {
        Write-Log "STEP B-inj - Injuries collect: WARN ($($_.Exception.Message))"
    }
} else {
    Write-Log "STEP B-inj - Injuries collect: SKIP (script missing)"
}

# =============================================================================
# STEP C -- Full pipeline for today
# =============================================================================
# Hold refresh.lock for the entire PrizePicks fetch phase (C0a → pipeline step1s)
# so Line Tracker Pace / other Daily windows see a live PID and make 0 PP calls.
$script:DailyRefreshLock = Join-Path $Root "data\cache\refresh.lock"
$script:DailyRefreshLockHeld = $false
function Get-DailyRefreshLockInfo {
    if (-not (Test-Path -LiteralPath $script:DailyRefreshLock)) { return $null }
    $lockAge = (Get-Date) - (Get-Item -LiteralPath $script:DailyRefreshLock).LastWriteTime
    $lockContent = (Get-Content -LiteralPath $script:DailyRefreshLock -ErrorAction SilentlyContinue | Select-Object -First 1)
    if (-not $lockContent) { $lockContent = "<unknown owner>" }
    $lockPid = $null
    if ("$lockContent" -match 'PID\s+(\d+)') { $lockPid = [int]$Matches[1] }
    $lockPidAlive = $false
    if ($lockPid) {
        $lockPidAlive = $null -ne (Get-Process -Id $lockPid -ErrorAction SilentlyContinue)
    }
    return @{
        Content = "$lockContent"
        Pid     = $lockPid
        Alive   = $lockPidAlive
        AgeMin  = [int]$lockAge.TotalMinutes
    }
}
function Acquire-DailyRefreshLock {
    param([string]$Label = "Daily")
    $info = Get-DailyRefreshLockInfo
    if ($info -and $info.Alive -and $info.Pid -ne $PID) {
        Write-Host ("[DAILY] refresh.lock held by live owner -- skipping PrizePicks fetch ({0}, age {1} min)" -f $info.Content, $info.AgeMin) -ForegroundColor Yellow
        Write-Log ("STEP C - refresh.lock BUSY: {0} (ageMin={1}) -- SkipFetch" -f $info.Content, $info.AgeMin)
        return $false
    }
    if ($info -and -not $info.Alive) {
        Write-Host ("[DAILY] Clearing stale refresh.lock ({0})" -f $info.Content) -ForegroundColor DarkYellow
        Remove-Item -LiteralPath $script:DailyRefreshLock -Force -ErrorAction SilentlyContinue
    }
    $lockDir = Split-Path -Parent $script:DailyRefreshLock
    if (-not (Test-Path -LiteralPath $lockDir)) {
        New-Item -ItemType Directory -Path $lockDir -Force | Out-Null
    }
    $lockContent = "{0} | PID {1} | {2}" -f $Label, $PID, (Get-Date -Format "yyyy-MM-dd HH:mm:ss")
    Set-Content -LiteralPath $script:DailyRefreshLock -Value $lockContent -Encoding utf8
    $script:DailyRefreshLockHeld = $true
    Write-Host "[DAILY] refresh.lock acquired: $lockContent" -ForegroundColor DarkGray
    Write-Log "STEP C - refresh.lock ACQUIRED: $lockContent"
    $env:PROPORACLE_REFRESH_LOCK_OWNER_PID = "$PID"
    return $true
}
function Release-DailyRefreshLock {
    if (-not $script:DailyRefreshLockHeld) { return }
    if (-not (Test-Path -LiteralPath $script:DailyRefreshLock)) {
        $script:DailyRefreshLockHeld = $false
        return
    }
    try {
        $cur = (Get-Content -LiteralPath $script:DailyRefreshLock -ErrorAction SilentlyContinue | Select-Object -First 1)
        if ("$cur" -match "PID\s+$PID\b") {
            Remove-Item -LiteralPath $script:DailyRefreshLock -Force -ErrorAction SilentlyContinue
            Write-Log "STEP C - refresh.lock RELEASED (PID $PID)"
        }
    } catch { }
    $script:DailyRefreshLockHeld = $false
}

function Get-ScoreTimeoutSec {
    # Each board gets its own 30 minutes. Full-game NBA is about 24 minutes,
    # NBA1H about 6-9, and NBA1Q about 11. One shared clock cut NBA1H and NBA1Q
    # off after the full-game board had already finished (2026-12-23 1PM).
    return 1800
}

$script:StaleScoreBoards = New-Object System.Collections.Generic.List[string]

function Add-StaleScoreBoard {
    param([string]$Name)
    if (-not "$Name".Trim()) { return }
    if (-not $script:StaleScoreBoards.Contains($Name)) {
        [void]$script:StaleScoreBoards.Add($Name)
    }
}

function Clear-StaleScoreBoardStamp {
    $path = Join-Path $Root "data\cache\score_stale_boards.json"
    if (Test-Path -LiteralPath $path) {
        Remove-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
    }
}

function Write-StaleScoreBoardStamp {
    $path = Join-Path $Root "data\cache\score_stale_boards.json"
    $dir = Split-Path $path -Parent
    if (-not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }
    $win = "$($env:PROPORACLE_BET_WINDOW)".Trim()
    if (-not $win) { $win = "daily" }
    $body = [ordered]@{
        slate  = "$Today"
        window = $win
        boards = @($script:StaleScoreBoards)
        at     = (Get-Date).ToString("o")
    }
    ($body | ConvertTo-Json -Compress) | Set-Content -LiteralPath $path -Encoding utf8
}

function Invoke-NbaBoardScore {
    param(
        [Parameter(Mandatory)][ValidateSet("NBA", "NBA1H", "NBA1Q")][string]$Board
    )
    $boardArgs = @(
        "-NoProfile", "-File", $pipeScript, "-Date", $Today,
        "-SkipCombined", "-SkipPush", "-SkipDailyGrader", "-SkipLivePayoutCapture"
    )
    if ($Board -eq "NBA") {
        $boardArgs += @("-NBAOnly", "-SkipNbaPeriod")
    } elseif ($Board -eq "NBA1H") {
        $boardArgs += "-NBA1HOnly"
    } else {
        $boardArgs += "-NBA1QOnly"
    }
    if ($script:PpCooldownActive -or $script:PpHttpPrefetched) {
        $boardArgs += "-SkipFetch"
    }
    Write-Host "STEP C-$Board score: own 30-minute limit" -ForegroundColor Cyan
    Write-Log "STEP C-$Board score: START"
    $code = Invoke-DailyPwshTimed -ArgumentList $boardArgs -TimeoutSec (Get-ScoreTimeoutSec) -Label "$Board score"
    if ($code -eq 124) {
        Add-StaleScoreBoard $Board
        Write-Host "$Board score timed out -- keeping the last good $Board card" -ForegroundColor Yellow
        Write-Log "STEP C-$Board score: TIMEOUT -- last good card kept"
    } elseif ($code -ne 0) {
        Add-StaleScoreBoard $Board
        Write-Host "$Board score failed (exit $code) -- keeping the last good $Board card" -ForegroundColor Yellow
        Write-Log "STEP C-$Board score: FAILED (exit $code) -- last good card kept"
    } else {
        Write-Log "STEP C-$Board score: OK"
    }
    return $code
}

function Invoke-DailyPwshTimed {
    param(
        [Parameter(Mandatory)][string[]]$ArgumentList,
        [Parameter(Mandatory)][int]$TimeoutSec,
        [string]$Label = "step"
    )
    $argLine = @($ArgumentList)
    $proc = Start-Process -FilePath "pwsh" -ArgumentList $argLine -WorkingDirectory $Root -NoNewWindow -PassThru
    $finished = $proc.WaitForExit([Math]::Max(5, $TimeoutSec) * 1000)
    if (-not $finished) {
        try { & taskkill.exe /PID $proc.Id /T /F | Out-Null } catch { }
        try { $proc.Kill() } catch { }
        Write-Host ("  TIMEOUT {0} after {1}s -- keeping the last good card" -f $Label, $TimeoutSec) -ForegroundColor Yellow
        Write-Log ("TIMEOUT {0} after {1}s -- last good card kept" -f $Label, $TimeoutSec)
        return 124
    }
    return [int]$proc.ExitCode
}

if (-not $SkipPipeline) {
    try {
    $dailyLockLabel = if ("$($env:PROPORACLE_BET_WINDOW)".Trim()) { "Daily $($env:PROPORACLE_BET_WINDOW)" } else { "Daily" }
    if (-not $SkipFetch -and -not $script:PpCooldownActive) {
        if (-not (Acquire-DailyRefreshLock -Label $dailyLockLabel)) {
            $SkipFetch = $true
            $env:PROPORACLE_SKIP_LIVE_PAYOUT = "1"
            Write-Host "[DAILY] Continuing with -SkipFetch (existing boards only) so we do not overlap another PP fetch." -ForegroundColor Yellow
        }
    }

    # STEP C0a -- board fetch stays HTTP. Chrome stays closed.
    if ($script:PpCooldownActive) {
        Write-Host ("  [C0a] {0}" -f $ppCooldown.Message) -ForegroundColor Yellow
        Write-Log ("STEP C0a - PP Chrome CDP: {0}" -f $ppCooldown.Message)
    }
    elseif (-not $SkipFetch) {
        . (Join-Path $Root "scripts\prizepicks_step1_cascade.ps1")
        $env:PROPORACLE_PP_DEFER_CDP = "1"
        if (Get-Command Clear-PrizePicksDeferredCdpQueue -ErrorAction SilentlyContinue) {
            Clear-PrizePicksDeferredCdpQueue
        }
        Write-Host "  [C0a] Board fetch stays HTTP -- Chrome stays closed" -ForegroundColor Cyan
        Write-Log "STEP C0a - PP board fetch: HTTP only, Chrome stays closed"
    }
    else {
        Write-Log "STEP C0a - PP Chrome CDP: SKIPPED (-SkipFetch)"
    }

    if ($SkipGameLines) {
        Write-Log "STEP C0 - Fetch game lines: SKIPPED (-SkipGameLines)"
    }
    else {
        Write-Log "STEP C0 - Fetch game lines"
        $gameLinesScript = Join-Path $Root "scripts\fetch_game_lines.py"
        Push-Location $Root
        try {
            & py -3.14 $gameLinesScript --refresh
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "Game lines fetch failed - spread data unavailable"
                Write-Log "STEP C0 - Fetch game lines: FAILED (continuing)"
            }
            else {
                Write-Log "STEP C0 - Fetch game lines: OK"
            }
        }
        catch {
            Write-Warning "Game lines fetch failed - spread data unavailable"
            Write-Log "STEP C0 - Fetch game lines: FAILED (exception: $($_.Exception.Message))"
        }
        finally {
            Pop-Location
        }
    }

    # Rolling 1Q/2Q actuals → nba1q table (PropOracle ref DB). Fills holes if grader was skipped or
    # the machine was offline; skips dates that already have CSVs. Safe with daily grader (idempotent).
    if (-not (Test-SportOn "NBA" ($Today -ge $NBA_SEASON_RESUME))) {
        Write-Log "STEP C0b - NBA period history sync: SKIP (NBA off-season until $NBA_SEASON_RESUME)"
    }
    elseif (-not $SkipFetch -and -not $SkipPeriodHistorySync -and $PeriodHistoryLookbackDays -gt 0) {
        Write-Log "STEP C0b - NBA period history sync (lookback=$PeriodHistoryLookbackDays d): START"
        $fetchPeriod = Join-Path $Root "scripts\fetch_nba_period_actuals.py"
        $buildHist = Join-Path $Root "scripts\build_nba1q_history_db.py"
        if (-not (Test-Path $fetchPeriod) -or -not (Test-Path $buildHist)) {
            Write-Log "STEP C0b - NBA period history sync: SKIP (missing script)"
        }
        else {
            $baseDay = [datetime]::ParseExact($Today, "yyyy-MM-dd", [System.Globalization.CultureInfo]::InvariantCulture)
            $synced = 0
            Push-Location $Root
            try {
                for ($off = 1; $off -le $PeriodHistoryLookbackDays; $off++) {
                    $d = $baseDay.AddDays(-$off).ToString("yyyy-MM-dd")
                    $dayDir = Join-Path $Root "outputs\$d"
                    $periodTargets = @(
                        @{ Seg = "1Q"; Out = (Join-Path $dayDir "actuals_nba1q_$d.csv") },
                        @{ Seg = "2Q"; Out = (Join-Path $dayDir "actuals_nba2q_$d.csv") },
                        @{ Seg = "3Q"; Out = (Join-Path $dayDir "actuals_nba3q_$d.csv") },
                        @{ Seg = "4Q"; Out = (Join-Path $dayDir "actuals_nba4q_$d.csv") },
                        @{ Seg = "1H"; Out = (Join-Path $dayDir "actuals_nba1h_$d.csv") },
                        @{ Seg = "2H"; Out = (Join-Path $dayDir "actuals_nba2h_$d.csv") }
                    )
                    $missing = @($periodTargets | Where-Object { -not (Test-Path $_.Out) })
                    if ($missing.Count -eq 0) { continue }
                    if (-not (Test-Path $dayDir)) {
                        New-Item -ItemType Directory -Path $dayDir -Force | Out-Null
                    }
                    Write-Host "  [C0b] Fetching NBA period actuals for $d ($($missing.Count) segment(s) missing)..." -ForegroundColor DarkCyan
                    foreach ($t in $missing) {
                        & py -3.14 $fetchPeriod --date $d --segment $t.Seg --output $t.Out
                        if ($LASTEXITCODE -ne 0) {
                            Write-Warning "fetch_nba_period_actuals $($t.Seg) failed for $d (exit $LASTEXITCODE)"
                        }
                    }
                    $synced++
                }
                $periodDb = Join-Path $Root "Sports\NBA\data\cache\proporacle_ref_nba1q.db"
                if ($synced -le 0 -and (Test-Path -LiteralPath $periodDb)) {
                    Write-Host "  [C0b] No missing period days -- keeping existing nba1q history DB" -ForegroundColor DarkGray
                    Write-Log "STEP C0b - NBA period history sync: OK (filled gaps for 0 day(s); history DB reused)"
                } else {
                Write-Host "  [C0b] Rebuilding nba1q history DB ($synced day(s) had fetches)..." -ForegroundColor DarkCyan
                & py -3.14 $buildHist
                if ($LASTEXITCODE -ne 0) {
                    Write-Warning "build_nba1q_history_db.py failed (exit $LASTEXITCODE) -- NBA1H/NBA1Q L5 may be thin"
                    Write-Log "STEP C0b - NBA period history sync: WARN (build_nba1q_history_db exit $LASTEXITCODE)"
                }
                else {
                    Write-Log "STEP C0b - NBA period history sync: OK (filled gaps for $synced day(s))"
                }
                }
            }
            catch {
                Write-Warning "STEP C0b exception: $_"
                Write-Log "STEP C0b - NBA period history sync: FAILED ($($_.Exception.Message))"
            }
            finally {
                Pop-Location
            }
        }
    }
    elseif ($SkipPeriodHistorySync) {
        Write-Log "STEP C0b - NBA period history sync: SKIPPED (-SkipPeriodHistorySync)"
    }
    elseif ($SkipFetch) {
        Write-Log "STEP C0b - NBA period history sync: SKIPPED (-SkipFetch)"
    }

    # Weekly: append resolved ESPN IDs from latest unmatched dump into manual map.
    if ((Get-Date).DayOfWeek -eq "Monday") {
        Write-Log "[SOCCER] Weekly batch ID resolve (Monday): START"
        Push-Location $Root
        try {
            & py -3.14 "Soccer/scripts/batch_append_soccer_manual_map.py" --latest-unmatched
            if ($LASTEXITCODE -ne 0) {
                Write-Log "[SOCCER] Weekly batch ID resolve: WARN (exit $LASTEXITCODE)"
            }
            else {
                Write-Log "[SOCCER] Weekly batch ID resolve: OK"
            }
        }
        catch {
            Write-Log "[SOCCER] Weekly batch ID resolve: FAILED ($($_.Exception.Message))"
        }
        finally {
            Pop-Location
        }
    }

    if ($NoOverwrite) {
        $prePipelineTargets = @(
            (Join-Path $Root "outputs\$Today\combined_slate_tickets_$Today.xlsx"),
            (Join-Path $Root "outputs\$Today\combined_slate_tickets_$Today.json"),
            (Join-Path $Root "ui_runner\templates\tickets_latest.html"),
            (Join-Path $Root "ui_runner\templates\tickets_latest.json"),
            (Join-Path $Root "ui_runner\templates\slate_latest.json"),
            (Join-Path $Root "ui_runner\templates\slate_eval_$Today.html"),
            (Join-Path $Root "ui_runner\templates\ticket_eval_$Today.html"),
            (Join-Path $Root "ui_runner\templates\graded_props_$Today.json")
        )
        foreach ($pt in $prePipelineTargets) {
            Preserve-ExistingFile -Path $pt -Reason "pre-STEP C pipeline snapshot"
        }
    }
    # NHL PP skater cache (API). D-pair refresh (pairings.php, slate teams) runs in run_pipeline.ps1
    # as NHL Step 4b-pre after step4 and before step4b -- requires step4 board for --slate-input.
    # Skip entirely during NHL off-season (matches run_pipeline $NHL_SEASON_RESUME).
    $NHL_SEASON_RESUME = "2026-09-01"
    if (-not (Test-SportOn "NHL" ($Today -ge $NHL_SEASON_RESUME))) {
        Write-Host "[NHL] Off-season -- skipping NHL PP cache refresh until $NHL_SEASON_RESUME" -ForegroundColor DarkGray
        Write-Log "[NHL] NHL PP cache refresh: SKIP (off-season until $NHL_SEASON_RESUME)"
    }
    elseif ($env:PROPORACLE_SKIP_NST -in @("1", "true", "yes", "on") -or ($Today -le "2026-10-21" -and $env:PROPORACLE_SKIP_NST -notin @("0", "false", "no", "off"))) {
        # Natural Stat Trick host down (Cloudflare 521) -- PP skater cache still OK via NHL API;
        # skip any NST live pull for today. Override with PROPORACLE_SKIP_NST=0 tomorrow if needed.
        if (-not $env:PROPORACLE_SKIP_NST_UNTIL) { $env:PROPORACLE_SKIP_NST_UNTIL = "2026-10-21" }
        Write-Host "[NHL] Skipping NST live fetch through $($env:PROPORACLE_SKIP_NST_UNTIL) (use cache / NHL API PP only)" -ForegroundColor Yellow
        Write-Log "[NHL] NHL NST refresh: SKIP (PROPORACLE_SKIP_NST_UNTIL=$($env:PROPORACLE_SKIP_NST_UNTIL))"
        if ($script:PpCooldownActive) {
            Write-Host ("[NHL] {0}" -f $ppCooldown.Message) -ForegroundColor Yellow
            Write-Log ("[NHL] NHL PP cache refresh: {0}" -f $ppCooldown.Message)
        }
        elseif ($env:NST_ACCESS_KEY) {
            Write-Host "[NHL] Refreshing NHL PP skater cache only (--refresh-pp --skip NST)..." -ForegroundColor Cyan
            Push-Location $Root
            try {
                & py -3.14 Sports\NHL\scripts\refresh_nst_cache.py --season 20252026 --refresh-pp
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "[NHL] WARN: NHL PP cache refresh failed (exit $LASTEXITCODE)" -ForegroundColor Yellow
                    Write-Log "[NHL] NHL PP cache refresh: WARN (exit $LASTEXITCODE)"
                } else {
                    Write-Log "[NHL] NHL PP cache refresh: OK (NST skipped)"
                }
            } catch {
                Write-Host "[NHL] WARN: NHL PP cache refresh failed" -ForegroundColor Yellow
                Write-Log "[NHL] NHL PP cache refresh: WARN ($($_.Exception.Message))"
            } finally {
                Pop-Location
            }
        }
    }
    elseif ($script:PpCooldownActive) {
        Write-Host ("[NHL] {0}" -f $ppCooldown.Message) -ForegroundColor Yellow
        Write-Log ("[NHL] NHL PP cache refresh: {0}" -f $ppCooldown.Message)
    }
    elseif ($env:NST_ACCESS_KEY) {
        Write-Host "[NHL] Refreshing NHL PP skater cache (NST D-pairs run in pipeline step 4b-pre)..." -ForegroundColor Cyan
        Write-Log "[NHL] NHL PP cache refresh: START"
        Push-Location $Root
        try {
            & py -3.14 Sports\NHL\scripts\refresh_nst_cache.py --season 20252026 --refresh-pp
            if ($LASTEXITCODE -ne 0) {
                Write-Host "[NHL] WARN: NHL PP cache refresh failed (exit $LASTEXITCODE)" -ForegroundColor Yellow
                Write-Log "[NHL] NHL PP cache refresh: WARN (exit $LASTEXITCODE)"
            }
            else {
                Write-Log "[NHL] NHL PP cache refresh: OK"
            }
        }
        catch {
            Write-Host "[NHL] WARN: NHL PP cache refresh failed" -ForegroundColor Yellow
            Write-Log "[NHL] NHL PP cache refresh: WARN ($($_.Exception.Message))"
        }
        finally {
            Pop-Location
        }
    }
    else {
        Write-Host "[NHL] WARN: NST_ACCESS_KEY not set -- skipping NHL PP cache refresh" -ForegroundColor Yellow
        Write-Log "[NHL] NHL PP cache refresh: SKIP (NST_ACCESS_KEY not set)"
    }

    Write-Log "STEP C - Pipeline ($Today): START"
    # Whole run: every enabled in-season board, same sequential HTTP commands as the manual pull.
    # Do not let a soft-pull allowlist or a reused board skip this window.
    $env:PROPORACLE_PP_FETCH_SPORTS = ""
    $env:PROPORACLE_PIPELINE_SPORTS = ""
    $script:PpHttpPrefetched = $false
    if (-not $SkipFetch -and -not $script:PpCooldownActive) {
        $ppHttp = Join-Path $Root "scripts\run_scheduled_pp_http.ps1"
        if (Test-Path -LiteralPath $ppHttp) {
            $ppWindow = "$($env:PROPORACLE_BET_WINDOW)".Trim()
            Write-Host "STEP C - sequential PrizePicks HTTP (same commands as the manual fetches)" -ForegroundColor Cyan
            Write-Log "STEP C - sequential PP HTTP: START"
            $script:PullStartedAt = Get-Date
            & pwsh -NoProfile -File $ppHttp -Date $Today -Window $ppWindow -TennisDate $TennisDate
            $ppHttpExit = $LASTEXITCODE
            if ($ppHttpExit -eq 0 -or $ppHttpExit -eq 2) {
                $script:PpHttpPrefetched = $true
            }
            if ($ppHttpExit -eq 2) {
                $script:PpCooldownActive = $true
                Write-Log "STEP C - sequential PP HTTP: STOP (403/cooldown)"
            } elseif ($ppHttpExit -ne 0) {
                Write-Log "STEP C - sequential PP HTTP: WARN (exit $ppHttpExit)"
            } else {
                Write-Log "STEP C - sequential PP HTTP: OK"
            }
            $script:PullEndedAt = Get-Date
        } else {
            Write-Log "STEP C - sequential PP HTTP: SKIP (missing $ppHttp)"
        }
    }
    $movePy = Join-Path $Root "scripts\report_line_movement.py"
    if ($script:PpHttpPrefetched -and (Test-Path -LiteralPath $movePy)) {
        Write-Host "STEP C - line and Standard/Goblin/Demon movement" -ForegroundColor Cyan
        & py -3.14 -X utf8 $movePy --date $Today
        Write-Log "STEP C - line movement report exit $LASTEXITCODE"
    }
    $pipeScript = Join-Path $Root "run_pipeline.ps1"
    $calTodayEt = (Get-Date).ToString("yyyy-MM-dd")
    try {
        $tzEt = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
        $calTodayEt = [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tzEt).ToString("yyyy-MM-dd")
    } catch { }
    # 9PM day-ahead: early posters first, NBA, then soccer/tennis. Tomorrow's NBA board is often unposted at 9PM.
    $dayAheadNbaLast = ($Today -gt $calTodayEt)
    $script:DayAheadTailSports = @()
    if ($dayAheadNbaLast -and -not $SkipFetch -and -not $script:PpCooldownActive) {
        $fetchNow = @("$($env:PROPORACLE_PP_FETCH_SPORTS)" -split '[,\s]+' | ForEach-Object { "$_".Trim().ToUpperInvariant() } | Where-Object { $_ })
        $script:DayAheadTailSports = @($fetchNow | Where-Object { $_ -in @("SOCCER", "TENNIS") })
        if ($script:DayAheadTailSports.Count -gt 0) {
            $keepFetch = @($fetchNow | Where-Object { $_ -notin @("SOCCER", "TENNIS") })
            $env:PROPORACLE_PP_FETCH_SPORTS = ($keepFetch -join ",")
            $pipeNow = @("$($env:PROPORACLE_PIPELINE_SPORTS)" -split '[,\s]+' | ForEach-Object { "$_".Trim().ToUpperInvariant() } | Where-Object { $_ })
            if ($pipeNow.Count -gt 0) {
                $env:PROPORACLE_PIPELINE_SPORTS = (@($pipeNow | Where-Object { $_ -notin @("SOCCER", "TENNIS") }) -join ",")
            }
            Write-Host ("STEP C day-ahead: holding {0} until after NBA HTTP" -f ($script:DayAheadTailSports -join ", ")) -ForegroundColor Cyan
            Write-Log ("STEP C day-ahead: soccer/tennis deferred until after NBA ({0})" -f ($script:DayAheadTailSports -join ","))
        }
    }
    if ($script:PpCooldownActive) {
        Write-Log ("STEP C-NBA sequential: {0}" -f $ppCooldown.Message)
    } elseif ($script:PpHttpPrefetched) {
        Write-Log "STEP C-NBA sequential: SkipFetch (HTTP already pulled)"
    }
    Clear-StaleScoreBoardStamp
    $nbaSeq = 0
    if (-not $dayAheadNbaLast) {
        # Parallel NBA Start-Job has been skipping steps 2-4 (step4d on a missing
        # step4_with_stats.csv). Sequential full-game NBA first, then 1H and 1Q
        # on their own clocks so a slow period board cannot cut off the others.
        Write-Host "STEP C-NBA sequential rebuild (parallel NBA job skipped until comparison is done)" -ForegroundColor Cyan
        $script:ScoreStarted = Get-Date
        Write-Log "STEP C-NBA sequential: START"
        $nbaSeq = Invoke-NbaBoardScore -Board "NBA"
        $null = Invoke-NbaBoardScore -Board "NBA1H"
        $null = Invoke-NbaBoardScore -Board "NBA1Q"
        if ($nbaSeq -ne 0) {
            Write-Host "NBA full-game score did not finish (exit $nbaSeq) -- other sports still run" -ForegroundColor Yellow
            Write-Log "STEP C-NBA sequential: STALE (exit $nbaSeq)"
        } else {
            Write-Log "STEP C-NBA sequential: OK"
            # Day-ahead / early combined can leave a thin NBA board (first tips only).
            # Re-merge full step8 into slate JSON immediately so props board matches PP games.
            $nbaSlatePub = Join-Path $Root "scripts\_publish_nba_slate_only.py"
            if (Test-Path -LiteralPath $nbaSlatePub) {
                Write-Log "STEP C-NBA slate publish: START"
                & py -3.14 $nbaSlatePub $Today
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "NBA slate publish/verify failed (exit $LASTEXITCODE) -- board may be thin vs step1" -ForegroundColor Yellow
                    Write-Log "STEP C-NBA slate publish: WARN (exit $LASTEXITCODE)"
                } else {
                    Write-Log "STEP C-NBA slate publish: OK"
                }
            }
        }
        $env:PROPORACLE_SKIP_NBA_JOB = "1"
    } else {
        $env:PROPORACLE_SKIP_NBA_JOB = "1"
        $env:PROPORACLE_NBA_FETCH_LAST = "1"
        Write-Host "STEP C day-ahead: early posters first, NBA last" -ForegroundColor Cyan
        Write-Log "STEP C day-ahead: NBA fetch deferred until after other sports"
    }
    # Sequential -NBAOnly already ran nba1h/nba1q (including step4). The full
    # parallel wrap-up must not rebuild those period boards a second time.
    # Pass -SkipNbaPeriod explicitly (env alone was not enough on Dec 9 9PM --
    # the gate lived only as uncommitted WIP on disk).
    $pipeArgs = @("-File", $pipeScript, "-Date", $Today, "-TennisDate", $TennisDate)
    if ($EffectiveOddsKey) {
        $pipeArgs += @("-OddsApiKey", $EffectiveOddsKey)
    }
    # Always force a fresh, full slate build during daily runs.
    $pipeArgs += "-ForceAll"
    $pipeArgs += "-SkipCombined"
    $pipeArgs += "-SkipPush"
    if ($script:PpCooldownActive -or $script:PpHttpPrefetched) {
        $pipeArgs += "-SkipFetch"
        if ($script:PpCooldownActive) {
            Write-Log ("STEP C - Pipeline: {0}" -f $ppCooldown.Message)
        } else {
            Write-Log "STEP C - Pipeline: SkipFetch (HTTP already pulled)"
        }
    }
    # Period boards already had their own score passes, or day-ahead scores them
    # after this pipeline. Do not rebuild 1H/1Q inside the other-sports clock.
    $env:PROPORACLE_SKIP_NBA_PERIOD = "1"
    $pipeArgs += "-SkipNbaPeriod"
    Write-Log "STEP C - Pipeline: SkipNbaPeriod=1 (NBA boards use their own score passes)"
    Push-Location $Root
    try {
        if (-not $script:ScoreStarted) { $script:ScoreStarted = Get-Date }
        $pe = Invoke-DailyPwshTimed -ArgumentList (@("-NoProfile") + $pipeArgs) -TimeoutSec (Get-ScoreTimeoutSec) -Label "score"
        $combinedToday = Join-Path $Root "outputs\$Today\combined_slate_tickets_$Today.xlsx"
        if ($pe -eq 124) {
            Add-StaleScoreBoard "score"
            Write-Log "STEP C - Pipeline ($Today): TIMEOUT -- last good boards kept, publish continues"
            Write-Host "Other-sport score timed out -- keeping the last good cards and continuing to publish." -ForegroundColor Yellow
        } elseif ($pe -ne 0) {
            $script:PipelineFailed = $true
            Write-Log "STEP C - Pipeline ($Today): FAILED (pwsh exit $pe)"
            Write-Host "Pipeline reported failure (exit $pe)." -ForegroundColor Red
        }
        elseif (-not $SkipPipeline -and -not (Test-Path $combinedToday) -and -not ($pipeArgs -contains "-SkipCombined")) {
            $script:PipelineFailed = $true
            Write-Log "STEP C - Pipeline ($Today): FAILED (missing $combinedToday)"
            Write-Host "Pipeline finished but combined slate not found under outputs\$Today\" -ForegroundColor Red
        }
        else {
            Write-Log "STEP C - Pipeline ($Today): OK"
            if (-not $AllowMissingSlates -and -not $dayAheadNbaLast) {
                $missingToday = Get-MissingTodaySlateOutputs -RunDate $Today -TennisSlateDate $TennisDate
                if ($missingToday.Count -gt 0) {
                    $script:PipelineFailed = $true
                    Write-Log "STEP C - Pipeline ($Today): FAILED (missing outputs: $($missingToday -join ', '))"
                    Write-Host "Pipeline finished, but required today outputs are missing:" -ForegroundColor Red
                    foreach ($m in $missingToday) {
                        Write-Host "  - $m" -ForegroundColor Red
                    }
                }
            }
        }
    }
    catch {
        $script:PipelineFailed = $true
        Write-Log "STEP C - Pipeline ($Today): FAILED (exception: $($_.Exception.Message))"
        Write-Host "Pipeline exception: $_" -ForegroundColor Red
    }
    finally {
        Pop-Location
    }
    if ($dayAheadNbaLast) {
        Write-Host "STEP C-NBA sequential rebuild (day-ahead, after early posters)" -ForegroundColor Cyan
        Write-Log "STEP C-NBA sequential last: START"
        $nbaSeq = Invoke-NbaBoardScore -Board "NBA"
        $null = Invoke-NbaBoardScore -Board "NBA1H"
        $null = Invoke-NbaBoardScore -Board "NBA1Q"
        if ($nbaSeq -ne 0) {
            Write-Host "NBA full-game score did not finish (exit $nbaSeq) -- last good card kept" -ForegroundColor Yellow
            Write-Log "STEP C-NBA sequential last: STALE (exit $nbaSeq)"
            $script:PipelineFailed = $true
            Write-Log "STEP C-NBA publish check: FAILED (sequential exit $nbaSeq)"
        } else {
            Write-Log "STEP C-NBA sequential last: OK"
            $nbaSlatePub = Join-Path $Root "scripts\_publish_nba_slate_only.py"
            if (Test-Path -LiteralPath $nbaSlatePub) {
                Write-Log "STEP C-NBA slate publish: START"
                & py -3.14 $nbaSlatePub $Today
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "NBA slate publish/verify failed (exit $LASTEXITCODE) -- board may be thin vs step1" -ForegroundColor Yellow
                    Write-Log "STEP C-NBA slate publish: WARN (exit $LASTEXITCODE)"
                } else {
                    Write-Log "STEP C-NBA slate publish: OK"
                }
            }
            # Real publish check after the sequential pass. The other-sports pass
            # left NBA pending, so this is the first time missing NBA step8 fails.
            $nbaDated = Join-Path $Root "outputs\$Today\step8_nba_direction_clean_$Today.xlsx"
            $nbaRunStep8 = Join-Path $Root "outputs\$Today\nba\step8_all_direction_clean.xlsx"
            $nbaPublishOk = (Test-Path -LiteralPath $nbaDated) -or (Test-Path -LiteralPath $nbaRunStep8)
            if (-not $nbaPublishOk) {
                $script:PipelineFailed = $true
                Write-Host "NBA publish check failed -- dated and run step8 are both missing." -ForegroundColor Red
                Write-Log "STEP C-NBA publish check: FAILED (step8 missing after sequential pass)"
            } else {
                Write-Log "STEP C-NBA publish check: OK"
            }
        }
        foreach ($tailSport in @("SOCCER", "TENNIS")) {
            if ($script:DayAheadTailSports -notcontains $tailSport) { continue }
            if ($script:PpCooldownActive) { break }
            if ((Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue) -and (Test-PrizePicksFetchBlockedNow)) { break }
            $tailSwitch = if ($tailSport -eq "SOCCER") { "-SoccerOnly" } else { "-TennisOnly" }
            Write-Host "STEP C day-ahead: $tailSport after NBA" -ForegroundColor Cyan
            Write-Log "STEP C day-ahead $tailSport last: START"
            $tailArgs = @("-NoProfile", "-File", $pipeScript, "-Date", $Today, "-TennisDate", $TennisDate, $tailSwitch, "-SkipCombined", "-SkipPush", "-SkipDailyGrader", "-SkipLivePayoutCapture")
            if ($script:PpHttpPrefetched -or $script:PpCooldownActive) { $tailArgs += "-SkipFetch" }
            $tailExit = Invoke-DailyPwshTimed -ArgumentList $tailArgs -TimeoutSec (Get-ScoreTimeoutSec) -Label "$tailSport score"
            if ($tailExit -ne 0) {
                Write-Host "$tailSport day-ahead failed (exit $tailExit)" -ForegroundColor Yellow
                Write-Log "STEP C day-ahead $tailSport last: FAILED (exit $tailExit)"
            } else {
                Write-Log "STEP C day-ahead $tailSport last: OK"
            }
        }
    }
    if (-not $SkipFetch) {
        Write-Host "STEP C -- HTTP pass complete; Chrome stays closed" -ForegroundColor Cyan
        Write-Log "STEP C - board fetch stayed HTTP"
        if (Get-Command Clear-PrizePicksDeferredCdpQueue -ErrorAction SilentlyContinue) {
            Clear-PrizePicksDeferredCdpQueue
        }
        $env:PROPORACLE_PP_DEFER_CDP = ""
    }
    if ($dayAheadNbaLast -and -not $AllowMissingSlates -and -not $script:PipelineFailed) {
        $missingToday = Get-MissingTodaySlateOutputs -RunDate $Today -TennisSlateDate $TennisDate
        if ($missingToday.Count -gt 0) {
            $script:PipelineFailed = $true
            Write-Log "STEP C - Pipeline ($Today): FAILED (missing outputs after NBA last: $($missingToday -join ', '))"
            Write-Host "Pipeline finished, but required today outputs are missing:" -ForegroundColor Red
            foreach ($m in $missingToday) {
                Write-Host "  - $m" -ForegroundColor Red
            }
        }
    }
    } # end try (Daily refresh.lock scope)
    finally {
        # Lock stays held through tickets and publish, then releases below.
    }
}
else {
    Write-Log "STEP C - Pipeline ($Today): SKIPPED (-SkipPipeline)"
}

# Attach + measure + daily report once step8 boards exist (ntfy after 4:30 only).
if (Test-Path -LiteralPath $InjuriesPs1) {
    Write-Log "STEP C-inj - Injuries attach/report: START"
    try {
        $injWindow = if ($env:PROPORACLE_BET_WINDOW) { "$($env:PROPORACLE_BET_WINDOW)" } else { "5AM" }
        & pwsh -NoProfile -File $InjuriesPs1 -Date $Today -Window $injWindow
        if ($LASTEXITCODE -ne 0) {
            Write-Log "STEP C-inj - Injuries attach/report: WARN (exit $LASTEXITCODE)"
        } else {
            Write-Log "STEP C-inj - Injuries attach/report: OK"
        }
    } catch {
        Write-Log "STEP C-inj - Injuries attach/report: WARN ($($_.Exception.Message))"
    }
}

# =============================================================================
# STEP C1 -- Prop reliability index refresh (used by ticket pool gating)
# =============================================================================
if ($script:PipelineFailed) {
    Write-Log "STEP C1 - Prop reliability index: SKIPPED (pipeline failed)"
}
else {
    $reliabilityScript = Join-Path $Root "scripts\validate_prop_reliability.py"
    if (Test-Path $reliabilityScript) {
        try {
            Write-Log "STEP C1 - Prop reliability index: START"
            & py -3.14 -X utf8 $reliabilityScript --min-n 40 --out-json (Join-Path $Root "data\reports\prop_reliability_latest.json")
            if ($LASTEXITCODE -eq 0) {
                Write-Log "STEP C1 - Prop reliability index: OK"
            }
            else {
                Write-Log "STEP C1 - Prop reliability index: WARN (exit $LASTEXITCODE)"
            }
        }
        catch {
            Write-Log "STEP C1 - Prop reliability index: WARN ($($_.Exception.Message))"
        }
    }
    else {
        Write-Log "STEP C1 - Prop reliability index: SKIP (script missing)"
    }
}

if ($script:PullEndedAt) {
    $scoreMin = [math]::Round(((Get-Date) - $script:PullEndedAt).TotalMinutes, 1)
    $pullMin = ""
    if ($script:PullStartedAt) {
        $pullMin = [math]::Round(($script:PullEndedAt - $script:PullStartedAt).TotalMinutes, 1)
    }
    Write-Log ("STEP C score timing: pull_min={0} score_min={1} pull_end={2} step_d={3}" -f $pullMin, $scoreMin, $script:PullEndedAt.ToString("HH:mm:ss"), (Get-Date).ToString("HH:mm:ss"))
}

# =============================================================================
# STEP D -- Combined slate for today (explicit; ensures outputs + web)
# =============================================================================
if ($script:PipelineFailed) {
    Write-Log "STEP D - Combined slate: SKIPPED (pipeline failed)"
    Write-Host "Skipping combined slate -- fix pipeline first." -ForegroundColor Yellow
} elseif ($SkipPipeline -and -not (Test-Path (Join-Path $Root "outputs\$Today\combined_slate_tickets_$Today.xlsx"))) {
    Write-Log "STEP D - Combined slate: SKIPPED (-SkipPipeline and no existing combined output)"
    Write-Host "Skipping combined slate -- pipeline was skipped and no existing output found." -ForegroundColor Yellow
} else {
    Write-Log "STEP D - Combined slate: START"
    $todayOutDir = Join-Path $Root "outputs\$Today"
    if (-not (Test-Path $todayOutDir)) {
        New-Item -ItemType Directory -Path $todayOutDir -Force | Out-Null
    }
    $combinedOut = Join-Path $todayOutDir "combined_slate_tickets_$Today.xlsx"
    Push-Location $Root
    try {
        $pipeScript = Join-Path $Root "run_pipeline.ps1"
        # SkipDailyGrader: yesterday already graded in STEP A; avoid a second full run_grader pass.
        # SkipLivePayoutCapture: live CDP is PropOracle - Payout CDP @ 11:00 (not Combined).
        # grading handled by STEP A (run_grader.ps1) -- not the post-pipeline grader here
        $ticketStarted = Get-Date
        $ticketsLive = Join-Path $Root "ui_runner\templates\tickets_latest.json"
        $ticketsKeep = Join-Path $todayOutDir "tickets_latest_keep.json"
        if (Test-Path -LiteralPath $ticketsLive) {
            try {
                $liveCard = Get-Content -LiteralPath $ticketsLive -Raw -Encoding utf8 | ConvertFrom-Json
                $liveN = 0
                foreach ($g in @($liveCard.groups)) { $liveN += @($g.tickets).Count }
                if ($liveN -gt 0 -and ([string]$liveCard.date).Substring(0, [Math]::Min(10, ([string]$liveCard.date).Length)) -eq $Today) {
                    Copy-Item -LiteralPath $ticketsLive -Destination $ticketsKeep -Force
                }
            } catch { }
        }
        $ce = Invoke-DailyPwshTimed -ArgumentList @(
            "-NoProfile", "-File", $pipeScript, "-Date", $Today, "-TennisDate", $TennisDate,
            "-CombinedOnly", "-DQWarnOnly", "-SkipDailyGrader", "-SkipLivePayoutCapture", "-SkipAltBooks"
        ) -TimeoutSec 1800 -Label "tickets"
        # A leftover workbook from an earlier window is not success. Timeout keeps the last good card.
        $combinedFresh = $false
        if (Test-Path -LiteralPath $combinedOut) {
            $combinedFresh = (Get-Item -LiteralPath $combinedOut).LastWriteTime -ge $ticketStarted.AddSeconds(-5)
        }
        # Success = this run wrote the combined Excel; exit code may be non-zero if only ticket_eval HTML failed (non-fatal)
        if ($combinedFresh) {
            if ($ce -ne 0) {
                Write-Log "STEP D - Combined slate: OK (workbook written, ticket_eval exit $ce -- check graded HTML)"
                Write-Warning "Combined slate saved OK but ticket_eval returned exit $ce"
                # Do NOT set PipelineFailed -- artifacts are usable
            } else {
                Write-Log "STEP D - Combined slate: OK"
            }
            # Combined can race / load a thinner Sports/NBA copy than dated step8.
            # Force NBA section back to full step1 team coverage before G100/publish.
            $nbaSlatePub = Join-Path $Root "scripts\_publish_nba_slate_only.py"
            try {
                $afterCard = Get-Content -LiteralPath $ticketsLive -Raw -Encoding utf8 | ConvertFrom-Json
                $afterN = 0
                foreach ($g in @($afterCard.groups)) { $afterN += @($g.tickets).Count }
                if ($afterN -le 0 -and (Test-Path -LiteralPath $ticketsKeep)) {
                    Copy-Item -LiteralPath $ticketsKeep -Destination $ticketsLive -Force
                    Write-Host "Restored last non-empty tickets_latest.json after an empty write" -ForegroundColor Yellow
                    Write-Log "STEP D - Combined slate: restored last non-empty card after empty write"
                    $script:KeepLastTickets = $true
                }
            } catch { }
            if (Test-Path -LiteralPath $nbaSlatePub) {
                Write-Log "STEP D-NBA slate coverage: START"
                & py -3.14 $nbaSlatePub $Today
                if ($LASTEXITCODE -ne 0) {
                    Write-Host "NBA slate coverage publish failed (exit $LASTEXITCODE)" -ForegroundColor Yellow
                    Write-Log "STEP D-NBA slate coverage: WARN (exit $LASTEXITCODE)"
                } else {
                    Write-Log "STEP D-NBA slate coverage: OK"
                }
            }
        } else {
            $lastTickets = Join-Path $Root "ui_runner\templates\tickets_latest.json"
            Write-Log "STEP D - Combined slate: FAILED (pwsh exit $ce, fresh output missing)"
            Write-Warning "Combined slate failed (exit $ce)"
            if (Test-Path -LiteralPath $ticketsKeep) {
                Copy-Item -LiteralPath $ticketsKeep -Destination $lastTickets -Force -ErrorAction SilentlyContinue
                Write-Host "Keeping last non-empty tickets_latest.json" -ForegroundColor Yellow
                Write-Log "STEP D - Combined slate: restored last non-empty card"
                $script:KeepLastTickets = $true
            } elseif (Test-Path -LiteralPath $lastTickets) {
                Write-Host "Keeping last good tickets_latest.json" -ForegroundColor Yellow
                Write-Log "STEP D - Combined slate: kept last good card"
                $script:KeepLastTickets = $true
            } else {
                $script:PipelineFailed = $true
            }
        }
    }
    catch {
        Write-Log "STEP D - Combined slate: FAILED (exception: $($_.Exception.Message))"
        Write-Warning "Combined slate error: $_"
    }
    finally {
        Pop-Location
    }
}

# =============================================================================
# STEP D-2x -- Diamond Goblin 4-Flex / 5-Flex / 3-Power card (2x EV floor)
# =============================================================================
$d2xScript = Join-Path $Root "scripts\diamond_2x_tickets.py"
if (Test-Path $d2xScript) {
    Write-Log "STEP D-2x - Diamond 2x tickets: START"
    & py -3.14 -X utf8 $d2xScript --mode daily --date $Today
    if ($LASTEXITCODE -ne 0) {
        Write-Warning "Diamond 2x daily card failed (non-fatal, exit $LASTEXITCODE)"
        Write-Log "STEP D-2x - Diamond 2x tickets: FAILED (py exit $LASTEXITCODE)"
    }
    else {
        Write-Log "STEP D-2x - Diamond 2x tickets: OK"
    }
}

# =============================================================================
# STEP D-G100 -- Goblin-100 + graded-main dual card (before publish)
# Live /tickets must never ship mixer-only after a combined rebuild.
# Payout CDP (after STEP E) scrapes this dual card; later windows re-scrape
# missing live_cdp and slips whose lines/types moved.
# =============================================================================
if ($script:PipelineFailed -or $script:KeepLastTickets) {
    Write-Log "STEP D-G100 - Goblin-100 dual card: SKIPPED (pipeline failed or last good card kept)"
}
else {
    $goblin100Script = Join-Path $Root "scripts\build_goblin100_tickets.py"
    if (Test-Path -LiteralPath $goblin100Script) {
        Write-Log "STEP D-G100 - Goblin-100 dual card: START"
        try {
            & py -3.14 -X utf8 $goblin100Script --date $Today --write-web
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "Goblin-100 dual card failed (non-fatal, exit $LASTEXITCODE)"
                Write-Log "STEP D-G100 - Goblin-100 dual card: WARN (py exit $LASTEXITCODE)"
            }
            else {
                Write-Log "STEP D-G100 - Goblin-100 dual card: OK"
            }
        }
        catch {
            Write-Warning "Goblin-100 dual card error: $($_.Exception.Message)"
            Write-Log "STEP D-G100 - Goblin-100 dual card: WARN ($($_.Exception.Message))"
        }
    }
    else {
        Write-Log "STEP D-G100 - Goblin-100 dual card: SKIP (build_goblin100_tickets.py missing)"
    }
}

# Write the scorecard as soon as the dual card exists. The 2-hour task cap can
# kill the wrapper before its final scorecard, and a hard kill skips finally.
Write-DailyScorecard

# =============================================================================
# STEP D-payout -- deferred until AFTER STEP E publish (tickets live first).
# Scrapes the dual card from D-G100. Mid-day refreshes re-scrape on line moves /
# missing live_cdp. 5AM may use -SkipLivePayout when a parent owns CDP.
# =============================================================================
Write-Log "STEP D-payout - deferred until after STEP E (publish-first; scrape dual card)"

# =============================================================================
# STEP D1 -- Ticket-level ML refresh + eval history + ultimate tickets
# Modes:
#   off    -> build EV-only ultimate tickets, skip dataset/train/eval
#   shadow -> build EV-only ultimate tickets, but run dataset/train/eval + append lift history
#   on     -> run dataset/train/eval, then build ultimate tickets with ticket-model rerank;
#             on any model failure, auto-fallback to EV-only for zero-risk output.
# =============================================================================
if ($script:PipelineFailed) {
    Write-Log "STEP D1 - Ticket model refresh/eval: SKIPPED (pipeline failed)"
}
elseif (-not $RunTicketModels) {
    Write-Host "  [SKIP] Ticket models -- set -RunTicketModels to run" -ForegroundColor DarkGray
    Write-Log "STEP D1 - Ticket model refresh/eval: SKIPPED (pass -RunTicketModels on retrain days)"
}
else {
    Write-Log "STEP D1 - Ticket model refresh/eval: START (mode=$TicketModelModeEffective)"
    $ticketDatasetOk = $false
    $ticketTrainOk = $false
    $ticketEvalOk = $false
    $ticketModelAllowedThisRun = $false
    $ticketModeApplied = "off"
    $ticketEvalSummaryPath = Join-Path $Root "data\ml\ticket_model_eval_summary_latest.json"
    $ticketEvalByDatePath = Join-Path $Root "data\ml\ticket_model_eval_by_date.csv"
    $ticketEvalHistoryPath = Join-Path $Root "data\ml\ticket_model_eval_history.csv"
    $uiDataDir = Join-Path $Root "ui_runner\data"
    $uiReportsDir = Join-Path $uiDataDir "reports"
    if (-not (Test-Path $uiDataDir)) { New-Item -ItemType Directory -Path $uiDataDir -Force | Out-Null }
    if (-not (Test-Path $uiReportsDir)) { New-Item -ItemType Directory -Path $uiReportsDir -Force | Out-Null }
    $ticketRunReportPath = Join-Path $uiReportsDir "ticket_model_eval_report_$Today.json"
    $dataMlDir = Join-Path $Root "data\ml"
    if (-not (Test-Path $dataMlDir)) {
        New-Item -ItemType Directory -Path $dataMlDir -Force | Out-Null
    }
    Push-Location $Root
    try {
        $buildDatasetScript = Join-Path $Root "scripts\build_ticket_training_dataset.py"
        $trainTicketScript = Join-Path $Root "scripts\train_ticket_model.py"
        $evalTicketScript = Join-Path $Root "scripts\evaluate_ticket_model.py"
        $ultimateScript = Join-Path $Root "scripts\build_ultimate_tickets.py"

        if ($TicketModelModeEffective -ne "off") {
            if (Test-Path $buildDatasetScript) {
                & py -3.14 -X utf8 $buildDatasetScript --output (Join-Path $Root "data\ml\ticket_training_dataset.csv")
                if ($LASTEXITCODE -eq 0) {
                    $ticketDatasetOk = $true
                    Write-Log "STEP D1a - build_ticket_training_dataset: OK"
                }
                else {
                    Write-Log "STEP D1a - build_ticket_training_dataset: WARN (exit $LASTEXITCODE)"
                }
            }
            else {
                Write-Log "STEP D1a - build_ticket_training_dataset: SKIP (script missing)"
            }

            if ($ticketDatasetOk -and (Test-Path $trainTicketScript)) {
                $trainAllScript = Join-Path $Root "scripts\train_all_ticket_models.py"
                if (Test-Path $trainAllScript) {
                    & py -3.14 -X utf8 $trainAllScript --input-csv (Join-Path $Root "data\ml\ticket_training_dataset.csv") --write-sport-csvs
                    if ($LASTEXITCODE -eq 0) {
                        $ticketTrainOk = $true
                        Write-Log "STEP D1b - train_all_ticket_models: OK (combined + per-sport)"
                    }
                    else {
                        Write-Log "STEP D1b - train_all_ticket_models: WARN (exit $LASTEXITCODE)"
                    }
                }
                else {
                    & py -3.14 -X utf8 $trainTicketScript --input-csv (Join-Path $Root "data\ml\ticket_training_dataset.csv") --target label_cash --bucketed
                    if ($LASTEXITCODE -eq 0) {
                        $ticketTrainOk = $true
                        Write-Log "STEP D1b - train_ticket_model: OK"
                    }
                    else {
                        Write-Log "STEP D1b - train_ticket_model: WARN (exit $LASTEXITCODE)"
                    }
                }
            }
            elseif (-not (Test-Path $trainTicketScript)) {
                Write-Log "STEP D1b - train_ticket_model: SKIP (script missing)"
            }

            if ($ticketTrainOk -and (Test-Path $evalTicketScript)) {
                & py -3.14 -X utf8 $evalTicketScript `
                    --input-csv (Join-Path $Root "data\ml\ticket_training_dataset.csv") `
                    --model (Join-Path $Root "models\ticket_model.pkl") `
                    --features (Join-Path $Root "models\ticket_model_features.json") `
                    --top-n $TicketModelTopN `
                    --weight $TicketModelWeight `
                    --ranking-mode blend `
                    --out-csv $ticketEvalByDatePath `
                    --out-json $ticketEvalSummaryPath
                if ($LASTEXITCODE -eq 0) {
                    $ticketEvalOk = $true
                    Write-Log "STEP D1c - evaluate_ticket_model: OK"
                }
                else {
                    Write-Log "STEP D1c - evaluate_ticket_model: WARN (exit $LASTEXITCODE)"
                }
            }
            elseif (-not (Test-Path $evalTicketScript)) {
                Write-Log "STEP D1c - evaluate_ticket_model: SKIP (script missing)"
            }

            if ($ticketEvalOk -and (Test-Path $ticketEvalSummaryPath)) {
                try {
                    $summaryRaw = Get-Content -Raw -LiteralPath $ticketEvalSummaryPath | ConvertFrom-Json
                    $histRow = [PSCustomObject]@{
                        run_ts_utc = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
                        slate_date = $Today
                        mode_requested = $TicketModelModeEffective
                        top_n = [int]$summaryRaw.top_n
                        blend_weight = [double]$summaryRaw.blend_weight
                        rows_decided = [int]$summaryRaw.rows_decided
                        date_count = [int]$summaryRaw.date_count
                        delta_cash_rate = [double]$summaryRaw.by_date_avg_delta.delta_cash_rate
                        delta_avg_net_10 = [double]$summaryRaw.by_date_avg_delta.delta_avg_net_10
                        delta_total_net_10 = [double]$summaryRaw.by_date_avg_delta.delta_total_net_10
                        top_swapped_count = [double]$summaryRaw.by_date_avg_delta.top_swapped_count
                        avg_pred_p_cash = [double]$summaryRaw.overall.avg_pred_p_cash
                    }
                    if (Test-Path $ticketEvalHistoryPath) {
                        $histRow | Export-Csv -LiteralPath $ticketEvalHistoryPath -Append -NoTypeInformation -Encoding UTF8
                    }
                    else {
                        $histRow | Export-Csv -LiteralPath $ticketEvalHistoryPath -NoTypeInformation -Encoding UTF8
                    }
                    Write-Log "STEP D1d - Ticket eval history append: OK -> $ticketEvalHistoryPath"
                }
                catch {
                    Write-Log "STEP D1d - Ticket eval history append: WARN ($($_.Exception.Message))"
                }
            }
        }
        else {
            Write-Log "STEP D1a-D1d - Ticket model train/eval: SKIPPED (mode=off)"
        }

        # Enable model rerank only in explicit ON mode and only if train+eval succeeded this run.
        if (
            $TicketModelModeEffective -eq "on" -and
            $ticketDatasetOk -and
            $ticketTrainOk -and
            $ticketEvalOk -and
            (Test-Path (Join-Path $Root "models\ticket_model.pkl")) -and
            (Test-Path (Join-Path $Root "models\ticket_model_features.json"))
        ) {
            $ticketModelAllowedThisRun = $true
        }

        if (Test-Path $ultimateScript) {
            if ($ticketModelAllowedThisRun) {
                & py -3.14 -X utf8 $ultimateScript --date $Today --mode balanced --ticket-model on --ticket-model-weight $TicketModelWeight
                if ($LASTEXITCODE -eq 0) {
                    $ticketModeApplied = "on"
                    Write-Log "STEP D1e - build_ultimate_tickets: OK (ticket-model on)"
                }
                else {
                    Write-Log "STEP D1e - build_ultimate_tickets: WARN (ticket-model on exit $LASTEXITCODE); fallback EV-only"
                    & py -3.14 -X utf8 $ultimateScript --date $Today --mode balanced --ticket-model off
                    if ($LASTEXITCODE -eq 0) {
                        $ticketModeApplied = "off"
                        Write-Log "STEP D1e - build_ultimate_tickets: OK (fallback EV-only)"
                    }
                    else {
                        Write-Log "STEP D1e - build_ultimate_tickets: WARN (fallback EV-only exit $LASTEXITCODE)"
                    }
                }
            }
            else {
                & py -3.14 -X utf8 $ultimateScript --date $Today --mode balanced --ticket-model off
                if ($LASTEXITCODE -eq 0) {
                    $ticketModeApplied = "off"
                    if ($TicketModelModeEffective -eq "on") {
                        Write-Log "STEP D1e - build_ultimate_tickets: OK (EV-only fallback due to model stage failure)"
                    }
                    else {
                        Write-Log "STEP D1e - build_ultimate_tickets: OK (EV-only)"
                    }
                }
                else {
                    Write-Log "STEP D1e - build_ultimate_tickets: WARN (EV-only exit $LASTEXITCODE)"
                }
            }
        }
        else {
            Write-Log "STEP D1e - build_ultimate_tickets: SKIP (script missing)"
        }

        # Persist a concise run report in dated outputs (auto-staged by STEP E).
        try {
            $reportObj = [PSCustomObject]@{
                run_ts_utc = (Get-Date).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ssZ")
                slate_date = $Today
                mode_requested = $TicketModelModeEffective
                mode_applied = $ticketModeApplied
                model_stage = [PSCustomObject]@{
                    dataset_ok = $ticketDatasetOk
                    train_ok = $ticketTrainOk
                    eval_ok = $ticketEvalOk
                    model_allowed = $ticketModelAllowedThisRun
                }
                eval_summary_path = $ticketEvalSummaryPath
                eval_by_date_path = $ticketEvalByDatePath
                eval_history_path = $ticketEvalHistoryPath
            }
            if (-not (Test-Path (Split-Path -Parent $ticketRunReportPath))) {
                New-Item -ItemType Directory -Path (Split-Path -Parent $ticketRunReportPath) -Force | Out-Null
            }
            $reportObj | ConvertTo-Json -Depth 6 | Set-Content -LiteralPath $ticketRunReportPath -Encoding UTF8
            Write-Log "STEP D1f - Ticket model run report: OK -> $ticketRunReportPath"
        }
        catch {
            Write-Log "STEP D1f - Ticket model run report: WARN ($($_.Exception.Message))"
        }

        # Edge quality report (props + tickets + model eval row for date when available)
        $edgeQualityScript = Join-Path $Root "scripts\build_edge_quality_report.py"
        if (Test-Path $edgeQualityScript) {
            try {
                & py -3.14 -X utf8 $edgeQualityScript --date $Today --out-dir (Join-Path $Root "outputs\$Today")
                if ($LASTEXITCODE -eq 0) {
                    Write-Log "STEP D1g - Edge quality report: OK"
                }
                else {
                    Write-Log "STEP D1g - Edge quality report: WARN (exit $LASTEXITCODE)"
                }
            }
            catch {
                Write-Log "STEP D1g - Edge quality report: WARN ($($_.Exception.Message))"
            }
        }
        else {
            Write-Log "STEP D1g - Edge quality report: SKIP (script missing)"
        }

        # Trusted prop stratification board (all categories; excludes UNRELIABLE buckets).
        $stratBoardScript = Join-Path $Root "scripts\build_prop_stratification_board.py"
        if (Test-Path $stratBoardScript) {
            try {
                & py -3.14 -X utf8 $stratBoardScript --out-dir $uiDataDir --min-n 30 --top-n 300
                if ($LASTEXITCODE -eq 0) {
                    Write-Log "STEP D1g2 - Prop stratification board: OK"
                }
                else {
                    Write-Log "STEP D1g2 - Prop stratification board: WARN (exit $LASTEXITCODE)"
                }
            }
            catch {
                Write-Log "STEP D1g2 - Prop stratification board: WARN ($($_.Exception.Message))"
            }
        }
        else {
            Write-Log "STEP D1g2 - Prop stratification board: SKIP (script missing)"
        }

        # Prop population state report: current pool states + historical old-vs-new edge-floor backtest.
        $popStateScript = Join-Path $Root "scripts\build_prop_population_state_report.py"
        if (Test-Path $popStateScript) {
            try {
                Write-Log "STEP D1g3 - Prop population state report: START"
                & py -3.14 -X utf8 $popStateScript `
                    --date $Today `
                    --backtest-from "2026-02-19" `
                    --backtest-to $Yesterday `
                    --out-dir $uiReportsDir
                if ($LASTEXITCODE -eq 0) {
                    Write-Log "STEP D1g3 - Prop population state report: OK"
                }
                else {
                    Write-Log "STEP D1g3 - Prop population state report: WARN (exit $LASTEXITCODE)"
                }
            }
            catch {
                Write-Log "STEP D1g3 - Prop population state report: WARN ($($_.Exception.Message))"
            }
        }
        else {
            Write-Log "STEP D1g3 - Prop population state report: SKIP (script missing)"
        }

        $trackPerf = Join-Path $Root "scripts\track_model_performance.py"
        if (Test-Path $trackPerf) {
            if ((Get-Date) -lt [datetime]"2026-10-01") {
                Write-Host "  [NBA1H] Off-season -- monitor paused until 2026-10-01" -ForegroundColor DarkGray
                Write-Log "STEP D1g3b - NBA1H AUC monitor: SKIP (off-season)"
            }
            else {
                Write-Host "  [D1g3b] NBA1H AUC monitor" -ForegroundColor DarkGray
                Write-Log "STEP D1g3b - NBA1H AUC monitor: START"
                & py -3.14 -X utf8 $trackPerf --nba1h-monitor --date $Yesterday
                if ($LASTEXITCODE -eq 0) {
                    Write-Log "STEP D1g3b - NBA1H AUC monitor: OK"
                }
                else {
                    Write-Log "STEP D1g3b - NBA1H AUC monitor: WARN (exit $LASTEXITCODE)"
                }
            }
        }
        else {
            Write-Log "STEP D1g3b - NBA1H AUC monitor: SKIP (script missing)"
        }

        $pipelineReadScript = Join-Path $Root "scripts\enrich_pipeline_read_fields.py"
        if (Test-Path $pipelineReadScript) {
            try {
                Write-Log "STEP D1g4 - Pipeline read-field audit: START"
                & py -3.14 -X utf8 $pipelineReadScript --date $Today --out-dir $uiReportsDir
                if ($LASTEXITCODE -eq 0) {
                    Write-Log "STEP D1g4 - Pipeline read-field audit: OK"
                }
                else {
                    Write-Log "STEP D1g4 - Pipeline read-field audit: WARN (exit $LASTEXITCODE)"
                }
            }
            catch {
                Write-Log "STEP D1g4 - Pipeline read-field audit: WARN ($($_.Exception.Message))"
            }
        }
        else {
            Write-Log "STEP D1g4 - Pipeline read-field audit: SKIP (script missing)"
        }

        # Optional PQ control artifact (small pq0 slice) for drift tracking.
        # This does not overwrite tickets_latest/slate_latest and is kept for offline analysis only.
        if ($PqControlPercent -gt 0) {
            $combinedScript = Join-Path $Root "scripts\combined_slate_tickets.py"
            if (Test-Path $combinedScript) {
                try {
                    $outDir = Join-Path $Root "outputs\$Today"
                    if (-not (Test-Path $outDir)) {
                        New-Item -ItemType Directory -Path $outDir -Force | Out-Null
                    }
                    $controlOut = Join-Path $outDir "combined_slate_tickets_control_pq0_$Today.xlsx"
                    $controlTickets = [Math]::Max(1, [Math]::Min($PqControlMaxTickets, [int][Math]::Floor(40 * ($PqControlPercent / 100.0))))
                    $candidate = @{
                        nba = @((Join-Path $Root "outputs\$Today\step8_nba_direction_clean_$Today.xlsx"), (Join-Path $SportsRoot "NBA\data\outputs\step8_all_direction_clean.xlsx"))
                        nhl = @((Join-Path $Root "outputs\$Today\step8_nhl_direction_clean_$Today.xlsx"), (Join-Path $SportsRoot "NHL\outputs\step8_nhl_direction_clean.xlsx"))
                        soccer = @((Join-Path $Root "outputs\$Today\step8_soccer_direction_clean_$Today.xlsx"), (Join-Path $SportsRoot "Soccer\outputs\step8_soccer_direction_clean.xlsx"))
                        mlb = @((Join-Path $Root "outputs\$Today\step8_mlb_direction_clean_$Today.xlsx"), (Join-Path $SportsRoot "MLB\step8_mlb_direction_clean.xlsx"), (Join-Path $SportsRoot "MLB\outputs\step8_mlb_direction_clean.xlsx"))
                        tennis = @((Join-Path $Root "outputs\$Today\step8_tennis_direction_clean_$TennisDate.xlsx"), (Join-Path $SportsRoot "Tennis\outputs\step8_tennis_direction_clean.xlsx"))
                        golf = @((Join-Path $Root "outputs\$Today\golf\step8_golf_direction_clean.xlsx"), (Join-Path $Root "outputs\$Today\golf\step8_golf_direction_clean_$Today.xlsx"), (Join-Path $SportsRoot "Golf\outputs\step8_golf_direction_clean.xlsx"))
                        nba1q = @((Join-Path $Root "outputs\$Today\step8_nba1q_direction_clean_$Today.xlsx"), (Join-Path $SportsRoot "NBA\step8_nba1q_direction_clean.xlsx"))
                        nba1h = @((Join-Path $Root "outputs\$Today\step8_nba1h_direction_clean_$Today.xlsx"), (Join-Path $SportsRoot "NBA\step8_nba1h_direction_clean.xlsx"))
                        cbb = @((Join-Path $SportsRoot "CBB\step6_ranked_cbb.xlsx"))
                    }
                    $resolved = @{}
                    foreach ($k in $candidate.Keys) {
                        foreach ($p in $candidate[$k]) {
                            if (Test-Path $p) { $resolved[$k] = $p; break }
                        }
                    }
                    if (-not $resolved.ContainsKey("nba")) {
                        Write-Log "STEP D1h - PQ control slice: SKIP (NBA step8 missing)"
                    }
                    else {
                        $controlArgs = @(
                            "-3.14", "-X", "utf8", $combinedScript,
                            "--date", $Today,
                            "--tennis-date", $TennisDate,
                            "--nba", $resolved["nba"],
                            "--output", $controlOut,
                            "--tiers", "A,B,C,D",
                            "--min-hit-rate", "0.45",
                            "--min-edge", "-0.25",
                            "--max-tickets", "$controlTickets",
                            "--ticket-gen-starts", "32",
                            "--nba-structured-variants", "4",
                            "--min-prop-quality", "0.0"
                        )
                        foreach ($opt in @("nhl", "soccer", "mlb", "tennis", "golf", "nba1q", "nba1h", "cbb")) {
                            if ($resolved.ContainsKey($opt)) {
                                $controlArgs += @("--$opt", $resolved[$opt])
                            }
                        }
                        & py @controlArgs
                        if ($LASTEXITCODE -eq 0 -and (Test-Path $controlOut)) {
                            Write-Log "STEP D1h - PQ control slice: OK -> $controlOut"
                        }
                        else {
                            Write-Log "STEP D1h - PQ control slice: WARN (exit $LASTEXITCODE)"
                        }
                    }
                }
                catch {
                    Write-Log "STEP D1h - PQ control slice: WARN ($($_.Exception.Message))"
                }
            }
            else {
                Write-Log "STEP D1h - PQ control slice: SKIP (combined_slate_tickets.py missing)"
            }
        }
        else {
            Write-Log "STEP D1h - PQ control slice: SKIP (disabled; PROPORACLE_PQ_CONTROL_PERCENT<=0)"
        }
    }
    catch {
        Write-Log "STEP D1 - Ticket model refresh/eval: WARN (exception: $($_.Exception.Message))"
    }
    finally {
        Pop-Location
    }
}

# =============================================================================
# STEP D2 -- Copy step8 clean slates to sport root folders (Railway reads these)
# =============================================================================
Write-Log "STEP D2 - Copy Railway slate files to sport roots: START"
$railwayCopies = @(
    @{ Src = "Sports\NBA\data\outputs\step8_all_direction_clean.xlsx"; Dst = "Sports\NBA\step8_all_direction_clean.xlsx" },
    @{ Src = "Sports\Soccer\outputs\step8_soccer_direction_clean.xlsx"; Dst = "Sports\Soccer\step8_soccer_direction_clean.xlsx" },
    @{ Src = "outputs\$Today\mlb\step8_mlb_direction_clean.xlsx"; Dst = "Sports\MLB\step8_mlb_direction_clean.xlsx" },
    @{ Src = "Sports\MLB\outputs\step8_mlb_direction_clean.xlsx"; Dst = "Sports\MLB\step8_mlb_direction_clean.xlsx" },
    @{ Src = "Sports\Tennis\outputs\step8_tennis_direction_clean.xlsx"; Dst = "Sports\Tennis\step8_tennis_direction_clean.xlsx" },
    @{ Src = "outputs\$Today\golf\step8_golf_direction_clean.xlsx"; Dst = "Sports\Golf\outputs\step8_golf_direction_clean.xlsx" },
    @{ Src = "Sports\Golf\outputs\step8_golf_direction_clean.xlsx"; Dst = "Sports\Golf\step8_golf_direction_clean.xlsx" }
)
foreach ($rc in $railwayCopies) {
    $srcPath = Join-Path $Root $rc.Src
    $dstPath = Join-Path $Root $rc.Dst
    if (Test-Path $srcPath) {
        $dstDir = Split-Path $dstPath -Parent
        if ($dstDir -and -not (Test-Path $dstDir)) {
            New-Item -ItemType Directory -Path $dstDir -Force | Out-Null
        }
        Preserve-ExistingFile -Path $dstPath -Reason "pre-STEP D2 Railway copy"
        Copy-Item -LiteralPath $srcPath -Destination $dstPath -Force
        Write-Log "STEP D2 - Copied $($rc.Src) -> $($rc.Dst)"
    }
    else {
        Write-Log "STEP D2 - SKIP (source missing): $($rc.Src)"
    }
}
Write-Log "STEP D2 - Copy Railway slate files to sport roots: OK"

# =============================================================================
# STEP D2b -- Ensure dated step8 snapshots exist (for historical tier analysis)
# Keeps true Line + Standard Line boards per day under outputs\<date>\.
# =============================================================================
Write-Log "STEP D2b - Dated step8 snapshot backfill: START"
$todayOutDirForSnapshots = Join-Path $Root "outputs\$Today"
if (-not (Test-Path $todayOutDirForSnapshots)) {
    New-Item -ItemType Directory -Path $todayOutDirForSnapshots -Force | Out-Null
}
$datedStep8Copies = @(
    @{
        SrcCandidates = @(
            (Join-Path $SportsRoot "NBA\data\outputs\step8_all_direction_clean.xlsx"),
            (Join-Path $SportsRoot "NBA\step8_all_direction_clean.xlsx")
        )
        Dst = (Join-Path $todayOutDirForSnapshots "step8_nba_direction_clean_$Today.xlsx")
    },
    @{
        SrcCandidates = @((Join-Path $SportsRoot "NBA\step8_nba1h_direction_clean.xlsx"))
        Dst = (Join-Path $todayOutDirForSnapshots "step8_nba1h_direction_clean_$Today.xlsx")
    },
    @{
        SrcCandidates = @((Join-Path $SportsRoot "NBA\step8_nba1q_direction_clean.xlsx"))
        Dst = (Join-Path $todayOutDirForSnapshots "step8_nba1q_direction_clean_$Today.xlsx")
    }
)
function Get-NbaStep8ModalGameDate {
    param([string]$XlsxPath)
    if (-not (Test-Path -LiteralPath $XlsxPath)) { return "" }
    $probePy = Join-Path $Root "scripts\_probe_nba_step8_game_date.py"
    if (-not (Test-Path -LiteralPath $probePy)) { return "" }
    try {
        $out = & py -3.14 $probePy --xlsx $XlsxPath 2>$null
        return ("$out").Trim()
    } catch {
        return ""
    }
}

foreach ($cp in $datedStep8Copies) {
    $srcResolved = $null
    foreach ($cand in @($cp.SrcCandidates)) {
        if (Test-Path $cand) {
            $srcResolved = $cand
            break
        }
    }
    if ($null -ne $srcResolved) {
        # Refuse to stamp today's dated NBA snapshot from a stale Sports board
        # (e.g. May Finals OKC@SAS copied onto October outputs).
        $dstLeaf = Split-Path $cp.Dst -Leaf
        $isNbaDated = $dstLeaf -like "step8_nba*_direction_clean_$Today.xlsx"
        $boardDateOk = $true
        if ($isNbaDated) {
            $probe = Get-NbaStep8ModalGameDate -XlsxPath $srcResolved
            if ($probe -and $probe -ne $Today) {
                $boardDateOk = $false
                Write-Log "STEP D2b - SKIP stale NBA board $(Split-Path $srcResolved -Leaf) GameDate=$probe (want $Today)"
            }
        }
        if ($boardDateOk) {
            Preserve-ExistingFile -Path $cp.Dst -Reason "pre-STEP D2b dated snapshot copy"
            Copy-Item -LiteralPath $srcResolved -Destination $cp.Dst -Force
            Write-Log "STEP D2b - Copied $(Split-Path $srcResolved -Leaf) -> $dstLeaf"
        }
    }
    else {
        Write-Log "STEP D2b - SKIP (source missing for $(Split-Path $cp.Dst -Leaf))"
    }
}
Write-Log "STEP D2b - Dated step8 snapshot backfill: OK"

# =============================================================================
# STEP D-ME - Rebuild matchup edge JSON for active summer sports
# Soft-timeout per sport so a hang cannot block STEP E publish.
# =============================================================================
$meScript = Join-Path $Root "scripts\build_matchup_edge_json.py"
if ("$($env:PROPORACLE_CORE_PATH)".Trim() -eq "1") {
    Write-Log "STEP D-ME - Matchup edge rebuild: SKIP (core path; free window rebuilds)"
}
elseif (Test-Path $meScript) {
    Write-Log "STEP D-ME - Matchup edge rebuild: START (timeout ${MatchupEdgeTimeoutSec}s/sport)"
    Push-Location $Root
    try {
        $meSports = @("mlb", "soccer", "tennis")
        if (-not (Test-WnbaAllStarPause -SlateDate $Today)) { $meSports = @("mlb", "wnba", "soccer", "tennis") }
        $meSports = @($meSports | Where-Object { Test-SportOn $_ })
        $meOk = $true
        $meWaitMs = [Math]::Max(30, $MatchupEdgeTimeoutSec) * 1000
        foreach ($meSport in $meSports) {
            $meProc = Start-Process -FilePath "py" `
                -ArgumentList @("-3.14", "-X", "utf8", $meScript, "--sport", $meSport) `
                -NoNewWindow -PassThru -WorkingDirectory $Root
            $meFinished = $meProc.WaitForExit($meWaitMs)
            if (-not $meFinished) {
                $meOk = $false
                Write-Log "STEP D-ME - Matchup edge ($meSport): WARN (timeout ${MatchupEdgeTimeoutSec}s)"
                try { Stop-Process -Id $meProc.Id -Force -ErrorAction SilentlyContinue } catch { }
                continue
            }
            if ($meProc.ExitCode -ne 0) {
                $meOk = $false
                Write-Log "STEP D-ME - Matchup edge ($meSport): WARN (exit $($meProc.ExitCode))"
            }
            else {
                Write-Log "STEP D-ME - Matchup edge ($meSport): OK"
            }
        }
        if ($meOk) {
            Write-Log "STEP D-ME - Matchup edge rebuild: OK"
        }
        else {
            Write-Log "STEP D-ME - Matchup edge rebuild: WARN (one or more sports failed/timed out; continuing to publish)"
        }
    }
    catch {
        Write-Log "STEP D-ME - Matchup edge rebuild: WARN ($($_.Exception.Message))"
    }
    finally {
        Pop-Location
    }
}
else {
    Write-Log "STEP D-ME - Matchup edge rebuild: SKIP (script missing)"
}

# =============================================================================
# STEP D-MOBILE -- Regenerate mobile/www before git publish
# =============================================================================
# Belt-and-suspenders: Run-Combined already calls generate_mobile_bundle, but mid-day
# template writes / grader-only paths can leave mobile/www behind. Always rebuild so
# STEP E commits a fresh tickets/slate/grades bundle.
$mobileBundleScript = Join-Path $Root "scripts\generate_mobile_bundle.py"
if (Test-Path -LiteralPath $mobileBundleScript) {
    Write-Log "STEP D-MOBILE - Generate mobile bundle: START"
    Push-Location $Root
    try {
        & py -3.14 -X utf8 $mobileBundleScript
        if ($LASTEXITCODE -eq 0) {
            Write-Log "STEP D-MOBILE - Generate mobile bundle: OK"
        }
        else {
            Write-Log "STEP D-MOBILE - Generate mobile bundle: WARN (exit $LASTEXITCODE)"
        }
    }
    catch {
        Write-Log "STEP D-MOBILE - Generate mobile bundle: WARN ($($_.Exception.Message))"
    }
    finally {
        Pop-Location
    }
}
else {
    Write-Log "STEP D-MOBILE - Generate mobile bundle: SKIP (script missing)"
}

# =============================================================================
# STEP E -- Git commit + push
# =============================================================================
# Railway serves origin/main (and re-fetches slate JSON from GitHub raw main).
# Committing on a feature branch then `git push origin main` only pushes the
# stale local main ref -- production stays STALE. Always commit on main here.
if ($SkipPush) {
    Write-Log "STEP E - Git push: SKIPPED (-SkipPush)"
}
else {
    Write-Log "STEP E - Git push: START"
    $gitLog = Join-Path $Root "logs\git_push_log.txt"

    function Get-MainWorktreeRoot-Daily {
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

    function Get-PublishTreeRefusal {
        # Same gate as Publish-LiveSite.ps1. STEP E used to stash dirty publish-path
        # code and still commit the card (2026-12-10 5AM: tree-check refused at 07:07,
        # Daily slate [auto] pushed the card at 07:09).
        param([string]$RepoRoot)
        $strictEnv = "$($env:PROPORACLE_PUBLISH_STRICT_TREE)".Trim().ToLowerInvariant()
        $strict = $strictEnv -notin @("0", "false", "no", "off")
        $treePy = Join-Path $RepoRoot "scripts\check_publish_tree.py"
        if (-not (Test-Path -LiteralPath $treePy)) { return "" }
        $treeRaw = & py -3.14 -X utf8 $treePy --root $RepoRoot --json 2>&1 | Out-String
        # Exit 1 means "dirty", which we already read from the JSON. Do not leave it
        # for the next step's $LASTEXITCODE check.
        $global:LASTEXITCODE = 0
        $tree = $null
        try { $tree = $treeRaw | ConvertFrom-Json } catch { }
        if ($null -eq $tree) {
            Write-Log "STEP E - tree-check WARN: check_publish_tree.py gave no JSON"
            return ""
        }
        $missing = @($tree.missing | Where-Object { $_ })
        $dirty = @($tree.dirty | Where-Object { $_ })
        if ($missing.Count -gt 0) {
            return ("publish-path code has unresolved imports / syntax errors (build would fail): " + ($missing -join "; "))
        }
        if ($dirty.Count -gt 0) {
            $why = ("{0} publish-path code file(s) differ from git: {1}" -f $dirty.Count, (($dirty | ForEach-Object { "$_".Trim() }) -join "; "))
            if ($strict) { return $why }
            Write-Log "STEP E - tree-check WARN (strict off): $why"
        }
        $buildBranch = (git -C $RepoRoot rev-parse --abbrev-ref HEAD 2>$null | Out-String).Trim()
        if ($buildBranch -and $buildBranch -ne "main" -and $strict) {
            return ("building from checkout '{0}' on branch '{1}', not main (its code is what the card is built with)" -f $RepoRoot, $buildBranch)
        }
        return ""
    }

    function Write-StepERefusal {
        param([string]$Reason)
        $ts = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
        $line = "$ts - STEP E REFUSED: tree-check: $Reason"
        Write-Host "[STEP E] REFUSED tree-check -- not committing or pushing the card" -ForegroundColor Red
        Write-Host "[STEP E] $Reason" -ForegroundColor Red
        Write-Warning "STEP E refused by tree check. Card stays off origin/main."
        Write-Log "STEP E - REFUSED tree-check: $Reason (not committing or pushing the card)"
        foreach ($path in @(
            (Join-Path $Root "git_push_log.txt"),
            (Join-Path $Root "logs\git_push_log.txt")
        )) {
            try {
                $dir = Split-Path -Parent $path
                if ($dir -and -not (Test-Path -LiteralPath $dir)) {
                    New-Item -ItemType Directory -Path $dir -Force | Out-Null
                }
                Add-Content -LiteralPath $path -Value $line -Encoding utf8
            } catch { }
        }
    }

    $MainRoot = Get-MainWorktreeRoot-Daily
    if (-not $MainRoot) {
        Write-Log "STEP E - FAILED: no worktree has main checked out -- Railway would stay STALE"
        Write-Warning "STEP E aborted: create/use PropORACLE_main_cp worktree (or checkout main)"
        "$Today - STEP E aborted: no main worktree" | Out-File -FilePath $gitLog -Append -Encoding utf8
    }
    else {
        if ($MainRoot -ne $Root) {
            Write-Log "STEP E - publishing via main worktree: $MainRoot"
        }
        $stepETreeRefusal = Get-PublishTreeRefusal -RepoRoot $Root
        if ($stepETreeRefusal) {
            Write-StepERefusal -Reason $stepETreeRefusal
        }
        else {
        $stepELiveRels = @(
            "ui_runner/runtime/tickets_latest.json",
            "ui_runner/templates/tickets_latest.json",
            "ui_runner/runtime/slate_latest.json",
            "ui_runner/templates/slate_latest.json",
            "ui_runner/runtime/pipeline_status.json",
            "ui_runner/templates/pipeline_status.json",
            "ui_runner/runtime/slate_display_date.json",
            "ui_runner/templates/slate_display_date.json"
        )
        # The stash below also takes per-sport boards and matchup edges off the tree before
        # the commit; snapshot them too or Railway keeps serving yesterday's sport files.
        foreach ($dirRel in @("ui_runner/runtime", "ui_runner/templates")) {
            $dirFull = Join-Path $Root ($dirRel -replace "/", "\")
            if (-not (Test-Path -LiteralPath $dirFull)) { continue }
            foreach ($pat in @("slate_sport_*.json", "*_matchup_edge.json")) {
                Get-ChildItem -LiteralPath $dirFull -Filter $pat -File -ErrorAction SilentlyContinue | ForEach-Object {
                    $stepELiveRels += "$dirRel/$($_.Name)"
                }
            }
        }
        # Snapshot live tickets from the daily run workspace before main-side staging.
        $stepELiveSnap = Join-Path $env:TEMP ("proporacle_step_e_live_" + [guid]::NewGuid().ToString("N"))
        New-Item -ItemType Directory -Path $stepELiveSnap -Force | Out-Null
        foreach ($rel in $stepELiveRels) {
            $src = Join-Path $Root ($rel -replace "/", "\")
            if (Test-Path -LiteralPath $src) {
                $dst = Join-Path $stepELiveSnap ($rel -replace "/", "\")
                New-Item -ItemType Directory -Path (Split-Path $dst -Parent) -Force | Out-Null
                Copy-Item -LiteralPath $src -Destination $dst -Force
            }
        }

        Push-Location $MainRoot
        $stepEStashed = $false
        try {
            if (git status --porcelain) {
                Write-Log "STEP E - dirty main worktree; stashing before pull/commit"
                git stash push -m "proporacle-step-e-temp-$Today" 2>&1 | ForEach-Object { Write-Log "STEP E - stash: $_" }
                if ($LASTEXITCODE -eq 0) { $stepEStashed = $true }
            }
            git pull --ff-only origin main 2>&1 | ForEach-Object { Write-Log "STEP E - pull: $_" }

            # Restore snapshotted live tickets onto main worktree
            foreach ($rel in $stepELiveRels) {
                $src = Join-Path $stepELiveSnap ($rel -replace "/", "\")
                if (Test-Path -LiteralPath $src) {
                    $dst = Join-Path $MainRoot ($rel -replace "/", "\")
                    New-Item -ItemType Directory -Path (Split-Path $dst -Parent) -Force | Out-Null
                    Copy-Item -LiteralPath $src -Destination $dst -Force
                }
            }

            # Also copy today's outputs/templates/mobile from run workspace when paths differ
            if ($MainRoot -ne $Root) {
                foreach ($dirRel in @("outputs\$Today", "ui_runner\templates", "mobile\www", "ui_runner\docs")) {
                    $srcDir = Join-Path $Root $dirRel
                    $dstDir = Join-Path $MainRoot $dirRel
                    if (Test-Path -LiteralPath $srcDir) {
                        if (-not (Test-Path -LiteralPath $dstDir)) {
                            New-Item -ItemType Directory -Path $dstDir -Force | Out-Null
                        }
                        Copy-Item -Path (Join-Path $srcDir "*") -Destination $dstDir -Recurse -Force -ErrorAction SilentlyContinue
                    }
                }
            }

            if ($WeeklyAnalysis) {
                $analysisTodayDir = Join-Path $MainRoot "outputs\$Today"
                if (-not (Test-Path $analysisTodayDir)) {
                    New-Item -ItemType Directory -Path $analysisTodayDir -Force | Out-Null
                }
                $weeklyReportPath = Join-Path $analysisTodayDir "grader_analysis_$Today.txt"
                Write-Log "STEP E0 - Weekly grader analysis: START"
                $analyzeScript = Join-Path $Root "scripts\analyze_grader.py"
                try {
                    & py -3.14 $analyzeScript --output $weeklyReportPath
                    $ae = $LASTEXITCODE
                    if ($ae -ne 0) {
                        Write-Log "STEP E0 - Weekly grader analysis: FAILED (py exit $ae)"
                    }
                    else {
                        Write-Log "STEP E0 - Weekly grader analysis: OK"
                        $script:WeeklyAnalysisReport = $weeklyReportPath
                        $synScript = Join-Path $Root "scripts\build_synthetic_graded.py"
                        $consScript = Join-Path $Root "scripts\build_player_consistency.py"
                        Write-Log "STEP E0b - Weekly synthetic + consistency rebuild: START"
                        try {
                            & py -3.14 $synScript
                            $se = $LASTEXITCODE
                            if ($se -ne 0) {
                                Write-Log "STEP E0b - build_synthetic_graded: FAILED (exit $se)"
                                Write-Warning "build_synthetic_graded.py failed (exit $se)"
                            }
                            else {
                                Write-Log "STEP E0b - build_synthetic_graded: OK"
                            }
                            & py -3.14 $consScript --rebuild --sources all
                            $ce = $LASTEXITCODE
                            if ($ce -ne 0) {
                                Write-Log "STEP E0b - build_player_consistency --sources all: FAILED (exit $ce)"
                                Write-Warning "Player consistency full rebuild failed (exit $ce)"
                            }
                            else {
                                Write-Log "STEP E0b - build_player_consistency --sources all: OK"
                            }
                        }
                        catch {
                            Write-Log "STEP E0b - Weekly synthetic/consistency: FAILED (exception: $($_.Exception.Message))"
                            Write-Warning "Weekly synthetic or consistency rebuild error: $_"
                        }
                    }
                }
                catch {
                    Write-Log "STEP E0 - Weekly grader analysis: FAILED (exception: $($_.Exception.Message))"
                }
            }

            git add -- "outputs/$Today/" "ui_runner/templates/" "mobile/www/" "ui_runner/docs/"
            git add -- "ui_runner/templates/*_matchup_edge.json"
            git add -- "mobile/www/data/*_matchup_edge.json"
            foreach ($rel in $stepELiveRels) {
                $full = Join-Path $MainRoot ($rel -replace "/", "\")
                if (Test-Path -LiteralPath $full) {
                    git add -f -- $rel
                }
            }

            $syncDatesScript = Join-Path $Root "scripts\sync_grades_report_dates.py"
            if (Test-Path -LiteralPath $syncDatesScript) {
                & py -3.14 $syncDatesScript
                if ($LASTEXITCODE -eq 0) {
                    Write-Log "STEP E - sync_grades_report_dates: OK"
                }
                else {
                    Write-Log "STEP E - sync_grades_report_dates: WARN (exit $LASTEXITCODE)"
                }
            }
            # graded_props_<date>.json no longer ride on main (2026-10-24): 1.1 GB of nightly
            # regraded JSON made the live tree's git status ~6 s and tripped publishes. They go
            # to the data-only graded-data branch; the app syncs/fetches them from there.
            $gradedPub = Join-Path $MainRoot "scripts\Publish-GradedData.ps1"
            if (Test-Path -LiteralPath $gradedPub) {
                try {
                    & $gradedPub -Date @($Yesterday, $Today) -RepoRoot $MainRoot 2>&1 | ForEach-Object { Write-Log "STEP E - graded-data: $_" }
                } catch {
                    Write-Log "STEP E - graded-data: WARN $($_.Exception.Message)"
                }
            }
            $boxActuals = Join-Path $MainRoot "scripts\build_box_actuals.py"
            if (Test-Path -LiteralPath $boxActuals) {
                try {
                    & py -3.14 $boxActuals --start $Yesterday --end $Today 2>&1 | ForEach-Object { Write-Log "STEP E - box actuals: $_" }
                } catch {
                    Write-Log "STEP E - box actuals: WARN $($_.Exception.Message)"
                }
            }
            $incomeSum = Join-Path $MainRoot "scripts\build_income_summary.py"
            if (Test-Path -LiteralPath $incomeSum) {
                try {
                    & py -3.14 $incomeSum 2>&1 | ForEach-Object { Write-Log "STEP E - income summary: $_" }
                } catch {
                    Write-Log "STEP E - income summary: WARN $($_.Exception.Message)"
                }
            }
            $manualPnl = Join-Path $MainRoot "scripts\refresh_manual_daily_pnl.py"
            if (Test-Path -LiteralPath $manualPnl) {
                try {
                    & py -3.14 $manualPnl --skip-actuals 2>&1 | ForEach-Object { Write-Log "STEP E - manual pnl: $_" }
                } catch {
                    Write-Log "STEP E - manual pnl: WARN $($_.Exception.Message)"
                }
            }
            foreach ($gd in @($Yesterday, $Today)) {
                foreach ($pat in @(
                    "ui_runner/templates/slate_eval_$gd.html",
                    "ui_runner/templates/ticket_eval_$gd.html",
                    "ui_runner/templates/ticket_eval_long_parlay_$gd.html",
                    "ui_runner/templates/ticket_eval_high_leg_$gd.html"
                )) {
                    $full = Join-Path $MainRoot $pat
                    if (Test-Path -LiteralPath $full) {
                        git add -f -- $pat
                    }
                }
            }
            git add -- "ui_runner/templates/grades_report_dates.json"
            $optionalAdds = @(
                "Sports\NBA\step8_all_direction_clean.xlsx",
                "Sports\NBA\step8_nba1h_direction_clean.xlsx",
                "Sports\NBA\step8_nba1q_direction_clean.xlsx",
                "Sports\Soccer\step8_soccer_direction_clean.xlsx",
                "Sports\MLB\step8_mlb_direction_clean.xlsx",
                "Sports\Tennis\step8_tennis_direction_clean.xlsx",
                "Sports\Golf\outputs\step8_golf_direction_clean.xlsx",
                "Sports\Golf\step8_golf_direction_clean.xlsx",
                "Sports\NHL\outputs\step8_nhl_direction_clean.xlsx",
                # Keep STRONG builder on main so 7am daily (main worktree) builds longer slips.
                "scripts\combined_slate_tickets.py",
                "utils\ticket_ev_tiers.py"
            )
            foreach ($rel in $optionalAdds) {
                $fullRoot = Join-Path $Root $rel
                $fullMain = Join-Path $MainRoot $rel
                if (Test-Path $fullRoot) {
                    if ($MainRoot -ne $Root) {
                        New-Item -ItemType Directory -Path (Split-Path $fullMain -Parent) -Force | Out-Null
                        Copy-Item -LiteralPath $fullRoot -Destination $fullMain -Force
                    }
                    git add -- ($rel -replace "\\", "/")
                }
            }

            if ($WeeklyAnalysis -and (Test-Path (Join-Path $MainRoot "outputs\$Today\grader_analysis_$Today.txt"))) {
                git add -- "outputs/$Today/grader_analysis_$Today.txt"
            }
            $ticketMlArtifacts = @(
                "data\ml\ticket_model_eval_history.csv",
                "data\ml\ticket_model_eval_by_date.csv",
                "data\ml\ticket_model_eval_summary_latest.json",
                "data\graded_analysis_latest.json"
            )
            foreach ($rel in $ticketMlArtifacts) {
                $fullRoot = Join-Path $Root $rel
                $fullMain = Join-Path $MainRoot $rel
                if (Test-Path $fullRoot) {
                    if ($MainRoot -ne $Root) {
                        New-Item -ItemType Directory -Path (Split-Path $fullMain -Parent) -Force | Out-Null
                        Copy-Item -LiteralPath $fullRoot -Destination $fullMain -Force
                    }
                    git add -- ($rel -replace "\\", "/")
                }
            }

            $CommitMsg = "Daily slate $Today [auto]"
            $porcelain = git status --porcelain 2>$null
            if (-not $porcelain) {
                Write-Host "Git: nothing to commit." -ForegroundColor DarkGray
                Write-Log "STEP E - Git push: OK (nothing to commit)"
            }
            else {
                git commit -m $CommitMsg
                if ($LASTEXITCODE -ne 0) {
                    Write-Log "STEP E - Git push: FAILED (commit exit $LASTEXITCODE)"
                    Write-Warning "Git commit failed -- check repo state"
                }
                else {
                    try {
                        git push origin main
                        if ($LASTEXITCODE -ne 0) {
                            $err = if ($Error.Count -gt 0) { $Error[0].ToString() } else { "unknown" }
                            "$Today - push failed: $err" | Out-File -FilePath $gitLog -Append -Encoding utf8
                            Write-Warning "Git push failed -- logged to logs\git_push_log.txt"
                            Write-Log "STEP E - Git push: FAILED (push exit $LASTEXITCODE)"
                        }
                        else {
                            Write-Log "STEP E - Git push: OK"
                        }
                    }
                    catch {
                        $err = $_.Exception.Message
                        "$Today - push failed: $err" | Out-File -FilePath $gitLog -Append -Encoding utf8
                        Write-Warning "Git push failed -- logged to logs\git_push_log.txt"
                        Write-Log "STEP E - Git push: FAILED (exception: $err)"
                    }
                }
            }
        }
        finally {
            if ($stepEStashed) {
                git stash pop 2>&1 | ForEach-Object { Write-Log "STEP E - stash pop: $_" }
                $stepEPopExit = $LASTEXITCODE
                $stepEUnmerged = @(git ls-files -u 2>$null)
                if ($stepEPopExit -ne 0 -or $stepEUnmerged.Count -gt 0) {
                    Write-Log "STEP E - stash pop left conflicts; repairing via Ensure-CleanPull.ps1"
                    $ensurePull = Join-Path $PSScriptRoot "Ensure-CleanPull.ps1"
                    if (-not (Test-Path -LiteralPath $ensurePull)) {
                        $ensurePull = Join-Path $Root "scripts\Ensure-CleanPull.ps1"
                    }
                    if (Test-Path -LiteralPath $ensurePull) {
                        & pwsh -NoProfile -File $ensurePull -RepoRoot (Get-Location).Path -Label "[STEP E]" -SkipPull
                        Write-Log "STEP E - Ensure-CleanPull exit $LASTEXITCODE"
                    }
                    else {
                        Write-Log "STEP E - Ensure-CleanPull.ps1 missing; leaving conflicts for manual repair"
                    }
                }
                # Stash pop can overwrite today's published board. Re-apply the
                # live snapshot we just committed -- never git checkout HEAD here
                # (HEAD may lag the dual card or wipe uncommitted publish files).
                if ($stepELiveSnap -and (Test-Path -LiteralPath $stepELiveSnap)) {
                    foreach ($rel in $stepELiveRels) {
                        $src = Join-Path $stepELiveSnap ($rel -replace "/", "\")
                        if (-not (Test-Path -LiteralPath $src)) { continue }
                        $dst = Join-Path $MainRoot ($rel -replace "/", "\")
                        New-Item -ItemType Directory -Path (Split-Path $dst -Parent) -Force | Out-Null
                        Copy-Item -LiteralPath $src -Destination $dst -Force
                    }
                    Write-Log "STEP E - re-asserted publish artifacts from live snapshot after stash pop"
                }
                $tplTickets = Join-Path $MainRoot "ui_runner\templates\tickets_latest.json"
                $rtTickets = Join-Path $MainRoot "ui_runner\runtime\tickets_latest.json"
                if ((Test-Path -LiteralPath $tplTickets) -and -not (Test-Path -LiteralPath $rtTickets)) {
                    $rtDir = Split-Path $rtTickets -Parent
                    if (-not (Test-Path -LiteralPath $rtDir)) {
                        New-Item -ItemType Directory -Path $rtDir -Force | Out-Null
                    }
                    Copy-Item -LiteralPath $tplTickets -Destination $rtTickets -Force
                    Write-Log "STEP E - restored ui_runner/runtime/tickets_latest.json from templates after stash pop"
                }
            }
            Pop-Location
            if ($stepELiveSnap -and (Test-Path -LiteralPath $stepELiveSnap)) {
                Remove-Item -LiteralPath $stepELiveSnap -Recurse -Force -ErrorAction SilentlyContinue
            }
        }
        }

        # Hard gate after publish: every active sport for today must be FRESH on
        # slate_latest (catches stash/partial Soccer-only publishes). Non-zero →
        # Task Scheduler failure -- do not soft-succeed.
        $assertFresh = Join-Path $Root "scripts\Assert-ActiveSportsFresh.ps1"
        if (-not (Test-Path -LiteralPath $assertFresh)) {
            $assertFresh = Join-Path $PSScriptRoot "Assert-ActiveSportsFresh.ps1"
        }
        if (Test-Path -LiteralPath $assertFresh) {
            $freshRoot = if ($MainRoot) { $MainRoot } else { $Root }
            $freshJson = Join-Path $Root "logs\LAST_ACTIVE_SPORTS_FRESH.json"
            Write-Log "STEP E-fresh - Assert active sports FRESH: START ($freshRoot)"
            & pwsh -NoProfile -File $assertFresh -RepoRoot $freshRoot -Today $Today -JsonOut $freshJson
            $freshExit = $LASTEXITCODE
            if ($freshExit -ne 0) {
                Write-Log "STEP E-fresh - Assert active sports FRESH: FAILED (exit $freshExit)"
                Write-Warning "Active-sports freshness gate failed (exit $freshExit) -- see logs\LAST_ACTIVE_SPORTS_FRESH.json"
                $script:ActiveSportsFreshFailed = $true
            }
            else {
                Write-Log "STEP E-fresh - Assert active sports FRESH: OK"
            }
            $script:ActiveSportsFreshChecked = $true
        }
        else {
            Write-Log "STEP E-fresh - Assert-ActiveSportsFresh.ps1 missing (skip)"
        }
    }
}
Release-DailyRefreshLock

# STEP E1 -- Merge payout hand log from Railway (persistent /app/data volume)
# =============================================================================
# Set PROPORACLE_PAYOUT_EXPORT_URL to your deployed app, e.g.:
#   https://<your-service>.up.railway.app/api/payout/export-log-hand
# Railway: add a Volume on the PropORACLE service with mount path /app/data (see ui_runner/app.py DATA_ROOT).
$payoutExportUrl = [string]$env:PROPORACLE_PAYOUT_EXPORT_URL
if ($payoutExportUrl -and $payoutExportUrl.Trim().Length -gt 0) {
    Write-Log "STEP E1 - Payout hand log sync from Railway: START"
    $samplesDir = Join-Path $Root "data\payout_samples"
    if (-not (Test-Path $samplesDir)) {
        New-Item -ItemType Directory -Path $samplesDir -Force | Out-Null
    }
    $tmpRail = Join-Path $samplesDir "payout_log_hand.railway_tmp.csv"
    $localHand = Join-Path $samplesDir "payout_log_hand.csv"
    $mergeScript = Join-Path $Root "scripts\merge_payout_log_hand.py"
    try {
        Invoke-WebRequest -Uri $payoutExportUrl.Trim() -OutFile $tmpRail -UseBasicParsing
        if (-not (Test-Path $mergeScript)) {
            Write-Log "STEP E1 - Payout hand log sync: FAILED (scripts\merge_payout_log_hand.py missing)"
        }
        elseif (-not (Test-Path $tmpRail)) {
            Write-Log "STEP E1 - Payout hand log sync: FAILED (download missing)"
        }
        else {
            & py -3.14 $mergeScript --local $localHand --remote $tmpRail
            if ($LASTEXITCODE -eq 0) {
                Remove-Item -LiteralPath $tmpRail -Force -ErrorAction SilentlyContinue
                Write-Log "STEP E1 - Payout hand log sync: OK -> $localHand"
            }
            else {
                Write-Log "STEP E1 - Payout hand log sync: FAILED (merge exit $LASTEXITCODE)"
            }
        }
    }
    catch {
        Write-Log "STEP E1 - Payout hand log sync: WARN ($($_.Exception.Message))"
    }
}
else {
    Write-Log "STEP E1 - Payout hand log sync: SKIP (set env PROPORACLE_PAYOUT_EXPORT_URL to https://.../api/payout/export-log-hand)"
}

# =============================================================================
# STEP D-payout -- Live PrizePicks payout capture (AFTER publish)
# Exact per-ticket live_cdp only -- peer SG-Δ rate cards are not trusted.
# Runs after STEP E so tickets/slate hit Railway even if CDP hangs.
# First successful scrape of the day is a full board capture. Later 5AM / 8AM+
# refreshes re-scrape only missing live_cdp slips and tickets whose lines/types moved.
# =============================================================================
if ($script:PipelineFailed) {
    Write-Log "STEP D-payout - Live payout capture: SKIPPED (pipeline failed)"
}
elseif ($script:PpCooldownActive) {
    Write-Host ("  [PAYOUT] {0}" -f $ppCooldown.Message) -ForegroundColor Yellow
    Write-Log ("STEP D-payout - Live payout capture: {0}" -f $ppCooldown.Message)
}
elseif ($SkipLivePayout -and -not $RunLivePayout) {
    Write-Host "  [SKIP] Live payout CDP (-SkipLivePayout)" -ForegroundColor DarkGray
    Write-Log "STEP D-payout - Live payout capture: SKIPPED (-SkipLivePayout)"
}
else {
    $livePayScript = Join-Path $Root "scripts\run_live_payout_capture.ps1"
    $payoutTickets = Join-Path $Root "ui_runner\templates\tickets_latest.json"
    if (-not (Test-Path -LiteralPath $payoutTickets)) {
        $payoutTickets = Join-Path $Root "ui_runner\data\combined_slate_tickets_$Today.json"
        if (-not (Test-Path -LiteralPath $payoutTickets)) {
            $payoutTicketsAlt = Join-Path $Root "outputs\$Today\combined_slate_tickets_$Today.json"
            if (Test-Path -LiteralPath $payoutTicketsAlt) {
                $payoutTickets = $payoutTicketsAlt
            }
        }
    }
    if (-not "$($env:PROPORACLE_BET_WINDOW)".Trim()) {
        try {
            $tzBet = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
            $etBet = [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tzBet)
            $minsBet = ($etBet.Hour * 60) + $etBet.Minute
            if ($minsBet -lt 180) { $env:PROPORACLE_BET_WINDOW = "1AM" }
            elseif ($minsBet -lt 420) { $env:PROPORACLE_BET_WINDOW = "5AM" }
            elseif ($minsBet -lt 510) { $env:PROPORACLE_BET_WINDOW = "8AM" }
        } catch { }
    }
    if (-not (Test-Path -LiteralPath $livePayScript)) {
        Write-Host "  [PAYOUT] WARN: run_live_payout_capture.ps1 missing" -ForegroundColor Yellow
        Write-Log "STEP D-payout - Live payout capture: SKIPPED (helper missing)"
    }
    else {
        Write-Log "STEP D-payout - Live payout capture + verify: START (window=$($env:PROPORACLE_BET_WINDOW); post-publish)"
        $payoutSw = [Diagnostics.Stopwatch]::StartNew()
        $payoutExit = 0
        try {
            $fetchSince = $script:DailyStart.ToUniversalTime().ToString("o")
            & $livePayScript -Date $Today -Root $Root -TicketsPath $payoutTickets -RescrapeMode Auto -FetchSince $fetchSince -RebuildRateCard
            $payoutExit = $LASTEXITCODE
            Write-Log "STEP D-payout - Live payout capture + verify: DONE (exit $payoutExit)"
        }
        catch {
            $payoutExit = 1
            Write-Host "  [PAYOUT] WARN: payout capture error (non-blocking)" -ForegroundColor Yellow
            Write-Log "STEP D-payout - Live payout capture: WARN ($($_.Exception.Message))"
        }
        finally {
            $payoutSw.Stop()
            try {
                . (Join-Path $Root "scripts\prizepicks_step1_cascade.ps1")
                Add-PropOracleStepTiming -Label "Payout CDP scrape" -Script $livePayScript -Seconds ([math]::Round($payoutSw.Elapsed.TotalSeconds, 2)) -ExitCode ([int]$payoutExit)
            } catch { }
        }
    }
    try {
        & py -3.14 -c "from utils.bet_windows import rebuild_bet_windows; rebuild_bet_windows()"
    } catch {
        Write-Log "STEP D-payout - bet-windows rebuild: WARN ($($_.Exception.Message))"
    }
}

# =============================================================================
# STEP F -- Night polling: historical actuals (safe with finalized-game guard in Python)
# =============================================================================
if ($PollHistoricalActuals -and -not $SkipFetch) {
    Write-Log "STEP F - Historical actuals poll: START ($PollPasses passes, interval ${PollIntervalSeconds}s)"
    $fetchScriptPoll = Join-Path $Root "scripts\fetch_historical_actuals.py"
    if (-not (Test-Path $fetchScriptPoll)) {
        Write-Log "STEP F - Historical actuals poll: SKIP (fetch_historical_actuals.py missing)"
    }
    else {
        $tzEt = $null
        foreach ($tzId in @("America/New_York", "Eastern Standard Time")) {
            try {
                $tzEt = [System.TimeZoneInfo]::FindSystemTimeZoneById($tzId)
                break
            }
            catch {
            }
        }
        if ($tzEt -and -not $PollSkip9pmWait) {
            $nowEt = [System.TimeZoneInfo]::ConvertTimeFromUtc([DateTime]::UtcNow, $tzEt)
            $today9pmUnspec = [DateTime]::new($nowEt.Year, $nowEt.Month, $nowEt.Day, 21, 0, 0, [DateTimeKind]::Unspecified)
            $today9pmUtc = [System.TimeZoneInfo]::ConvertTimeToUtc($today9pmUnspec, $tzEt)
            $nowUtc = [DateTime]::UtcNow
            if ($nowUtc -lt $today9pmUtc) {
                $waitSec = [int][Math]::Ceiling(($today9pmUtc - $nowUtc).TotalSeconds)
                if ($waitSec -gt 0) {
                    Write-Log "STEP F - Poll: waiting $waitSec s until 21:00 ET ($($today9pmUnspec.ToString('yyyy-MM-dd')))"
                    Start-Sleep -Seconds $waitSec
                }
            }
        }
        elseif (-not $tzEt -and -not $PollSkip9pmWait) {
            Write-Log "STEP F - Poll: WARN (could not resolve ET timezone -- starting passes immediately)"
        }

        Push-Location $Root
        try {
            $pollTimeoutSec = [Math]::Max(120, $A1TimeoutMinutes * 60)
            for ($pi = 0; $pi -lt $PollPasses; $pi++) {
                if ($pi -gt 0) {
                    Write-Log "STEP F - Poll: sleep ${PollIntervalSeconds}s before pass $($pi + 1)/$PollPasses"
                    Start-Sleep -Seconds $PollIntervalSeconds
                }
                Write-Host "[poll] Running actuals fetch pass $($pi + 1)/$PollPasses" -ForegroundColor Cyan
                Write-Log "STEP F - Poll: fetch_historical_actuals pass $($pi + 1)/$PollPasses"
                $pollProc = Start-Process -FilePath "py" `
                    -ArgumentList @("-3.14", "-X", "utf8", "-u", $fetchScriptPoll) `
                    -NoNewWindow -PassThru -WorkingDirectory $Root
                $pollDone = $pollProc.WaitForExit($pollTimeoutSec * 1000)
                if (-not $pollDone) {
                    Write-Warning "[poll] fetch_historical_actuals pass $($pi + 1) exceeded timeout (${pollTimeoutSec}s)"
                    Write-Log "STEP F - Poll pass $($pi + 1): WARN (timeout ${pollTimeoutSec}s)"
                    try {
                        Stop-Process -Id $pollProc.Id -Force -ErrorAction SilentlyContinue
                    }
                    catch {
                    }
                }
                else {
                    $pEx = $pollProc.ExitCode
                    if ($pEx -ne 0) {
                        Write-Warning "[poll] Actuals fetch pass $($pi + 1) exited $pEx"
                        Write-Log "STEP F - Poll pass $($pi + 1): WARN (exit $pEx)"
                    }
                    else {
                        Write-Log "STEP F - Poll pass $($pi + 1): OK"
                    }
                }
            }
        }
        catch {
            Write-Log "STEP F - Historical actuals poll: FAILED (exception: $($_.Exception.Message))"
            Write-Warning "STEP F poll exception: $($_.Exception.Message)"
        }
        finally {
            Pop-Location
        }
        Write-Log "STEP F - Historical actuals poll: complete"
    }
}
elseif ($PollHistoricalActuals -and $SkipFetch) {
    Write-Log "STEP F - Historical actuals poll: SKIPPED (-SkipFetch)"
}

# =============================================================================
# Monthly model retraining (after STEP E; continues on script failure)
# =============================================================================
if ($MonthlyRetrain) {
    Write-Host "=== Monthly Model Retraining ===" -ForegroundColor Cyan
    Write-Log "MONTHLY - Model retrain: START"
    Push-Location $Root
    try {
        $retrainScripts = @(
            @{ Name = "train_prop_model_nba"; Rel = "scripts\train_prop_model_nba.py" },
            @{ Name = "train_prop_model_cbb"; Rel = "scripts\train_prop_model_cbb.py" },
            @{ Name = "train_prop_model_soccer"; Rel = "scripts\train_prop_model_soccer.py" },
            @{ Name = "train_prop_model_nhl"; Rel = "scripts\train_prop_model_nhl.py" }
        )
        foreach ($rs in $retrainScripts) {
            Write-Log "MONTHLY - $($rs.Name): START"
            $sp = Join-Path $Root $rs.Rel
            try {
                & py -3.14 $sp
                if ($LASTEXITCODE -ne 0) {
                    Write-Warning "$($rs.Name) failed (exit $LASTEXITCODE) -- continuing; old model files remain valid"
                    Write-Log "MONTHLY - $($rs.Name): FAILED (py exit $LASTEXITCODE)"
                }
                else {
                    Write-Log "MONTHLY - $($rs.Name): OK"
                }
            }
            catch {
                Write-Warning "$($rs.Name) exception: $($_.Exception.Message)"
                Write-Log "MONTHLY - $($rs.Name): FAILED (exception: $($_.Exception.Message))"
            }
        }
        Write-Log "MONTHLY - build_player_consistency --rebuild --sources all: START"
        try {
            $bpc = Join-Path $Root "scripts\build_player_consistency.py"
            & py -3.14 $bpc --rebuild --sources all
            if ($LASTEXITCODE -ne 0) {
                Write-Warning "build_player_consistency failed (exit $LASTEXITCODE)"
                Write-Log "MONTHLY - build_player_consistency --rebuild: FAILED (py exit $LASTEXITCODE)"
            }
            else {
                Write-Log "MONTHLY - build_player_consistency --rebuild: OK"
            }
        }
        catch {
            Write-Log "MONTHLY - build_player_consistency --rebuild: FAILED (exception: $($_.Exception.Message))"
        }
    }
    finally {
        Pop-Location
    }
    Write-Host "Retraining complete" -ForegroundColor Green
    Write-Log "MONTHLY - Model retrain: complete"
}

# =============================================================================
# Late slate refresh -- a second full pipeline inside this same daily run.
# Judge it by when the job STARTED, not by the clock after the first pass.
# A 9 PM day-ahead starts at hour 21 and used to finish the first pass at ~22:04,
# which tripped "hour >= 10" and ran the pipeline again for about an hour.
# The 10:30 / 1 PM / 4:30 refresh tasks still catch props that post late.
# This block runs only when the daily itself started at or after 10 PM (hour >= 22).
# A morning run (start hour < 10) with an empty slate still does the pre-10 catchup below.
# =============================================================================
# Optional standalone (prefer Register_Daily_Task Refresh 1030AM):
# schtasks /Create /TN "PropORACLE_NBA_LateFetch" /TR "powershell.exe -ExecutionPolicy Bypass -NoProfile -File <REPO>\scripts\run_nba_late_fetch.ps1" /SC DAILY /ST 10:30 /F
# =============================================================================
$NowHour = $script:DailyStart.Hour
$refreshRunning = $false
try {
    $refreshRunning = @(Get-ScheduledTask -TaskName "*Refresh*" -ErrorAction Stop |
        Where-Object { $_.State -eq "Running" }).Count -gt 0
}
catch {
    $refreshRunning = $false
}
# Also honor a live refresh.lock (PID still running). Do NOT treat "hour >= 10" as
# refreshSoon -- that previously skipped inline late-fetch forever after 10:00 and
# left the day empty when a scheduled refresh hung or soft-skipped.
$refreshLockBlocks = $false
try {
    $dailyRefreshLock = Join-Path $Root "data\cache\refresh.lock"
    if (Test-Path -LiteralPath $dailyRefreshLock) {
        $lockLine = (Get-Content -LiteralPath $dailyRefreshLock -ErrorAction SilentlyContinue | Select-Object -First 1)
        $lockAgeMin = ((Get-Date) - (Get-Item -LiteralPath $dailyRefreshLock).LastWriteTime).TotalMinutes
        $lockPid = $null
        if ("$lockLine" -match 'PID\s+(\d+)') { $lockPid = [int]$Matches[1] }
        $lockPidAlive = $false
        if ($lockPid) {
            $lockPidAlive = $null -ne (Get-Process -Id $lockPid -ErrorAction SilentlyContinue)
        }
        if ($lockPidAlive -and $lockAgeMin -lt 90) {
            $refreshLockBlocks = $true
        }
        elseif (-not $lockPidAlive -or $lockAgeMin -ge 90) {
            Remove-Item -LiteralPath $dailyRefreshLock -Force -ErrorAction SilentlyContinue
            Write-Log "[NBA_LATE_FETCH] Cleared stale refresh.lock (alive=$lockPidAlive ageMin=$([int]$lockAgeMin))"
        }
    }
}
catch { }

# Today's slate still empty / all no_slate → do not defer to a scheduled refresh that may
# already have soft-skipped. Run inline late-fetch so tickets land.
$todaySlateNeedsCatchup = $false
try {
    $slateStatusPath = Join-Path $Root "outputs\$Today\pipeline_slate_status.json"
    $combinedTodayXlsx = Join-Path $Root "outputs\$Today\combined_slate_tickets_$Today.xlsx"
    if (-not (Test-Path -LiteralPath $combinedTodayXlsx)) {
        $todaySlateNeedsCatchup = $true
    }
    elseif (Test-Path -LiteralPath $slateStatusPath) {
        $ss = Get-Content -LiteralPath $slateStatusPath -Raw -ErrorAction Stop | ConvertFrom-Json
        $active = @("mlb", "soccer", "tennis", "golf")
        if (-not (Test-WnbaAllStarPause -SlateDate $Today)) { $active = @("mlb", "wnba", "soccer", "tennis", "golf") }
        $active = @($active | Where-Object { Test-SportOn $_ })
        $completeCount = 0
        foreach ($sk in $active) {
            if ($ss.sports -and "$($ss.sports.$sk)" -eq "complete") { $completeCount++ }
        }
        if ($completeCount -eq 0) { $todaySlateNeedsCatchup = $true }
        else {
            # Tennis-only complete must not skip WNBA/MLB/soccer catchup (5AM empty boards).
            foreach ($sk in $active) {
                $st = ""
                if ($ss.sports) { $st = "$($ss.sports.$sk)" }
                if ($st -notin @("complete", "off_season", "no_slate")) {
                    $todaySlateNeedsCatchup = $true
                    break
                }
            }
        }
    }
}
catch {
    $todaySlateNeedsCatchup = $true
}

if ($NowHour -ge 22) {
    # Only skip when a refresh is actually in flight. Never skip solely because hour>=10
    # (that old refreshSoon bug deferred forever to hung/soft-skipped scheduled tasks).
    if ($refreshRunning -or $refreshLockBlocks) {
        Write-Host "[LATE_FETCH] Skipping inline late-fetch -- refresh task will handle it" -ForegroundColor DarkGray
        if ($refreshRunning) {
            Write-Log "[NBA_LATE_FETCH] SKIP: inline late-fetch disabled (a refresh task is currently running)"
        }
        else {
            Write-Log "[NBA_LATE_FETCH] SKIP: inline late-fetch disabled (live refresh.lock)"
        }
        if ($todaySlateNeedsCatchup) {
            Write-Log "[NBA_LATE_FETCH] WARN: today's slate still incomplete while refresh is running -- will rely on refresh finish or next cadence"
        }
    }
    elseif ($script:PpCooldownActive) {
        Write-Host ("[LATE_FETCH] {0}" -f $ppCooldown.Message) -ForegroundColor Yellow
        Write-Log ("[NBA_LATE_FETCH] {0}" -f $ppCooldown.Message)
    }
    else {
        if ($todaySlateNeedsCatchup) {
            Write-Host "[LATE_FETCH] Today's slate still empty -- running catchup late-fetch" -ForegroundColor Yellow
            Write-Log "[NBA_LATE_FETCH] CATCHUP: slate incomplete; running inline late-fetch"
        }
        Write-Host "[LATE_FETCH] Re-fetching in-season sports (fail-fast HTTP, no off-season boards)..." -ForegroundColor Cyan
        Write-Log "[NBA_LATE_FETCH] StartHour=$NowHour >= 22: late slate refresh (in-season step1 20-page HTTP + pipeline -SkipFetch)"

    if (Test-SportOn "NBA" ($Today -ge $NBA_SEASON_RESUME)) {
    $NBADir = Join-Path $SportsRoot "NBA"
    $lateNbaOutDir = Join-Path $Root "outputs\$Today\nba"
    if (-not (Test-Path -LiteralPath $lateNbaOutDir)) {
        New-Item -ItemType Directory -Force -Path $lateNbaOutDir | Out-Null
    }
    if (-not (Get-Command Get-PpManualStep1Launch -ErrorAction SilentlyContinue)) {
        . (Join-Path $Root "scripts\pp_manual_step1.ps1")
    }
    $nbaLaunch = Get-PpManualStep1Launch -Board "NBA" -Date $Today -LeagueId "7" -OutputFolder "nba" -RepoRoot $Root
    $lateNbaArgs = if ($nbaLaunch) { @($nbaLaunch.Args) } else { @(
        "--league_id", "7",
        "--game_mode", "pickem",
        "--per_page", "250",
        "--max_pages", "20",
        "--retries", "2",
        "--replace",
        "--no-preseason",
        "--date", $Today,
        "--output", (Join-Path $Root "outputs\$Today\nba\step1_pp_props_today.csv")
    ) }
    Push-Location $NBADir
    try {
        & py -3.14 ".\scripts\step1_fetch_prizepicks_api.py" @lateNbaArgs
    }
    finally {
        Pop-Location
    }
    if ($LASTEXITCODE -ne 0) {
        Write-Warning "[NBA_LATE_FETCH] NBA step1 failed (exit $LASTEXITCODE) -- continuing other sports"
        Write-Log "[NBA_LATE_FETCH] WARN: NBA step1 exit $LASTEXITCODE"
    }
    }
    else {
        Write-Host "[LATE_FETCH] Skipping NBA fetch (off-season until $NBA_SEASON_RESUME)" -ForegroundColor DarkGray
        Write-Log "[NBA_LATE_FETCH] SKIP: NBA off-season until $NBA_SEASON_RESUME"
    }

    if (Test-SportOn "NHL" ($Today -ge $NHL_SEASON_RESUME)) {
    $NHLDir = Join-Path $SportsRoot "NHL"
    Push-Location $NHLDir
    try {
        $nhlLateOut = Join-Path $Root "outputs\$Today\nhl\step1_nhl_props.csv"
        $nhlLateDir = Split-Path $nhlLateOut -Parent
        if (-not (Test-Path -LiteralPath $nhlLateDir)) { New-Item -ItemType Directory -Force -Path $nhlLateDir | Out-Null }
        if (-not (Get-Command Get-PpManualStep1Launch -ErrorAction SilentlyContinue)) {
            . (Join-Path $Root "scripts\pp_manual_step1.ps1")
        }
        $nhlLaunch = Get-PpManualStep1Launch -Board "NHL" -Date $Today -LeagueId "8" -OutputFolder "nhl" -RepoRoot $Root -OutputPath $nhlLateOut
        $nhlLateArgs = if ($nhlLaunch) { @($nhlLaunch.Args) } else { @("--league_id", "8", "--date", $Today, "--output", $nhlLateOut, "--per-page", "250", "--max-pages", "20", "--api-retries", "2", "--fail-fast") }
        & py -3.14 ".\scripts\step1_fetch_prizepicks_nhl.py" @nhlLateArgs
    }
    finally {
        Pop-Location
    }
    if ($LASTEXITCODE -ne 0) {
        Write-Warning "[NBA_LATE_FETCH] NHL step1 failed (exit $LASTEXITCODE) -- continuing"
        Write-Log "[NBA_LATE_FETCH] WARN: NHL step1 exit $LASTEXITCODE"
    }
    }
    else {
        Write-Host "[LATE_FETCH] Skipping NHL fetch (off-season until $NHL_SEASON_RESUME)" -ForegroundColor DarkGray
        Write-Log "[NBA_LATE_FETCH] SKIP: NHL off-season until $NHL_SEASON_RESUME"
    }

    $SoccerDir = Join-Path $SportsRoot "Soccer"
    Push-Location $SoccerDir
    try {
        $soccerLateOut = Join-Path $Root "outputs\$Today\soccer\step1_soccer_props.csv"
        $soccerLateDir = Split-Path $soccerLateOut -Parent
        if (-not (Test-Path -LiteralPath $soccerLateDir)) { New-Item -ItemType Directory -Force -Path $soccerLateDir | Out-Null }
        if (-not (Get-Command Get-PpManualStep1Launch -ErrorAction SilentlyContinue)) {
            . (Join-Path $Root "scripts\pp_manual_step1.ps1")
        }
        $soccerLaunch = Get-PpManualStep1Launch -Board "SOCCER" -Date $Today -LeagueId "82" -OutputFolder "soccer" -RepoRoot $Root -OutputPath $soccerLateOut
        $soccerLateArgs = if ($soccerLaunch) { @($soccerLaunch.Args) } else { @("--league_id", "82", "--date", $Today, "--output", $soccerLateOut, "--include-tomorrow", "--max-retries", "2", "--fail-fast", "--no-world-cup") }
        & py -3.14 ".\scripts\step1_fetch_prizepicks_soccer.py" @soccerLateArgs
    }
    finally {
        Pop-Location
    }
    if ($LASTEXITCODE -ne 0) {
        Write-Warning "[NBA_LATE_FETCH] Soccer step1 failed (exit $LASTEXITCODE) -- continuing"
        Write-Log "[NBA_LATE_FETCH] WARN: Soccer step1 exit $LASTEXITCODE"
    }

    # Same calendar gate as run_nba_late_fetch.ps1 -- do not hit PP for off-season boards.
    $MmDdLate = $Today.Substring(5, 5)
    $WnbaMlbOffSeasonLate = (($MmDdLate -lt "03-15") -or ($MmDdLate -gt "11-05")) -and ("$($env:PROPORACLE_FORCE_ALL_SPORTS)" -ne "1")
    $MlbOffLate = -not (Test-SportOn "MLB" (-not $WnbaMlbOffSeasonLate))
    $WnbaOffLate = -not (Test-SportOn "WNBA" (-not $WnbaMlbOffSeasonLate))
    if ($MlbOffLate) {
        Write-Host "[LATE_FETCH] Skipping MLB fetch (off-season)" -ForegroundColor DarkGray
        Write-Log "[NBA_LATE_FETCH] SKIP: MLB off-season"
    }
    else {
    Write-Host "[MLB] Fetching MLB props (HTTP)..." -ForegroundColor Cyan
    $MLBDir = Join-Path $SportsRoot "MLB"
    $mlbLateOut = Join-Path $Root "outputs\$Today\mlb\step1_mlb_props.csv"
    $mlbLateDir = Split-Path $mlbLateOut -Parent
    if (-not (Test-Path $mlbLateDir)) { New-Item -ItemType Directory -Force -Path $mlbLateDir | Out-Null }
    $env:PROPORACLE_CURL_IMPERSONATE = "chrome131"
    if (-not (Get-Command Get-PpManualStep1Launch -ErrorAction SilentlyContinue)) {
        . (Join-Path $Root "scripts\pp_manual_step1.ps1")
    }
    $mlbLaunch = Get-PpManualStep1Launch -Board "MLB" -Date $Today -LeagueId "2" -OutputFolder "mlb" -RepoRoot $Root -OutputPath $mlbLateOut
    $mlbHttpArgs = if ($mlbLaunch) { @($mlbLaunch.Args) } else { @(
        "--date", "$Today",
        "--output", $mlbLateOut,
        "--per-page", "250",
        "--max-pages", "40",
        "--fail-fast",
        "--api-retries", "2",
        "--api-session-waves", "1",
        "--include-tomorrow"
    ) }
    Push-Location $MLBDir
    try {
        & py -3.14 -u ".\scripts\step1_fetch_prizepicks_mlb.py" @mlbHttpArgs
        if ($LASTEXITCODE -ne 0) {
            Write-Warning "[NBA_LATE_FETCH] MLB HTTP fetch failed (exit $LASTEXITCODE) -- Chrome stays closed"
            Write-Log "[NBA_LATE_FETCH] MLB HTTP miss -- staying on HTTP"
        }
    }
    finally {
        Pop-Location
    }
    if ($LASTEXITCODE -ne 0) {
        $mlbOut = $mlbLateOut
        if (-not (Test-Path $mlbOut)) { $mlbOut = Join-Path $MLBDir "step1_mlb_props.csv" }
        $mlbRows = Get-CsvDataRowCount -CsvPath $mlbOut
        if ($mlbRows -gt 0) {
            Write-Warning "[NBA_LATE_FETCH] MLB step1 failed (exit $LASTEXITCODE), but fallback rows are present ($mlbRows) - continuing"
            Write-Log "[NBA_LATE_FETCH] WARN: MLB step1 exit $LASTEXITCODE (fallback rows=$mlbRows)"
        }
        else {
            Write-Warning "[NBA_LATE_FETCH][HIGH] MLB step1 failed (exit $LASTEXITCODE) and no fallback rows are available; continuing other sports"
            Write-Log "[NBA_LATE_FETCH][HIGH] MLB step1 exit $LASTEXITCODE with no fallback rows"
        }
    }
    } # end MLB in-season

    $wnbaLatePs1 = Join-Path $Root "scripts\run_wnba_pipeline.ps1"
    if ($WnbaOffLate) {
        Write-Host "[LATE_FETCH] Skipping WNBA fetch (off-season)" -ForegroundColor DarkGray
        Write-Log "[NBA_LATE_FETCH] SKIP: WNBA off-season"
    }
    elseif ((Test-Path -LiteralPath $wnbaLatePs1) -and -not (Test-WnbaAllStarPause -SlateDate $Today)) {
        Write-Host "[LATE_FETCH] Fetching WNBA props..." -ForegroundColor Cyan
        & pwsh -NoProfile -File $wnbaLatePs1 -Date $Today -Step1Only
        if ($LASTEXITCODE -ne 0) {
            Write-Warning "[NBA_LATE_FETCH] WNBA step1 failed (exit $LASTEXITCODE) -- continuing"
            Write-Log "[NBA_LATE_FETCH] WARN: WNBA step1 exit $LASTEXITCODE"
        }
    }
    elseif (Test-WnbaAllStarPause -SlateDate $Today) {
        Write-Host "[LATE_FETCH] Skipping WNBA (All-Star pause until $WNBA_SEASON_RESUME)" -ForegroundColor DarkGray
        Write-Log "[NBA_LATE_FETCH] SKIP: WNBA All-Star pause until $WNBA_SEASON_RESUME"
    }

        $pipeScript = Join-Path $Root "run_pipeline.ps1"
        if (Test-Path $pipeScript) {
            # Midday/late fetch must not start embedded live CDP (Payout CDP task / -UpdateOnly only).
            & pwsh -NoProfile -File $pipeScript -Date $Today -TennisDate $TennisDate -SkipFetch -SkipLivePayoutCapture
            if ($LASTEXITCODE -eq 0) {
                Write-Log "[NBA_LATE_FETCH] OK (full pipeline -SkipFetch -SkipLivePayoutCapture)"
            }
            else {
                Write-Warning "[NBA_LATE_FETCH] pipeline exited $LASTEXITCODE"
                Write-Log "[NBA_LATE_FETCH] WARN: pipeline exit $LASTEXITCODE"
            }
        }
        else {
            Write-Warning "[NBA_LATE_FETCH] run_pipeline.ps1 missing at $pipeScript"
            Write-Log "[NBA_LATE_FETCH] WARN: run_pipeline.ps1 missing"
        }
    }
}
else {
    Write-Host "[NBA_LATE_FETCH] Pre-10 catch-up re-fetch is removed. Failed boards wait for the next window." -ForegroundColor DarkGray
    Write-Log "[NBA_LATE_FETCH] SKIP: pre-10 catch-up removed; next window retries failed boards"
}

# =============================================================================
# STEP G -- Mobile data push
# =============================================================================
Write-Log "STEP G - Mobile data push: START"
$pushMobileScript = Join-Path $Root "scripts\push_mobile_data.py"
if (Test-Path $pushMobileScript) {
    try {
        & py -3.14 $pushMobileScript
        if ($LASTEXITCODE -eq 0) {
            Write-Log "STEP G - Mobile data push: OK"
        }
        else {
            Write-Log "STEP G - Mobile data push: WARN (exit $LASTEXITCODE)"
        }
    }
    catch {
        Write-Log "STEP G - Mobile data push: WARN ($($_.Exception.Message))"
    }
}
else {
    Write-Log "STEP G - Mobile data push: SKIP (script missing)"
}

# When STEP E was skipped (-SkipPush) or had no main worktree, still gate local
# templates so refresh/manual runs cannot declare success with a partial board.
if (-not $script:ActiveSportsFreshChecked) {
    $assertFreshEnd = Join-Path $Root "scripts\Assert-ActiveSportsFresh.ps1"
    if (-not (Test-Path -LiteralPath $assertFreshEnd)) {
        $assertFreshEnd = Join-Path $PSScriptRoot "Assert-ActiveSportsFresh.ps1"
    }
    if (Test-Path -LiteralPath $assertFreshEnd) {
        $freshJsonEnd = Join-Path $Root "logs\LAST_ACTIVE_SPORTS_FRESH.json"
        Write-Log "STEP E-fresh - final assert (local templates): START"
        & pwsh -NoProfile -File $assertFreshEnd -RepoRoot $Root -Today $Today -JsonOut $freshJsonEnd
        if ($LASTEXITCODE -ne 0) {
            Write-Log "STEP E-fresh - final assert: FAILED (exit $LASTEXITCODE)"
            $script:ActiveSportsFreshFailed = $true
        }
        else {
            Write-Log "STEP E-fresh - final assert: OK"
        }
    }
}

$dur = (Get-Date) - $script:DailyStart
Write-Log "Daily run complete. Duration: $([int]$dur.TotalMinutes)m $([int]$dur.Seconds)s"
# One ntfy digest for this run's routine WARNs (utils/pipeline_alerts.py spools them).
try {
    $flushPy = Join-Path $Root "scripts\flush_pipeline_alerts.py"
    if (Test-Path -LiteralPath $flushPy) {
        $digestLabel = if ($env:PROPORACLE_RUN_LABEL) { $env:PROPORACLE_RUN_LABEL } else { "daily" }
        $digestOut = & py -3.14 -X utf8 $flushPy --label $digestLabel 2>&1 | Out-String
        Write-Log ("Alert digest: " + $digestOut.Trim())
    }
} catch { Write-Log "Alert digest: WARN $($_.Exception.Message)" }
if ($WeeklyAnalysis -and $script:WeeklyAnalysisReport) {
    Write-Log "Weekly grader analysis report: $($script:WeeklyAnalysisReport)"
    Write-Host "Weekly grader analysis report: $($script:WeeklyAnalysisReport)" -ForegroundColor Cyan
}
Write-Log "======== Daily run end ========"
Write-StaleScoreBoardStamp

if ($script:ActiveSportsFreshFailed) {
    Write-Host "ACTIVE SPORTS FRESHNESS GATE FAILED -- see logs\LAST_ACTIVE_SPORTS_FRESH.json" -ForegroundColor Red
    exit 2
}
if ($script:PipelineFailed -and -not $SkipPipeline) {
    exit 1
}
exit 0
