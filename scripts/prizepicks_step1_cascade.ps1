# PrizePicks step1 cascade: HTTP (chrome131) → CDP → Playwright.
# Dot-source from run_pipeline.ps1 / run_wnba_pipeline.ps1 / parallel jobs.
# Scheduled path: HTTP first for every league, then one CDP batch for HTTP misses.
# Never open Chrome just because port 9222 is listening.

$script:PrizePicksCascadeDir = $PSScriptRoot

# PP fetch slot: single-thread step1 across parallel sport jobs; release before Steps 4-8.
$script:PpFetchStaggerPs1 = Join-Path $PSScriptRoot "pp_fetch_stagger.ps1"
if ((Test-Path -LiteralPath $script:PpFetchStaggerPs1) -and -not (Get-Command Enter-PropOraclePpFetchSlot -ErrorAction SilentlyContinue)) {
    . $script:PpFetchStaggerPs1
}
$script:PpManualStep1Ps1 = Join-Path $PSScriptRoot "pp_manual_step1.ps1"
if ((Test-Path -LiteralPath $script:PpManualStep1Ps1) -and -not (Get-Command Get-PpManualStep1Args -ErrorAction SilentlyContinue)) {
    . $script:PpManualStep1Ps1
}

function Add-PropOracleStepTiming {
    param(
        [string]$Label,
        [string]$Script,
        [double]$Seconds,
        [int]$ExitCode
    )
    # Write the log in PowerShell. A Python subprocess inside Start-Job was failing
    # with the error hidden, so the timing file stayed empty.
    $repo = if ("$($env:PROPORACLE_REPO)".Trim()) { "$env:PROPORACLE_REPO" } else { Split-Path -Parent $PSScriptRoot }
    $path = Join-Path $repo "data\cache\step_timings.jsonl"
    $dir = Split-Path -Parent $path
    if (-not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }
    $rec = [ordered]@{
        ts        = (Get-Date).ToString("yyyy-MM-ddTHH:mm:ss")
        run_id    = "$($env:PROPORACLE_RUN_ID)"
        label     = "$Label"
        script    = "$Script"
        seconds   = [math]::Round($Seconds, 2)
        exit_code = [int]$ExitCode
    }
    ($rec | ConvertTo-Json -Compress) + "`n" | Add-Content -LiteralPath $path -Encoding utf8
}

function ConvertTo-PyArgArray {
    param([string]$Arguments = "")
    if (-not $Arguments -or -not "$Arguments".Trim()) { return [string[]]@() }
    $tokens = [System.Collections.Generic.List[string]]::new()
    $re = [regex] '"([^"]*)"|(\S+)'
    foreach ($m in $re.Matches($Arguments.Trim())) {
        if ($m.Groups[1].Success) { $tokens.Add($m.Groups[1].Value) }
        else { $tokens.Add($m.Groups[2].Value) }
    }
    return [string[]]$tokens.ToArray()
}

function Invoke-PyFile {
    param(
        [Parameter(Mandatory)][string]$Script,
        [string]$Arguments = "",
        [string[]]$ArgList = @()
    )
    $argArray = if ($ArgList -and $ArgList.Count -gt 0) { @($ArgList) } else { @(ConvertTo-PyArgArray $Arguments) }
    if ($argArray.Count -gt 0) {
        return & py -3.14 $Script @argArray 2>&1
    }
    return & py -3.14 $Script 2>&1
}

function Test-Step1NoSlate {
    param(
        [string]$CsvPath,
        [string]$TargetDate = "",
        [switch]$SkipDateMatch,
        [int]$DateWindowDays = 1
    )
    $h = Get-PrizePicksStep1Health -CsvPath $CsvPath -TargetDate $TargetDate -SkipDateMatch:$SkipDateMatch -DateWindowDays $DateWindowDays
    return ($h.reason -in @("missing_file", "empty_file", "read_error", "date_mismatch"))
}

function Set-PrizePicksFetchAbort {
    <#
      Mark this process so remaining sports skip all PrizePicks / Chrome traffic.
    #>
    param([string]$Reason = "")
    $env:PROPORACLE_PP_FETCH_ABORT = "1"
    if ("$Reason".Trim()) {
        Write-Host "[PP-ABORT] $Reason -- no more PrizePicks pulls this run" -ForegroundColor Yellow
    }
}

function Test-PrizePicksFetchBlockedNow {
    <#
      True when DataDome cooldown stamp is live OR this run already hit a 403.
      Callers must skip further PrizePicks pulls (do not keep hammering).
    #>
    if ("$($env:PROPORACLE_PP_FETCH_ABORT)".Trim() -eq "1") { return $true }
    $repo = if ("$($env:PROPORACLE_REPO)".Trim()) { "$($env:PROPORACLE_REPO)".Trim() } else { Split-Path -Parent $PSScriptRoot }
    $stamp = Join-Path $repo "data\cache\pp_datadome_cooldown.stamp"
    if (-not (Test-Path -LiteralPath $stamp)) { return $false }
    try {
        $raw = (Get-Content -LiteralPath $stamp -Raw).Trim()
        $until = 0.0
        if (-not [double]::TryParse($raw, [ref]$until)) { return $false }
        return ($until -gt [DateTimeOffset]::UtcNow.ToUnixTimeSeconds())
    } catch {
        return $false
    }
}

function Get-PrizePicksLeagueCountState {
    <#
      Fresh shared /leagues cache lookup for one league id.
      Returns: has_props | empty | unknown (missing/stale/unreadable/not listed).
    #>
    param([Parameter(Mandatory)][string]$LeagueId)
    $lid = "$LeagueId".Trim()
    if (-not $lid) { return "unknown" }
    $repo = if ("$($env:PROPORACLE_REPO)".Trim()) { "$($env:PROPORACLE_REPO)".Trim() } else { Split-Path -Parent $PSScriptRoot }
    $path = Join-Path $repo "data\cache\pp_league_counts.json"
    if (-not (Test-Path -LiteralPath $path)) { return "unknown" }
    try {
        $payload = Get-Content -LiteralPath $path -Raw -Encoding utf8 | ConvertFrom-Json
        $saved = [double]($payload.saved_at)
        if (([DateTimeOffset]::UtcNow.ToUnixTimeSeconds() - $saved) -gt 7200) { return "unknown" }
        $counts = $payload.counts
        if ($null -eq $counts) { return "unknown" }
        $prop = $counts.PSObject.Properties[$lid]
        if ($null -eq $prop) { return "unknown" }
        if ([int]$prop.Value -le 0) { return "empty" }
        return "has_props"
    } catch {
        return "unknown"
    }
}

function Test-PrizePicksLeagueEmptyNow {
    <#
      True when this window's shared /leagues cache reports projections_count=0
      for the league. Missing/stale cache → $false (fail open, still fetch).
      Period boards should also call Test-PrizePicksPeriodLeagueFetchAllowed.
    #>
    param([Parameter(Mandatory)][string]$LeagueId)
    return ((Get-PrizePicksLeagueCountState -LeagueId $LeagueId) -eq "empty")
}

function Test-PrizePicksPeriodLeagueFetchAllowed {
    <#
      Period boards (NBA1H/1Q, CFB1H, …): fail closed when /leagues is missing or
      stale. Only fetch when the fresh cache shows projections_count > 0.
      Returns $true to allow the PP fetch; $false to skip.
    #>
    param(
        [Parameter(Mandatory)][string]$LeagueId,
        [string]$SportTag = ""
    )
    $state = Get-PrizePicksLeagueCountState -LeagueId $LeagueId
    if ($state -eq "has_props") { return $true }
    $tag = if ("$SportTag".Trim()) { "$SportTag" } else { "period" }
    if ($state -eq "empty") {
        Write-Host ("[PP-LEAGUES] SKIP {0} -- fresh /leagues count=0 (league_id={1})" -f $tag, $LeagueId) -ForegroundColor DarkGray
    } else {
        Write-Host ("[PP-LEAGUES] SKIP {0} -- no fresh /leagues count (league_id={1}, state={2}; fail-closed for period boards)" -f $tag, $LeagueId, $state) -ForegroundColor Yellow
    }
    return $false
}

function Get-PrizePicksLeagueIdFromArgs {
    param([string[]]$Args)
    if (-not $Args) { return "" }
    for ($i = 0; $i -lt $Args.Count; $i++) {
        if ("$($Args[$i])" -eq "--league_id" -and ($i + 1) -lt $Args.Count) {
            return "$($Args[$i + 1])".Trim()
        }
        if ("$($Args[$i])" -match '^--league_id=(.+)$') {
            return "$($Matches[1])".Trim()
        }
    }
    return ""
}

function Complete-PrizePicksFetchTurnIfIdle {
    param([string]$SportLabel)
    if (Get-Command Complete-PropOraclePpFetchTurn -ErrorAction SilentlyContinue) {
        Complete-PropOraclePpFetchTurn -Sport $SportLabel
    }
}

function Get-PrizePicksStep1TimeoutSec {
    param(
        [string]$SportLabel,
        [string]$Mode
    )
    $nba = "$SportLabel".Trim().ToUpperInvariant() -in @("NBA", "NBA1H", "NBA1Q")
    $raw = "$($env:PROPORACLE_NBA_STEP1_TIMEOUT_SEC)".Trim()
    if ($nba -and $raw -match '^\d+$') { return [Math]::Max(60, [int]$raw) }
    if ($nba) { return 600 }
    $nfl = "$SportLabel".Trim().ToUpperInvariant() -in @("NFL", "NFL1H", "NFL1Q")
    if ($nfl -and "$Mode" -eq "http") { return 360 }
    if ("$Mode" -eq "http") { return 240 }
    return 180
}

function ConvertTo-PrizePicksProcessArgs {
    param([string[]]$Tokens)
    $parts = New-Object System.Collections.Generic.List[string]
    foreach ($tok in @($Tokens)) {
        $t = "$tok"
        if ($t -match '[\s"]') {
            [void]$parts.Add(('"' + ($t -replace '"', '\"') + '"'))
        } else {
            [void]$parts.Add($t)
        }
    }
    return ($parts -join " ")
}

function Invoke-PrizePicksStep1Timed {
    <#
      Hard wall around one step1 process. Day-ahead cascade used to call py
      with no timeout, so a CDP hang could hold the daily lock for hours.
    #>
    param(
        [Parameter(Mandatory)][string]$ScriptRel,
        [string[]]$ArgList = @(),
        [int]$TimeoutSec = 600
    )
    $tokens = @("-3.14", "-u", $ScriptRel) + @($ArgList)
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = "py"
    $psi.Arguments = ConvertTo-PrizePicksProcessArgs -Tokens $tokens
    $psi.WorkingDirectory = (Get-Location).Path
    $psi.UseShellExecute = $false
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    $psi.CreateNoWindow = $true
    $proc = New-Object System.Diagnostics.Process
    $proc.StartInfo = $psi
    [void]$proc.Start()
    $outTask = $proc.StandardOutput.ReadToEndAsync()
    $errTask = $proc.StandardError.ReadToEndAsync()
    $finished = $proc.WaitForExit([Math]::Max(5, $TimeoutSec) * 1000)
    if (-not $finished) {
        try { & taskkill.exe /PID $proc.Id /T /F | Out-Null } catch { }
        try { $proc.Kill() } catch { }
        try { [void]$proc.WaitForExit(5000) } catch { }
        $script:PrizePicksLastStep1Exit = 124
        $stdout = ""
        $stderr = ""
        try { $stdout = [string]$outTask.Result } catch { }
        try { $stderr = [string]$errTask.Result } catch { }
        $lines = @()
        if ($stdout) { $lines += @($stdout -split "`r?`n") }
        if ($stderr) { $lines += @($stderr -split "`r?`n") }
        $lines += "TIMEOUT after ${TimeoutSec}s -- killed hung step1 process tree"
        return @($lines | Where-Object { $_ -ne $null })
    }
    $stdout = ""
    $stderr = ""
    try { $stdout = [string]$outTask.Result } catch { }
    try { $stderr = [string]$errTask.Result } catch { }
    $script:PrizePicksLastStep1Exit = [int]$proc.ExitCode
    $lines = @()
    if ($stdout) { $lines += @($stdout -split "`r?`n") }
    if ($stderr) { $lines += @($stderr -split "`r?`n") }
    return @($lines | Where-Object { $_ -ne $null -and "$_".Length -ge 0 })
}

function Test-PrizePicksHttpOtherDateOnly {
    <#
      True when HTTP succeeded and the board only had rows for other dates.
      That is "not posted yet" for a day-ahead slate, not a fetch failure.
    #>
    param(
        $Output,
        [string]$PipelineDate,
        $Health
    )
    $text = ($Output | Out-String)
    if ($text -match '403|Forbidden|DataDome|HTTP_403') { return $false }
    $reason = ""
    if ($null -ne $Health) { $reason = "$($Health.reason)" }
    if ($reason -eq "date_mismatch") { return $true }
    $fetched = 0
    if ($text -match 'fetched=(\d+)\s+rows') { $fetched = [int]$Matches[1] }
    elseif ($text -match 'Fetched\s+(\d+)\s+props') { $fetched = [int]$Matches[1] }
    $survived0 = [bool]($text -match 'survived=0')
    $otherDates = $false
    if ($text -match 'board game_dates \(unfiltered\)=\[([^\]]*)\]') {
        $dates = @([regex]::Matches($Matches[1], '\d{4}-\d{2}-\d{2}') | ForEach-Object { $_.Value })
        if ($dates.Count -gt 0 -and $PipelineDate -and ($dates -notcontains $PipelineDate.Substring(0, [Math]::Min(10, $PipelineDate.Length)))) {
            $otherDates = $true
        }
    }
    if ($fetched -gt 0 -and ($survived0 -or $otherDates) -and $reason -in @("empty_file", "date_mismatch", "missing_file", "")) {
        return $true
    }
    if ($otherDates -and $reason -in @("empty_file", "date_mismatch", "missing_file")) { return $true }
    return $false
}

function Write-Step1FetchStatus {
    param(
        [Parameter(Mandatory)][string]$OutputPath,
        [Parameter(Mandatory)][ValidateSet("ok", "no_slate", "not_posted_yet", "failed")][string]$Status,
        [string]$SportLabel = "",
        [string]$Reason = "",
        [string]$PipelineDate = "",
        [bool]$Blocked = $false
    )
    $dir = Split-Path -Parent $OutputPath
    if (-not $dir) { $dir = "." }
    if (-not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
    }
    $path = Join-Path $dir "step1_fetch_status.json"
    $rec = [ordered]@{
        status        = $Status
        sport         = "$SportLabel"
        reason        = "$Reason"
        pipeline_date = "$PipelineDate"
        blocked       = [bool]$Blocked
        output        = "$OutputPath"
        at            = (Get-Date).ToString("yyyy-MM-ddTHH:mm:ss")
    }
    ($rec | ConvertTo-Json -Compress) | Set-Content -LiteralPath $path -Encoding utf8
    # First blocked sport stops the rest of this run's PrizePicks pulls.
    if ($Blocked) {
        Set-PrizePicksFetchAbort -Reason ("step1_blocked:{0}:{1}" -f $SportLabel, $Reason)
    }
}

function Read-Step1FetchStatus {
    param([string]$OutputPathOrDir)
    $dir = $OutputPathOrDir
    if ($OutputPathOrDir -and ($OutputPathOrDir.ToLower().EndsWith(".csv") -or $OutputPathOrDir.ToLower().EndsWith(".json"))) {
        $dir = Split-Path -Parent $OutputPathOrDir
    }
    if (-not $dir) { return $null }
    $path = Join-Path $dir "step1_fetch_status.json"
    if (-not (Test-Path -LiteralPath $path)) { return $null }
    try {
        return (Get-Content -LiteralPath $path -Raw -Encoding utf8 | ConvertFrom-Json)
    } catch {
        return $null
    }
}

function Resolve-SportSlateStatus {
    <#
      Prefer step1_fetch_status.json so a failed/blocked fetch is never labeled no_slate.
      Legacy fallback: empty/missing step1 => no_slate only when StatusHint says so.
    #>
    param(
        [string]$Step1Csv,
        [string]$SuccessFlag,   # complete|failed|no_slate candidate from caller
        [switch]$OffSeason
    )
    if ($OffSeason) { return "off_season" }
    $st = Read-Step1FetchStatus -OutputPathOrDir $Step1Csv
    if ($null -ne $st -and "$($st.status)".Trim()) {
        $s = "$($st.status)".Trim().ToLower()
        if ($s -eq "failed") { return "failed" }
        if ($s -eq "no_slate" -or $s -eq "not_posted_yet") { return "no_slate" }
        if ($s -eq "ok") {
            if ($SuccessFlag -eq "complete") { return "complete" }
            # Fetch wrote rows but later steps failed
            if ($SuccessFlag -eq "failed") { return "failed" }
            return "complete"
        }
    }
    return $SuccessFlag
}

function Invoke-PyStepJob {
    param(
        [Parameter(Mandatory)][string]$Tag,
        [Parameter(Mandatory)][string]$Label,
        [Parameter(Mandatory)][string]$Dir,
        [Parameter(Mandatory)][string]$Script,
        [string]$Arguments = "",
        [string[]]$ArgList = @()
    )
    Write-Output "[$Tag] --> $Label"
    Push-Location $Dir
    try {
        $argArray = if ($ArgList -and $ArgList.Count -gt 0) {
            @($ArgList | Where-Object { $_ -ne $null -and "$_" -ne "" })
        } else {
            @(ConvertTo-PyArgArray $Arguments)
        }
        Write-Output "        CMD: py -3.14 $Script $($argArray -join ' ')"
        if ($argArray.Count -gt 0) {
            $output = & py -3.14 $Script @argArray 2>&1
        } else {
            $output = & py -3.14 $Script 2>&1
        }
        $exit = $LASTEXITCODE
        foreach ($line in $output) { Write-Output "        $line" }
        if ($exit -ne 0) { Write-Output "[$Tag] FAILED: $Label (exit $exit)"; return $false }
        Write-Output "[$Tag] OK: $Label"; return $true
    } catch {
        Write-Output "[$Tag] EXCEPTION: $_"; return $false
    } finally { Pop-Location }
}

function Invoke-PyStep7b {
    param(
        [Parameter(Mandatory)][string]$SportLabel,
        [Parameter(Mandatory)][string]$RepoRoot,
        [string]$Step7Xlsx = "",
        [string]$PipelineDate = ""
    )
    Push-Location $RepoRoot
    try {
        $p = Join-Path $RepoRoot "scripts\step7b_edge_score.py"
        if (-not (Test-Path -LiteralPath $p)) {
            Write-Output "  [$SportLabel] step7b: WARN (missing step7b_edge_score.py)"
        } else {
            $argList = @("--sport", $SportLabel, "--repo-root", $RepoRoot)
            if ($Step7Xlsx) { $argList += @("--step7-xlsx", $Step7Xlsx) }
            if ($PipelineDate) { $argList += @("--pipeline-date", $PipelineDate) }
            Write-Output "  --> step7b ($SportLabel)"
            Write-Output "        CMD: py -3.14 $p $($argList -join ' ')"
            $output = & py -3.14 $p @argList 2>&1
            $exit = $LASTEXITCODE
            foreach ($line in $output) { Write-Output "        $line" }
            if ($exit -ne 0) {
                Write-Output "  [$SportLabel] step7b: WARN (exit $exit)"
            } else {
                Write-Output "  [$SportLabel] step7b: OK"
            }
        }
    } catch {
        Write-Output "  [$SportLabel] step7b: WARN ($($_.Exception.Message))"
    } finally { Pop-Location }
    if ($Step7Xlsx -and -not (Test-Path -LiteralPath $Step7Xlsx)) {
        Write-Output "  FAILED: [$SportLabel] step7 xlsx missing after step7b: $Step7Xlsx"
        return $false
    }
    return $true
}

function Get-PrizePicksCdpUrl {
    foreach ($v in @($env:PROPORACLE_PP_CDP, $env:PRIZEPICKS_CDP, $env:PROPORACLE_MLB_CDP_URL)) {
        if ($v -and "$v".Trim()) { return "$v".Trim() }
    }
    return "http://127.0.0.1:9222"
}

function Test-PrizePicksCdpHttp {
    param([string]$CdpUrl = "")
    if (-not $CdpUrl) { $CdpUrl = Get-PrizePicksCdpUrl }
    try {
        $probe = Invoke-RestMethod -Uri "$($CdpUrl.TrimEnd('/'))/json/version" -TimeoutSec 2 -ErrorAction Stop
        return [bool]$probe
    } catch {
        return $false
    }
}

function Test-PrizePicksCdpAttach {
    param([string]$CdpUrl = "", [int]$TimeoutMs = 8000)
    if (-not $CdpUrl) { $CdpUrl = Get-PrizePicksCdpUrl }
    $repo = Split-Path $script:PrizePicksCascadeDir -Parent
    if (-not (Test-Path -LiteralPath (Join-Path $repo "utils\prizepicks_cdp.py"))) {
        return (Test-PrizePicksCdpHttp -CdpUrl $CdpUrl)
    }
    try {
        Push-Location $repo
        & py -3.14 -c "import sys; from utils.prizepicks_cdp import probe_cdp_attach; sys.exit(0 if probe_cdp_attach(sys.argv[1], timeout_ms=int(sys.argv[2])) else 1)" $CdpUrl $TimeoutMs 2>$null | Out-Null
        return ($LASTEXITCODE -eq 0)
    } catch {
        return $false
    } finally {
        Pop-Location
    }
}

function Repair-WedgedPrizePicksCdp {
    param([string]$CdpUrl = "")
    if (-not $CdpUrl) { $CdpUrl = Get-PrizePicksCdpUrl }
    $repo = Split-Path $script:PrizePicksCascadeDir -Parent
    $launch = Join-Path $repo "scripts\launch_prizepicks_chrome_cdp.ps1"
    if (-not (Test-Path -LiteralPath $launch)) { return $false }
    $mutex = $null
    try {
        $mutex = [System.Threading.Mutex]::new($false, "Global\PropOracleCdpRepair")
        $null = $mutex.WaitOne(120000)
    } catch { }
    try {
        $stamp = Join-Path $repo "logs\cdp_repair.stamp"
        if (Test-Path -LiteralPath $stamp) {
            $age = (Get-Date) - (Get-Item -LiteralPath $stamp).LastWriteTime
            if ($age.TotalMinutes -lt 5 -and (Test-PrizePicksCdpAttach -CdpUrl $CdpUrl -TimeoutMs 8000)) {
                return $true
            }
        }
        Write-PP-Safe "CDP HTTP is up but Playwright cannot attach -- restarting PrizePicks debug Chrome"
        Get-CimInstance Win32_Process -Filter "Name='chrome.exe'" -ErrorAction SilentlyContinue |
            Where-Object { $_.CommandLine -match 'remote-debugging-port=9222|\.pp_browser_profile|chrome_debug' } |
            ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
        Start-Sleep -Seconds 2
        & pwsh -NoProfile -File $launch -OpenBoard -LeagueId 2 | Out-Null
        Start-Sleep -Seconds 6
        $logDir = Join-Path $repo "logs"
        if (-not (Test-Path -LiteralPath $logDir)) { New-Item -ItemType Directory -Force -Path $logDir | Out-Null }
        Get-Date -Format o | Set-Content -LiteralPath $stamp -Encoding ascii
        return (Test-PrizePicksCdpAttach -CdpUrl $CdpUrl -TimeoutMs 20000)
    } catch {
        return $false
    } finally {
        if ($mutex) { try { $mutex.ReleaseMutex() } catch { }; try { $mutex.Dispose() } catch { } }
    }
}

function Write-PP-Safe {
    param([string]$Msg)
    if (Get-Command Write-Host -ErrorAction SilentlyContinue) {
        Write-Host "      [CDP] $Msg" -ForegroundColor Yellow
    } else {
        Write-Output "      [CDP] $Msg"
    }
}

function Test-PrizePicksCdpReachable {
    param([string]$CdpUrl = "")
    if (-not $CdpUrl) { $CdpUrl = Get-PrizePicksCdpUrl }
    if (-not (Test-PrizePicksCdpHttp -CdpUrl $CdpUrl)) {
        $script:PrizePicksCdpWedged = $false
        return $false
    }
    if (Test-PrizePicksCdpAttach -CdpUrl $CdpUrl) {
        $script:PrizePicksCdpWedged = $false
        return $true
    }
    $repaired = Repair-WedgedPrizePicksCdp -CdpUrl $CdpUrl
    if ($repaired) {
        $script:PrizePicksCdpWedged = $false
        return $true
    }
    $script:PrizePicksCdpWedged = $true
    Write-PP-Safe "still wedged after Chrome restart -- HTTP only (skip Playwright)"
    return $false
}

function Get-PrizePicksStep1Health {
    param(
        [string]$CsvPath,
        [string]$TargetDate,
        [switch]$SkipDateMatch,
        [int]$DateWindowDays = 1
    )
    if (-not (Test-Path -LiteralPath $CsvPath)) { return @{ ok = $false; rows = 0; reason = "missing_file" } }
    try {
        $rows = Import-Csv -LiteralPath $CsvPath
    } catch {
        return @{ ok = $false; rows = 0; reason = "read_error" }
    }
    if (-not $rows -or $rows.Count -eq 0) { return @{ ok = $false; rows = 0; reason = "empty_file" } }
    if ($SkipDateMatch -or -not $TargetDate) {
        return @{ ok = $true; rows = $rows.Count; reason = "ok" }
    }
    $names = @($rows[0].PSObject.Properties.Name)
    $match = @()
    $windowStart = $TargetDate
    $windowEnd = $TargetDate
    try {
        $td = [datetime]::ParseExact($TargetDate, 'yyyy-MM-dd', [System.Globalization.CultureInfo]::InvariantCulture)
        $span = [Math]::Max(1, $DateWindowDays)
        $windowEnd = $td.AddDays($span).ToString('yyyy-MM-dd')
    } catch { }
    function Test-YmdInWindow([string]$Ymd) {
        if (-not $Ymd -or $Ymd.Length -lt 10) { return $false }
        $d = $Ymd.Substring(0, 10)
        return ($d -ge $windowStart -and $d -le $windowEnd)
    }
    if ($rows[0].PSObject.Properties.Name -contains "game_date") {
        $match = $rows | Where-Object { Test-YmdInWindow ("$($_.game_date)").Trim() }
    } elseif ($rows[0].PSObject.Properties.Name -contains "start_time") {
        $match = $rows | Where-Object {
            $okDate = Test-YmdInWindow "$($_.start_time)"
            $lg = if ($names -contains "league") { ("$($_.league)").Trim().ToUpper() } else { "" }
            $lid = if ($names -contains "league_id") { ("$($_.league_id)").Trim() } else { "" }
            $okDate -or ($lg -in @("NFLSZN", "SOCCERSZN")) -or ($lid -eq "163")
        }
    } elseif ($rows[0].PSObject.Properties.Name -contains "game_start") {
        $match = $rows | Where-Object { Test-YmdInWindow "$($_.game_start)" }
    } else {
        return @{ ok = $true; rows = $rows.Count; reason = "ok_no_date_col" }
    }
    $reason = if ($match.Count -gt 0) { "ok" } else { "date_mismatch" }
    return @{ ok = ($match.Count -gt 0); rows = $rows.Count; reason = $reason }
}

function Test-PrizePicksDeferCdp {
    return ("$($env:PROPORACLE_PP_DEFER_CDP)".Trim().ToLowerInvariant() -in @("1", "true", "yes", "on"))
}

function Get-PrizePicksRepoRoot {
    if ("$($env:PROPORACLE_REPO)".Trim()) { return "$($env:PROPORACLE_REPO)".Trim() }
    return (Split-Path -Parent $PSScriptRoot)
}

function Get-PrizePicksDeferredCdpQueuePath {
    return (Join-Path (Get-PrizePicksRepoRoot) "data\cache\pp_deferred_cdp_queue.jsonl")
}

function Clear-PrizePicksDeferredCdpQueue {
    $path = Get-PrizePicksDeferredCdpQueuePath
    if (Test-Path -LiteralPath $path) {
        Remove-Item -LiteralPath $path -Force -ErrorAction SilentlyContinue
    }
}

function Add-PrizePicksDeferredCdp {
    param(
        [Parameter(Mandatory)][string]$Kind,
        [Parameter(Mandatory)][string]$SportLabel,
        [string]$WorkDir = "",
        [string]$ScriptRel = "",
        [string]$OutputPath = "",
        [string]$PipelineDate = "",
        [string[]]$HttpArgs = @(),
        [string[]]$CdpExtraArgs = @(),
        [string[]]$PlaywrightExtraArgs = @(),
        [switch]$SkipDateHealth,
        [string]$FailFastFlag = "--fail-fast",
        [int]$TimeoutSec = 180,
        [string]$CdpUrl = ""
    )
    $path = Get-PrizePicksDeferredCdpQueuePath
    $dir = Split-Path -Parent $path
    if (-not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
    }
    $rec = [ordered]@{
        kind                 = "$Kind"
        sport                = "$SportLabel"
        work_dir             = "$WorkDir"
        script_rel           = "$ScriptRel"
        output               = "$OutputPath"
        pipeline_date        = "$PipelineDate"
        http_args            = @($HttpArgs)
        cdp_extra            = @($CdpExtraArgs)
        playwright_extra     = @($PlaywrightExtraArgs)
        skip_date_health     = [bool]$SkipDateHealth
        fail_fast            = "$FailFastFlag"
        timeout_sec          = [int]$TimeoutSec
        cdp_url              = "$CdpUrl"
        queued_at            = (Get-Date).ToString("yyyy-MM-ddTHH:mm:ss")
    }
    $line = ($rec | ConvertTo-Json -Compress -Depth 6)
    $mutex = $null
    try {
        $mutex = [System.Threading.Mutex]::new($false, "Global\PropOraclePpDeferCdpQueue")
        [void]$mutex.WaitOne(30000)
        Add-Content -LiteralPath $path -Value $line -Encoding utf8
    } finally {
        if ($mutex) { try { [void]$mutex.ReleaseMutex() } catch { }; try { $mutex.Dispose() } catch { } }
    }
}

function Read-PrizePicksDeferredCdpQueue {
    $path = Get-PrizePicksDeferredCdpQueuePath
    if (-not (Test-Path -LiteralPath $path)) { return @() }
    $out = New-Object System.Collections.Generic.List[object]
    foreach ($line in @(Get-Content -LiteralPath $path -Encoding utf8)) {
        if (-not "$line".Trim()) { continue }
        try { [void]$out.Add(($line | ConvertFrom-Json)) } catch { }
    }
    return @($out.ToArray())
}

function Start-PrizePicksChromeForDeferredCdp {
    param([string]$CdpUrl = "")
    if (-not $CdpUrl) { $CdpUrl = Get-PrizePicksCdpUrl }
    if (Test-PrizePicksCdpHttp -CdpUrl $CdpUrl) { return $true }
    $launch = Join-Path (Get-PrizePicksRepoRoot) "scripts\launch_prizepicks_chrome_cdp.ps1"
    if (-not (Test-Path -LiteralPath $launch)) { return $false }
    Write-Host "[PP-CDP] HTTP pass done -- launching Chrome for sports that still failed" -ForegroundColor Cyan
    & pwsh -NoProfile -File $launch -OpenBoard -LeagueId 9 | Out-Null
    Start-Sleep -Seconds 6
    return (Test-PrizePicksCdpHttp -CdpUrl $CdpUrl)
}

function Invoke-PrizePicksDeferredCdpBatch {
    <#
      After every league has tried HTTP, CDP only the sports that still failed.
      Stop the batch on the first 403 / cooldown.
    #>
    param([string]$CdpUrl = "")
    if (-not $CdpUrl) { $CdpUrl = Get-PrizePicksCdpUrl }
    $queue = @(Read-PrizePicksDeferredCdpQueue)
    if ($queue.Count -eq 0) {
        Write-Host "[PP-CDP] No HTTP failures queued -- Chrome not opened" -ForegroundColor DarkGray
        return @()
    }
    if (Test-PrizePicksFetchBlockedNow) {
        Write-Host "[PP-CDP] SKIP deferred CDP -- cooldown/403 abort active" -ForegroundColor Yellow
        return @()
    }
    $prevDefer = "$($env:PROPORACLE_PP_DEFER_CDP)"
    $env:PROPORACLE_PP_DEFER_CDP = ""
    $filled = New-Object System.Collections.Generic.List[string]
    try {
        [void](Start-PrizePicksChromeForDeferredCdp -CdpUrl $CdpUrl)
        foreach ($item in $queue) {
            if (Test-PrizePicksFetchBlockedNow) {
                Write-Host "[PP-CDP] STOP deferred CDP -- cooldown/403 abort" -ForegroundColor Yellow
                break
            }
            $sport = "$($item.sport)"
            $kind = "$($item.kind)"
            Write-Host "[PP-CDP] $sport -- HTTP failed earlier; CDP now" -ForegroundColor Yellow
            if ($kind -eq "cascade") {
                $httpArgs = @()
                if ($null -ne $item.http_args) { $httpArgs = @($item.http_args) }
                $cdpExtra = @()
                if ($null -ne $item.cdp_extra) { $cdpExtra = @($item.cdp_extra) }
                $pwExtra = @()
                if ($null -ne $item.playwright_extra) { $pwExtra = @($item.playwright_extra) }
                $ok = Invoke-PrizePicksStep1Cascade -CdpOnly -SportLabel $sport `
                    -WorkDir "$($item.work_dir)" -ScriptRel "$($item.script_rel)" `
                    -OutputPath "$($item.output)" -PipelineDate "$($item.pipeline_date)" `
                    -HttpArgs $httpArgs -CdpExtraArgs $cdpExtra -PlaywrightExtraArgs $pwExtra `
                    -SkipDateHealth:([bool]$item.skip_date_health) -FailFastFlag "$($item.fail_fast)"
                if ($ok -and "$($item.output)" -and (Test-Path -LiteralPath "$($item.output)")) {
                    [void]$filled.Add($sport)
                }
            } else {
                $work = "$($item.work_dir)"
                $scriptRel = "$($item.script_rel)"
                $argList = @()
                if ($null -ne $item.http_args) { $argList = @($item.http_args) }
                if ($argList -notcontains "--cdp") { $argList += @("--cdp", $CdpUrl) }
                $timeout = 180
                if ("$($item.timeout_sec)" -match '^\d+$') { $timeout = [int]$item.timeout_sec }
                Push-Location $work
                try {
                    $null = Invoke-PrizePicksStep1Timed -ScriptRel $scriptRel -ArgList $argList -TimeoutSec $timeout
                    $exit = [int]$script:PrizePicksLastStep1Exit
                } finally {
                    Pop-Location
                }
                $textBlocked = $false
                if ((Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue) -and (Test-PrizePicksFetchBlockedNow)) {
                    $textBlocked = $true
                }
                if ($textBlocked) {
                    Write-Host "[PP-CDP] $sport CDP hit cooldown/403 -- stop batch" -ForegroundColor Yellow
                    break
                }
                if ($exit -eq 0 -and "$($item.output)" -and (Test-Path -LiteralPath "$($item.output)")) {
                    [void]$filled.Add($sport)
                }
            }
        }
    } finally {
        $env:PROPORACLE_PP_DEFER_CDP = $prevDefer
        Clear-PrizePicksDeferredCdpQueue
    }
    return @($filled)
}

function Invoke-PrizePicksStep1Cascade {
    param(
        [string]$SportLabel,
        [string]$WorkDir,
        [string]$ScriptRel,
        [string]$OutputPath,
        [string]$PipelineDate = "",
        [string[]]$HttpArgs = @(),
        [string[]]$CdpExtraArgs = @(),
        [string[]]$PlaywrightExtraArgs = @(),
        [switch]$SkipDateHealth,
        [switch]$AsJobOutput,
        [switch]$HttpOnly,
        [switch]$CdpOnly,
        [string]$FailFastFlag = "--fail-fast"
    )

    function Write-PP {
        param([string]$Msg, [string]$Color = "DarkGray")
        if ($AsJobOutput) { Write-Output $Msg }
        else { Write-Host $Msg -ForegroundColor $Color }
    }

    $env:PYTHONUTF8 = "1"
    $env:PYTHONIOENCODING = "utf-8"
    if (-not ("$env:PROPORACLE_CURL_IMPERSONATE").Trim()) {
        $env:PROPORACLE_CURL_IMPERSONATE = "chrome131"
    }

    # Hard stop after first 403 / active cooldown -- do not keep pulling CFB/tennis/etc.
    if (Test-PrizePicksFetchBlockedNow) {
        Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel `
            -Reason "skipped_after_403_cooldown" -PipelineDate $PipelineDate -Blocked $true
        Write-PP "  --> $SportLabel Step 1 - SKIPPED (DataDome cooldown / prior 403 this run)" "Yellow"
        Complete-PrizePicksFetchTurnIfIdle -SportLabel $SportLabel
        return $false
    }

    $leagueIdFromArgs = Get-PrizePicksLeagueIdFromArgs -Args $HttpArgs
    if ($leagueIdFromArgs -and (Test-PrizePicksLeagueEmptyNow -LeagueId $leagueIdFromArgs)) {
        Write-Step1FetchStatus -OutputPath $OutputPath -Status no_slate -SportLabel $SportLabel `
            -Reason "leagues_count_zero" -PipelineDate $PipelineDate
        Write-PP "  --> $SportLabel Step 1 - SKIPPED (shared /leagues count=0 for league_id=$leagueIdFromArgs)" "DarkGray"
        Complete-PrizePicksFetchTurnIfIdle -SportLabel $SportLabel
        return $true
    }

    $cdpUrl = Get-PrizePicksCdpUrl
    $deferCdp = Test-PrizePicksDeferCdp
    $cdpOnly = $CdpOnly.IsPresent
    # Do not probe or repair Chrome during the HTTP pass. That probe can restart Chrome.
    $cdpReachable = $false
    if ($cdpOnly -or (-not $deferCdp -and -not $HttpOnly.IsPresent)) {
        $cdpReachable = Test-PrizePicksCdpReachable -CdpUrl $cdpUrl
    }
    # Tennis/soccer HTTP almost always 403 -- CDP first only when this sport is allowed
    # to open Chrome immediately. The scheduled HTTP pass defers every sport.
    $httpOnly = $HttpOnly.IsPresent -or ($deferCdp -and -not $cdpOnly)
    $cdpFirst = -not $httpOnly -and -not $cdpOnly -and $cdpReachable -and ($SportLabel -in @("Tennis", "Soccer"))
    Write-PP "  --> $SportLabel Step 1 - Fetch PrizePicks (HTTP first, then CDP, then Playwright)" "Yellow"
    if ($cdpOnly) {
        Write-PP "      [$SportLabel] CDP only -- HTTP already tried this run" "DarkCyan"
    }
    elseif ($httpOnly) {
        Write-PP "      [$SportLabel] HTTP only -- CDP waits until every league finishes HTTP" "DarkCyan"
        $cdpReachable = $false
    }
    elseif ($cdpFirst) {
        Write-PP "      [$SportLabel] CDP-first at $cdpUrl -- skip HTTP 403" "DarkCyan"
    }
    elseif ($cdpReachable) {
        if ($SportLabel -in @("NBA", "NBA1H", "NBA1Q")) {
            Write-PP "      [$SportLabel] CDP up at $cdpUrl -- full HTTP pages (no fail-fast 4-page cap)" "DarkCyan"
        } else {
            Write-PP "      [$SportLabel] CDP up at $cdpUrl -- fail-fast HTTP then CDP" "DarkCyan"
        }
    }

    # Hold the PP fetch slot only for real network work. Early skip/abort paths
    # above return without taking the slot so the next sport is not blocked.
    $heldPpFetchSlot = $false
    if (Get-Command Enter-PropOraclePpFetchSlot -ErrorAction SilentlyContinue) {
        Enter-PropOraclePpFetchSlot -Sport $SportLabel
        $heldPpFetchSlot = $true
        Write-PP "      [$SportLabel] PP fetch slot acquired (single-threaded step1)" "DarkGray"
    }

    Push-Location $WorkDir
    try {
        $outDir = Split-Path -Parent $OutputPath
        if ($outDir -and -not (Test-Path -LiteralPath $outDir) -and $outDir -ne ".") {
            New-Item -ItemType Directory -Force -Path $outDir | Out-Null
        }

        $base = @($HttpArgs | Where-Object { $_ -notin @("--fail-fast", "--fail-fast-403") })
        $http = @($HttpArgs)
        $nbaFamily = $SportLabel -in @("NBA", "NBA1H", "NBA1Q")
        # Scheduled HTTP uses the same flags as the successful manual fetches.
        # NBA keeps the 20-page pull and --retries 2. Other boards use --fail-fast
        # so a miss does not fall through to plain requests or Playwright.
        if ($httpOnly -and (Get-Command Get-PpManualStep1Args -ErrorAction SilentlyContinue)) {
            $manualArgs = Get-PpManualStep1Args -SportLabel $SportLabel -PipelineDate $PipelineDate -OutputPath $OutputPath
            if ($manualArgs -and @($manualArgs).Count -gt 0) { $http = @($manualArgs) }
        } elseif ($FailFastFlag -and -not $nbaFamily -and $cdpReachable -and -not $httpOnly) {
            if ($http -notcontains $FailFastFlag) { $http += $FailFastFlag }
        }

        if (-not $cdpFirst -and -not $cdpOnly) {
        Write-PP "        CMD: py -3.14 -u $ScriptRel $($http -join ' ')"
        $httpTimeout = Get-PrizePicksStep1TimeoutSec -SportLabel $SportLabel -Mode "http"
        Write-PP "        Timeout: ${httpTimeout}s (hard)" "DarkGray"
        $output = Invoke-PrizePicksStep1Timed -ScriptRel $ScriptRel -ArgList $http -TimeoutSec $httpTimeout
        $exit = [int]$script:PrizePicksLastStep1Exit
        foreach ($line in $output) { Write-PP "        $line" }
        if ($exit -eq 0) {
            $h = Get-PrizePicksStep1Health -CsvPath $OutputPath -TargetDate $PipelineDate -SkipDateMatch:$SkipDateHealth
            if ($h.ok) {
                Write-Step1FetchStatus -OutputPath $OutputPath -Status ok -SportLabel $SportLabel -Reason "http_ok" -PipelineDate $PipelineDate
                Write-PP "      OK (HTTP)" "Green"
                return $true
            }
            $httpBlocked = [bool](($output | Out-String) -match '403|Forbidden|DataDome|HTTP_403|cooldown')
            if ($httpBlocked) {
                Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel `
                    -Reason "http_403_no_cdp_fallback" -PipelineDate $PipelineDate -Blocked $true
                Write-PP "      [$SportLabel] HTTP 403/DataDome -- abort run (no CDP/Playwright)" "Yellow"
                return $false
            }
            if (Test-PrizePicksHttpOtherDateOnly -Output $output -PipelineDate $PipelineDate -Health $h) {
                Write-Step1FetchStatus -OutputPath $OutputPath -Status not_posted_yet -SportLabel $SportLabel `
                    -Reason "http_other_date_rows" -PipelineDate $PipelineDate
                Write-PP "      OK (HTTP, not posted yet -- other-date rows only; no CDP fallback)" "DarkGray"
                return $true
            }
            if (-not $cdpReachable -and $h.reason -in @("empty_file", "missing_file")) {
                Write-Step1FetchStatus -OutputPath $OutputPath -Status no_slate -SportLabel $SportLabel -Reason $h.reason -PipelineDate $PipelineDate
                Write-PP "      OK (HTTP, 0 props -- no slate)" "DarkGray"
                return $true
            }
            if ($httpOnly) {
                if ($deferCdp -and -not $cdpOnly) {
                    Add-PrizePicksDeferredCdp -Kind "cascade" -SportLabel $SportLabel -WorkDir $WorkDir `
                        -ScriptRel $ScriptRel -OutputPath $OutputPath -PipelineDate $PipelineDate `
                        -HttpArgs $HttpArgs -CdpExtraArgs $CdpExtraArgs -PlaywrightExtraArgs $PlaywrightExtraArgs `
                        -SkipDateHealth:$SkipDateHealth -FailFastFlag $FailFastFlag
                    Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "http_$($h.reason)_defer_cdp" -PipelineDate $PipelineDate
                    Write-PP "      [$SportLabel] HTTP unhealthy ($($h.reason)) -- queued for CDP after every league HTTP" "Yellow"
                    return $false
                }
                Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "http_$($h.reason)" -PipelineDate $PipelineDate
                Write-PP "      [$SportLabel] HTTP unhealthy ($($h.reason)) -- not falling back to CDP" "Yellow"
                return $false
            }
            Write-PP "      [$SportLabel] HTTP unhealthy ($($h.reason)) -- falling back to CDP" "Yellow"
        } else {
            $httpBlocked = [bool](($output | Out-String) -match '403|Forbidden|DataDome|HTTP_403|cooldown')
            if ($httpBlocked) {
                Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel `
                    -Reason "http_403_exit_no_cdp_fallback" -PipelineDate $PipelineDate -Blocked $true
                Write-PP "      [$SportLabel] HTTP 403/DataDome (exit $exit) -- abort run (no CDP/Playwright)" "Yellow"
                return $false
            }
            if ($exit -eq 124) {
                if ($deferCdp -and -not $cdpOnly) {
                    Add-PrizePicksDeferredCdp -Kind "cascade" -SportLabel $SportLabel -WorkDir $WorkDir `
                        -ScriptRel $ScriptRel -OutputPath $OutputPath -PipelineDate $PipelineDate `
                        -HttpArgs $HttpArgs -CdpExtraArgs $CdpExtraArgs -PlaywrightExtraArgs $PlaywrightExtraArgs `
                        -SkipDateHealth:$SkipDateHealth -FailFastFlag $FailFastFlag
                    Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "http_timeout_defer_cdp" -PipelineDate $PipelineDate
                    Write-PP "      [$SportLabel] HTTP timed out -- queued for CDP after every league HTTP" "Yellow"
                    return $false
                }
                Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "http_timeout" -PipelineDate $PipelineDate
                Write-PP "      [$SportLabel] HTTP timed out -- not falling back to CDP" "Yellow"
                return $false
            }
            if ($httpOnly) {
                if ($deferCdp -and -not $cdpOnly) {
                    Add-PrizePicksDeferredCdp -Kind "cascade" -SportLabel $SportLabel -WorkDir $WorkDir `
                        -ScriptRel $ScriptRel -OutputPath $OutputPath -PipelineDate $PipelineDate `
                        -HttpArgs $HttpArgs -CdpExtraArgs $CdpExtraArgs -PlaywrightExtraArgs $PlaywrightExtraArgs `
                        -SkipDateHealth:$SkipDateHealth -FailFastFlag $FailFastFlag
                    Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "http_exit_${exit}_defer_cdp" -PipelineDate $PipelineDate
                    Write-PP "      [$SportLabel] HTTP failed (exit $exit) -- queued for CDP after every league HTTP" "Yellow"
                    return $false
                }
                Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "http_exit_$exit" -PipelineDate $PipelineDate
                Write-PP "      [$SportLabel] HTTP failed (exit $exit) -- not falling back to CDP" "Yellow"
                return $false
            }
            Write-PP "      [$SportLabel] HTTP failed (exit $exit) -- falling back to CDP" "Yellow"
        }
        }

        # Re-check after HTTP: a sibling process may have stamped cooldown, or HTTP path set abort.
        if (Test-PrizePicksFetchBlockedNow) {
            Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel `
                -Reason "skipped_after_403_cooldown" -PipelineDate $PipelineDate -Blocked $true
            Write-PP "      [$SportLabel] SKIPPED CDP -- cooldown/abort active after HTTP" "Yellow"
            Complete-PrizePicksFetchTurnIfIdle -SportLabel $SportLabel
            return $false
        }

        if ($cdpReachable) {
            $cdpArgs = @("--cdp", $cdpUrl) + $base + @($CdpExtraArgs)
            Write-PP "        CMD: py -3.14 -u $ScriptRel $($cdpArgs -join ' ')"
            $cdpTimeout = Get-PrizePicksStep1TimeoutSec -SportLabel $SportLabel -Mode "cdp"
            Write-PP "        Timeout: ${cdpTimeout}s (hard)" "DarkGray"
            $output = Invoke-PrizePicksStep1Timed -ScriptRel $ScriptRel -ArgList $cdpArgs -TimeoutSec $cdpTimeout
            $exit = [int]$script:PrizePicksLastStep1Exit
            foreach ($line in $output) { Write-PP "        $line" }
            $blocked = [bool](($output | Out-String) -match '403|Forbidden|DataDome|HTTP_403|cooldown')
            if ($exit -eq 124) {
                Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "cdp_timeout" -PipelineDate $PipelineDate
                Write-PP "      [$SportLabel] CDP timed out after ${cdpTimeout}s -- killed hung pull" "Yellow"
                return $false
            }
            if ($exit -eq 0) {
                $h = Get-PrizePicksStep1Health -CsvPath $OutputPath -TargetDate $PipelineDate -SkipDateMatch:$SkipDateHealth
                if ($h.ok) {
                    Write-Step1FetchStatus -OutputPath $OutputPath -Status ok -SportLabel $SportLabel -Reason "cdp_ok" -PipelineDate $PipelineDate
                    Write-PP "      OK (CDP)" "Green"
                    return $true
                }
                if (-not $blocked -and $h.reason -in @("empty_file", "missing_file", "date_mismatch")) {
                    Write-Step1FetchStatus -OutputPath $OutputPath -Status no_slate -SportLabel $SportLabel -Reason "cdp_$($h.reason)" -PipelineDate $PipelineDate
                    Write-PP "      OK (CDP, 0 props -- no slate)" "DarkGray"
                    return $true
                }
                Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "cdp_$($h.reason)" -PipelineDate $PipelineDate -Blocked $blocked
                Write-PP "      [$SportLabel] CDP unhealthy ($($h.reason)) -- skipping Playwright (protect DataDome)" "Yellow"
                return $false
            }
            Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "cdp_exit_$exit" -PipelineDate $PipelineDate -Blocked $blocked
            Write-PP "      [$SportLabel] CDP failed (exit $exit) -- skipping Playwright (protect DataDome)" "Yellow"
            return $false
        }

        if ($script:PrizePicksCdpWedged) {
            Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "cdp_wedged" -PipelineDate $PipelineDate -Blocked $true
            Write-PP "      [$SportLabel] CDP wedged -- not launching Playwright (protect DataDome)" "Yellow"
            return $false
        }

        Write-PP "      CDP not reachable at $cdpUrl -- trying Playwright" "Yellow"
        $pwArgs = @("--playwright") + $base + @($PlaywrightExtraArgs)
        Write-PP "        CMD: py -3.14 -u $ScriptRel $($pwArgs -join ' ')"
        $pwTimeout = Get-PrizePicksStep1TimeoutSec -SportLabel $SportLabel -Mode "playwright"
        Write-PP "        Timeout: ${pwTimeout}s (hard)" "DarkGray"
        $output = Invoke-PrizePicksStep1Timed -ScriptRel $ScriptRel -ArgList $pwArgs -TimeoutSec $pwTimeout
        $exit = [int]$script:PrizePicksLastStep1Exit
        foreach ($line in $output) { Write-PP "        $line" }
        if ($exit -ne 0) {
            $blocked = [bool](($output | Out-String) -match '403|Forbidden|DataDome|step1 failed')
            Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "playwright_exit_$exit" -PipelineDate $PipelineDate -Blocked $blocked
            Write-PP "      FAILED (exit $exit)" "Red"
            return $false
        }
        $h = Get-PrizePicksStep1Health -CsvPath $OutputPath -TargetDate $PipelineDate -SkipDateMatch:$SkipDateHealth
        if (-not $h.ok) {
            $pwBlocked = [bool](($output | Out-String) -match '403|Forbidden|DataDome|step1 failed')
            if (-not $pwBlocked -and $h.reason -in @("empty_file", "missing_file")) {
                Write-Step1FetchStatus -OutputPath $OutputPath -Status no_slate -SportLabel $SportLabel -Reason $h.reason -PipelineDate $PipelineDate
                Write-PP "      OK (0 props -- no slate)" "DarkGray"
                return $true
            }
            Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "playwright_$($h.reason)" -PipelineDate $PipelineDate -Blocked $pwBlocked
            Write-PP "      FAILED: step1 unhealthy after all paths ($($h.reason))" "Red"
            return $false
        }
        Write-Step1FetchStatus -OutputPath $OutputPath -Status ok -SportLabel $SportLabel -Reason "playwright_ok" -PipelineDate $PipelineDate
        Write-PP "      OK (Playwright)" "Green"
        return $true
    } catch {
        Write-Step1FetchStatus -OutputPath $OutputPath -Status failed -SportLabel $SportLabel -Reason "exception" -PipelineDate $PipelineDate
        Write-PP "      EXCEPTION: $_" "Red"
        return $false
    } finally {
        Pop-Location
        # Release before Steps 4-8 so the next sport can start step1 while rebuild runs.
        if ($heldPpFetchSlot -and (Get-Command Exit-PropOraclePpFetchSlot -ErrorAction SilentlyContinue)) {
            Exit-PropOraclePpFetchSlot -Sport $SportLabel
            Write-PP "      [$SportLabel] PP fetch slot released (rebuild may overlap next wait)" "DarkGray"
        }
    }
}
