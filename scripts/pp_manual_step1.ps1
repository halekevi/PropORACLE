# Canonical PrizePicks step1 commands for scheduled HTTP.
# Flags match the successful manual pulls:
#   NHL  py -3.14 -u .\scripts\step1_fetch_prizepicks_nhl.py --league_id 8 --date D --output CSV --per-page 250 --max-pages 20 --api-retries 2 --fail-fast
#   NBA  py -3.14 -u .\scripts\step1_fetch_prizepicks_api.py --league_id 7 --no-preseason --game_mode pickem --per_page 250 --max_pages 20 --retries 2 --replace --date D --output CSV
#   NFL  py -3.14 -u .\scripts\step1_fetch_prizepicks_nfl.py --output CSV --date D --replace --horizon-days 7 --per_page 250 --max_pages 20 --retries 2 --no-season --fail-fast --no-preseason
# Seasonal boards stay separate (--no-preseason / --no-season). One board per command.

function Get-PpManualRepoRoot {
    if ("$($env:PROPORACLE_REPO)".Trim()) { return "$($env:PROPORACLE_REPO)".Trim() }
    return (Split-Path -Parent $PSScriptRoot)
}

function Get-PpManualOutputName {
    param([Parameter(Mandatory)][string]$Board)
    switch ($Board.ToUpperInvariant()) {
        "NBA" { return "step1_pp_props_today.csv" }
        "NFL" { return "step1_pp_props_today.csv" }
        "NFL1Q" { return "step1_pp_props_today.csv" }
        "NFL1H" { return "step1_pp_props_today.csv" }
        "NFLP" { return "step1_pp_props_today.csv" }
        "NBA1Q" { return "step1_nba1q_props.csv" }
        "NBA1H" { return "step1_nba1h_props.csv" }
        "NHL" { return "step1_nhl_props.csv" }
        "NHL1P" { return "step1_nhl1p_props.csv" }
        "SOCCER" { return "step1_soccer_props.csv" }
        "TENNIS" { return "step1_tennis_props.csv" }
        "GOLF" { return "step1_golf_props.csv" }
        "MLB" { return "step1_mlb_props.csv" }
        "WNBA" { return "step1_wnba_props.csv" }
        "WNBA1Q" { return "step1_wnba1q_props.csv" }
        "WNBA1H" { return "step1_wnba1h_props.csv" }
        "CBB" { return "step1_cbb.csv" }
        "WCBB" { return "step1_wcbb.csv" }
        "CFB" { return "step1_cfb.csv" }
        "CFB1H" { return "step1_cfb1h.csv" }
        default { return ("step1_{0}.csv" -f $Board.ToLowerInvariant()) }
    }
}

function Get-PpManualStep1Spec {
    param(
        [Parameter(Mandatory)][string]$Board,
        [Parameter(Mandatory)][string]$Date,
        [string]$LeagueId = "",
        [string]$OutputFolder = "",
        [string]$RepoRoot = "",
        [string]$TennisDate = ""
    )
    if (-not $RepoRoot) { $RepoRoot = Get-PpManualRepoRoot }
    $boardU = $Board.Trim().ToUpperInvariant()
    $folder = if ($OutputFolder) { $OutputFolder.Trim().ToLowerInvariant() } else { $boardU.ToLowerInvariant() }
    $outDir = Join-Path $RepoRoot "outputs\$Date\$folder"
    $csv = Join-Path $outDir (Get-PpManualOutputName -Board $boardU)
    $sports = Join-Path $RepoRoot "Sports"
    $slate = $Date
    if ($boardU -eq "TENNIS" -and "$TennisDate".Trim()) { $slate = "$TennisDate".Trim() }

    $spec = [ordered]@{
        Board      = $boardU
        LeagueId   = "$LeagueId"
        WorkDir    = ""
        ScriptRel  = ""
        OutputPath = $csv
        Args       = @()
        TimeoutSec = 240
    }

    switch ($boardU) {
        "NHL" {
            $spec.WorkDir = Join-Path $sports "NHL"
            $spec.ScriptRel = ".\scripts\step1_fetch_prizepicks_nhl.py"
            $lid = if ($LeagueId) { $LeagueId } else { "8" }
            $spec.Args = @(
                "--league_id", $lid,
                "--date", $Date,
                "--output", $csv,
                "--per-page", "250",
                "--max-pages", "20",
                "--api-retries", "2",
                "--fail-fast"
            )
        }
        "NHL1P" {
            $spec.WorkDir = Join-Path $sports "NHL"
            $spec.ScriptRel = ".\scripts\step1_fetch_prizepicks_nhl.py"
            $lid = if ($LeagueId) { $LeagueId } else { "227" }
            $spec.Args = @(
                "--league_id", $lid,
                "--date", $Date,
                "--output", $csv,
                "--per-page", "250",
                "--max-pages", "20",
                "--api-retries", "2",
                "--fail-fast"
            )
        }
        { $_ -in @("NBA", "NBA1Q", "NBA1H", "WNBA", "WNBA1Q", "WNBA1H", "NBAP") } {
            $spec.WorkDir = Join-Path $sports "NBA"
            $spec.ScriptRel = ".\scripts\step1_fetch_prizepicks_api.py"
            $lid = $LeagueId
            if (-not $lid) {
                $lid = switch ($boardU) {
                    "NBA" { "7" }
                    "NBA1Q" { "192" }
                    "NBA1H" { "84" }
                    "WNBA" { "3" }
                    "WNBA1Q" { "308" }
                    "WNBA1H" { "193" }
                    "NBAP" { "237" }
                }
            }
            $spec.TimeoutSec = 600
            $spec.Args = @(
                "--league_id", $lid,
                "--no-preseason",
                "--game_mode", "pickem",
                "--per_page", "250",
                "--max_pages", "20",
                "--retries", "2",
                "--replace",
                "--date", $Date,
                "--output", $csv
            )
        }
        { $_ -in @("NFL", "NFL1Q", "NFL1H", "NFLP") } {
            $spec.WorkDir = Join-Path $sports "NFL"
            $spec.ScriptRel = ".\scripts\step1_fetch_prizepicks_nfl.py"
            $spec.TimeoutSec = 360
            $spec.Args = @(
                "--output", $csv,
                "--date", $Date,
                "--replace",
                "--horizon-days", "7",
                "--per_page", "250",
                "--max_pages", "20",
                "--retries", "2",
                "--no-season",
                "--fail-fast"
            )
            $month = 0
            try { $month = [int]$Date.Substring(5, 2) } catch { $month = 0 }
            if ($boardU -eq "NFLP") {
                $lid = if ($LeagueId) { $LeagueId } else { "44" }
                $spec.Args += @("--league_id", $lid)
            } elseif ($boardU -in @("NFL1Q", "NFL1H")) {
                $lid = if ($LeagueId) { $LeagueId } elseif ($boardU -eq "NFL1Q") { "245" } else { "35" }
                $spec.Args += @("--league_id", $lid, "--no-preseason")
            } elseif ($month -notin @(7, 8)) {
                $spec.Args += "--no-preseason"
            }
        }
        { $_ -in @("CBB", "WCBB") } {
            $spec.WorkDir = Join-Path $sports "CBB"
            $spec.ScriptRel = ".\scripts\pipeline\step1_pp_cbb_scraper.py"
            $lid = if ($LeagueId) { $LeagueId } elseif ($boardU -eq "WCBB") { "176" } else { "20" }
            $spec.Args = @(
                "--league_id", $lid,
                "--per_page", "250",
                "--max_pages", "20",
                "--retries", "2",
                "--out", $csv,
                "--fail-fast"
            )
        }
        { $_ -in @("CFB", "CFB1H") } {
            $spec.WorkDir = Join-Path $sports "CFB"
            $spec.ScriptRel = ".\scripts\pipeline\step1_pp_cfb_scraper.py"
            $lid = if ($LeagueId) { $LeagueId } elseif ($boardU -eq "CFB1H") { "184" } else { "15" }
            $spec.Args = @(
                "--league_id", $lid,
                "--per_page", "250",
                "--max_pages", "20",
                "--retries", "2",
                "--out", $csv,
                "--fail-fast"
            )
        }
        "SOCCER" {
            $spec.WorkDir = Join-Path $sports "Soccer"
            $spec.ScriptRel = ".\scripts\step1_fetch_prizepicks_soccer.py"
            $lid = if ($LeagueId) { $LeagueId } else { "82" }
            $spec.Args = @(
                "--league_id", $lid,
                "--output", $csv,
                "--date", $Date,
                "--include-tomorrow",
                "--max-retries", "2",
                "--fail-fast",
                "--no-world-cup"
            )
        }
        "TENNIS" {
            $spec.WorkDir = Join-Path $sports "Tennis"
            $spec.ScriptRel = ".\scripts\step1_fetch_prizepicks_tennis.py"
            $spec.Args = @(
                "--league_id", "5",
                "--per_page", "250",
                "--max_pages", "20",
                "--replace",
                "--output", $csv,
                "--retries", "2",
                "--fail-fast"
            )
            if ($slate) { $null = $slate }
        }
        { $_ -in @("GOLF", "EUROGOLF") } {
            $spec.WorkDir = Join-Path $sports "Golf"
            $spec.ScriptRel = ".\scripts\step1_fetch_prizepicks_golf.py"
            $lid = if ($LeagueId) { $LeagueId } elseif ($boardU -eq "EUROGOLF") { "131" } else { "1" }
            $spec.Args = @(
                "--league_id", $lid,
                "--per_page", "250",
                "--max_pages", "20",
                "--replace",
                "--output", $csv,
                "--retries", "2",
                "--fail-fast"
            )
        }
        "MLB" {
            $spec.WorkDir = Join-Path $sports "MLB"
            $spec.ScriptRel = ".\scripts\step1_fetch_prizepicks_mlb.py"
            $spec.Args = @(
                "--date", $Date,
                "--output", $csv,
                "--per-page", "250",
                "--max-pages", "40",
                "--fail-fast",
                "--api-retries", "2",
                "--api-session-waves", "1",
                "--include-tomorrow"
            )
        }
        default {
            return $null
        }
    }
    return [pscustomobject]$spec
}

function Get-PpManualStep1Launch {
    param(
        [Parameter(Mandatory)][string]$Board,
        [Parameter(Mandatory)][string]$Date,
        [string]$LeagueId = "",
        [string]$OutputFolder = "",
        [string]$RepoRoot = "",
        [string]$TennisDate = "",
        [string]$OutputPath = ""
    )
    $spec = Get-PpManualStep1Spec -Board $Board -Date $Date -LeagueId $LeagueId -OutputFolder $OutputFolder -RepoRoot $RepoRoot -TennisDate $TennisDate
    if (-not $spec) { return $null }
    $launchArgs = @($spec.Args)
    $outPath = $spec.OutputPath
    if ($OutputPath) {
        $outPath = $OutputPath
        for ($i = 0; $i -lt $launchArgs.Count; $i++) {
            if ($launchArgs[$i] -in @("--output", "--out") -and ($i + 1) -lt $launchArgs.Count) {
                $launchArgs[$i + 1] = $OutputPath
            }
        }
    }
    return [pscustomobject]@{
        Board      = $spec.Board
        WorkDir    = $spec.WorkDir
        ScriptRel  = $spec.ScriptRel
        OutputPath = $outPath
        Args       = $launchArgs
        PyArgs     = @("-3.14", "-u", $spec.ScriptRel) + $launchArgs
        TimeoutSec = [int]$spec.TimeoutSec
        Command    = ("py -3.14 -u {0} {1}" -f $spec.ScriptRel, ($launchArgs -join " "))
    }
}

function Get-PpManualStep1Args {
    param(
        [Parameter(Mandatory)][string]$SportLabel,
        [string]$PipelineDate = "",
        [string]$OutputPath = "",
        [string]$RepoRoot = ""
    )
    $label = $SportLabel.Trim().ToUpperInvariant()
    $alias = @{
        "TENNIS" = "TENNIS"
        "SOCCER" = "SOCCER"
        "GOLF"   = "GOLF"
        "EUROGOLF" = "EUROGOLF"
    }
    if ($alias.ContainsKey($label)) { $label = $alias[$label] }
    if (-not $PipelineDate) { $PipelineDate = (Get-Date).ToString("yyyy-MM-dd") }
    $spec = Get-PpManualStep1Spec -Board $label -Date $PipelineDate -RepoRoot $RepoRoot -OutputFolder $label.ToLowerInvariant()
    if (-not $spec) { return $null }
    $args = @($spec.Args)
    if ($OutputPath) {
        for ($i = 0; $i -lt $args.Count; $i++) {
            if ($args[$i] -in @("--output", "--out") -and ($i + 1) -lt $args.Count) {
                $args[$i + 1] = $OutputPath
            }
        }
    }
    return $args
}

function Get-PrizePicksCascadeJobOk {
    param($CascadeOutput)
    $bools = @(@($CascadeOutput) | Where-Object { $_ -is [bool] })
    if ($bools.Count -eq 0) { return $false }
    return [bool]$bools[-1]
}

function Write-PrizePicksCascadeJobLines {
    param($CascadeOutput)
    foreach ($line in @($CascadeOutput)) {
        if ($line -is [bool]) { continue }
        Write-Output $line
    }
}
