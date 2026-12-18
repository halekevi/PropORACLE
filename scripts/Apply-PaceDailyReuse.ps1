# Apply Pace → Daily board reuse (no PrizePicks calls).
# Dot-source preferred:
#   . .\scripts\Apply-PaceDailyReuse.ps1
#   Set-PaceDailyReuse -Window 5AM -Date 2026-12-17 -RepoRoot $Root
param(
    [string]$Window = "",
    [string]$Date = "",
    [string]$RepoRoot = "",
    [string]$Sports = "",
    [switch]$DryRun
)

function Get-PaceStep1Dest {
    param(
        [Parameter(Mandatory)][string]$Sport,
        [Parameter(Mandatory)][string]$Date,
        [Parameter(Mandatory)][string]$RepoRoot
    )
    $s = "$Sport".Trim().ToUpperInvariant()
    $out = Join-Path $RepoRoot "outputs\$Date"
    switch ($s) {
        "NBA"    { return (Join-Path $out "nba\step1_pp_props_today.csv") }
        "NBA1H"  { return (Join-Path $out "nba1h\step1_nba1h_props.csv") }
        "NBA1Q"  { return (Join-Path $out "nba1q\step1_nba1q_props.csv") }
        "NHL"    { return (Join-Path $out "nhl\step1_nhl_props.csv") }
        "NHL1P"  { return (Join-Path $out "nhl1p\step1_nhl1p_props.csv") }
        "CBB"    { return (Join-Path $out "cbb\step1_cbb.csv") }
        "WCBB"   { return (Join-Path $out "wcbb\step1_wcbb.csv") }
        "CFB"    { return (Join-Path $out "cfb\step1_cfb.csv") }
        "NFL"    { return (Join-Path $out "nfl\step1_nfl_props.csv") }
        "SOCCER" { return (Join-Path $out "soccer\step1_soccer_props.csv") }
        "TENNIS" { return (Join-Path $out "tennis\step1_tennis_props.csv") }
        "GOLF"   { return (Join-Path $out "golf\step1_golf_props.csv") }
        "WNBA"   { return (Join-Path $out "wnba\step1_wnba_props.csv") }
        "MLB"    { return (Join-Path $out "mlb\step1_mlb_props.csv") }
        default  { return "" }
    }
}

function Set-PaceDailyReuse {
    param(
        [Parameter(Mandatory)][string]$Window,
        [Parameter(Mandatory)][string]$Date,
        [string]$RepoRoot = "",
        [string]$Sports = "",
        [switch]$DryRun
    )
    $ErrorActionPreference = "Continue"
    if (-not "$RepoRoot".Trim()) {
        $RepoRoot = if ("$($env:PROPORACLE_REPO)".Trim()) { "$($env:PROPORACLE_REPO)".Trim() }
                    elseif ($PSScriptRoot) { Split-Path -Parent $PSScriptRoot }
                    else { (Get-Location).Path }
    }
    $py = Join-Path $RepoRoot "scripts\pace_daily_reuse_dry_run.py"
    if (-not (Test-Path -LiteralPath $py)) {
        Write-Host "[pace-reuse] WARN: pace_daily_reuse_dry_run.py missing -- skip" -ForegroundColor Yellow
        return $false
    }

    $sportList = if ("$Sports".Trim()) {
        @($Sports -split "[,\s]+" | Where-Object { $_ })
    } elseif ("$($env:PROPORACLE_PP_FETCH_SPORTS)".Trim()) {
        @($env:PROPORACLE_PP_FETCH_SPORTS -split "[,\s]+" | Where-Object { $_ })
    } else {
        @("NBA", "CBB", "NHL", "NFL", "Soccer", "Tennis", "NBA1Q", "NBA1H", "Golf", "CFB")
    }

    $destMap = @{}
    foreach ($sp in $sportList) {
        $dest = Get-PaceStep1Dest -Sport $sp -Date $Date -RepoRoot $RepoRoot
        if ("$dest".Trim()) {
            $destMap["$sp".Trim().ToUpperInvariant()] = $dest
        }
    }
    $cacheDir = Join-Path $RepoRoot "data\cache"
    if (-not (Test-Path -LiteralPath $cacheDir)) {
        New-Item -ItemType Directory -Path $cacheDir -Force | Out-Null
    }
    $mapPath = Join-Path $cacheDir ("pace_reuse_dests_{0}.json" -f $Date)
    ($destMap | ConvertTo-Json -Compress) | Set-Content -LiteralPath $mapPath -Encoding utf8

    $pyArgs = @(
        "-3.14", "-X", "utf8", $py,
        "--slate", $Date,
        "--window", $Window,
        "--sports", ($sportList -join ","),
        "--dest-map-json", $mapPath
    )
    if (-not $DryRun) { $pyArgs += "--apply" }

    Push-Location $RepoRoot
    try {
        $raw = & py @pyArgs 2>&1
    } finally {
        Pop-Location
    }
    $jsonText = ($raw | Where-Object { $_ -is [string] -or $_.ToString() } | ForEach-Object { "$_" }) -join "`n"
    # stdout is the JSON blob; stderr has summary line
    $jsonOnly = ($raw | Where-Object { "$_" -match '^\s*\{' }) -join "`n"
    if (-not "$jsonOnly".Trim()) {
        # Fallback: find first { to last }
        $joined = "$raw"
        $i = $joined.IndexOf('{')
        $j = $joined.LastIndexOf('}')
        if ($i -ge 0 -and $j -gt $i) { $jsonOnly = $joined.Substring($i, $j - $i + 1) }
    }
    if (-not "$jsonOnly".Trim()) {
        Write-Host "[pace-reuse] WARN: no decision JSON -- leave fetch list unchanged" -ForegroundColor Yellow
        return $false
    }
    try {
        $payload = $jsonOnly | ConvertFrom-Json
    } catch {
        Write-Host "[pace-reuse] WARN: JSON parse failed -- leave fetch list unchanged" -ForegroundColor Yellow
        return $false
    }

    $reused = New-Object System.Collections.Generic.List[string]
    foreach ($d in @($payload.decisions)) {
        $sp = "$($d.sport)".Trim().ToUpperInvariant()
        if ("$($d.action)" -eq "reuse") {
            $wrote = 0
            try { $wrote = [int]$d.wrote_rows } catch { $wrote = 0 }
            $rows = 0
            try { $rows = [int]$d.row_count } catch { $rows = 0 }
            if ($DryRun -or $wrote -gt 0 -or ($rows -gt 0 -and -not $DryRun)) {
                if (-not $DryRun -and $wrote -le 0 -and $rows -le 0) {
                    Write-Host ("[pace-reuse] {0} reuse decided but 0 rows written ({1})" -f $sp, $d.reason) -ForegroundColor Yellow
                } else {
                    [void]$reused.Add($sp)
                    Write-Host ("[pace-reuse] {0} REUSE rows={1} age={2}m ttl={3} ({4})" -f $sp, $(if($wrote){$wrote}else{$rows}), $d.age_minutes, $d.ttl_minutes, $d.reason) -ForegroundColor Cyan
                }
            }
        } else {
            Write-Host ("[pace-reuse] {0} FETCH ({1})" -f $sp, $d.reason) -ForegroundColor DarkGray
        }
    }

    if ($reused.Count -gt 0 -and -not $DryRun) {
        $env:PROPORACLE_PACE_REUSED_SPORTS = ($reused -join ",")
        $cur = "$($env:PROPORACLE_PP_FETCH_SPORTS)".Trim()
        if ($cur) {
            $keep = @()
            foreach ($p in ($cur -split "[,\s]+")) {
                $u = "$p".Trim().ToUpperInvariant()
                if ($u -and ($reused -notcontains $u)) { $keep += $u }
            }
            $env:PROPORACLE_PP_FETCH_SPORTS = ($keep -join ",")
        }
        Write-Host ("[pace-reuse] window={0} reused=[{1}] fetch_now=[{2}]" -f $Window, ($reused -join ","), $env:PROPORACLE_PP_FETCH_SPORTS) -ForegroundColor Cyan
    } elseif ($reused.Count -gt 0 -and $DryRun) {
        Write-Host ("[pace-reuse] dry-run window={0} would_reuse=[{1}]" -f $Window, ($reused -join ",")) -ForegroundColor DarkCyan
    } else {
        $env:PROPORACLE_PACE_REUSED_SPORTS = ""
        Write-Host ("[pace-reuse] window={0} no reusable Pace boards" -f $Window) -ForegroundColor DarkGray
    }
    return $true
}

function Test-PropOracleSkipRebuildAfterStep1 {
    <#
      Returns $true when Steps 4-8 should be skipped (0 rows or unchanged hash + step8 present).
    #>
    param(
        [Parameter(Mandatory)][string]$Sport,
        [Parameter(Mandatory)][string]$Date,
        [Parameter(Mandatory)][string]$Step1Path,
        [string]$Step8Path = "",
        [string]$RepoRoot = "",
        [switch]$Persist
    )
    if (-not "$RepoRoot".Trim()) {
        $RepoRoot = if ("$($env:PROPORACLE_REPO)".Trim()) { "$($env:PROPORACLE_REPO)".Trim() }
                    elseif ($PSScriptRoot) { Split-Path -Parent $PSScriptRoot }
                    else { (Get-Location).Path }
    }
    $gate = Join-Path $RepoRoot "utils\board_rebuild_gate.py"
    if (-not (Test-Path -LiteralPath $gate)) { return $false }
    $args = @("-3.14", $gate, "--sport", $Sport, "--date", $Date, "--step1", $Step1Path, "--repo", $RepoRoot)
    if ("$Step8Path".Trim()) { $args += @("--step8", $Step8Path) }
    if ($Persist) { $args += "--persist" }
    & py @args | Out-Null
    return ($LASTEXITCODE -eq 0)
}

if ("$Window".Trim() -and "$Date".Trim()) {
    $ok = Set-PaceDailyReuse -Window $Window -Date $Date -RepoRoot $RepoRoot -Sports $Sports -DryRun:$DryRun
    if (-not $ok) { exit 1 }
    exit 0
}
