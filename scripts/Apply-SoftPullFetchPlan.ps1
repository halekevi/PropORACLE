# Apply soft-pull PP fetch allowlists for this bet window into the *current* process.
# Dot-source preferred:
#   . .\scripts\Apply-SoftPullFetchPlan.ps1
#   Set-SoftPullFetchPlan -Window 9PM -Date 2026-12-18 -RepoRoot $Root
#
# Or run as script (still sets env in the child only -- prefer the function).
param(
    [string]$Window = "",
    [string]$Date = "",
    [string]$RepoRoot = "",
    [switch]$SkipEspn
)

function Set-SoftPullFetchPlan {
    param(
        [Parameter(Mandatory)][string]$Window,
        [Parameter(Mandatory)][string]$Date,
        [string]$RepoRoot = "",
        [switch]$SkipEspn
    )
    $ErrorActionPreference = "Continue"
    if (-not "$RepoRoot".Trim()) {
        $RepoRoot = if ("$($env:PROPORACLE_REPO)".Trim()) {
            "$($env:PROPORACLE_REPO)".Trim()
        } elseif ($PSScriptRoot) {
            Split-Path -Parent $PSScriptRoot
        } else {
            (Get-Location).Path
        }
    }

    $planPy = Join-Path $RepoRoot "scripts\soft_pull_fetch_plan.py"
    if (-not (Test-Path -LiteralPath $planPy)) {
        Write-Host "[soft-pull] WARN: soft_pull_fetch_plan.py missing -- full fetch list" -ForegroundColor Yellow
        return $false
    }

    $jsonOut = Join-Path $RepoRoot "data\cache\soft_pull_plan_$Date.json"
    $pyArgs = @("-3.14", "-X", "utf8", $planPy, "--window", $Window, "--date", $Date, "--root", $RepoRoot, "--json-out", $jsonOut)
    if ($SkipEspn) { $pyArgs += "--skip-espn" }

    $null = & py @pyArgs 2>&1
    if ($LASTEXITCODE -ne 0 -or -not (Test-Path -LiteralPath $jsonOut)) {
        Write-Host "[soft-pull] WARN: plan failed -- leaving fetch list unrestricted" -ForegroundColor Yellow
        return $false
    }

    try {
        $plan = Get-Content -LiteralPath $jsonOut -Raw -Encoding utf8 | ConvertFrom-Json
    } catch {
        Write-Host "[soft-pull] WARN: plan JSON parse failed -- unrestricted" -ForegroundColor Yellow
        return $false
    }

    $env:PROPORACLE_SOFT_PULL_WINDOW = "$($plan.window)"
    $env:PROPORACLE_PP_FETCH_SPORTS = "$($plan.env.PROPORACLE_PP_FETCH_SPORTS)"
    $env:PROPORACLE_PIPELINE_SPORTS = "$($plan.env.PROPORACLE_PIPELINE_SPORTS)"

    Write-Host ("[soft-pull] window={0} fetch=[{1}]" -f $plan.window, $env:PROPORACLE_PP_FETCH_SPORTS) -ForegroundColor Cyan
    if ($null -ne $plan.radar_refill -and @($plan.radar_refill).Count -gt 0) {
        $fromWin = if ("$($plan.radar_refill_from)".Trim()) { "$($plan.radar_refill_from)" } else { "?" }
        Write-Host ("[soft-pull] radar_refill=[{0}] (from {1}; failed only)" -f ($plan.radar_refill -join ","), $fromWin) -ForegroundColor Cyan
    }
    if (@($plan.skip_fresh).Count -gt 0) {
        Write-Host ("[soft-pull] skip_fresh=[{0}]" -f ($plan.skip_fresh -join ",")) -ForegroundColor DarkGray
    }
    if (@($plan.skip_no_game).Count -gt 0) {
        Write-Host ("[soft-pull] skip_no_game=[{0}]" -f ($plan.skip_no_game -join ",")) -ForegroundColor DarkGray
    }
    if (@($plan.skip_window).Count -gt 0) {
        Write-Host ("[soft-pull] skip_window=[{0}]" -f ($plan.skip_window -join ",")) -ForegroundColor DarkGray
    }
    foreach ($n in @($plan.notes)) {
        if ("$n".Trim()) { Write-Host "  [soft-pull] $n" -ForegroundColor DarkGray }
    }
    return $true
}

# If invoked as a script with -Window/-Date, apply in this process then exit.
if ("$Window".Trim() -and "$Date".Trim()) {
    $ok = Set-SoftPullFetchPlan -Window $Window -Date $Date -RepoRoot $RepoRoot -SkipEspn:$SkipEspn
    if (-not $ok) { exit 1 }
    exit 0
}
