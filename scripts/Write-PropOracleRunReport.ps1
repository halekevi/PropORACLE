# Write data/reports/run_report_<date>_<window>.txt from on-disk fetch artifacts.
# No PrizePicks calls. Safe to invoke on abort / timeout / success.
param(
    [string]$Date = "",
    [string]$Window = "",
    [string]$RepoRoot = "",
    [string]$Started = "",
    [string]$Note = "",
    [int]$ExitCode = -99999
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
if (-not "$Date".Trim()) {
    try {
        $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
        $Date = [System.TimeZoneInfo]::ConvertTimeFromUtc((Get-Date).ToUniversalTime(), $tz).ToString("yyyy-MM-dd")
    } catch {
        $Date = (Get-Date).ToString("yyyy-MM-dd")
    }
}
if (-not "$Window".Trim()) {
    $Window = if ("$($env:PROPORACLE_BET_WINDOW)".Trim()) {
        "$($env:PROPORACLE_BET_WINDOW)".Trim()
    } elseif ("$($env:PROPORACLE_SOFT_PULL_WINDOW)".Trim()) {
        "$($env:PROPORACLE_SOFT_PULL_WINDOW)".Trim()
    } else {
        "unknown"
    }
}

$py = Join-Path $RepoRoot "scripts\write_run_report.py"
$expected = Join-Path $RepoRoot ("data\reports\run_report_{0}_{1}.txt" -f $Date, $Window)
if (-not (Test-Path -LiteralPath $py)) {
    Write-Host "[run-report] WARN: write_run_report.py missing" -ForegroundColor Yellow
    return $null
}

$argsList = @("-3.14", "-X", "utf8", $py, "--date", $Date, "--window", $Window, "--root", $RepoRoot)
if ("$Started".Trim()) { $argsList += @("--started", $Started) }
if ("$Note".Trim()) { $argsList += @("--note", $Note) }
if ($ExitCode -ne -99999) { $argsList += @("--exit-code", "$ExitCode") }

# Run in this process (no nested pwsh). Parents used to spawn pwsh | Out-Null then
# Stop-Transcript/exit immediately, which could kill the child before the file landed.
try {
    $out = & py @argsList 2>&1
    $code = [int]$LASTEXITCODE
    foreach ($line in @($out)) { Write-Host $line }
    $path = @($out | Where-Object { "$_" -match 'run_report_.*\.txt$' } | Select-Object -First 1)
    if (-not "$path") { $path = $expected }
    if ($code -ne 0) {
        Write-Host "[run-report] WARN: write_run_report.py exit $code" -ForegroundColor Yellow
    }
    if (-not (Test-Path -LiteralPath "$path")) {
        Write-Host "[run-report] WARN: expected file missing: $path" -ForegroundColor Yellow
        return $null
    }
    Write-Host "[run-report] wrote $path ($((Get-Item -LiteralPath "$path").Length) bytes)" -ForegroundColor DarkGray
    return "$path"
} catch {
    Write-Host "[run-report] WARN: $($_.Exception.Message)" -ForegroundColor Yellow
    return $null
}
