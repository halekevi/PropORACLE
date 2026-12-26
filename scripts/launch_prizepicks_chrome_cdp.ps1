#requires -Version 5.1
<#
.SYNOPSIS
  Launch Google Chrome with remote debugging for PrizePicks CDP attach.

.DESCRIPTION
  Opens Chrome on port 9222 with the PropOracle PrizePicks profile (~/.pp_browser_profile).
  Log in at app.prizepicks.com, complete any challenge, then run pipelines with:
    -Cdp http://127.0.0.1:9222
  or set PROPORACLE_PP_CDP / PRIZEPICKS_CDP to that URL.

  Flags stay in sync with utils/pp_chrome_launch.py (pytest covers that module).
  Never wipes the profile. If 9222 is already listening, does not spawn a second Chrome.

.EXAMPLE
  pwsh -NoProfile -File scripts\launch_prizepicks_chrome_cdp.ps1
  pwsh -NoProfile -File scripts\launch_prizepicks_chrome_cdp.ps1 -OpenBoard -LeagueId 7
#>
param(
    [int]$Port = 9222,
    [string]$UserDataDir = "",
    [switch]$OpenBoard,
    [string]$LeagueId = "3"
)

$ErrorActionPreference = "Stop"

function Test-PpCdpListening {
    param([int]$PortNum, [int]$TimeoutSec = 2)
    $cdp = "http://127.0.0.1:$PortNum"
    try {
        $ver = Invoke-RestMethod -Uri "$cdp/json/version" -TimeoutSec $TimeoutSec
        return [pscustomobject]@{ Ok = $true; Browser = "$($ver.Browser)"; Url = $cdp }
    } catch {
        return [pscustomobject]@{ Ok = $false; Browser = ""; Url = $cdp }
    }
}

function Get-PpChromeLaunchArgs {
    <#
      Mirror of utils.pp_chrome_launch.chrome_cdp_launch_args.
      Keep both lists identical when editing reliability flags.
    #>
    param(
        [int]$PortNum,
        [string]$ProfileDir,
        [string]$StartUrl = ""
    )
    $list = [System.Collections.Generic.List[string]]::new()
    [void]$list.Add("--remote-debugging-port=$PortNum")
    [void]$list.Add("--remote-debugging-address=127.0.0.1")
    [void]$list.Add("--user-data-dir=$ProfileDir")
    [void]$list.Add("--no-first-run")
    [void]$list.Add("--no-default-browser-check")
    [void]$list.Add("--disable-background-timer-throttling")
    [void]$list.Add("--disable-backgrounding-occluded-windows")
    [void]$list.Add("--disable-renderer-backgrounding")
    if ("$StartUrl".Trim()) { [void]$list.Add($StartUrl.Trim()) }
    return [string[]]$list.ToArray()
}

$chromeCandidates = @(
    "${env:ProgramFiles}\Google\Chrome\Application\chrome.exe",
    "${env:ProgramFiles(x86)}\Google\Chrome\Application\chrome.exe",
    "$env:LOCALAPPDATA\Google\Chrome\Application\chrome.exe"
)
$chrome = $chromeCandidates | Where-Object { Test-Path -LiteralPath $_ } | Select-Object -First 1
if (-not $chrome) {
    Write-Host "Chrome not found. Install Chrome or pass a full path via -ChromeExe (not implemented)." -ForegroundColor Red
    exit 1
}

$profile = $UserDataDir.Trim()
if (-not $profile) {
    if ("$($env:PROPORACLE_PP_USER_DATA_DIR)".Trim()) {
        $profile = "$($env:PROPORACLE_PP_USER_DATA_DIR)".Trim()
    } else {
        $profile = Join-Path $env:USERPROFILE ".pp_browser_profile"
    }
}

$cdpUrl = "http://127.0.0.1:$Port"
$existing = Test-PpCdpListening -PortNum $Port
if ($existing.Ok) {
    Write-Host "[PP Chrome] CDP already listening on $cdpUrl — not launching a second Chrome" -ForegroundColor Green
    Write-Host "  Browser: $($existing.Browser)" -ForegroundColor DarkGray
    Write-Host "  Profile (expected): $profile" -ForegroundColor DarkGray
    Write-Host "  Reuse the open app.prizepicks.com tab; do not reload the SPA." -ForegroundColor DarkGray
    if ($OpenBoard) {
        Write-Host "  -OpenBoard ignored while CDP is up (avoids SPA reload / duplicate window)." -ForegroundColor DarkGray
    }
    exit 0
}

$startUrl = if ($OpenBoard) {
    "https://app.prizepicks.com/board?league_id=$LeagueId"
} else {
    "https://app.prizepicks.com/"
}
$args = Get-PpChromeLaunchArgs -PortNum $Port -ProfileDir $profile -StartUrl $startUrl

Write-Host "[PP Chrome] Launching debug Chrome on port $Port" -ForegroundColor Cyan
Write-Host "  Profile: $profile (persistent — not wiped)" -ForegroundColor DarkGray
Write-Host "  Flags: remote-debugging-address=127.0.0.1 + background-timer throttling off" -ForegroundColor DarkGray
Write-Host "  After login / human check, set: `$env:PROPORACLE_PP_CDP = '$cdpUrl'" -ForegroundColor DarkGray
Write-Host ""

Start-Process -FilePath $chrome -ArgumentList $args

Start-Sleep -Seconds 2
$ready = Test-PpCdpListening -PortNum $Port -TimeoutSec 8
if ($ready.Ok) {
    Write-Host "[PP Chrome] CDP ready: $($ready.Browser)" -ForegroundColor Green
} else {
    Write-Host "[PP Chrome] Started Chrome; CDP not responding yet — wait a few seconds." -ForegroundColor Yellow
}

Write-Host ""
Write-Host "WNBA board: league_id=3  |  NBA board: league_id=7" -ForegroundColor DarkGray
Write-Host "Run pipeline: pwsh -File scripts\run_wnba_pipeline.ps1 -Cdp $cdpUrl -Date YYYY-MM-DD" -ForegroundColor DarkGray
