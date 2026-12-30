#requires -Version 5.1
<#
.SYNOPSIS
  Sequential PrizePicks HTTP pass for scheduled runs.
  One board at a time, same py -3.14 -u commands as the successful manual fetches.
  Chrome stays closed. A miss stays a miss; board fetch does not open CDP.
#>
param(
    [string]$Date = "",
    [string]$Window = "",
    [string]$TennisDate = "",
    [switch]$PrintOnly,
    [switch]$RefillOnly,
    [switch]$KeepQueue
)

$ErrorActionPreference = "Continue"
$Root = Split-Path $PSScriptRoot -Parent
Set-Location $Root
$env:PROPORACLE_REPO = $Root
$env:PYTHONUTF8 = "1"
$env:PYTHONIOENCODING = "utf-8"
$env:PROPORACLE_CURL_IMPERSONATE = "chrome131"
$env:PROPORACLE_PP_DEFER_CDP = "1"

if (-not $Date) { $Date = (Get-Date).ToString("yyyy-MM-dd") }
if (-not $Window) { $Window = "$($env:PROPORACLE_BET_WINDOW)".Trim() }
if (-not $Window) { $Window = "$($env:PROPORACLE_SOFT_PULL_WINDOW)".Trim() }
if (-not $Window) { $Window = "$($env:PROPORACLE_RUN_LABEL)".Trim() }
$Window = "$Window".Trim().ToUpperInvariant()

. (Join-Path $PSScriptRoot "pp_manual_step1.ps1")
$cascade = Join-Path $PSScriptRoot "prizepicks_step1_cascade.ps1"
if (Test-Path -LiteralPath $cascade) { . $cascade }

if (-not $KeepQueue -and (Get-Command Clear-PrizePicksDeferredCdpQueue -ErrorAction SilentlyContinue)) {
    Clear-PrizePicksDeferredCdpQueue
}

function Get-ScheduledBoardList {
    $win = $Window
    $py = @"
import json
from utils.pp_boards import boards_for_run
rows = []
for b in boards_for_run("$Date", window="$win"):
    rows.append({
        "sport": b.sport,
        "board": b.board,
        "league_id": b.league_id,
        "output_folder": b.output_folder,
        "period": b.period,
    })
print(json.dumps(rows))
"@
    $raw = & py -3.14 -c $py
    if ($LASTEXITCODE -ne 0 -or -not $raw) {
        throw "boards_for_run failed"
    }
    return @($raw | ConvertFrom-Json)
}

function Test-ScheduledAllowBoard {
    param($Board)
    $allowRaw = "$($env:PROPORACLE_PP_FETCH_SPORTS)".Trim()
    if (-not $allowRaw) { return $true }
    $allow = @($allowRaw -split '[\s,]+' | ForEach-Object { "$_".Trim().ToUpperInvariant() } | Where-Object { $_ })
    if ($allow.Count -eq 0) { return $true }
    $board = "$($Board.board)".ToUpperInvariant()
    $sport = "$($Board.sport)".ToUpperInvariant()
    return ($board -in $allow -or $sport -in $allow)
}

function Get-ScheduledCsvRows {
    param([string]$CsvPath)
    if (-not $CsvPath -or -not (Test-Path -LiteralPath $CsvPath)) { return 0 }
    try {
        $n = @(Import-Csv -LiteralPath $CsvPath).Count
        return [int]$n
    } catch {
        return 0
    }
}

function Test-ScheduledRefillSkip {
    param([string]$Board, [string]$CsvPath, [bool]$Period)
    if (-not $RefillOnly) { return $false }
    $rows = Get-ScheduledCsvRows -CsvPath $CsvPath
    if ($Period -or $rows -le 0) { return $false }
    $statusPath = Join-Path (Split-Path -Parent $CsvPath) "step1_fetch_status.json"
    if (-not (Test-Path -LiteralPath $statusPath)) { return $false }
    try {
        $st = Get-Content -LiteralPath $statusPath -Raw -Encoding utf8 | ConvertFrom-Json
    } catch {
        return $false
    }
    $status = "$($st.status)".Trim().ToLowerInvariant()
    $at = "$($st.at)".Trim()
    $fresh = ($status -eq "ok" -and $rows -gt 0 -and $at.StartsWith($Date) -and $at -match 'T(0[4-9]|1[0-9]|2[0-3]):')
    if ($fresh) {
        Write-Host "[PP-HTTP] $Board SKIP refill -- fresh ok n=$rows at=$at" -ForegroundColor DarkGray
        return $true
    }
    return $false
}

function Test-ScheduledLogBlocked {
    param([string]$Text)
    if ((Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue) -and (Test-PrizePicksFetchBlockedNow)) {
        return $true
    }
    if (Get-Command Test-PrizePicksHttpBlockedText -ErrorAction SilentlyContinue) {
        return (Test-PrizePicksHttpBlockedText -Text $Text)
    }
    return [bool]($Text -match '\[403\]|HTTP_403|403 Forbidden|\[DataDome\]|skipped: cooldown')
}

$boards = @(Get-ScheduledBoardList | Where-Object { Test-ScheduledAllowBoard $_ })
Write-Host ("[PP-HTTP] sequential manual commands  date={0} window={1} boards={2}" -f $Date, $(if ($Window) { $Window } else { "-" }), $boards.Count) -ForegroundColor Cyan

$logDir = Join-Path $Root "logs"
if (-not (Test-Path -LiteralPath $logDir)) { New-Item -ItemType Directory -Force -Path $logDir | Out-Null }
$stampName = if ($Window) { $Window } else { "RUN" }
$failed = 0
$fetched = 0
$index = 0

foreach ($board in $boards) {
    $index++
    $name = "$($board.board)".ToUpperInvariant()
    $spec = Get-PpManualStep1Spec -Board $name -Date $Date -LeagueId "$($board.league_id)" -OutputFolder "$($board.output_folder)" -RepoRoot $Root -TennisDate $TennisDate
    if (-not $spec) {
        Write-Host "[PP-HTTP] $name SKIP -- no manual command" -ForegroundColor Yellow
        continue
    }
    $cmd = "py -3.14 -u $($spec.ScriptRel) $($spec.Args -join ' ')"
    if ($PrintOnly) {
        Write-Host ("[PP-HTTP] {0}/{1} {2} cwd={3}" -f $index, $boards.Count, $name, $spec.WorkDir)
        Write-Host "        CMD: $cmd"
        continue
    }
    if ((Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue) -and (Test-PrizePicksFetchBlockedNow)) {
        Write-Host "[PP-HTTP] STOP -- cooldown/403 abort; remaining boards not fetched" -ForegroundColor Yellow
        break
    }
    if (Test-ScheduledRefillSkip -Board $name -CsvPath $spec.OutputPath -Period ([bool]$board.period)) {
        continue
    }
    if ($index -gt 1 -and $fetched -gt 0) {
        $gap = 60
        Write-Host "[PP-HTTP] gap ${gap}s before $name" -ForegroundColor DarkGray
        Start-Sleep -Seconds $gap
    }

    $outDir = Split-Path -Parent $spec.OutputPath
    if (-not (Test-Path -LiteralPath $outDir)) { New-Item -ItemType Directory -Force -Path $outDir | Out-Null }

    $log = Join-Path $logDir ("sched_pp_http_{0}_{1}_{2}.log" -f $Date, $stampName, $name)
    $err = "$log.err"
    "START $(Get-Date -Format o) $cmd" | Set-Content -LiteralPath $log -Encoding utf8
    Write-Host ("[PP-HTTP] {0}/{1} {2}" -f $index, $boards.Count, $name) -ForegroundColor Cyan
    Write-Host "        CMD: $cmd" -ForegroundColor DarkGray
    Write-Host "        cwd: $($spec.WorkDir)" -ForegroundColor DarkGray
    Write-Host "        log: $log" -ForegroundColor DarkGray

    $argList = @("-3.14", "-u", $spec.ScriptRel) + @($spec.Args)
    $proc = Start-Process -FilePath "py" -ArgumentList $argList -WorkingDirectory $spec.WorkDir `
        -RedirectStandardOutput $log -RedirectStandardError $err -WindowStyle Hidden -PassThru
    $timeoutSec = [int]$spec.TimeoutSec
    if ($timeoutSec -gt 240) { $timeoutSec = 240 }
    $finished = $proc.WaitForExit([Math]::Max(5, $timeoutSec) * 1000)
    $exit = 124
    if (-not $finished) {
        try { & taskkill.exe /PID $proc.Id /T /F | Out-Null } catch { }
        try { $proc.Kill() } catch { }
        try { [void]$proc.WaitForExit(5000) } catch { }
        Add-Content -LiteralPath $log -Value ("TIMEOUT after {0}s -- killed hung step1 process tree" -f $timeoutSec) -Encoding utf8
        Write-Host ("        TIMEOUT after {0}s -- log kept at {1}" -f $timeoutSec, $log) -ForegroundColor Yellow
    } else {
        $exit = [int]$proc.ExitCode
    }
    $fetched++

    $text = ""
    if (Test-Path -LiteralPath $log) { $text += (Get-Content -LiteralPath $log -Raw -ErrorAction SilentlyContinue) }
    if (Test-Path -LiteralPath $err) { $text += "`n" + (Get-Content -LiteralPath $err -Raw -ErrorAction SilentlyContinue) }
    $rows = Get-ScheduledCsvRows -CsvPath $spec.OutputPath
    $blocked = Test-ScheduledLogBlocked -Text $text

    if ($blocked) {
        if (Get-Command Write-Step1FetchStatus -ErrorAction SilentlyContinue) {
            Write-Step1FetchStatus -OutputPath $spec.OutputPath -Status failed -SportLabel $name -Reason "http_403" -PipelineDate $Date -Blocked $true
        } elseif (Get-Command Set-PrizePicksFetchAbort -ErrorAction SilentlyContinue) {
            Set-PrizePicksFetchAbort -Reason ("http_403:{0}" -f $name)
        } else {
            $env:PROPORACLE_PP_FETCH_ABORT = "1"
        }
        Write-Host "[PP-HTTP] $name HTTP 403 -- stop all PrizePicks traffic" -ForegroundColor Yellow
        $failed++
        break
    }

    if ($finished -and $exit -eq 0 -and $rows -gt 0) {
        if (Get-Command Write-Step1FetchStatus -ErrorAction SilentlyContinue) {
            Write-Step1FetchStatus -OutputPath $spec.OutputPath -Status ok -SportLabel $name -Reason "http_ok" -PipelineDate $Date
        }
        Write-Host "[PP-HTTP] $name OK rows=$rows" -ForegroundColor Green
        # Moved NBA lines go live now instead of after every sport is fetched and scored.
        # No PrizePicks traffic, and the 60s gap before the next board still applies.
        $fastLines = Join-Path $PSScriptRoot "Publish-FastLines.ps1"
        if ($name -eq "NBA" -and (Test-Path -LiteralPath $fastLines)) {
            & pwsh -NoProfile -File $fastLines -Date $Date -RepoRoot $Root
        }
        continue
    }
    if ($finished -and $exit -eq 0 -and $rows -le 0) {
        if (Get-Command Write-Step1FetchStatus -ErrorAction SilentlyContinue) {
            Write-Step1FetchStatus -OutputPath $spec.OutputPath -Status no_slate -SportLabel $name -Reason "empty_file" -PipelineDate $Date
        }
        Write-Host "[PP-HTTP] $name OK -- 0 props (no slate)" -ForegroundColor DarkGray
        continue
    }

    $reason = if (-not $finished) { "http_timeout" } else { "http_exit_${exit}" }
    if (Get-Command Write-Step1FetchStatus -ErrorAction SilentlyContinue) {
        Write-Step1FetchStatus -OutputPath $spec.OutputPath -Status failed -SportLabel $name -Reason $reason -PipelineDate $Date
    }
    Write-Host "[PP-HTTP] $name HTTP failed (exit $exit rows=$rows) -- staying on HTTP, Chrome stays closed" -ForegroundColor Yellow
    $failed++
}

$stampDir = Join-Path $Root "data\cache"
if (-not (Test-Path -LiteralPath $stampDir)) { New-Item -ItemType Directory -Force -Path $stampDir | Out-Null }
$stamp = [ordered]@{
    date    = $Date
    window  = $Window
    boards  = @($boards | ForEach-Object { $_.board })
    failed  = $failed
    print   = [bool]$PrintOnly
    at      = (Get-Date).ToString("yyyy-MM-ddTHH:mm:ss")
}
($stamp | ConvertTo-Json -Compress) | Set-Content -LiteralPath (Join-Path $stampDir "pp_scheduled_http_latest.json") -Encoding utf8

if ($PrintOnly) { exit 0 }
if ((Get-Command Test-PrizePicksFetchBlockedNow -ErrorAction SilentlyContinue) -and (Test-PrizePicksFetchBlockedNow)) { exit 2 }
exit 0
