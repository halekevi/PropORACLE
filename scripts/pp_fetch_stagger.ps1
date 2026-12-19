# PrizePicks fetch-slot helpers: single-thread step1, overlap Steps 4-8 with stagger wait.
# Dot-source from run_pipeline.ps1 / prizepicks_step1_cascade.ps1.
# Local slot stamp + named mutex only -- no PrizePicks network I/O.

$script:PropOraclePpFetchMutexName = "Global\PropORACLE_PpFetchSlot"
$script:PropOraclePpFetchMutex = $null

function Get-PropOracleRepoRoot {
    if ("$($env:PROPORACLE_REPO)".Trim()) { return "$($env:PROPORACLE_REPO)".Trim() }
    if ($PSScriptRoot) { return (Split-Path -Parent $PSScriptRoot) }
    return (Get-Location).Path
}

function Get-PropOraclePpFetchSlotPath {
    param([string]$RepoRoot = "")
    if (-not "$RepoRoot".Trim()) { $RepoRoot = Get-PropOracleRepoRoot }
    return (Join-Path $RepoRoot "data\cache\pp_fetch_slot.json")
}

function Read-PropOraclePpFetchSlot {
    param([string]$RepoRoot = "")
    $slot = Get-PropOraclePpFetchSlotPath -RepoRoot $RepoRoot
    if (-not (Test-Path -LiteralPath $slot)) { return $null }
    try { return (Get-Content -LiteralPath $slot -Raw -Encoding utf8 | ConvertFrom-Json) } catch { return $null }
}

function Write-PropOraclePpFetchSlot {
    param(
        [Parameter(Mandatory)]$Payload,
        [string]$RepoRoot = ""
    )
    $slot = Get-PropOraclePpFetchSlotPath -RepoRoot $RepoRoot
    $dir = Split-Path -Parent $slot
    if (-not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }
    ($Payload | ConvertTo-Json -Compress) | Set-Content -LiteralPath $slot -Encoding utf8
}

function Get-PropOraclePpFetchOrderPath {
    param([string]$RepoRoot = "")
    if (-not "$RepoRoot".Trim()) { $RepoRoot = Get-PropOracleRepoRoot }
    return (Join-Path $RepoRoot "data\cache\pp_fetch_order.json")
}

function Get-PropOraclePpFetchOrderList {
    $raw = "$([Environment]::GetEnvironmentVariable('PROPORACLE_PP_FETCH_SPORTS'))".Trim()
    $list = New-Object System.Collections.Generic.List[string]
    if (-not $raw) { return @() }
    foreach ($p in ($raw -split "[,\s]+")) {
        $t = "$p".Trim().ToUpperInvariant()
        if ($t -and -not $list.Contains($t)) { [void]$list.Add($t) }
    }
    return @($list)
}

function Read-PropOraclePpFetchOrder {
    param([string]$RepoRoot = "")
    $path = Get-PropOraclePpFetchOrderPath -RepoRoot $RepoRoot
    if (-not (Test-Path -LiteralPath $path)) { return $null }
    try { return (Get-Content -LiteralPath $path -Raw -Encoding utf8 | ConvertFrom-Json) } catch { return $null }
}

function Write-PropOraclePpFetchOrder {
    param($Payload, [string]$RepoRoot = "")
    $path = Get-PropOraclePpFetchOrderPath -RepoRoot $RepoRoot
    $dir = Split-Path -Parent $path
    if (-not (Test-Path -LiteralPath $dir)) {
        New-Item -ItemType Directory -Path $dir -Force | Out-Null
    }
    ($Payload | ConvertTo-Json -Compress -Depth 5) | Set-Content -LiteralPath $path -Encoding utf8
}

function Initialize-PropOraclePpFetchOrder {
    param([string]$RepoRoot = "")
    if (-not "$RepoRoot".Trim()) { $RepoRoot = Get-PropOracleRepoRoot }
    $order = @(Get-PropOraclePpFetchOrderList)
    if ($order.Count -eq 0) {
        $env:PROPORACLE_PP_FETCH_ORDER_ACTIVE = ""
        return
    }
    $env:PROPORACLE_PP_FETCH_ORDER_ACTIVE = "1"
    Write-PropOraclePpFetchOrder -RepoRoot $RepoRoot -Payload ([ordered]@{
        order = @($order)
        done  = @()
    })
}

function Complete-PropOraclePpFetchTurn {
    param(
        [Parameter(Mandatory)][string]$Sport,
        [string]$RepoRoot = ""
    )
    if ("$($env:PROPORACLE_PP_FETCH_ORDER_ACTIVE)".Trim() -ne "1") { return }
    if (-not "$RepoRoot".Trim()) { $RepoRoot = Get-PropOracleRepoRoot }
    $sp = "$Sport".Trim().ToUpperInvariant()
    if (-not $sp) { return }
    $created = $false
    $mutex = $null
    try {
        $mutex = New-Object System.Threading.Mutex($false, "Global\PropORACLE_PpFetchOrder", [ref]$created)
        [void]$mutex.WaitOne([TimeSpan]::FromSeconds(30))
        $cur = Read-PropOraclePpFetchOrder -RepoRoot $RepoRoot
        if ($null -eq $cur) { return }
        $order = @($cur.order)
        if ($order -notcontains $sp) { return }
        $done = @()
        if ($null -ne $cur.done) { $done = @($cur.done) }
        if ($done -notcontains $sp) { $done += $sp }
        Write-PropOraclePpFetchOrder -RepoRoot $RepoRoot -Payload ([ordered]@{
            order = @($order)
            done  = @($done)
        })
    } catch {
    } finally {
        if ($null -ne $mutex) {
            try { [void]$mutex.ReleaseMutex() } catch { }
            try { $mutex.Dispose() } catch { }
        }
    }
}

function Wait-PropOraclePpFetchTurn {
    param(
        [Parameter(Mandatory)][string]$Sport,
        [string]$RepoRoot = "",
        [int]$TimeoutSec = 3600
    )
    if ("$($env:PROPORACLE_PP_FETCH_ORDER_ACTIVE)".Trim() -ne "1") { return }
    if (-not "$RepoRoot".Trim()) { $RepoRoot = Get-PropOracleRepoRoot }
    $sp = "$Sport".Trim().ToUpperInvariant()
    $order = @(Get-PropOraclePpFetchOrderList)
    if ($order.Count -eq 0 -or ($order -notcontains $sp)) { return }
    $waited = 0
    while ($true) {
        $cur = Read-PropOraclePpFetchOrder -RepoRoot $RepoRoot
        $done = @()
        if ($null -ne $cur -and $null -ne $cur.done) { $done = @($cur.done) }
        $next = $null
        foreach ($item in $order) {
            if ($done -notcontains $item) { $next = $item; break }
        }
        if (-not $next -or $next -eq $sp) { return }
        if ($waited -ge $TimeoutSec) {
            Write-Host "[pp-fetch-order] WARN $sp waited ${TimeoutSec}s for $next -- continuing" -ForegroundColor Yellow
            return
        }
        Start-Sleep -Seconds 2
        $waited += 2
    }
}

function Enter-PropOraclePpFetchSlot {
    <#
      Acquire the machine-wide PP fetch mutex and mark slot state=fetching.
      Blocks if another sport is still inside step1 (keeps PP single-threaded).
      When a soft-pull order is active, wait for this sport's turn first.
    #>
    param(
        [Parameter(Mandatory)][string]$Sport,
        [string]$RepoRoot = "",
        [int]$TimeoutSec = 3600
    )
    if (-not "$RepoRoot".Trim()) { $RepoRoot = Get-PropOracleRepoRoot }
    Wait-PropOraclePpFetchTurn -Sport $Sport -RepoRoot $RepoRoot -TimeoutSec $TimeoutSec
    $created = $false
    $mutex = $null
    try {
        $mutex = New-Object System.Threading.Mutex($false, $script:PropOraclePpFetchMutexName, [ref]$created)
    } catch {
        Write-Host "[pp-fetch-slot] WARN mutex unavailable ($($_.Exception.Message)) -- stamp only" -ForegroundColor Yellow
    }
    if ($null -ne $mutex) {
        $ok = $false
        try { $ok = $mutex.WaitOne([TimeSpan]::FromSeconds([Math]::Max(1, $TimeoutSec))) } catch { $ok = $false }
        if (-not $ok) {
            throw "Timed out waiting for PropORACLE PP fetch slot ($Sport after ${TimeoutSec}s)"
        }
        $script:PropOraclePpFetchMutex = $mutex
    }
    Write-PropOraclePpFetchSlot -RepoRoot $RepoRoot -Payload ([ordered]@{
        state        = "fetching"
        sport        = "$Sport".Trim().ToUpperInvariant()
        started_unix = [double][DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        ended_unix   = $null
        pid          = $PID
    })
}

function Exit-PropOraclePpFetchSlot {
    param(
        [string]$Sport = "",
        [string]$RepoRoot = ""
    )
    if (-not "$RepoRoot".Trim()) { $RepoRoot = Get-PropOracleRepoRoot }
    $prev = Read-PropOraclePpFetchSlot -RepoRoot $RepoRoot
    $sportOut = if ("$Sport".Trim()) { "$Sport".Trim().ToUpperInvariant() }
                elseif ($null -ne $prev -and "$($prev.sport)".Trim()) { "$($prev.sport)".Trim().ToUpperInvariant() }
                else { "" }
    $started = if ($null -ne $prev) { $prev.started_unix } else { $null }
    Write-PropOraclePpFetchSlot -RepoRoot $RepoRoot -Payload ([ordered]@{
        state        = "idle"
        sport        = $sportOut
        started_unix = $started
        ended_unix   = [double][DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
        pid          = $PID
    })
    if ($null -ne $script:PropOraclePpFetchMutex) {
        try { [void]$script:PropOraclePpFetchMutex.ReleaseMutex() } catch { }
        try { $script:PropOraclePpFetchMutex.Dispose() } catch { }
        $script:PropOraclePpFetchMutex = $null
    }
    if ($sportOut) {
        Complete-PropOraclePpFetchTurn -Sport $sportOut -RepoRoot $RepoRoot
    }
}

function Get-PropOraclePpFetchStaggerWaitSec {
    <#
      Seconds to sleep so the next PP fetch starts >= StaggerSec after last fetch end.
    #>
    param(
        [int]$StaggerSec = 180,
        [string]$RepoRoot = ""
    )
    if ($StaggerSec -le 0) { return 0.0 }
    $slot = Read-PropOraclePpFetchSlot -RepoRoot $RepoRoot
    if ($null -eq $slot -or $null -eq $slot.ended_unix -or "$($slot.ended_unix)".Trim() -eq "") {
        return [double]$StaggerSec
    }
    try {
        $ended = [double]$slot.ended_unix
    } catch {
        return [double]$StaggerSec
    }
    $now = [double][DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    $elapsed = $now - $ended
    return [Math]::Max(0.0, [double]$StaggerSec - $elapsed)
}
