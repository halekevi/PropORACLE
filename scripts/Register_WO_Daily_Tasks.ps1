#requires -Version 5.1
<#
.SYNOPSIS
  Register WO master ticket tasks for a slate date (CURSOR_MASTER_DIRECTIVE).

  Default slate 2026-11-01:
    - 9:00 AM ET  Final rebuild (logs through yesterday, fetch boards, NFL freeze, TICKETS_*.md)
    - 12:00 PM ET Tip-filter ticket rebuild
    - 4:00 PM ET  Tip-filter ticket rebuild

  One-shot tasks for that calendar day (re-run this script to replace).
#>
param(
    [string]$Date = "2026-11-01"
)

$Root = Split-Path $PSScriptRoot -Parent
$Script = Join-Path $Root "scripts\run_daily_wo.ps1"
if (-not (Test-Path $Script)) { Write-Error "Missing $Script"; exit 1 }

$pwsh = $null
foreach ($cand in @(
    (Get-Command pwsh.exe -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source),
    "$env:ProgramFiles\PowerShell\7\pwsh.exe",
    (Get-Command powershell.exe -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source)
)) {
    if ($cand -and (Test-Path $cand)) { $pwsh = $cand; break }
}
if (-not $pwsh) { Write-Error "No pwsh/powershell"; exit 1 }

function Register-OneShot {
    param(
        [string]$TaskName,
        [string]$AtTime,   # HH:mm
        [string]$ExtraArgs,
        [string]$Description
    )
    $existing = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($existing) {
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
        Write-Host "Removed existing: $TaskName" -ForegroundColor Yellow
    }
    $arg = "-NoProfile -ExecutionPolicy Bypass -File `"$Script`" -Date $Date $ExtraArgs"
    $action = New-ScheduledTaskAction -Execute $pwsh -Argument $arg -WorkingDirectory $Root
    # One-shot on $Date at AtTime local (machine should be ET)
    $start = [datetime]::ParseExact("$Date $AtTime", "yyyy-MM-dd HH:mm", $null)
    if ($start -lt (Get-Date)) {
        Write-Host "SKIP past trigger $TaskName at $start" -ForegroundColor DarkYellow
        return
    }
    $trigger = New-ScheduledTaskTrigger -Once -At $start
    $settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -StartWhenAvailable
    $principal = New-ScheduledTaskPrincipal -UserId $env:USERNAME -LogonType Interactive -RunLevel Limited
    try {
        Register-ScheduledTask -TaskName $TaskName -Action $action -Trigger $trigger -Settings $settings `
            -Principal $principal -Description $Description -Force | Out-Null
        Write-Host "Registered $TaskName → $start" -ForegroundColor Green
        Write-Host "  $arg" -ForegroundColor DarkGray
    } catch {
        Write-Host "FAILED $TaskName : $_" -ForegroundColor Red
        # Fallback: schtasks.exe
        $tr = "`"$pwsh`" $arg"
        schtasks /Create /TN $TaskName /TR $tr /SC ONCE /ST $AtTime /SD $Date /F /RL LIMITED 2>&1 | ForEach-Object { Write-Host $_ }
    }
}

Register-OneShot -TaskName "PropORACLE WO Final 9AM $Date" -AtTime "09:00" `
    -ExtraArgs "-Mode Final -FetchBoards" `
    -Description "WO master Final: refresh logs through yesterday, fetch boards, NFL freeze, TICKETS_$Date.md"

Register-OneShot -TaskName "PropORACLE WO TipRefresh 12PM $Date" -AtTime "12:00" `
    -ExtraArgs "-Mode TipRefresh" `
    -Description "WO tip-filter + ticket rebuild (12 PM ET)"

Register-OneShot -TaskName "PropORACLE WO TipRefresh 4PM $Date" -AtTime "16:00" `
    -ExtraArgs "-Mode TipRefresh" `
    -Description "WO tip-filter + ticket rebuild (4 PM ET)"

Write-Host ""
Write-Host "Verify:" -ForegroundColor Cyan
Get-ScheduledTask -TaskName "PropORACLE WO *" -ErrorAction SilentlyContinue |
    ForEach-Object { "{0}  State={1}" -f $_.TaskName, $_.State }
exit 0
