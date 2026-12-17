# ============================================================
#  Register_Daily_Task.ps1
#  PropOracle automation scheduler (five PrizePicks fetches a day):
#   - 9:00 PM  day-ahead fetch + live /tickets for Eastern tomorrow (look / build tickets the night before)
#   - 1:00 AM  overnight update vs 9PM (skip rebuild when unchanged; no grader)
#   - 3:00 AM  grader + A1 historical actuals (yesterday's games are final)
#   - 5:00 AM  early-morning juice-window refetch + line snapshot + live payout CDP + publish
#     (task fires 3:45 so soft pulls finish by ~5AM; morning Goblin ladder fill retired)
#   - 2:00 PM  Goblin ladder fill after Standard/original lines often move (fresh Δ; sole ladder window)
#   - 10:30 AM fetch before the PrizePicks morning line moves (rebuild + patch tickets)
#   - 4:30 PM  afternoon line-move pass before the 7pm boards
#   - 11:00 PM / 9:00 AM / 6:00 PM  injury refresh (night, morning before 10:30 + early games, before evening games; no PP fetch)
#   - 9:45 AM  late-morning board/line catch-up (after 3:45; catches late NBA/shooting)
#   Retired: Daily 8AM, Refresh 9AM / 1PM, MLB Fill 11PM/12AM, Injuries T-60 / 6PM,
#   Tennis Early 3AM, Grader 1AM. Line changes are archived on every fetch.
#   Each 9PM+ refresh publishes live tickets/slate JSON to origin/main (site + Railway).
#
# CDP payout scrape runs at 9PM, 1AM, 5AM, 10:30 and 4:30.
# Standalone 11:00 / 15:00 Payout CDP tasks are retired (use refresh path or manual).
#
# FD/DK/UD book-line ladder capture (run_book_line_capture.ps1) also runs on those
# windows soft-fail until ladders are complete — disable with data/cache/book_line_capture_off.flag.
#
# Each task opens ONE visible PowerShell console via Launch_Scheduled_OnSecondary.ps1
# (off the primary/gaming monitor). Do NOT wrap with cmd.exe "start /wait".
# Requires "Run only when user is logged on".
#
# Run from PropORACLE_main_cp\scripts (Task Scheduler must not point at a feature branch).
# Re-running replaces tasks so paths stay in sync after moving the clone off OneDrive.
# ============================================================

$PipelineRoot = Split-Path -Parent $PSScriptRoot
# Prefer pwsh (UTF-8 / PS7). Windows PowerShell 5.1 mis-parses UTF-8 em-dashes in wrappers.
$PowerShellExe = $null
foreach ($cand in @(
    (Get-Command pwsh.exe -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source),
    "$env:ProgramFiles\PowerShell\7\pwsh.exe",
    (Get-Command powershell.exe -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source)
)) {
    if ($cand -and (Test-Path -LiteralPath $cand)) { $PowerShellExe = $cand; break }
}
if (-not $PowerShellExe) {
    Write-Error "No pwsh.exe/powershell.exe found"
    exit 1
}
Write-Host "Registering tasks with: $PowerShellExe" -ForegroundColor Cyan
Write-Host "Windows: one visible console (pwsh.exe directly; no cmd start wrapper)" -ForegroundColor Cyan

$ScriptDayAhead = Join-Path $PipelineRoot "scripts\run_daily_day_ahead.ps1"
$ScriptMlbFill = Join-Path $PipelineRoot "scripts\run_mlb_day_ahead_fill.ps1"
$Script1 = Join-Path $PipelineRoot "scripts\run_daily_1am.ps1"
$ScriptGrader = Join-Path $PipelineRoot "scripts\run_grader_evening.ps1"
$Script5 = Join-Path $PipelineRoot "scripts\run_daily_5am.ps1"
$Script8 = Join-Path $PipelineRoot "scripts\run_daily_8am.ps1"
$ScriptRefresh = Join-Path $PipelineRoot "scripts\run_refresh_with_log.ps1"
$ScriptInjuries = Join-Path $PipelineRoot "scripts\run_injuries.ps1"
$ScriptInjuryRefresh = Join-Path $PipelineRoot "scripts\run_injury_refresh.ps1"
$ScriptLadderFill = Join-Path $PipelineRoot "scripts\run_ladder_fill.ps1"
$ScriptPromoWatch = Join-Path $PipelineRoot "scripts\run_promo_watcher.ps1"
$ScriptPublishPreflight = Join-Path $PipelineRoot "scripts\check_publish_tree_preflight.ps1"

foreach ($s in @($ScriptDayAhead, $ScriptMlbFill, $Script1, $ScriptGrader, $Script5, $Script8, $ScriptRefresh, $ScriptInjuries, $ScriptInjuryRefresh, $ScriptLadderFill, $ScriptPromoWatch, $ScriptPublishPreflight, (Join-Path $PipelineRoot "scripts\Publish-LiveSite.ps1"))) {
    if (-not (Test-Path $s)) {
        Write-Error "Required script missing: $s"
        exit 1
    }
}

# Legacy tasks to remove (superseded schedule).
$LegacyTasksToRemove = @(
    "PropORACLE Daily Pipeline",
    "PropOracle - Daily 4AM",
    "PropOracle - Grader 5AM",
    "PropOracle - Daily 7AM",
    "PropOracle - Refresh 11AM",
    # Overnight cluster: tennis-only 3AM and 5AM daily retired; grader moved 1AM → 3AM
    "PropOracle - Tennis Early 3AM",
    "PropOracle - Grader 1AM",
    # CDP only rides with fetch/refresh — no standalone payout timers
    "PropOracle - Payout CDP",
    "PropOracle - Payout CDP Update",
    # Extra overnight graders removed — keep only Grader 3AM
    "PropOracle - Grader 7PM",
    "PropOracle - Grader 8PM",
    "PropOracle - Grader 9PM",
    "PropOracle - Grader 10PM",
    "PropOracle - Grader 11PM",
    "PropOracle - Grader 12AM"
)
foreach ($legacy in $LegacyTasksToRemove) {
    $existing = Get-ScheduledTask -TaskName $legacy -ErrorAction SilentlyContinue
    if ($existing) {
        Unregister-ScheduledTask -TaskName $legacy -Confirm:$false
        Write-Host "Removed legacy task: $legacy" -ForegroundColor Yellow
    }
}

function Register-PropTask {
    param(
        [string]$TaskName,
        [string]$Description,
        [string]$ScriptPath,
        [string]$At,
        [string]$ExtraArgs = "",
        [TimeSpan]$RepetitionInterval = [TimeSpan]::Zero,
        [TimeSpan]$RepetitionDuration = [TimeSpan]::Zero,
        [TimeSpan]$ExecutionTimeLimit = (New-TimeSpan -Hours 4)
    )

    # One console only: Task Scheduler runs pwsh via Launch_Scheduled_OnSecondary
    # so the window stays visible but parks off the primary/gaming monitor.
    $launcher = Join-Path $PipelineRoot "scripts\Launch_Scheduled_OnSecondary.ps1"
    $extra = $ExtraArgs.Trim()
    $psArgs = "-NoProfile -ExecutionPolicy Bypass -File `"$launcher`" -File `"$ScriptPath`" -WindowTitle `"$TaskName`""
    if ($extra) { $psArgs = "$psArgs -ExtraArgs `"$extra`"" }

    $action = New-ScheduledTaskAction `
        -Execute $PowerShellExe `
        -Argument $psArgs `
        -WorkingDirectory $PipelineRoot

    # Eastern wall-clock: StartBoundary with NO offset / Z so Task Scheduler keeps
    # local ET time across DST (SynchronizeAcrossTimeZones stays false). A baked
    # -04:00/-05:00 offset is what made 1AM fire at midnight after the fall-back.
    $atTs = [TimeSpan]::Parse($At)
    $trigger = New-ScheduledTaskTrigger -Daily -At $At
    $trigger.StartBoundary = (Get-Date).Date.Add($atTs).ToString("yyyy-MM-ddTHH:mm:ss")
    try {
        if ($null -ne $trigger.PSObject.Properties["SynchronizeAcrossTimeZones"]) {
            $trigger.SynchronizeAcrossTimeZones = $false
        }
    } catch { }
    if ($RepetitionInterval -gt [TimeSpan]::Zero) {
        $dur = if ($RepetitionDuration -gt [TimeSpan]::Zero) { $RepetitionDuration } else { (New-TimeSpan -Hours 12) }
        $trigger.Repetition = (New-ScheduledTaskTrigger -Once -At $At `
            -RepetitionInterval $RepetitionInterval `
            -RepetitionDuration $dur).Repetition
    }
    $settings = New-ScheduledTaskSettingsSet `
        -ExecutionTimeLimit $ExecutionTimeLimit `
        -RestartCount 2 `
        -RestartInterval (New-TimeSpan -Minutes 15) `
        -StartWhenAvailable `
        -RunOnlyIfNetworkAvailable `
        -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries `
        -MultipleInstances IgnoreNew `
        -WakeToRun

    # Interactive keeps the visible PowerShell windows. "Run whether logged on
    # or not" (S4U/Password) needs an elevated admin re-register — do that
    # separately; a non-elevated S4U attempt unregisters then fails and drops the task.
    $principal = New-ScheduledTaskPrincipal `
        -UserId $env:USERNAME `
        -LogonType Interactive `
        -RunLevel Limited

    $running = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($running -and $running.State -eq "Running") {
        Write-Host "  SKIP re-register (currently Running): $TaskName — will pick up new script on next fire" -ForegroundColor Yellow
        return
    }

    Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false -ErrorAction SilentlyContinue
    try {
        Register-ScheduledTask `
            -TaskName $TaskName `
            -Description $Description `
            -Action $action `
            -Trigger $trigger `
            -Settings $settings `
            -Principal $principal `
            -Force | Out-Null
    } catch {
        # S4U often needs elevation; fall back to Interactive so the task still exists.
        $principal = New-ScheduledTaskPrincipal `
            -UserId $env:USERNAME `
            -LogonType Interactive `
            -RunLevel Limited
        Register-ScheduledTask `
            -TaskName $TaskName `
            -Description $Description `
            -Action $action `
            -Trigger $trigger `
            -Settings $settings `
            -Principal $principal `
            -Force | Out-Null
        Write-Host "  WARN: $TaskName registered Interactive (S4U denied)" -ForegroundColor Yellow
    }

    Write-Host "  Registered: $TaskName @ $At (visible window)" -ForegroundColor DarkGray
}

# 8:30 PM: buzz if publish-path code is dirty so it can be committed before 9 PM.
# Dec 9 + Dec 10 day-ahead publishes both died on tree-check from daytime Cursor WIP.
Register-PropTask `
    -TaskName "PropOracle - Publish Tree Preflight 830PM" `
    -Description "8:30 PM check_publish_tree: alert (ntfy critical) when publish-path files are dirty so 9PM Publish-LiveSite is not refused." `
    -ScriptPath $ScriptPublishPreflight `
    -At "20:30" `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 15)

Register-PropTask `
    -TaskName "PropOracle - DayAhead 9PM" `
    -Description "INITIAL scrape + live /tickets publish for Eastern tomorrow (soccer/tennis/etc.). MLB often empty until 11PM+. Opens visible PowerShell." `
    -ScriptPath $ScriptDayAhead `
    -At "21:00"

Register-PropTask `
    -TaskName "PropOracle - Daily 1AM" `
    -Description "Overnight update vs 9PM slate: fetch, skip rebuild when unchanged, per-sport when new props, payout CDP + publish. Opens visible PowerShell." `
    -ScriptPath $Script1 `
    -At "01:00"

Register-PropTask `
    -TaskName "PropOracle - Grader 3AM" `
    -Description "Overnight A1 historical actuals + grader for yesterday. Split from Daily 1AM so fetch and grade do not share RAM/CPU. Opens visible PowerShell." `
    -ScriptPath $ScriptGrader `
    -At "03:00"

Register-PropTask `
    -TaskName "PropOracle - Daily 5AM" `
    -Description "Juice-window update (fires 3:45 so soft PP pulls + pipeline finish by ~5AM): all-sport refetch + line snapshot + live payout CDP + publish. Skips grader/A1 when 3AM finished. No morning ladder fill (2PM only). Opens visible PowerShell." `
    -ScriptPath $Script5 `
    -At "03:45"

# Dual triggers: morning backup + afternoon after original/Standard lines often move.
Register-PropTask `
    -TaskName "PropOracle - Ladder Fill" `
    -Description "Goblin payout ladder fill via Chrome CDP. 2PM only (after midday line moves). Morning 6AM backup retired to cut PrizePicks CDP load. Opens visible PowerShell." `
    -ScriptPath $ScriptLadderFill `
    -At "14:00" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 1)

Register-PropTask `
    -TaskName "PropOracle - Refresh 945AM" `
    -Description "Morning board/line catch-up after 3:45 (~9:45). Fetch/refresh + payout CDP + live publish. Catches late NBA/shooting props and line moves." `
    -ScriptPath $ScriptRefresh `
    -At "09:45" `
    -ExtraArgs "-RunLabel 945AM"

# Soft-pull mid-day fetch is 945AM only. Keep 10:30 / 4:30 task shells Disabled.
Register-PropTask `
    -TaskName "PropOracle - Refresh 1030AM" `
    -Description "PP morning move window (~10:30-11). Optional; left Disabled on soft-pull schedule." `
    -ScriptPath $ScriptRefresh `
    -At "10:30" `
    -ExtraArgs "-RunLabel 1030AM"
Disable-ScheduledTask -TaskName "PropOracle - Refresh 1030AM" -ErrorAction SilentlyContinue | Out-Null

Register-PropTask `
    -TaskName "PropOracle - Refresh 430PM" `
    -Description "Evening lock for 7pm boards. Optional; left Disabled on soft-pull schedule." `
    -ScriptPath $ScriptRefresh `
    -At "16:30" `
    -ExtraArgs "-RunLabel 430PM"
Disable-ScheduledTask -TaskName "PropOracle - Refresh 430PM" -ErrorAction SilentlyContinue | Out-Null

# Light injury refresh: no PrizePicks fetch, no full pipeline. Waits for refresh.lock.
# 6PM injury retired — evening injury pass not needed on the soft-pull schedule.
foreach ($inj in @(@{ Name = "PropOracle - Injury Refresh 11PM"; At = "23:00"; Win = "11PM" },
                   @{ Name = "PropOracle - Injury Refresh 9AM"; At = "09:00"; Win = "9AM" })) {
    Register-PropTask `
        -TaskName $inj.Name `
        -Description "Injury collect + sidecars + board attach + Goblin-70/mixer rebuild from on-disk step8 + publish when slips change. No PP fetch." `
        -ScriptPath $ScriptInjuryRefresh `
        -At $inj.At `
        -ExtraArgs "-Window $($inj.Win)" `
        -ExecutionTimeLimit (New-TimeSpan -Hours 1)
}

foreach ($retired in @("PropOracle - MLB Fill 11PM", "PropOracle - MLB Fill 12AM", "PropOracle - Injuries T-60",
                      "PropOracle - Daily 8AM", "PropOracle - Refresh 9AM",
                      "PropOracle - Refresh 1PM", "PropOracle - Injury Refresh 6PM",
                      "PropOracle - Live Freshness")) {
    if (Get-ScheduledTask -TaskName $retired -ErrorAction SilentlyContinue) {
        Unregister-ScheduledTask -TaskName $retired -Confirm:$false
        Write-Host "  Removed retired task: $retired" -ForegroundColor Yellow
    }
}

# Hidden lightweight promo/taco watcher — every 3 hours 6:15 AM → ~12:15 PM (disk-only; no PP calls).
# No overnight / early-AM passes. Does not use Launch_Scheduled_OnSecondary.
if (Test-Path -LiteralPath $ScriptPromoWatch) {
    $promoName = "PropOracle - Promo Watcher"
    $existingPromo = Get-ScheduledTask -TaskName $promoName -ErrorAction SilentlyContinue
    if ($existingPromo) {
        Unregister-ScheduledTask -TaskName $promoName -Confirm:$false
    }
    $promoAction = New-ScheduledTaskAction `
        -Execute $PowerShellExe `
        -Argument "-NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File `"$ScriptPromoWatch`"" `
        -WorkingDirectory $PipelineRoot
    # 06:15, 09:15, 12:15; duration ends at 14:00 (no 12:15/3:15 AM, nothing after lunch).
    $promoTrigger = New-ScheduledTaskTrigger -Daily -At "06:15"
    $promoTrigger.Repetition = (New-ScheduledTaskTrigger -Once -At "06:15" `
        -RepetitionInterval (New-TimeSpan -Hours 3) `
        -RepetitionDuration (New-TimeSpan -Hours 7 -Minutes 45)).Repetition
    $promoSettings = New-ScheduledTaskSettingsSet `
        -AllowStartIfOnBatteries `
        -DontStopIfGoingOnBatteries `
        -StartWhenAvailable `
        -ExecutionTimeLimit (New-TimeSpan -Minutes 25) `
        -MultipleInstances IgnoreNew `
        -WakeToRun
    $promoPrincipal = New-ScheduledTaskPrincipal `
        -UserId $env:USERNAME `
        -LogonType Interactive `
        -RunLevel Limited
    Register-ScheduledTask `
        -TaskName $promoName `
        -Description "Discount/taco scan every 3h from 6:15 AM until ~12:15 PM from saved boards (no PrizePicks calls). Skips when refresh.lock is held. Alerts once on new Discount." `
        -Action $promoAction `
        -Trigger $promoTrigger `
        -Settings $promoSettings `
        -Principal $promoPrincipal `
        -Force | Out-Null
    Write-Host "  Registered: $promoName every 3h 06:15–~12:15 (hidden, WakeToRun)" -ForegroundColor DarkGray
}

# Windows Update active hours covering 9PM–5AM so WU does not reboot mid-window.
# Active hours max span is 18h on modern Windows — 21:00 → 15:00 next day covers 9PM–5AM.
try {
    $au = "HKLM:\SOFTWARE\Microsoft\WindowsUpdate\UX\Settings"
    if (-not (Test-Path $au)) { New-Item -Path $au -Force | Out-Null }
    New-ItemProperty -Path $au -Name "IsActiveHoursEnabled" -PropertyType DWord -Value 1 -Force | Out-Null
    New-ItemProperty -Path $au -Name "ActiveHoursStart" -PropertyType DWord -Value 21 -Force | Out-Null
    New-ItemProperty -Path $au -Name "ActiveHoursEnd" -PropertyType DWord -Value 15 -Force | Out-Null
    Write-Host "  Windows Update active hours set 21:00–15:00 (covers 9PM–5AM window)" -ForegroundColor DarkGray
} catch {
    Write-Host "  WARN: could not set WU active hours (need admin?): $($_.Exception.Message)" -ForegroundColor Yellow
}

Write-Host ""
Write-Host "Scheduler tasks registered (visible PowerShell windows)." -ForegroundColor Green
Write-Host "  - PropOracle - Publish Tree Preflight 830PM (dirty publish-path alert before 9PM)"
Write-Host "  - PropOracle - DayAhead 9PM (soccer/tennis/etc. tomorrow card)"
Write-Host "  - PropOracle - Daily 1AM (overnight update; skip rebuild when unchanged vs 9PM)"
Write-Host "  - PropOracle - Grader 3AM (A1 + yesterday grades; unchanged)"
Write-Host "  - PropOracle - Daily 5AM (juice-window update + live payout CDP + publish; fires 3:45)"
Write-Host "  - PropOracle - Ladder Fill (2PM only after original/Standard line moves)"
Write-Host "  - PropOracle - Refresh 945AM (late-morning board/line catch-up + publish)"
Write-Host "  - PropOracle - Refresh 1030AM / 430PM (optional; often Disabled)"
Write-Host "  - PropOracle - Injury Refresh 11PM / 9AM (no PP fetch; 6PM retired)"
Write-Host "  - PropOracle - Promo Watcher (every 3h 6:15 AM–12:15 PM, hidden; Discount/taco first-seen alert)"
Write-Host ""
Write-Host "CDP payout scrape: still on day-ahead / 3:45 daily path; Goblin ladder fill: 2PM only." -ForegroundColor Yellow
Write-Host "Injuries: also runs inside 5AM daily + each refresh (10:30 / 4:30). OUT hard-drops from tickets." -ForegroundColor Yellow
Write-Host "Promo watcher: scans live leagues for flash_sale/is_promo; skips during refresh.lock; 4s cooldown between boards." -ForegroundColor Yellow
Write-Host "8:30 PM preflight: ntfy critical when publish-path code is dirty (same guard as Publish-LiveSite tree-check)." -ForegroundColor Yellow
Write-Host "Removed: Tennis Early 3AM, Grader 1AM (now Grader 3AM), Daily 8AM, Payout CDP 11AM/3PM, extra graders 7PM–12AM" -ForegroundColor Yellow
Write-Host ""
Write-Host "Quick checks:"
Write-Host "  Get-ScheduledTask | Where-Object TaskName -like 'PropOracle -*' | Select-Object TaskName, State"
Write-Host "  Get-ScheduledTaskInfo -TaskName 'PropOracle - Publish Tree Preflight 830PM' | Select LastRunTime, LastTaskResult, NextRunTime"
Write-Host "  Get-ScheduledTaskInfo -TaskName 'PropOracle - Daily 1AM' | Select LastRunTime, LastTaskResult, NextRunTime"
Write-Host "  Get-ScheduledTaskInfo -TaskName 'PropOracle - Daily 5AM' | Select LastRunTime, LastTaskResult, NextRunTime"
Write-Host "  Get-ScheduledTaskInfo -TaskName 'PropOracle - Grader 3AM' | Select LastRunTime, LastTaskResult, NextRunTime"
Write-Host "  Get-ScheduledTaskInfo -TaskName 'PropOracle - Promo Watcher' | Select LastRunTime, LastTaskResult, NextRunTime"
Write-Host ""
Write-Host "Manual 1AM catchup:  pwsh -File scripts\Launch_Scheduled_OnSecondary.ps1 -File scripts\run_daily_1am.ps1 -WindowTitle 'PropOracle - Daily 1AM'" -ForegroundColor Cyan
Write-Host "Manual day-ahead:   pwsh -File scripts\Launch_DayAhead_Visible.ps1" -ForegroundColor Cyan
Write-Host "Manual MLB fill:    pwsh -File scripts\Launch_MlbDayAheadFill_Visible.ps1 -Window 11PM" -ForegroundColor Cyan
Write-Host "Manual payout CDP:  pwsh -File scripts\run_payout_cdp.ps1" -ForegroundColor Cyan
Write-Host "Manual FillMissing: pwsh -File scripts\run_payout_cdp_update.ps1" -ForegroundColor Cyan
Write-Host "Manual promo watch: pwsh -File scripts\run_promo_watcher.ps1" -ForegroundColor Cyan
