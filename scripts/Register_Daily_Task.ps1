# ============================================================
#  Register_Daily_Task.ps1
#  PropOracle automation scheduler. PrizePicks full runs every 4 hours:
#   - 9:00 PM  day-ahead fetch + live /tickets for Eastern tomorrow
#   - 1:00 AM  overnight full run (NBA period boards stay off)
#   - 5:00 AM  full run, including period boards
#   - 9:00 AM  full run
#   - 1:00 PM  full run
#   Each fetch uses the same sequential HTTP commands as the manual pulls,
#   one board at a time, 60s gap, and archives original lines plus
#   Standard/Goblin/Demon movement.
#   - 3:00 AM  grader + A1 historical actuals (yesterday's games are final)
#   - 9:00 AM  injury refresh (no PP fetch; waits if a fetch holds the lock)
#   Quiet from 10PM to 1AM: no new job starts in that gap. The 9PM day-ahead may
#   still be finishing, then the 1AM full run starts.
#   Retired: 3:45 early 5AM, 8AM refill, 10:30 / 4:30 refresh, Daily 5PM, Daily 8AM,
#   Refresh 9AM / 1PM, MLB Fill 11PM/12AM, Injuries T-60 / 6PM / 11PM,
#   Tennis Early 3AM, Grader 1AM.
#
# CDP payout scrape runs with each full window: 9PM, 1AM, 5AM, 9AM, 1PM.
# Standalone 11:00 / 15:00 Payout CDP tasks are retired (use refresh path or manual).
#
# FD/DK/UD book-line ladder capture (run_book_line_capture.ps1) also runs on those
# windows soft-fail until ladders are complete -- disable with data/cache/book_line_capture_off.flag.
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
$ScriptWindow = Join-Path $PipelineRoot "scripts\run_daily_window.ps1"
$ScriptInjuries = Join-Path $PipelineRoot "scripts\run_injuries.ps1"
$ScriptInjuryRefresh = Join-Path $PipelineRoot "scripts\run_injury_refresh.ps1"
$ScriptLadderFill = Join-Path $PipelineRoot "scripts\run_ladder_fill.ps1"
$ScriptPromoWatch = Join-Path $PipelineRoot "scripts\run_promo_watcher.ps1"
$ScriptPublishPreflight = Join-Path $PipelineRoot "scripts\check_publish_tree_preflight.ps1"
$ScriptFreeWindow = Join-Path $PipelineRoot "scripts\run_free_window.ps1"

foreach ($s in @($ScriptDayAhead, $ScriptMlbFill, $Script1, $ScriptGrader, $Script5, $ScriptWindow, $Script8, $ScriptRefresh, $ScriptInjuries, $ScriptInjuryRefresh, $ScriptLadderFill, $ScriptPromoWatch, $ScriptPublishPreflight, $ScriptFreeWindow, (Join-Path $PipelineRoot "scripts\Publish-LiveSite.ps1"))) {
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
    # CDP only rides with fetch/refresh -- no standalone payout timers
    "PropOracle - Payout CDP",
    "PropOracle - Payout CDP Update",
    # Extra overnight graders removed -- keep only Grader 3AM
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
    # or not" (S4U/Password) needs an elevated admin re-register -- do that
    # separately; a non-elevated S4U attempt unregisters then fails and drops the task.
    $principal = New-ScheduledTaskPrincipal `
        -UserId $env:USERNAME `
        -LogonType Interactive `
        -RunLevel Limited

    $running = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($running -and $running.State -eq "Running") {
        Write-Host "  SKIP re-register (currently Running): $TaskName -- will pick up new script on next fire" -ForegroundColor Yellow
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
    -Description "Day-ahead full sequential HTTP, same commands as the manual pulls, every enabled in-season board. Payout CDP + live publish. Opens visible PowerShell." `
    -ScriptPath $ScriptDayAhead `
    -At "21:00" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-PropTask `
    -TaskName "PropOracle - Daily 1AM" `
    -Description "Overnight full daily, same sequential HTTP as the manual pulls. NBA1Q/NBA1H/NBA2H/NBA4Q stay off. Grader stays at 3AM." `
    -ScriptPath $Script1 `
    -At "01:00" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-PropTask `
    -TaskName "PropOracle - Grader 3AM" `
    -Description "2:30 AM A1 historical actuals + grader for yesterday. Finishes before the 3:45 core fetch. Opens visible PowerShell." `
    -ScriptPath $ScriptGrader `
    -At "02:30"

Register-PropTask `
    -TaskName "PropOracle - Daily 5AM" `
    -Description "3:45 AM core path: sequential HTTP, score, tickets, publish. Skips grader when the 2:30 AM stamp is present. Opens visible PowerShell." `
    -ScriptPath $Script5 `
    -At "03:45" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

# Full PrizePicks runs: 9PM, 1AM, 5AM, 9AM, 1PM. No 5PM run.
# Ladder / old refill windows / promo stay Disabled.
Register-PropTask `
    -TaskName "PropOracle - Ladder Fill" `
    -Description "Goblin payout ladder fill via Chrome CDP. Optional; Disabled (mid-day PP load)." `
    -ScriptPath $ScriptLadderFill `
    -At "14:00" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 1)
Disable-ScheduledTask -TaskName "PropOracle - Ladder Fill" -ErrorAction SilentlyContinue | Out-Null

Register-PropTask `
    -TaskName "PropOracle - Daily 9AM" `
    -Description "9:00 AM full sequential HTTP, same commands as the manual pulls. Score, tickets, payout, publish." `
    -ScriptPath $ScriptWindow `
    -At "09:00" `
    -ExtraArgs "-Window 9AM" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-PropTask `
    -TaskName "PropOracle - Daily 1PM" `
    -Description "1:00 PM full sequential HTTP, same commands as the manual pulls. Score, tickets, payout, publish." `
    -ScriptPath $ScriptWindow `
    -At "13:00" `
    -ExtraArgs "-Window 1PM" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

# Old refill windows stay registered but Disabled so a re-register cannot revive them.
Register-PropTask `
    -TaskName "PropOracle - Refresh 945AM" `
    -Description "Retired 8:00 refill. Full runs are 9AM and 1PM." `
    -ScriptPath $ScriptRefresh `
    -At "08:00" `
    -ExtraArgs "-RunLabel 8AM"
Disable-ScheduledTask -TaskName "PropOracle - Refresh 945AM" -ErrorAction SilentlyContinue | Out-Null

Register-PropTask `
    -TaskName "PropOracle - Refresh 1030AM" `
    -Description "Retired 10:30 refresh. Full runs are every 4 hours." `
    -ScriptPath $ScriptRefresh `
    -At "10:30" `
    -ExtraArgs "-RunLabel 1030AM"
Disable-ScheduledTask -TaskName "PropOracle - Refresh 1030AM" -ErrorAction SilentlyContinue | Out-Null

Register-PropTask `
    -TaskName "PropOracle - Refresh 430PM" `
    -Description "Retired 4:30 refresh. Full runs are every 4 hours." `
    -ScriptPath $ScriptRefresh `
    -At "16:30" `
    -ExtraArgs "-RunLabel 430PM"
Disable-ScheduledTask -TaskName "PropOracle - Refresh 430PM" -ErrorAction SilentlyContinue | Out-Null

# Light injury refresh: no PrizePicks fetch, no full pipeline. Waits for refresh.lock.
# 11PM and 6PM injury retired -- nothing new starts from 10PM until the 1AM run.
Register-PropTask `
    -TaskName "PropOracle - Injury Refresh 9AM" `
    -Description "Injury collect + sidecars + board attach + Goblin-100/mixer rebuild from on-disk step8 + publish when slips change. No PP fetch." `
    -ScriptPath $ScriptInjuryRefresh `
    -At "09:00" `
    -ExtraArgs "-Window 9AM" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 1)

foreach ($retired in @("PropOracle - MLB Fill 11PM", "PropOracle - MLB Fill 12AM", "PropOracle - Injuries T-60",
                      "PropOracle - Daily 8AM", "PropOracle - Refresh 9AM",
                      "PropOracle - Refresh 1PM", "PropOracle - Injury Refresh 6PM",
                      "PropOracle - Injury Refresh 11PM",
                      "PropOracle - Daily 5PM",
                      "PropOracle - Live Freshness")) {
    if (Get-ScheduledTask -TaskName $retired -ErrorAction SilentlyContinue) {
        Unregister-ScheduledTask -TaskName $retired -Confirm:$false -ErrorAction SilentlyContinue
        if (Get-ScheduledTask -TaskName $retired -ErrorAction SilentlyContinue) {
            Disable-ScheduledTask -TaskName $retired -ErrorAction SilentlyContinue | Out-Null
            Write-Host "  Disabled retired task: $retired" -ForegroundColor Yellow
        }
        else {
            Write-Host "  Removed retired task: $retired" -ForegroundColor Yellow
        }
    }
}

# Promo watcher lightly hits PrizePicks. Re-register but leave Disabled on lean schedule.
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
    # 06:15, 09:15, 12:15, 15:15, 18:15; no overnight.
    $promoTrigger = New-ScheduledTaskTrigger -Daily -At "06:15"
    $promoTrigger.Repetition = (New-ScheduledTaskTrigger -Once -At "06:15" `
        -RepetitionInterval (New-TimeSpan -Hours 3) `
        -RepetitionDuration (New-TimeSpan -Hours 12)).Repetition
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
        -Description "Discount/taco scan every 3h 6:15 AM-~6:15 PM. Optional; Disabled on lean PP schedule." `
        -Action $promoAction `
        -Trigger $promoTrigger `
        -Settings $promoSettings `
        -Principal $promoPrincipal `
        -Force | Out-Null
    Disable-ScheduledTask -TaskName $promoName -ErrorAction SilentlyContinue | Out-Null
    Write-Host "  Registered (Disabled): $promoName -- lean PP schedule" -ForegroundColor DarkGray
}

# Free-window jobs start after the matching core publish window and stop before the next fetch.
$freeWindows = @(
    @{ Name = "PropOracle - Free Window 9PM"; At = "22:15"; Win = "9PM"; LimitMin = 150 },
    @{ Name = "PropOracle - Free Window 1AM"; At = "02:20"; Win = "1AM"; LimitMin = 30 },
    @{ Name = "PropOracle - Free Window 5AM"; At = "05:10"; Win = "5AM"; LimitMin = 210 },
    @{ Name = "PropOracle - Free Window 9AM"; At = "10:15"; Win = "9AM"; LimitMin = 150 },
    @{ Name = "PropOracle - Free Window 1PM"; At = "14:15"; Win = "1PM"; LimitMin = 90 }
)
foreach ($fw in $freeWindows) {
    Register-PropTask `
        -TaskName $fw.Name `
        -Description "After the $($fw.Win) core publish: alt-books (2 min), matchup-edge, mobile, Chrome payout unless cooldown, floor republish. Hard stop before the next fetch." `
        -ScriptPath $ScriptFreeWindow `
        -At $fw.At `
        -ExtraArgs "-Window $($fw.Win)" `
        -ExecutionTimeLimit (New-TimeSpan -Minutes $fw.LimitMin)
}

# Windows Update active hours covering 9PM-5AM so WU does not reboot mid-window.
# Active hours max span is 18h on modern Windows -- 21:00 → 15:00 next day covers 9PM-5AM.
try {
    $au = "HKLM:\SOFTWARE\Microsoft\WindowsUpdate\UX\Settings"
    if (-not (Test-Path $au)) { New-Item -Path $au -Force | Out-Null }
    New-ItemProperty -Path $au -Name "IsActiveHoursEnabled" -PropertyType DWord -Value 1 -Force | Out-Null
    New-ItemProperty -Path $au -Name "ActiveHoursStart" -PropertyType DWord -Value 21 -Force | Out-Null
    New-ItemProperty -Path $au -Name "ActiveHoursEnd" -PropertyType DWord -Value 15 -Force | Out-Null
    Write-Host "  Windows Update active hours set 21:00-15:00 (covers 9PM-5AM window)" -ForegroundColor DarkGray
} catch {
    Write-Host "  WARN: could not set WU active hours (need admin?): $($_.Exception.Message)" -ForegroundColor Yellow
}

Write-Host ""
Write-Host "Scheduler tasks registered (visible PowerShell windows)." -ForegroundColor Green
Write-Host "  PP cadence: full sequential HTTP -- 9PM, 1AM, 5AM, 9AM, 1PM. No 5PM run." -ForegroundColor Cyan
Write-Host "  Stop at first 403; cooldown is 4 hours, then the next window may fetch." -ForegroundColor Cyan
Write-Host "  - PropOracle - Publish Tree Preflight 830PM (dirty publish-path alert before 9PM)"
Write-Host "  - PropOracle - DayAhead 9PM (tomorrow, all enabled boards)"
Write-Host "  - PropOracle - Daily 1AM (today; NBA period boards off)"
Write-Host "  - PropOracle - Daily 5AM (today, all enabled boards)"
Write-Host "  - PropOracle - Daily 9AM / 1PM (today, all enabled boards)"
Write-Host "  - PropOracle - Grader 3AM (A1 + yesterday grades; no PP)"
Write-Host "  - PropOracle - Injury Refresh 9AM (no PP fetch)"
Write-Host "  Quiet 10PM-1AM: no 11PM injury refresh"
Write-Host "  Disabled: Ladder Fill, Refresh 945AM/1030/430, Promo Watcher"
Write-Host ""
Write-Host "CDP payout scrape: day-ahead / 1AM / 3:45 path (not mid-day ladder)." -ForegroundColor Yellow
Write-Host "8:30 PM preflight: ntfy critical when publish-path code is dirty (same guard as Publish-LiveSite tree-check)." -ForegroundColor Yellow
Write-Host "Removed: Tennis Early 3AM, Grader 1AM (now Grader 3AM), Daily 8AM, Payout CDP 11AM/3PM, extra graders 7PM-12AM" -ForegroundColor Yellow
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
