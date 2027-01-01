# ============================================================
#  Register_Daily_Task.ps1
#  PropOracle automation scheduler. New clock:
#   - 2:00 AM   fetch + full run
#   - 3:45 AM   grader, after the 2 AM card
#   - 4:00 AM   fetch, props board, line history
#   - 4:35 AM   Chrome payout, hard stop 5:45
#   - 5:50 AM   injury refresh
#   - 6:00 AM   fetch + full run
#   - 8:00 AM   fetch, props board, line history
#   - 10:00 AM  fetch + full run
#   - 11:40 AM  injury refresh
#   - 12:00 PM  fetch + full run
#   - 1:45 PM   Chrome payout, hard stop 3:45
#   - 4:00 PM   fetch, props board, line history
#   - 4:35 PM   closing odds every 30 minutes through 10 PM
#   - 8:30 PM   publish-tree preflight
#   - 9:00 PM   fetch + full run for tomorrow
#   - 10:15 PM  day-ahead Chrome payout (first Force scrape of tomorrow)
#   Each fetch uses the same sequential HTTP commands as the manual pulls,
#   one board at a time, 60s gap, and archives original lines plus
#   Standard/Goblin/Demon movement.
#   Retired: Daily 1AM, Daily 5AM, Daily 9AM, Daily 1PM, old free windows,
#   9AM injury, 6PM injury, 8AM refill, 10:30 / 4:30 refresh, Daily 5PM.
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
$ScriptFetchOnly = Join-Path $PipelineRoot "scripts\run_fetch_only.ps1"
$ScriptClosingOdds = Join-Path $PipelineRoot "scripts\run_closing_odds_snapshot.ps1"

foreach ($s in @($ScriptDayAhead, $ScriptMlbFill, $Script1, $ScriptGrader, $Script5, $ScriptWindow, $Script8, $ScriptRefresh, $ScriptInjuries, $ScriptInjuryRefresh, $ScriptLadderFill, $ScriptPromoWatch, $ScriptPublishPreflight, $ScriptFreeWindow, $ScriptFetchOnly, $ScriptClosingOdds, (Join-Path $PipelineRoot "scripts\Publish-LiveSite.ps1"))) {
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
    -TaskName "PropOracle - Daily 2AM" `
    -Description "2:00 AM fetch + full run for today. Sequential HTTP, score, tickets, publish." `
    -ScriptPath $ScriptWindow `
    -At "02:00" `
    -ExtraArgs "-Window 2AM" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-PropTask `
    -TaskName "PropOracle - Grader 3AM" `
    -Description "3:45 AM A1 historical actuals + grader for yesterday, after the 2 AM card. Opens visible PowerShell." `
    -ScriptPath $ScriptGrader `
    -At "03:45"

Register-PropTask `
    -TaskName "PropOracle - Fetch 4AM" `
    -Description "4:00 AM fetch, props board, and line history. No tickets and no Chrome payout." `
    -ScriptPath $ScriptFetchOnly `
    -At "04:00" `
    -ExtraArgs "-Window 4AM" `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 110)

Register-PropTask `
    -TaskName "PropOracle - Daily 6AM" `
    -Description "6:00 AM fetch + full run for today." `
    -ScriptPath $ScriptWindow `
    -At "06:00" `
    -ExtraArgs "-Window 6AM" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-PropTask `
    -TaskName "PropOracle - Fetch 8AM" `
    -Description "8:00 AM fetch, props board, and line history. No tickets and no Chrome payout." `
    -ScriptPath $ScriptFetchOnly `
    -At "08:00" `
    -ExtraArgs "-Window 8AM" `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 110)

Register-PropTask `
    -TaskName "PropOracle - Daily 10AM" `
    -Description "10:00 AM fetch + full run for today." `
    -ScriptPath $ScriptWindow `
    -At "10:00" `
    -ExtraArgs "-Window 10AM" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-PropTask `
    -TaskName "PropOracle - Daily 12PM" `
    -Description "12:00 PM fetch + full run for today." `
    -ScriptPath $ScriptWindow `
    -At "12:00" `
    -ExtraArgs "-Window 12PM" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 2)

Register-PropTask `
    -TaskName "PropOracle - Fetch 4PM" `
    -Description "4:00 PM fetch, props board, and line history. No tickets and no Chrome payout." `
    -ScriptPath $ScriptFetchOnly `
    -At "16:00" `
    -ExtraArgs "-Window 4PM" `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 110)

# Full PrizePicks runs: 9PM, 1AM, 5AM, 9AM, 1PM. No 5PM run.
# Ladder / old refill windows / promo stay Disabled.
Register-PropTask `
    -TaskName "PropOracle - Ladder Fill" `
    -Description "Goblin payout ladder fill via Chrome CDP. Optional; Disabled (mid-day PP load)." `
    -ScriptPath $ScriptLadderFill `
    -At "14:00" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 1)
Disable-ScheduledTask -TaskName "PropOracle - Ladder Fill" -ErrorAction SilentlyContinue | Out-Null

# Old full runs stay registered but Disabled so a leftover task cannot start beside the new clock.
foreach ($retiredFull in @(
    @{ Name = "PropOracle - Daily 1AM"; Script = $Script1; At = "01:00"; Extra = "" },
    @{ Name = "PropOracle - Daily 5AM"; Script = $Script5; At = "03:45"; Extra = "" },
    @{ Name = "PropOracle - Daily 9AM"; Script = $ScriptWindow; At = "09:00"; Extra = "-Window 9AM" },
    @{ Name = "PropOracle - Daily 1PM"; Script = $ScriptWindow; At = "13:00"; Extra = "-Window 1PM" }
)) {
    Register-PropTask `
        -TaskName $retiredFull.Name `
        -Description "Retired full run. New clock uses 2 AM, 6 AM, 10 AM, 12 PM, and 9 PM." `
        -ScriptPath $retiredFull.Script `
        -At $retiredFull.At `
        -ExtraArgs $retiredFull.Extra `
        -ExecutionTimeLimit (New-TimeSpan -Hours 2)
    Disable-ScheduledTask -TaskName $retiredFull.Name -ErrorAction SilentlyContinue | Out-Null
}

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
    -TaskName "PropOracle - Injury Refresh 6AM" `
    -Description "Injury collect before the 6 AM full run. No PP fetch. Waits if a fetch holds the lock." `
    -ScriptPath $ScriptInjuryRefresh `
    -At "05:50" `
    -ExtraArgs "-Window 6AM" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 1)

Register-PropTask `
    -TaskName "PropOracle - Injury Refresh 12PM" `
    -Description "Injury collect before the 12 PM full run. No PP fetch. Waits if a fetch holds the lock." `
    -ScriptPath $ScriptInjuryRefresh `
    -At "11:40" `
    -ExtraArgs "-Window 12PM" `
    -ExecutionTimeLimit (New-TimeSpan -Hours 1)

foreach ($retiredInjury in @("PropOracle - Injury Refresh 9AM", "PropOracle - Injury Refresh 6PM")) {
    if (Get-ScheduledTask -TaskName $retiredInjury -ErrorAction SilentlyContinue) {
        Disable-ScheduledTask -TaskName $retiredInjury -ErrorAction SilentlyContinue | Out-Null
        Write-Host "  Disabled retired task: $retiredInjury" -ForegroundColor Yellow
    }
}

foreach ($retired in @("PropOracle - MLB Fill 11PM", "PropOracle - MLB Fill 12AM", "PropOracle - Injuries T-60",
                      "PropOracle - Daily 8AM", "PropOracle - Refresh 9AM",
                      "PropOracle - Refresh 1PM",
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

# Payout jobs start after the matching core window and stop before the next fetch.
$payoutWindows = @(
    @{ Name = "PropOracle - Payout AM"; At = "04:35"; Win = "4AM"; LimitMin = 70 },
    @{ Name = "PropOracle - Payout PM"; At = "13:45"; Win = "12PM"; LimitMin = 120 },
    @{ Name = "PropOracle - Payout 9PM"; At = "22:15"; Win = "9PM"; LimitMin = 150 }
)
foreach ($fw in $payoutWindows) {
    Register-PropTask `
        -TaskName $fw.Name `
        -Description "After the $($fw.Win) core publish: alt-books, matchup-edge, mobile, Chrome payout unless cooldown, floor republish." `
        -ScriptPath $ScriptFreeWindow `
        -At $fw.At `
        -ExtraArgs "-Window $($fw.Win)" `
        -ExecutionTimeLimit (New-TimeSpan -Minutes $fw.LimitMin)
}
foreach ($retiredFree in @(
    "PropOracle - Free Window 9PM",
    "PropOracle - Free Window 1AM",
    "PropOracle - Free Window 5AM",
    "PropOracle - Free Window 9AM",
    "PropOracle - Free Window 1PM"
)) {
    if (Get-ScheduledTask -TaskName $retiredFree -ErrorAction SilentlyContinue) {
        Disable-ScheduledTask -TaskName $retiredFree -ErrorAction SilentlyContinue | Out-Null
        Write-Host "  Disabled retired task: $retiredFree" -ForegroundColor Yellow
    }
}

Register-PropTask `
    -TaskName "PropOracle - Closing Odds Snapshot" `
    -Description "FanDuel and DraftKings closing odds every 30 minutes from 4:35 PM through 10 PM. No PrizePicks." `
    -ScriptPath $ScriptClosingOdds `
    -At "16:35" `
    -RepetitionInterval (New-TimeSpan -Minutes 30) `
    -RepetitionDuration (New-TimeSpan -Hours 5 -Minutes 25) `
    -ExecutionTimeLimit (New-TimeSpan -Minutes 20)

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
Write-Host "  PP cadence: full runs 2AM, 6AM, 10AM, 12PM, 9PM. Fetch-only 4AM, 8AM, 4PM." -ForegroundColor Cyan
Write-Host "  Stop at first 403; cooldown is 4 hours, then the next window may fetch." -ForegroundColor Cyan
Write-Host "  - PropOracle - Publish Tree Preflight 830PM (dirty publish-path alert before 9PM)"
Write-Host "  - PropOracle - DayAhead 9PM (tomorrow, all enabled boards)"
Write-Host "  - PropOracle - Daily 2AM / 6AM / 10AM / 12PM (today, all enabled boards)"
Write-Host "  - PropOracle - Fetch 4AM / 8AM / 4PM (props board and line history)"
Write-Host "  - PropOracle - Grader 3AM at 3:45 (A1 + yesterday grades; no PP)"
Write-Host "  - PropOracle - Injury Refresh 6AM / 12PM (no PP fetch)"
Write-Host "  - PropOracle - Payout AM / PM, plus Payout 9PM for tomorrow's first Force scrape"
Write-Host "  - PropOracle - Closing Odds Snapshot every 30 min from 4:35 PM"
Write-Host "  Disabled: Daily 1AM/5AM/9AM/1PM, old free windows, Ladder Fill, Refresh 945AM/1030/430, Promo Watcher"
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
