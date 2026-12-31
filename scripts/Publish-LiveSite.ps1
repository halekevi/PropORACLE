#requires -Version 5.1
<#
.SYNOPSIS
  Push live tickets/slate JSON to origin/main (Railway + GitHub raw) from the main worktree.

.NOTES
  Called after 9PM/1AM/5AM/10:30/4:30 (and injury) refreshes so Railway reads fresh tickets/slate.
  Mirrors run_pipeline.ps1 Publish-LiveSiteJsonToMain.
#>
param(
    [string]$RepoRoot = "",
    [string]$CommitMessage = "",
    # Refuse (not just alert) when publish-path code is dirty / not on main.
    # Strict is now the default; disable with env PROPORACLE_PUBLISH_STRICT_TREE=0.
    [switch]$StrictTree,
    # Emergency bypass for the pre-publish tree check (alert is still written).
    [switch]$SkipTreeCheck
)

$ErrorActionPreference = "Continue"
# Scheduled publish must never hang on interactive git prompts (gc prune / stale worktree).
$env:GIT_TERMINAL_PROMPT = "0"
$env:GIT_ASK_YESNO = "false"
$Root = if ($RepoRoot) { $RepoRoot } else { Split-Path $PSScriptRoot -Parent }

# ---------------------------------------------------------------------------
# Failure alerting. 2026-10-20 -> 10-21: seven publishes failed (Goblin-100 build died on a
# missing module) and the only trace was a red line inside a task log.
#   logs\publish_alerts.log        append-only, one line per FAIL / WARN
#   logs\LAST_PUBLISH_STATUS.json  ok flag, reason, last_ok_at (point a watcher at this)
#   env PROPORACLE_ALERT_WEBHOOK   optional Discord/Slack/ntfy-style URL, JSON {"content","text"}
# ---------------------------------------------------------------------------
function Write-PublishAlert {
    param([string]$Level, [string]$Stage, [string]$Reason)
    $ts = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
    $logsDir = Join-Path $Root "logs"
    try {
        if (-not (Test-Path -LiteralPath $logsDir)) { New-Item -ItemType Directory -Path $logsDir -Force | Out-Null }
        Add-Content -LiteralPath (Join-Path $logsDir "publish_alerts.log") -Value ("{0} [{1}] {2}: {3}" -f $ts, $Level, $Stage, $Reason) -Encoding utf8
    } catch { }
    if ($Level -eq "FAIL") {
        $statusPath = Join-Path $logsDir "LAST_PUBLISH_STATUS.json"
        $lastOk = $null
        try {
            if (Test-Path -LiteralPath $statusPath) {
                $prev = Get-Content -LiteralPath $statusPath -Raw -Encoding utf8 | ConvertFrom-Json
                $lastOk = [string]$prev.last_ok_at
            }
        } catch { }
        try {
            ([ordered]@{ ok = $false; at = $ts; stage = $Stage; reason = $Reason; last_ok_at = $lastOk } |
                ConvertTo-Json) | Set-Content -LiteralPath $statusPath -Encoding utf8
        } catch { }
        # Task Scheduler launches do not always see a freshly setx'd variable, so fall back to
        # the persisted User-scope value.
        $hook = [string]$env:PROPORACLE_ALERT_WEBHOOK
        if (-not $hook) { $hook = [string][Environment]::GetEnvironmentVariable("PROPORACLE_ALERT_WEBHOOK", "User") }
        # 2026-10-24: every window for ~20h was refused on the tree check and nobody saw it. The
        # push result is now recorded next to the alert line so a dead hook is itself visible.
        $pushNote = Send-PublishPush -Title "PropORACLE publish FAILED" -Text "PropORACLE LIVE PUBLISH FAILED ($Stage): $Reason" -Priority "high" -Tags "rotating_light"
        try {
            Add-Content -LiteralPath (Join-Path $logsDir "publish_alerts.log") -Value ("{0} [PUSH] {1}" -f $ts, $pushNote) -Encoding utf8
        } catch { }
    }
}

function Send-PublishPush {
    <#
      Post one line to PROPORACLE_ALERT_WEBHOOK (ntfy / Discord / Slack style). Returns a short
      status string ("ntfy 200", "no hook", "error: ...") so callers can log whether the phone
      actually got it. Never throws.
    #>
    param([string]$Title, [string]$Text, [string]$Priority = "default", [string]$Tags = "")
    $hook = [string]$env:PROPORACLE_ALERT_WEBHOOK
    if (-not $hook) { $hook = [string][Environment]::GetEnvironmentVariable("PROPORACLE_ALERT_WEBHOOK", "User") }
    if (-not $hook) { return "no hook (PROPORACLE_ALERT_WEBHOOK unset)" }
    # The main topic also carries ~20 routine "pipeline WARN" lines per run (injuries-missing,
    # odds-missing, step8-validate), which is how twelve publish FAILs went unnoticed on
    # 2026-10-23/24. High-priority alerts are therefore sent twice: to the main topic as
    # ntfy priority "urgent", and to a quiet critical topic (PROPORACLE_ALERT_WEBHOOK_CRITICAL,
    # default "<main topic>-critical") that carries nothing else. Subscribe to that one with sound.
    $targets = @(@{ url = $hook; prio = $Priority })
    if ($Priority -in @("high", "urgent", "max", "5", "4")) {
        $targets[0].prio = "urgent"
        $crit = [string]$env:PROPORACLE_ALERT_WEBHOOK_CRITICAL
        if (-not $crit) { $crit = [string][Environment]::GetEnvironmentVariable("PROPORACLE_ALERT_WEBHOOK_CRITICAL", "User") }
        if (-not $crit -and $hook -match '^https?://ntfy\.') { $crit = $hook.TrimEnd('/') + "-critical" }
        if ($crit -and $crit -ne $hook) { $targets += @{ url = $crit; prio = "urgent" } }
    }
    $notes = @()
    foreach ($t in $targets) {
        try {
            if ($t.url -match '^https?://ntfy\.') {
                # ntfy shows the raw body, so send plain text (JSON would be displayed verbatim).
                $hdr = @{ Title = $Title; Priority = $t.prio }
                if ($Tags) { $hdr["Tags"] = $Tags }
                $resp = Invoke-WebRequest -Uri $t.url -Method Post -ContentType "text/plain; charset=utf-8" `
                    -Headers $hdr -Body ([System.Text.Encoding]::UTF8.GetBytes($Text)) -TimeoutSec 10 -UseBasicParsing
                $notes += ("ntfy {0} {1}" -f [int]$resp.StatusCode, ($t.url -replace '^https?://[^/]+/', ''))
            } else {
                $resp = Invoke-WebRequest -Uri $t.url -Method Post -ContentType "application/json" `
                    -Body (@{ content = $Text; text = $Text } | ConvertTo-Json) -TimeoutSec 10 -UseBasicParsing
                $notes += ("webhook {0}" -f [int]$resp.StatusCode)
            }
        } catch {
            $notes += ("error: " + $_.Exception.Message)
        }
    }
    return ($notes -join "; ")
}

function Write-PublishOk {
    $ts = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
    try {
        $logsDir = Join-Path $Root "logs"
        if (-not (Test-Path -LiteralPath $logsDir)) { New-Item -ItemType Directory -Path $logsDir -Force | Out-Null }
        ([ordered]@{ ok = $true; at = $ts; stage = "published"; reason = ""; last_ok_at = $ts } |
            ConvertTo-Json) | Set-Content -LiteralPath (Join-Path $logsDir "LAST_PUBLISH_STATUS.json") -Encoding utf8
    } catch { }
}

function Confirm-PublishedTickets {
    <#
      Post-push read-back. Fetches origin/main and compares the tickets_latest.json blob on the
      remote with the local committed copy; also reports the remote card's date / generated_at
      so the log line says what /tickets will serve. Returns @{ ok; reason; sha; date; generated_at }.
    #>
    param([string]$MainRoot)
    $rel = "ui_runner/templates/tickets_latest.json"
    $out = [ordered]@{ ok = $false; reason = ""; sha = ""; date = ""; generated_at = "" }
    try {
        git -C $MainRoot fetch -q origin main 2>&1 | Out-Null
        $localSha = (git -C $MainRoot rev-parse ("HEAD:" + $rel) 2>$null | Out-String).Trim()
        $remoteSha = (git -C $MainRoot rev-parse ("origin/main:" + $rel) 2>$null | Out-String).Trim()
        if (-not $remoteSha) { $out.reason = "origin/main has no $rel after push"; return $out }
        $out.sha = $remoteSha.Substring(0, 9)
        $raw = git -C $MainRoot show ("origin/main:" + $rel) 2>$null | Out-String
        try {
            $j = $raw | ConvertFrom-Json
            $out.date = [string]$j.date
            $out.generated_at = [string]$j.generated_at
        } catch { }
        if ($localSha -ne $remoteSha) {
            $out.reason = ("origin/main {0} carries tickets blob {1}, local commit has {2} (another push landed first? re-run publish)" -f $rel, $remoteSha.Substring(0, 9), $localSha.Substring(0, 9))
            return $out
        }
        $out.ok = $true
        return $out
    } catch {
        $out.reason = "read-back error: " + $_.Exception.Message
        return $out
    }
}

function Write-GitPushLogLine {
    param([string]$Line)
    # git_push_log.txt is gitignored. Success used to update LAST_PUBLISH_STATUS only,
    # so a pushed 1AM card left no line and the next BLOCKED looked like the last publish.
    try {
        Add-Content -LiteralPath (Join-Path $Root "git_push_log.txt") -Value $Line -Encoding utf8
    } catch { }
}

function Fail-Publish {
    param([string]$Stage, [string]$Reason)
    Write-Host ('[PUBLISH] FAILED ({0}): {1}' -f $Stage, $Reason) -ForegroundColor Red
    Write-PublishAlert -Level "FAIL" -Stage $Stage -Reason $Reason
    $ts = (Get-Date).ToString("yyyy-MM-dd HH:mm:ss")
    Write-GitPushLogLine ("{0} - LIVE PUBLISH BLOCKED: {1}: {2}" -f $ts, $Stage, $Reason)
    exit 1
}

function Get-MainWorktreeRoot {
    param([string]$RepoRoot = $Root)
    $porcelain = git -C $RepoRoot worktree list --porcelain 2>$null
    if (-not $porcelain) { return $RepoRoot }
    $wt = $null
    foreach ($line in $porcelain) {
        if ($line -match '^worktree (.+)$') { $wt = $Matches[1].Trim() }
        elseif ($line -match '^branch refs/heads/main$' -and $wt) { return $wt }
        elseif ($line -eq "") { $wt = $null }
    }
    $br = (git -C $RepoRoot rev-parse --abbrev-ref HEAD 2>$null | Out-String).Trim()
    if ($br -eq "main") { return $RepoRoot }
    return $null
}

function Get-TicketsCardKind {
    param([string]$TicketsPath)
    if (-not (Test-Path -LiteralPath $TicketsPath)) { return "missing" }
    try {
        $j = Get-Content -LiteralPath $TicketsPath -Raw -Encoding utf8 | ConvertFrom-Json
    } catch { return "missing" }
    # Do not trust mode alone -- mixer-only cards have shipped tagged goblin100+graded_main.
    $hasG100 = $false
    $hasMixer = $false
    foreach ($g in @($j.groups)) {
        $n = [string]$g.group_name
        if ($n -match 'Goblin-100|Goblin-70|YOLO Goblin') { $hasG100 = $true }
        else { $hasMixer = $true }
    }
    if ($hasG100 -and $hasMixer) { return "dual" }
    if ($hasG100) { return "goblin100_only" }
    if ($hasMixer) { return "mixer_only" }
    return "empty"
}

function Restore-LastGoodTickets {
    param([string]$RepoRoot)
    $rels = @(
        "ui_runner/templates/tickets_latest.json",
        "ui_runner/runtime/tickets_latest.json"
    )
    $restored = $false
    foreach ($rel in $rels) {
        $dst = Join-Path $RepoRoot ($rel -replace "/", "\")
        $raw = git -C $RepoRoot show ("origin/main:" + $rel) 2>$null | Out-String
        if (-not $raw.Trim()) { continue }
        try {
            $j = $raw | ConvertFrom-Json
            $n = @($j.groups).Count
            if ($n -le 0) { continue }
        } catch { continue }
        $dstDir = Split-Path $dst -Parent
        if (-not (Test-Path -LiteralPath $dstDir)) {
            New-Item -ItemType Directory -Path $dstDir -Force | Out-Null
        }
        [IO.File]::WriteAllText($dst, $raw.TrimEnd() + "`n")
        $restored = $true
        Write-Host ('[PUBLISH] restored last good {0} from origin/main' -f $rel) -ForegroundColor Yellow
    }
    return $restored
}

function Ensure-PublishableTickets {
    param([string]$RepoRoot)
    $tpl = Join-Path $RepoRoot "ui_runner\templates\tickets_latest.json"
    $rt = Join-Path $RepoRoot "ui_runner\runtime\tickets_latest.json"
    $kind = Get-TicketsCardKind -TicketsPath $tpl
    if ($kind -in @("empty", "missing")) {
        Write-Host ('[PUBLISH] tickets card is ''{0}'' - restoring last good /tickets before slate push' -f $kind) -ForegroundColor Yellow
        [void](Restore-LastGoodTickets -RepoRoot $RepoRoot)
        $kind = Get-TicketsCardKind -TicketsPath $tpl
    }
    if ($kind -in @("empty", "missing")) {
        Write-Host '[PUBLISH] WARN: no non-empty tickets card locally or on origin/main; publishing slate only' -ForegroundColor Yellow
        $script:SkipTicketPublish = $true
        return $true
    }
    if ((Test-Path -LiteralPath $tpl) -and (Test-Path -LiteralPath (Split-Path $rt -Parent))) {
        Copy-Item -LiteralPath $tpl -Destination $rt -Force -ErrorAction SilentlyContinue
    }
    Write-Host ('[PUBLISH] tickets card OK ({0})' -f $kind) -ForegroundColor Green
    return $true
}

$MainRoot = Get-MainWorktreeRoot
if (-not $MainRoot) {
    Fail-Publish "worktree" "no worktree has main checked out"
}

Write-Host ('[PUBLISH] Live site JSON -> origin/main ({0})' -f $MainRoot) -ForegroundColor Cyan

# ---------------------------------------------------------------------------
# Pre-publish tree check. The checkout is always dirty with data, so only the code the
# publish path runs is checked (scripts\check_publish_tree.py: import closure of the
# Goblin-100 builder + live guard). Missing local imports / syntax errors always refuse
# (the build would die anyway). Modified/untracked publish-path code and a non-main
# build checkout alert as WARN, and refuse under -StrictTree / PROPORACLE_PUBLISH_STRICT_TREE=1.
# ---------------------------------------------------------------------------
# Strict is the DEFAULT (decided 2026-10-21): a publish with modified/untracked publish-path code
# fails loudly instead of building a card from code main does not have. Opt out only on purpose:
# PROPORACLE_PUBLISH_STRICT_TREE=0 (or "false"/"no"), which downgrades dirty/branch findings to WARN.
$strictEnv = "$($env:PROPORACLE_PUBLISH_STRICT_TREE)".Trim().ToLowerInvariant()
$strict = $StrictTree.IsPresent -or ($strictEnv -notin @("0", "false", "no", "off"))
if ($SkipTreeCheck) {
    Write-PublishAlert -Level "WARN" -Stage "tree-check" -Reason "skipped via -SkipTreeCheck"
} else {
    $treePy = Join-Path $Root "scripts\check_publish_tree.py"
    if (Test-Path -LiteralPath $treePy) {
        $treeRaw = & py -3.14 -X utf8 $treePy --root $Root --json 2>&1 | Out-String
        $tree = $null
        try { $tree = $treeRaw | ConvertFrom-Json } catch { }
        if ($null -eq $tree) {
            Write-PublishAlert -Level "WARN" -Stage "tree-check" -Reason ("check_publish_tree.py gave no JSON: " + $treeRaw.Trim())
        } else {
            $missing = @($tree.missing)
            $dirty = @($tree.dirty)
            if ($missing.Count -gt 0) {
                Fail-Publish "tree-check" ("publish-path code has unresolved imports / syntax errors (build would fail): " + ($missing -join "; "))
            }
            if ($dirty.Count -gt 0) {
                $why = ("{0} publish-path code file(s) differ from git: {1}" -f $dirty.Count, (($dirty | ForEach-Object { $_.Trim() }) -join "; "))
                if ($strict) { Fail-Publish "tree-check" $why }
                Write-Host ('[PUBLISH] WARN: ' + $why) -ForegroundColor Yellow
                Write-PublishAlert -Level "WARN" -Stage "tree-check" -Reason $why
            }
        }
    }
    $buildBranch = (git -C $Root rev-parse --abbrev-ref HEAD 2>$null | Out-String).Trim()
    if ($buildBranch -and $buildBranch -ne "main") {
        $why = ("building from checkout '{0}' on branch '{1}', not main (its code is what the card is built with)" -f $Root, $buildBranch)
        if ($strict) { Fail-Publish "branch-check" $why }
        Write-Host ('[PUBLISH] WARN: ' + $why) -ForegroundColor Yellow
        Write-PublishAlert -Level "WARN" -Stage "branch-check" -Reason $why
    }
}

# Board can publish as soon as slate JSON exists. Tickets must stay non-empty.
$script:SkipTicketPublish = $false
if (-not (Ensure-PublishableTickets -RepoRoot $Root)) {
    $r = if ($script:G100FailReason) { $script:G100FailReason } else { "tickets card could not be kept non-empty (see [PUBLISH] lines above)" }
    Fail-Publish "tickets" $r
}

# Hard gate: never leave empty/thin NBA / NBA1H / NBA1Q boards live when step1 has games.
$nbaSlatePub = Join-Path $Root "scripts\_publish_nba_slate_only.py"
$slateDateFile = Join-Path $Root "ui_runner\templates\slate_display_date.json"
$nbaCoverDate = ""
if (Test-Path -LiteralPath $slateDateFile) {
    try {
        $nbaCoverDate = ([string]((Get-Content -LiteralPath $slateDateFile -Raw | ConvertFrom-Json).date)).Trim().Substring(0, 10)
    } catch { $nbaCoverDate = "" }
}
if (-not $nbaCoverDate) { $nbaCoverDate = (Get-Date).ToString("yyyy-MM-dd") }
if (Test-Path -LiteralPath $nbaSlatePub) {
    Write-Host ("[PUBLISH] NBA/NBA1H/NBA1Q slate coverage vs step1 ({0})" -f $nbaCoverDate) -ForegroundColor DarkGray
    & py -3.14 $nbaSlatePub --verify-only $nbaCoverDate
    if ($LASTEXITCODE -ne 0) {
        Write-Host "[PUBLISH] NBA family slate thin/empty vs step1 -- republishing from dated step8" -ForegroundColor Yellow
        & py -3.14 $nbaSlatePub $nbaCoverDate
        if ($LASTEXITCODE -ne 0) {
            Fail-Publish "nba-slate-coverage" "NBA/NBA1H/NBA1Q slate missing step1 teams after republish; refusing live publish"
        }
        & py -3.14 $nbaSlatePub --verify-only $nbaCoverDate
        if ($LASTEXITCODE -ne 0) {
            Fail-Publish "nba-slate-coverage" "NBA/NBA1H/NBA1Q slate still missing step1 teams after republish"
        }
    }
}

$assertPy = Join-Path $Root "scripts\assert_live_publish.py"
if (-not (Test-Path -LiteralPath $assertPy)) {
    # Scheduled jobs run from main_cp; keep a copy of the guard there.
    $srcAssert = Join-Path (Split-Path $PSScriptRoot -Parent) "scripts\assert_live_publish.py"
    if ($srcAssert -ne $assertPy -and (Test-Path -LiteralPath $srcAssert)) {
        Copy-Item -LiteralPath $srcAssert -Destination $assertPy -Force -ErrorAction SilentlyContinue
    }
}
if (Test-Path -LiteralPath $assertPy) {
    Write-Host '[PUBLISH] assert tickets + runtime/templates sync' -ForegroundColor DarkGray
    $prevAllowPartial = $env:PROPORACLE_ALLOW_PARTIAL_TICKETS
    if ($script:SkipTicketPublish) { $env:PROPORACLE_ALLOW_PARTIAL_TICKETS = "1" }
    try {
        & py -3.14 $assertPy --root $Root --fix
        $assertExit = $LASTEXITCODE
    } finally {
        if ($null -eq $prevAllowPartial) {
            Remove-Item Env:PROPORACLE_ALLOW_PARTIAL_TICKETS -ErrorAction SilentlyContinue
        } else {
            $env:PROPORACLE_ALLOW_PARTIAL_TICKETS = $prevAllowPartial
        }
    }
    if ($assertExit -ne 0) {
        Fail-Publish "assert-live" 'live JSON guard failed (non-empty tickets, matching dates); see assert_live_publish.py output above'
    }
} else {
    $kind = Get-TicketsCardKind -TicketsPath (Join-Path $Root "ui_runner\templates\tickets_latest.json")
    if ($kind -in @("empty", "missing") -and -not $script:SkipTicketPublish) {
        Fail-Publish "assert-live" ("assert_live_publish.py missing and card is '{0}'" -f $kind)
    }
    Write-Host '[PUBLISH] tickets PowerShell guard OK (assert script missing)' -ForegroundColor DarkGray
}

$maxGatesPy = Join-Path $Root "scripts\_nba_max_gates.py"
if (Test-Path -LiteralPath $maxGatesPy) {
    Write-Host '[PUBLISH] NBA max-gate highlights (observe-only)' -ForegroundColor DarkGray
    & py -3.14 $maxGatesPy 2>&1 | Select-String -Pattern 'Slate |No NBA step4|Saved .*nba_max_gates_latest' | ForEach-Object { Write-Host ("  " + $_.Line) }
    if ($LASTEXITCODE -ne 0) { Write-Host '[PUBLISH] max-gate highlights failed (non-fatal); publishing without refresh' -ForegroundColor Yellow }
}
$fastLinesPy = Join-Path $Root "scripts\fast_line_update.py"
if (Test-Path -LiteralPath $fastLinesPy) {
    Write-Host '[PUBLISH] line moves since first posted' -ForegroundColor DarkGray
    & py -3.14 -X utf8 $fastLinesPy --date $nbaCoverDate --root $Root --moves-only 2>&1 | ForEach-Object { Write-Host ("  " + $_) }
}
$sportsMaxGatesPy = Join-Path $Root "scripts\_max_gates_sports.py"
if (Test-Path -LiteralPath $sportsMaxGatesPy) {
    Write-Host '[PUBLISH] NHL/CBB/NFL/CFB/Soccer/Tennis max-gate highlights (observe-only)' -ForegroundColor DarkGray
    & py -3.14 $sportsMaxGatesPy 2>&1 | Select-String -Pattern '^\[\w+\] graded|FAILED|Saved .*max_gates_latest' | ForEach-Object { Write-Host ("  " + $_.Line) }
    if ($LASTEXITCODE -ne 0) { Write-Host '[PUBLISH] sports max-gate highlights failed (non-fatal); publishing without refresh' -ForegroundColor Yellow }
}

# templates/ = GitHub raw contract (Railway). runtime/ = canonical disk copy.
# mobile/www is not live (Android loads Railway remotely).
$liveRel = @(
    "ui_runner/templates/nba_max_gates_latest.json",
    "ui_runner/templates/max_gates_latest.json",
    "ui_runner/templates/line_moves_latest.json",
    "ui_runner/templates/game_lines_latest.json",
    "ui_runner/runtime/tickets_latest.json",
    "ui_runner/templates/tickets_latest.json",
    "ui_runner/runtime/slate_latest.json",
    "ui_runner/templates/slate_latest.json",
    "ui_runner/runtime/slate_next_day.json",
    "ui_runner/templates/slate_next_day.json",
    "ui_runner/runtime/slate_display_date.json",
    "ui_runner/templates/slate_display_date.json",
    "ui_runner/runtime/pipeline_status.json",
    "ui_runner/templates/pipeline_status.json",
    "ui_runner/runtime/tickets_winrate_latest.json",
    "ui_runner/templates/tickets_winrate_latest.json",
    "ui_runner/runtime/sport_breakdown.json",
    "ui_runner/templates/sport_breakdown.json",
    "ui_runner/runtime/last_fetch_window.json",
    "ui_runner/templates/last_fetch_window.json",
    "data/reports/bet_windows_latest.json",
    "data/income_summary.json",
    "ui_runner/templates/income_summary.json",
    "mobile/www/data/income_summary.json"
)
$incomePy = Join-Path $Root "scripts\build_income_summary.py"
if (Test-Path -LiteralPath $incomePy) {
    Write-Host '[PUBLISH] rebuild income summary from grade_history' -ForegroundColor DarkGray
    & py -3.14 $incomePy 2>&1 | ForEach-Object { Write-Host ("  " + $_) }
}
$boxPy = Join-Path $Root "scripts\build_box_actuals.py"
if (Test-Path -LiteralPath $boxPy) {
    $boxEnd = Get-Date -Format "yyyy-MM-dd"
    $boxStart = (Get-Date).AddDays(-3).ToString("yyyy-MM-dd")
    Write-Host "[PUBLISH] box actuals $boxStart .. $boxEnd" -ForegroundColor DarkGray
    & py -3.14 $boxPy --start $boxStart --end $boxEnd 2>&1 | ForEach-Object { Write-Host ("  " + $_) }
}
$actualRoot = Join-Path $Root "data\box_actuals"
if (Test-Path -LiteralPath $actualRoot) {
    Get-ChildItem -LiteralPath $actualRoot -Recurse -Filter "*.csv.gz" -ErrorAction SilentlyContinue |
        ForEach-Object {
            $rel = $_.FullName.Substring($Root.Length).TrimStart("\", "/") -replace "\\", "/"
            $liveRel += $rel
        }
}
Get-ChildItem -LiteralPath (Join-Path $Root "ui_runner\runtime") -Filter "slate_sport_*.json" -ErrorAction SilentlyContinue |
    ForEach-Object { $liveRel += ("ui_runner/runtime/" + $_.Name) }
Get-ChildItem -LiteralPath (Join-Path $Root "ui_runner\templates") -Filter "slate_sport_*.json" -ErrorAction SilentlyContinue |
    ForEach-Object { $liveRel += ("ui_runner/templates/" + $_.Name) }
Get-ChildItem -LiteralPath (Join-Path $Root "ui_runner\templates") -Filter "*_matchup_edge.json" -ErrorAction SilentlyContinue |
    ForEach-Object { $liveRel += ("ui_runner/templates/" + $_.Name) }

$toPublish = @()
foreach ($rel in $liveRel) {
    if ($script:SkipTicketPublish -and ($rel -match 'tickets_latest\.json$')) { continue }
    $full = Join-Path $Root ($rel -replace "/", "\")
    if (Test-Path -LiteralPath $full) { $toPublish += $rel }
}
if (-not $toPublish.Count) {
    Write-Host '[PUBLISH] No live site JSON found' -ForegroundColor Yellow
    exit 0
}

Push-Location $MainRoot
try {
    git pull --ff-only origin main 2>&1 | ForEach-Object { Write-Host "    $_" -ForegroundColor DarkGray }
    foreach ($rel in $toPublish) {
        $src = Join-Path $Root ($rel -replace "/", "\")
        $dst = Join-Path $MainRoot ($rel -replace "/", "\")
        $samePath = $false
        try {
            if ((Test-Path -LiteralPath $src) -and (Test-Path -LiteralPath $dst)) {
                $samePath = (
                    [IO.Path]::GetFullPath($src).TrimEnd('\') -eq
                    [IO.Path]::GetFullPath($dst).TrimEnd('\')
                )
            }
        } catch { $samePath = ($src -eq $dst) }
        if (-not $samePath) {
            $dstDir = Split-Path $dst -Parent
            if (-not (Test-Path -LiteralPath $dstDir)) {
                New-Item -ItemType Directory -Path $dstDir -Force | Out-Null
            }
            Copy-Item -LiteralPath $src -Destination $dst -Force
        }
        git add -- $rel 2>&1 | Out-Null
    }
    $msg = if ($CommitMessage) { $CommitMessage } else { "chore: live tickets/slate $(Get-Date -Format 'yyyy-MM-dd HH:mm')" }
    # Pathspec: commit ONLY the live JSON staged above. A bare commit sweeps in anything another
    # process has staged in this checkout (that is how Invoke-LoggedPwsh.ps1 got deleted on 2026-09-10).
    # 500 box_actuals paths on argv exceeds the Windows CreateProcess limit ("filename or extension
    # is too long"), which blocked the 2026-12-31 9PM ticket publish. Feed the pathspec from a file.
    $msgFile = Join-Path ([IO.Path]::GetTempPath()) ("proporacle_publish_msg_{0}.txt" -f [guid]::NewGuid().ToString("N"))
    $pathFile = Join-Path ([IO.Path]::GetTempPath()) ("proporacle_publish_paths_{0}.txt" -f [guid]::NewGuid().ToString("N"))
    try {
        [IO.File]::WriteAllText($msgFile, $msg.TrimEnd() + "`n")
        [IO.File]::WriteAllLines($pathFile, [string[]]$toPublish)
        git commit -F $msgFile --pathspec-from-file=$pathFile 2>&1 | Out-Null
    } finally {
        Remove-Item -LiteralPath $msgFile, $pathFile -Force -ErrorAction SilentlyContinue
    }
    if ($LASTEXITCODE -eq 0) {
        $pushOut = git push origin main 2>&1
        foreach ($line in $pushOut) { Write-Host "    $line" -ForegroundColor DarkGray }
        if ($LASTEXITCODE -eq 0) {
            Write-Host '[PUBLISH] OK - origin/main updated' -ForegroundColor Green
            # Read-back: "push succeeded" is not "the card reached origin/main". Re-fetch and compare
            # the tickets blob we just committed with what origin/main now carries.
            $rb = Confirm-PublishedTickets -MainRoot $MainRoot
            if (-not $rb.ok) {
                Fail-Publish "read-back" $rb.reason
            }
            Write-Host ('[PUBLISH] read-back OK - origin/main tickets generated_at={0} date={1} sha={2}' -f $rb.generated_at, $rb.date, $rb.sha) -ForegroundColor Green
            Write-GitPushLogLine ("{0} - LIVE PUSHED: {1}" -f (Get-Date).ToString("yyyy-MM-dd HH:mm:ss"), $msg)
            Write-PublishOk
            exit 0
        }
        $pushErr = (($pushOut | Out-String).Trim())
        Fail-Publish "git-push" ('git push origin main failed: ' + $pushErr)
    }
    Write-Host '[PUBLISH] no JSON changes vs main' -ForegroundColor DarkGray
    Write-GitPushLogLine ("{0} - LIVE NO CHANGES" -f (Get-Date).ToString("yyyy-MM-dd HH:mm:ss"))
    Write-PublishOk
    exit 0
} finally {
    Pop-Location
}
