#requires -Version 5.1
<#
.SYNOPSIS
  Run a pwsh -File child and capture stdout/stderr to a log (and the host).

.DESCRIPTION
  Start-Transcript on scheduled wrappers does not capture nested `pwsh -File`
  output. 1AM/5AM then looked like 16-second no-ops when run_daily aborted
  before writing run_daily_<date>.log. This helper keeps the child exit code
  and a on-disk log even when the parent transcript is empty.
#>
function Invoke-LoggedPwsh {
    param(
        [Parameter(Mandatory = $true)][string]$File,
        [string[]]$ArgumentList = @(),
        [Parameter(Mandatory = $true)][string]$LogPath,
        [string]$WorkingDirectory = "",
        # Hard wall (seconds). 0 = wait forever (legacy). Default 3h so a silent hang
        # cannot pin refresh.lock overnight; override with -TimeoutSeconds or env.
        [int]$TimeoutSeconds = 0
    )
    if ($TimeoutSeconds -le 0 -and "$($env:PROPORACLE_LOGGED_PWSH_TIMEOUT_SEC)".Trim() -match '^\d+$') {
        $TimeoutSeconds = [int]$Matches[0]
    }
    if ($TimeoutSeconds -le 0) {
        $TimeoutSeconds = 10800  # 3h default hard ceiling for Daily/refresh children
    }

    $pwsh = $null
    foreach ($cand in @(
        (Get-Command pwsh.exe -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source),
        "$env:ProgramFiles\PowerShell\7\pwsh.exe",
        (Get-Command powershell.exe -ErrorAction SilentlyContinue | Select-Object -ExpandProperty Source)
    )) {
        if ($cand -and (Test-Path -LiteralPath $cand)) { $pwsh = $cand; break }
    }
    if (-not $pwsh) {
        Write-Error "pwsh.exe/powershell.exe not found"
        return 1
    }
    if (-not (Test-Path -LiteralPath $File)) {
        Write-Error "Script not found: $File"
        return 1
    }

    $wd = if ($WorkingDirectory.Trim()) { $WorkingDirectory.Trim() } else { (Get-Location).Path }
    $logDir = Split-Path -Parent $LogPath
    if ($logDir -and -not (Test-Path -LiteralPath $logDir)) {
        New-Item -ItemType Directory -Path $logDir -Force | Out-Null
    }

    $outLog = "$LogPath.stdout.tmp"
    $errLog = "$LogPath.stderr.tmp"
    foreach ($tmp in @($outLog, $errLog, $LogPath)) {
        if (Test-Path -LiteralPath $tmp) {
            Remove-Item -LiteralPath $tmp -Force -ErrorAction SilentlyContinue
        }
    }
    New-Item -ItemType File -Path $outLog -Force | Out-Null
    New-Item -ItemType File -Path $errLog -Force | Out-Null

    # Single argument string so paths with spaces survive Start-Process.
    $extra = @($ArgumentList | Where-Object { $_ -ne $null -and "$_" -ne "" }) -join " "
    $argStr = "-NoProfile -ExecutionPolicy Bypass -File `"$File`""
    if ($extra) { $argStr = "$argStr $extra" }

    Write-Host ("[logged] {0} {1}" -f $pwsh, $argStr) -ForegroundColor DarkGray
    Write-Host ("[logged] child log -> {0}" -f $LogPath) -ForegroundColor DarkGray

    $proc = Start-Process -FilePath $pwsh `
        -ArgumentList $argStr `
        -WorkingDirectory $wd `
        -RedirectStandardOutput $outLog `
        -RedirectStandardError $errLog `
        -PassThru -NoNewWindow
    # Start-Process -Wait also waits on every descendant. A child that (re)launches the
    # PrizePicks debug Chrome then never returns. Wait on the child process only.
    $null = $proc.Handle
    $finished = $proc.WaitForExit([Math]::Max(1000, $TimeoutSeconds * 1000))
    if (-not $finished) {
        Write-Host ("[logged] TIMEOUT after {0}s -- killing child PID {1}" -f $TimeoutSeconds, $proc.Id) -ForegroundColor Red
        try { Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue } catch { }
        # Best-effort: stop direct children (pipeline / hung step1) so refresh.lock can clear.
        try {
            Get-CimInstance Win32_Process -ErrorAction SilentlyContinue |
                Where-Object { $_.ParentProcessId -eq $proc.Id } |
                ForEach-Object { Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue }
        } catch { }
        $chunks = @()
        foreach ($f in @($outLog, $errLog)) {
            if (Test-Path -LiteralPath $f) {
                $chunks += @(Get-Content -LiteralPath $f -ErrorAction SilentlyContinue)
            }
        }
        $header = @(
            ("# Invoke-LoggedPwsh  {0:yyyy-MM-dd HH:mm:ss}" -f (Get-Date)),
            ("# file: {0}" -f $File),
            ("# args: {0}" -f $extra),
            ("# exit: 124 (timeout after {0}s)" -f $TimeoutSeconds),
            ""
        )
        ($header + $chunks) | Set-Content -LiteralPath $LogPath -Encoding utf8
        foreach ($line in $chunks) { Write-Host $line }
        Remove-Item -LiteralPath $outLog, $errLog -Force -ErrorAction SilentlyContinue
        return 124
    }

    $chunks = @()
    foreach ($f in @($outLog, $errLog)) {
        if (Test-Path -LiteralPath $f) {
            $chunks += @(Get-Content -LiteralPath $f -ErrorAction SilentlyContinue)
        }
    }
    $header = @(
        ("# Invoke-LoggedPwsh  {0:yyyy-MM-dd HH:mm:ss}" -f (Get-Date)),
        ("# file: {0}" -f $File),
        ("# args: {0}" -f $extra),
        ("# exit: {0}" -f [int]$proc.ExitCode),
        ""
    )
    ($header + $chunks) | Set-Content -LiteralPath $LogPath -Encoding utf8
    foreach ($line in $chunks) { Write-Host $line }

    Remove-Item -LiteralPath $outLog, $errLog -Force -ErrorAction SilentlyContinue
    return [int]$proc.ExitCode
}

function Invoke-LoggedPy {
    param(
        [Parameter(Mandatory = $true)][string]$File,
        [string[]]$ArgumentList = @(),
        [Parameter(Mandatory = $true)][string]$LogPath,
        [string]$WorkingDirectory = ""
    )
    <#
      Capture python stdout+stderr to a log and the host. Scheduled
      wrappers must not lose --write-web tracebacks in an empty transcript.
    #>
    $py = $null
    $usePyLauncher = $false
    $pyCmd = Get-Command py.exe -ErrorAction SilentlyContinue
    if ($pyCmd -and $pyCmd.Source -and (Test-Path -LiteralPath $pyCmd.Source)) {
        $py = $pyCmd.Source
        $usePyLauncher = $true
    }
    if (-not $py) {
        $pyCmd = Get-Command python.exe -ErrorAction SilentlyContinue
        if ($pyCmd -and $pyCmd.Source -and (Test-Path -LiteralPath $pyCmd.Source)) {
            $py = $pyCmd.Source
        }
    }
    if (-not $py) {
        Write-Error "py.exe/python.exe not found"
        return 1
    }
    if (-not (Test-Path -LiteralPath $File)) {
        Write-Error "Script not found: $File"
        return 1
    }

    $wd = if ($WorkingDirectory.Trim()) { $WorkingDirectory.Trim() } else { (Get-Location).Path }
    $logDir = Split-Path -Parent $LogPath
    if ($logDir -and -not (Test-Path -LiteralPath $logDir)) {
        New-Item -ItemType Directory -Path $logDir -Force | Out-Null
    }

    $outLog = "$LogPath.stdout.tmp"
    $errLog = "$LogPath.stderr.tmp"
    foreach ($tmp in @($outLog, $errLog, $LogPath)) {
        if (Test-Path -LiteralPath $tmp) {
            Remove-Item -LiteralPath $tmp -Force -ErrorAction SilentlyContinue
        }
    }
    New-Item -ItemType File -Path $outLog -Force | Out-Null
    New-Item -ItemType File -Path $errLog -Force | Out-Null

    $quoted = @()
    foreach ($a in @($ArgumentList | Where-Object { $_ -ne $null -and "$_" -ne "" })) {
        $s = "$a"
        if ($s -match '\s') { $quoted += "`"$s`"" } else { $quoted += $s }
    }
    $prefix = if ($usePyLauncher) { "-3.14 -u -X utf8" } else { "-u -X utf8" }
    $argStr = "$prefix `"$File`""
    if ($quoted.Count) { $argStr = "$argStr $($quoted -join ' ')" }

    Write-Host ("[logged-py] {0} {1}" -f $py, $argStr) -ForegroundColor DarkGray
    Write-Host ("[logged-py] child log -> {0}" -f $LogPath) -ForegroundColor DarkGray

    $proc = Start-Process -FilePath $py `
        -ArgumentList $argStr `
        -WorkingDirectory $wd `
        -RedirectStandardOutput $outLog `
        -RedirectStandardError $errLog `
        -PassThru -NoNewWindow
    # Start-Process -Wait also waits on every descendant. A child that (re)launches the
    # PrizePicks debug Chrome then never returns. Wait on the child process only.
    $null = $proc.Handle
    $proc.WaitForExit()

    $chunks = @()
    foreach ($f in @($outLog, $errLog)) {
        if (Test-Path -LiteralPath $f) {
            $chunks += @(Get-Content -LiteralPath $f -ErrorAction SilentlyContinue)
        }
    }
    $code = [int]$proc.ExitCode
    $header = @(
        ("# Invoke-LoggedPy  {0:yyyy-MM-dd HH:mm:ss}" -f (Get-Date)),
        ("# file: {0}" -f $File),
        ("# args: {0}" -f ($quoted -join ' ')),
        ("# exit: {0}" -f $code),
        ""
    )
    ($header + $chunks) | Set-Content -LiteralPath $LogPath -Encoding utf8
    foreach ($line in $chunks) { Write-Host $line }

    Remove-Item -LiteralPath $outLog, $errLog -Force -ErrorAction SilentlyContinue
    return $code
}

function Invoke-G100WriteWebStandalone {
    param(
        [Parameter(Mandatory = $true)][string]$ScriptPath,
        [Parameter(Mandatory = $true)][string]$Date,
        [Parameter(Mandatory = $true)][string]$LogPath,
        [string]$WorkingDirectory = "",
        [string[]]$ExtraArgs = @()
    )
    $pyArgs = @("--date", $Date, "--write-web") + @($ExtraArgs)
    $code = Invoke-LoggedPy -File $ScriptPath -ArgumentList $pyArgs -LogPath $LogPath -WorkingDirectory $WorkingDirectory
    Write-Host ("write-web exit code: {0}" -f $code)
    return $code
}
