# DataDome cooldown stamp used by every PrizePicks fetch on this checkout.
# Stamp value is a Unix timestamp. While it is in the future, callers skip
# PrizePicks and log: skipped: cooldown until <time>

function Get-PrizePicksCooldown {
    param(
        [string]$Root = ""
    )
    if (-not $Root) {
        $Root = Split-Path $PSScriptRoot -Parent
    }
    $stamp = Join-Path $Root "data\cache\pp_datadome_cooldown.stamp"
    $result = [ordered]@{
        Active = $false
        UntilUnix = 0.0
        UntilText = ""
        Message = ""
        StampPath = $stamp
    }
    if (-not (Test-Path -LiteralPath $stamp)) {
        return [pscustomobject]$result
    }
    $raw = ""
    try { $raw = (Get-Content -LiteralPath $stamp -Raw).Trim() } catch { return [pscustomobject]$result }
    $until = 0.0
    if (-not [double]::TryParse($raw, [ref]$until)) {
        return [pscustomobject]$result
    }
    $now = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
    if ($until -le $now) {
        return [pscustomobject]$result
    }
    $untilEt = [DateTimeOffset]::FromUnixTimeSeconds([int64][math]::Floor($until)).ToOffset([TimeSpan]::FromHours(-5))
    # Eastern offset is -4 during daylight time. Prefer the Windows zone when present.
    try {
        $tz = [System.TimeZoneInfo]::FindSystemTimeZoneById("Eastern Standard Time")
        $untilLocal = [System.TimeZoneInfo]::ConvertTime([DateTimeOffset]::FromUnixTimeSeconds([int64][math]::Floor($until)), $tz)
        $untilText = $untilLocal.ToString("yyyy-MM-dd HH:mm:ss") + " ET"
    } catch {
        $untilText = $untilEt.ToString("yyyy-MM-dd HH:mm:ss") + " ET"
    }
    $result.Active = $true
    $result.UntilUnix = $until
    $result.UntilText = $untilText
    $result.Message = "skipped: cooldown until $untilText"
    return [pscustomobject]$result
}
