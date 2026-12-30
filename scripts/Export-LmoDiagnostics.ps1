param(
    [string]$StateDirectory,
    [int]$Days = 7,
    [string]$OutputDirectory = $PSScriptRoot
)
$ErrorActionPreference = 'Stop'
if (!$StateDirectory) {
    $profileDir = $env:DSH_PROFILE_DIR
    if (!$profileDir) {
        $dshHome = $env:DSH_HOME
        if (!$dshHome) { $dshHome = Join-Path $HOME '.dsh' }
        $profileDir = Join-Path $dshHome 'profiles\desktop'
    }
    $StateDirectory = Join-Path $profileDir 'lmo'
}
$since = (Get-Date).AddDays(-$Days)
$files = Get-ChildItem -LiteralPath (Join-Path $StateDirectory 'turns') -File -Recurse -Filter '*.json' |
    Where-Object { $_.LastWriteTime -ge $since -and $_.BaseName -match '^\d+$' } |
    Sort-Object LastWriteTime
$broken = 0
$rows = @(foreach ($file in $files) {
    try { $t = Get-Content -Raw -Encoding UTF8 -LiteralPath $file.FullName | ConvertFrom-Json }
    catch { $broken++; continue }
    if ($t.version -notmatch '^1\.4\.\d+$' -or !$t.routing) { continue }
    $row = $t | Select-Object version,startedAt,turn,elapsedMs,routing,collectWaitMs,workerLeadOverlapMs,firstTextMs,modelCalls,fallback
    $row | Add-Member -NotePropertyName session -NotePropertyValue ($file.Directory.Name -replace '^(?![a-f0-9]{64}$).*$', 'unknown')
    $row | Add-Member -NotePropertyName attempts -NotePropertyValue @($t.attempts |
        Select-Object phase,requestedModel,responseModel,startedAt,elapsedMs,firstReasoningMs,firstTextMs,error,retryAfter,usage)
    $row | Add-Member -NotePropertyName workers -NotePropertyValue @($t.workers |
        Select-Object id,kind,model,status,usage,queuedAt,startedAt,finishedAt,queueMs,executionMs,error,attempt,rateLimits,timeouts,spans)
    $row
})
if (!$rows.Count) { throw "No LMO 1.4.x routed turns found in the last $Days days. Check profile or -StateDirectory. Unreadable files: $broken" }
$path = Join-Path $OutputDirectory ('LMO-diagnostics-' + (Get-Date -Format 'yyyyMMdd-HHmmss-fff') + '.json')
$result = [ordered]@{ schema = 1; days = $Days; unreadable = $broken; count = $rows.Count; turns = $rows }
[IO.File]::WriteAllText($path, ($result | ConvertTo-Json -Depth 18 -Compress), [Text.UTF8Encoding]::new($false))
Write-Output "Exported $($rows.Count) turns. Unreadable files: $broken. Review before sharing: $path"
