[CmdletBinding()]
param([Parameter(Position=0)][ValidateSet('start','stop','status')][string]$Action='status', [switch]$Build)
$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$runtimeDirectory = Join-Path $projectRoot '.runtime'
$manifestPath = Join-Path $runtimeDirectory 'nodes.json'
$tracked = @()
if (Test-Path -LiteralPath $manifestPath) { $tracked = @([IO.File]::ReadAllText($manifestPath) | ConvertFrom-Json) }
function Get-TrackedProcess($record) {
    $process = Get-CimInstance Win32_Process -Filter ('ProcessId=' + [int]$record.pid) -ErrorAction SilentlyContinue
    if ($null -eq $process) { return $null }
    if ($process.Name -notmatch '^java(?:w)?\.exe$' -or [string]::IsNullOrWhiteSpace($process.CommandLine) -or
            -not $process.CommandLine.Contains('target/dynamo.jar') -or -not $process.CommandLine.Contains([string]$record.config)) {
        throw ('PID ' + $record.pid + ' no longer matches the recorded Dynamo command; refusing to control it')
    }
    return $process
}
if ($Action -eq 'status') {
    if ($tracked.Count -eq 0) { Write-Host 'No local nodes tracked. Run cluster.ps1 start.' }
    foreach ($record in $tracked) {
        $process = Get-TrackedProcess $record
        $state = if ($process) { 'running' } else { 'stopped' }
        Write-Host ($record.id + ': ' + $state + ' pid=' + $record.pid + ' ' + $record.url)
    }
    exit 0
}
if ($Action -eq 'stop') {
    foreach ($record in $tracked) {
        if ($null -eq (Get-TrackedProcess $record)) { continue }
        try { Invoke-RestMethod -Uri ($record.url + '/admin/shutdown') -Method Post -ContentType 'application/json' -Body '{}' -TimeoutSec 3 | Out-Null }
        catch { Write-Warning ($record.id + ': graceful shutdown unavailable; verifying process before stopping') }
        $deadline = [DateTime]::UtcNow.AddSeconds(12)
        while ($null -ne (Get-Process -Id ([int]$record.pid) -ErrorAction SilentlyContinue) -and [DateTime]::UtcNow -lt $deadline) { Start-Sleep -Milliseconds 100 }
        if ($null -ne (Get-TrackedProcess $record)) { Stop-Process -Id ([int]$record.pid) -Force }
        Write-Host ($record.id + ' stopped; persistent data retained')
    }
    if (Test-Path -LiteralPath $manifestPath) { Remove-Item -LiteralPath $manifestPath }
    exit 0
}
foreach ($record in $tracked) {
    if ($null -ne (Get-TrackedProcess $record)) { throw 'Some nodes are already tracked and running. Use cluster.ps1 status or stop first.' }
}
Push-Location -LiteralPath $projectRoot
try {
    if ($Build -or -not (Test-Path -LiteralPath 'target/dynamo.jar')) {
        & mvn -B -ntp package -DskipTests
        if ($LASTEXITCODE -ne 0) { throw 'Build failed' }
    }
    New-Item -ItemType Directory -Path $runtimeDirectory -Force | Out-Null
    $javaPath = (Get-Command java -ErrorAction Stop).Source
    $newRecords = @()
    for ($index=1; $index -le 4; $index++) {
        $configPath = 'config/node' + $index + '.json'
        $config = Get-Content -LiteralPath $configPath -Raw | ConvertFrom-Json
        $process = Start-Process -FilePath $javaPath -ArgumentList @('--enable-native-access=ALL-UNNAMED','-jar','target/dynamo.jar','--config',$configPath) -WorkingDirectory $projectRoot -PassThru -WindowStyle Hidden -RedirectStandardOutput (Join-Path $runtimeDirectory ($config.id + '.stdout.log')) -RedirectStandardError (Join-Path $runtimeDirectory ($config.id + '.stderr.log'))
        $newRecords += [PSCustomObject]@{id=$config.id;pid=$process.Id;url=$config.url;config=$configPath}
        [IO.File]::WriteAllText($manifestPath, (ConvertTo-Json -InputObject @($newRecords)), (New-Object Text.UTF8Encoding($false)))
    }
    foreach ($record in $newRecords) {
        $ready = $false; $deadline = [DateTime]::UtcNow.AddSeconds(25)
        while ([DateTime]::UtcNow -lt $deadline) {
            if ($null -eq (Get-Process -Id ([int]$record.pid) -ErrorAction SilentlyContinue)) { throw ($record.id + ' exited; inspect .runtime logs, then cluster.ps1 stop') }
            try { $health = Invoke-RestMethod -Uri ($record.url+'/health') -TimeoutSec 1; if ($health.node -eq $record.id) { $ready=$true; break } } catch { }
            Start-Sleep -Milliseconds 150
        }
        if (-not $ready) { throw ($record.id + ' did not become ready; inspect .runtime logs, then cluster.ps1 stop') }
        Write-Host ($record.id + ' ready: ' + $record.url + ' pid=' + $record.pid)
    }
    Write-Host 'Control UI: http://localhost:8081/  |  Metrics: http://localhost:9461/metrics'
} finally { Pop-Location }
