[CmdletBinding()]
param(
    [ValidateRange(1,1000)][int]$Trials = 20,
    [string]$NodeUrl = 'http://localhost:8081',
    [string]$Node = 'n1',
    [string]$PrometheusUrl = 'http://localhost:9090',
    [string]$GrafanaUrl = 'http://localhost:3000',
    [ValidateRange(1,120)][int]$TimeoutSeconds = 15,
    [string]$Output = 'target/visibility.json'
)
# Measures metrics visibility lag (SLO < 3s): elapsed time from a real request incrementing
# dynamo_requests_total on one node until Prometheus, and Grafana's data-source query API,
# return the increased value. Requires a running stack (deploy/compose.yaml).
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Push-Location -LiteralPath $projectRoot
try {
    $query = "sum(dynamo_requests_total{node=`"$Node`"})"
    function Get-PromValue {
        $r = Invoke-RestMethod -Uri ($PrometheusUrl + '/api/v1/query?query=' + [uri]::EscapeDataString($query)) -TimeoutSec 5
        if ($r.data.result.Count -eq 0) { return -1 }
        return [double]$r.data.result[0].value[1]
    }
    function Get-GrafanaValue {
        $body = @{ queries = @(@{ refId = 'A'; datasource = @{ uid = 'prometheus'; type = 'prometheus' }; expr = $query; instant = $true; range = $false });
                   from = 'now-1m'; to = 'now' } | ConvertTo-Json -Depth 6
        $r = Invoke-RestMethod -Method Post -Uri ($GrafanaUrl + '/api/ds/query') -ContentType 'application/json' -Body $body -TimeoutSec 5
        $values = $r.results.A.frames[0].data.values
        if ($null -eq $values -or $values.Count -lt 2) { return -1 }
        return [double]($values[1] | Select-Object -Last 1)
    }
    $targets = (Invoke-RestMethod -Uri ($PrometheusUrl + '/api/v1/targets') -TimeoutSec 5).data.activeTargets
    $up = @($targets | Where-Object { $_.health -eq 'up' }).Count
    Write-Host "Prometheus targets up: $up/$($targets.Count)"
    if ((Get-PromValue) -lt 0) { throw "No $query series in Prometheus; is the stack running and scraped?" }

    $promLags = @(); $grafanaLags = @()
    for ($trial = 1; $trial -le $Trials; $trial++) {
        $baseline = Get-PromValue
        $grafanaBaseline = Get-GrafanaValue
        $key = 'visibility-' + [guid]::NewGuid().ToString('N')
        $watch = [Diagnostics.Stopwatch]::StartNew()
        # One real GET increments dynamo_requests_total on the receiving node (404 is a counted success).
        try { Invoke-WebRequest -UseBasicParsing -Uri ($NodeUrl + '/v1/kv?key=' + $key) -TimeoutSec 5 | Out-Null } catch { }
        $promLag = $null; $grafanaLag = $null
        while ($watch.Elapsed.TotalSeconds -lt $TimeoutSeconds -and ($null -eq $promLag -or $null -eq $grafanaLag)) {
            if ($null -eq $promLag -and (Get-PromValue) -gt $baseline) { $promLag = $watch.Elapsed.TotalSeconds }
            if ($null -eq $grafanaLag -and (Get-GrafanaValue) -gt $grafanaBaseline) { $grafanaLag = $watch.Elapsed.TotalSeconds }
            Start-Sleep -Milliseconds 50
        }
        if ($null -eq $promLag -or $null -eq $grafanaLag) { throw "Trial $trial did not become visible within $TimeoutSeconds s" }
        $promLags += $promLag; $grafanaLags += $grafanaLag
        Write-Host ('Trial {0}: Prometheus {1:N3}s, Grafana {2:N3}s' -f $trial, $promLag, $grafanaLag)
        # Desynchronise from the 1s scrape so trials sample the whole scrape phase.
        Start-Sleep -Milliseconds (Get-Random -Minimum 100 -Maximum 1100)
    }
    $promMax = ($promLags | Measure-Object -Maximum).Maximum
    $grafanaMax = ($grafanaLags | Measure-Object -Maximum).Maximum
    $report = [ordered]@{
        measuredAt = (Get-Date).ToUniversalTime().ToString('o'); trials = $Trials; node = $Node; query = $query
        targetsUp = $up; targetsTotal = $targets.Count; limitSeconds = 3
        prometheusLagSeconds = $promLags; grafanaLagSeconds = $grafanaLags
        prometheusMaxSeconds = $promMax; grafanaMaxSeconds = $grafanaMax
        status = $(if ($grafanaMax -lt 3 -and $promMax -lt 3) { 'PASS' } else { 'FAIL' })
        evidence = 'Elapsed from a real request to the increased counter being returned by Prometheus and by Grafana /api/ds/query; maximum over all trials. Polling adds up to ~50ms plus query time.'
    }
    New-Item -ItemType Directory -Force (Split-Path -Parent $Output) | Out-Null
    $report | ConvertTo-Json -Depth 4 | Set-Content -LiteralPath $Output -Encoding utf8
    Write-Host ('Visibility: Prometheus max {0:N3}s, Grafana max {1:N3}s, limit 3s -> {2}. Report: {3}' -f $promMax, $grafanaMax, $report.status, $Output)
    if ($report.status -ne 'PASS') { exit 1 }
} finally { Pop-Location }
