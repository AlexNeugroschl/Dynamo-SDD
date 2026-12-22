[CmdletBinding()]
param(
    [ValidateRange(2,1000000)][int]$Samples = 2000,
    [ValidateRange(0,1000000)][int]$Warmup = 200,
    [ValidateRange(1,128)][int]$Concurrency = 4,
    [string]$Output = 'target/benchmark.json'
)
$ErrorActionPreference = 'Stop'
$projectRoot = Split-Path -Parent $PSScriptRoot
Push-Location -LiteralPath $projectRoot
try {
    if (-not (Get-Command java -ErrorAction SilentlyContinue)) { throw 'Java 21+ must be on PATH.' }
    if (-not (Test-Path -LiteralPath 'target/dynamo.jar')) {
        if (-not (Get-Command mvn -ErrorAction SilentlyContinue)) { throw 'Maven must be on PATH to build the benchmark.' }
        & mvn verify
        if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
    }
    & java '-Djava.io.tmpdir=target' '--enable-native-access=ALL-UNNAMED' -cp target/dynamo.jar io.dynamo.Benchmark --samples $Samples --warmup $Warmup --concurrency $Concurrency --output $Output
    exit $LASTEXITCODE
} finally { Pop-Location }
