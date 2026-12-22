[CmdletBinding()]
param([switch]$SkipTests, [switch]$RequireComplete)
$ErrorActionPreference = 'Stop'
$projectRoot = (Resolve-Path -LiteralPath (Join-Path $PSScriptRoot '..')).Path
$savedFeature = $env:SPECIFY_FEATURE_DIRECTORY
$savedInit = $env:SPECIFY_INIT_DIR
$savedPersist = $env:SPECIFY_FEATURE_NO_PERSIST
Push-Location -LiteralPath $projectRoot
try {
    $env:SPECIFY_INIT_DIR = $projectRoot
    $env:SPECIFY_FEATURE_NO_PERSIST = '1'
    $totalTasks = 0
    $pendingTasks = 0
    foreach ($feature in (Get-ChildItem -LiteralPath (Join-Path $projectRoot 'specs') -Directory | Sort-Object Name)) {
        if (-not (Test-Path -LiteralPath (Join-Path $feature.FullName 'spec.md'))) { continue }
        $env:SPECIFY_FEATURE_DIRECTORY = $feature.FullName
        $resultJson = & powershell -NoProfile -ExecutionPolicy Bypass -File ./.specify/scripts/powershell/check-prerequisites.ps1 -Json -RequireSpec -RequireTasks -IncludeTasks
        if ($LASTEXITCODE -ne 0) { throw ('Spec Kit prerequisite check failed for ' + $feature.Name) }
        $prerequisites = $resultJson | ConvertFrom-Json
        foreach ($artifact in 'research.md','data-model.md','quickstart.md','contracts/') {
            if ($prerequisites.AVAILABLE_DOCS -notcontains $artifact) { throw ($feature.Name + ' missing design artifact ' + $artifact) }
        }
        $specText = [IO.File]::ReadAllText((Join-Path $feature.FullName 'spec.md'))
        $planText = [IO.File]::ReadAllText((Join-Path $feature.FullName 'plan.md'))
        if (($specText + $planText) -match 'NEEDS CLARIFICATION|\[FEATURE\]|\[DATE\]|\[###-feature-name\]') { throw ($feature.Name + ' contains unresolved placeholders') }
        $tasksPath = Join-Path $feature.FullName 'tasks.md'
        $taskLines = @(Get-Content -LiteralPath $tasksPath | Where-Object { $_ -match '^- \[' })
        $taskIds = @()
        foreach ($line in $taskLines) {
            if ($line -notmatch '^- \[[ xX]\] (T\d{3,}) (?:\[P\] )?(?:\[US\d+\] )?.+\S') { throw ('Invalid task format: ' + $line) }
            $taskIds += $Matches[1]
        }
        if ($taskLines.Count -eq 0 -or @($taskIds | Select-Object -Unique).Count -ne $taskIds.Count) { throw ($feature.Name + ' has absent or duplicate task IDs') }
        $model = Get-Content -LiteralPath (Join-Path $feature.FullName 'data-model.md')
        foreach ($line in $model) {
            if ($line -match '^\| ([A-Z][A-Za-z0-9]*(?:\.[A-Za-z0-9]+)+) \|') {
                $fieldName = $Matches[1]
                $citations = @($taskLines | Where-Object { $_ -match 'data-model\.md' -and $_.Contains($fieldName) -and $_ -match 'Implement|Create|Integrate|Provision' })
                if ($citations.Count -eq 0) { throw ($feature.Name + ' missing implementing task citation for ' + $fieldName) }
            }
        }
        $checklistDirectory = Join-Path $feature.FullName 'checklists'
        if (Test-Path -LiteralPath $checklistDirectory) {
            foreach ($checklist in Get-ChildItem -LiteralPath $checklistDirectory -Filter '*.md' -File) {
                if (Select-String -LiteralPath $checklist.FullName -Pattern '^- \[ \]' -Quiet) { throw ('Unchecked review checklist: ' + $checklist.FullName) }
            }
        }
        $pending = @($taskLines | Where-Object { $_ -match '^- \[ \]' }).Count
        $totalTasks += $taskLines.Count; $pendingTasks += $pending
        Write-Host ($feature.Name + ': prerequisite/design/citation checks PASS; ' + $taskLines.Count + ' tasks, ' + $pending + ' pending')
    }
    if ($RequireComplete -and $pendingTasks -gt 0) { throw ($pendingTasks.ToString() + ' tasks are still pending; consult specs/validation.md') }
    Write-Host ('Spec Kit artifacts verified: ' + $totalTasks + ' tasks, ' + $pendingTasks + ' pending. This checks artifacts; it does not invoke an AI skill or certify SLOs.')
    if (-not $SkipTests) {
        & mvn -B -ntp verify
        if ($LASTEXITCODE -ne 0) { throw 'Maven verification failed' }
    }
} finally {
    $env:SPECIFY_FEATURE_DIRECTORY = $savedFeature
    $env:SPECIFY_INIT_DIR = $savedInit
    $env:SPECIFY_FEATURE_NO_PERSIST = $savedPersist
    Pop-Location
}
