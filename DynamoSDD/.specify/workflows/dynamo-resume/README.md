# Resume implementation using GitHub Spec Kit

This project workflow invokes the installed GitHub Spec Kit skills through its Codex integration. It reuses an existing feature and never invokes `speckit.specify`. The default path is analysis -> implementation -> convergence, repeated up to three times while convergence leaves pending tasks, then the real repository verification script. Each command still follows the constitution, checklist rules, and tool approval policy.

Run the following in **a normal PowerShell terminal**, starting in `DynamoSDD/`:

```powershell
$env:SPECIFY_FEATURE_DIRECTORY = 'specs/001-core-kv-quorum'
$env:SPECKIT_INTEGRATION_CODEX_EXTRA_ARGS = '--approve-for-me'
codex login status
specify workflow run dynamo-resume -i "feature=$env:SPECIFY_FEATURE_DIRECTORY"
```

`--approve-for-me` is supported by the installed Codex CLI and retains its workspace-write sandbox with automatic approval review. The workflow itself adds no bypass flags or artificial approval verdicts. Shell steps run as ordinary CLI subprocesses and retain the outer terminal's permissions; they are limited to preflight checks, counting tasks, and the repository verification script.

If Codex is not on PATH, set `SPECKIT_INTEGRATION_CODEX_EXECUTABLE` to the real `codex.exe` path. The preflight also calls `codex login status`, so that executable must be on PATH for preflight. If status reports that login is required, run `codex login` interactively, then retry status. A home/config error must be fixed in that terminal before starting. Do not copy authentication tokens into this repository.

The current agent tool environment reports `Could not find home directory` when a nested `codex login status` runs. The workflow was validated and registered, but a complete nested AI run was not executed here. Existing in-session skill execution works independently of that nested CLI limitation.

Select `specs/002-cluster-recovery` or `specs/003-observability-control` by changing the feature variable. It must match the workflow input. Keep the variable set when resuming. For a feature whose plan/tasks are missing or incomplete, explicitly add `-i prepare=true`; this runs plan -> tasks before analysis and can regenerate those artifacts. Leave `prepare` false for work already planned or partially implemented.

On interruption or failure, inspect and resume the recorded run:

```powershell
specify workflow status
specify workflow status <run-id>
specify workflow resume <run-id>
```

Resume uses the stored definition and skips completed work. A pause due to a real review gate requires the actual reviewer decision; standing authorization for routine choices does not manufacture a review verdict. Three incomplete convergence passes or pending tasks in another feature make final verification fail visibly. Read the reported pending tasks and `specs/validation.md`; resume the relevant feature and run verification again after fixing the cause.

For an independent check without starting an AI session:

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File scripts/verify.ps1
```

The final workflow step uses `-RequireComplete`, which checks **all** project features as well as running Maven verification. It deliberately fails while any feature has unfinished tasks. Passing unit tests does not certify the deployment's performance SLOs.

The YAML uses the installed Spec Kit 1.5.1 schema (`command`, `shell`, `if`, `do-while`, structured shell output). To register it in a fresh checkout:

```powershell
specify workflow add --dev .specify/workflows/dynamo-resume/workflow.yml
specify workflow info dynamo-resume
```

No automated commit, push, deployment, or destructive cleanup is included.
