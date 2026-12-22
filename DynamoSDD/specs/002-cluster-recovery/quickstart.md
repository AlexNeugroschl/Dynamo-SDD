# Recovery Validation

mvn verify runs real loopback lifecycle/fault tests and controlled admission window tests. Stop primary, write via hint, restart and verify recovery without GET. Damage replica and verify Merkle convergence after hint loss. Join via stable id/url, remove via id, inspect /admin/cluster; verify balance and persisted history after restart. Last-member removal fails. Interrupted transfer never deletes donor; repeated transfer safe. Controlled clock tests 60s window without sleeping 60s. Errors counted and scheduler retries.

