# Compact S1 plan

1. Pin HEAD 3207a15c, confirm workflow unit command and unmodified branch. Append `--maxfail=120 --tb=short` to existing unit pytest line; add `timeout-minutes: 25` to unit job only. Maintain all other commands/paths. No test suppression in final branch; diagnostic run alone limits failures for investigation, not acceptance.
2. Validate YAML structure and `git diff --check`, commit exact workflow + card locally. Orchestrator verifies changed paths/HEAD, pushes to PR #11, waits for bounded CI. Use job log failure IDs to classify fault clusters without running broad suite locally on live profile.
3. Independent reviewer checks exact diagnostic diff, then revert diagnostic flags before final six-job verification; do not merge/publish diagnostic variant. If >120 failures lack a unifying cause, new S2 fixture plan scopes the real fix rather than repeating arbitrary CI reruns.

Existing pattern: current `.github/workflows/ci.yml` runs all tests in unit job without timeout or failure cap. GitHub run 52921599439 is empirical prior art; adding diagnostic stop is the smallest observability change for 168 F indicators before the hang. No new helpers or dependencies.
