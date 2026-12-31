# CI unit hang diagnosis + CLI PATH correction (S1)

Base 9a8ef45ffcd36019efdf115bb64bd852d6f6d926. PR #11 run 52949873720: lint, migration, contract, wheel green; integration fails 11 nodes because StdioServerParameters(command="memory-server") cannot find executable after CI moves install to repo .venv; unit 0 F through 38% then no progress for ~3h and run cancelled. User explicitly asked full CI repair without weakening tests; production checkout untouched. PATH fix locally reproduced using isolated scratch clone: `PATH=$repo/.venv/bin:$PATH ./scripts/run-tests.sh tests/test_integration.py::TestIntegration::test_ping` exits 0 (1 passed). MCP Python SDK docs say subprocess env merges a safe default including PATH; current script inherits PATH.

Allowed edits: `.github/workflows/ci.yml` and this card only. Fix integration test step by prefixing PATH with repo `.venv/bin`; keep existing -k expression/offline flags and all tests unchanged. TEMP diagnosis of unit hang: use `-vvvv` in place of its `-q` argument (script appends `-q`, effective verbosity prints test IDs) and job timeout 30 minutes. On completion, read last emitted test name, then REMOVE diagnostic verbosity/timeout before final green six-job run; diagnostic version is never merged or deployed. Bounded one run, no repeated blind retry. Preserve S2 fixture plan freeze, no model/runtime changes, no prod actions.

Budget this S1 temp patch <=5 workflow changed lines relative 9a8ef45 and card. The final candidate diff against 5865042 must remain <=130 workflow changed lines (replace integration run line = line-neutral; diagnostic-only lines revert). If timer yields no test name, STOP and report rather than expanding diagnostics blindly.


## Finalization

The temporary unit diagnostic is complete. Restore `./scripts/run-tests.sh tests/ -q -k "not integration and not e2e and not benchmark and not loadtest and not migration"` and remove the temporary unit `timeout-minutes: 30`. Keep the integration job PATH prefix from the diagnostic. Do not edit tests/runtime or other workflow lines. Validate actionlint, `git diff --check`, absence of diagnostic flags, all six test jobs, and a final workflow diff budget <=130 changed lines versus 5865042. Stage only this workflow and this card; commit locally only. No push, merge, or production action.
