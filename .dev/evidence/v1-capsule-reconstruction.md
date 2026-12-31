# V1 capsule local reconstruction (2026-12-31)

Purpose: close the EVIDENCE_GAP for `tests/test_v1_owner_identity.py` without a fabricated waiver.

## Setup
- `/base` = `git archive 79bc779` extracted (candidate base archive).
- `/candidate` = `git archive 725fc1ed` extracted (candidate HEAD).
- `/inputs/base-wire-contract.json` = frozen oracle from `memory-server-dev/.dev/cards/CMMS-OWNER-TAGS-01/V1_W3_BASE_RED_V2_EVIDENCE/base-wire-contract.json`
  (sha256 4ce6eb8f62fcdafd1dfbcdc70b1d47c445bdcec1a0f07a11ac2042d5c00dce22; identical copy in
  `.../workspaces/t_ce892ee7/receipts/source-gates/base/base_red/report/wire/base-wire-contract.json`).
- `/scratch/report/wire` created by the test; `/python` present as empty mountpoint.

## Results (isolated runner: venv python, env -i, scratch HOME/TMPDIR/XDG_CACHE_HOME/basetemp)
Run A — candidate, full file (`PYTHONPATH=/candidate/src:/candidate`, cwd `/scratch/run1`):
`1 failed, 3 passed in 327.09s` (log /scratch/run1/out.log)
- PASS: `test_no_id_wire_matrix` (baseline wire contract parity vs oracle), `test_migration_round_trip_pre_new_write`, `test_facts_fts_rebuild_preserves_historical_match`.
- FAIL: `test_identified_remember_sqlite_search` — `_check_remember_transaction(worker, fault=False)` child exits -15 (SIGTERM at stdio session teardown) instead of 0.

Run B — BASE archive, same node (`PYTHONPATH=/base/src:/base`, cwd `/scratch/run3`):
`1 failed in 7.71s`, same assertion, same worker branch, child -15 (log /scratch/run3/out.log). Repeatable (2 extra runs: failed 7.64s, 7.66s);
candidate single-node repeat: failed 7.77s. → deterministic in this environment and BASE-identical, not caused by the owner-tags slices.

## Conclusion
- V1 wire-matrix contract parity: PASS on candidate against the frozen oracle (gap closed for the wire matrix).
- `test_identified_remember_sqlite_search`: fails identically on BASE in this environment (stdio teardown/SIGTERM path); documented as BASE-identical environmental defect, not a regression; remains open for a clean capsule host.
