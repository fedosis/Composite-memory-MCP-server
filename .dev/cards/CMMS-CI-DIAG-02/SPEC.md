# CMMS-CI-DIAG-02 — disposable CI unit failure census

Risk S1: temporary CI-only diagnostics in open PR #11, no release candidate. User authorized full CI fixture repair without weakening final tests; production CMMS untouched.

Base commit 3207a15ce2676fd914f4bf2736dc08bf4f56435d. GitHub run 52921599439 cancelled after `unit-tests` made no progress for almost two hours: by minute 18 it reached 38%, with 168 F indicators; current -q yielded no failure names before hang. Other jobs: lint/migration/release PASS, integration/contract FAIL with logs captured separately. Need bounded readout of unit failures before designing durable fixture fix.

Allowed files: `.github/workflows/ci.yml` and this card only. Do not edit tests, runtime, application dependencies, credentials, production checkout/data, or other development checkout. Do not weaken final test suite; diagnostic command is temporary and must be reverted before final review/merge. No remote push by coding worker.

Acceptance: temporary unit job adds `--maxfail=120 --tb=short` to current pytest command and `timeout-minutes: 25` to unit job only. It stops before the prior hang and produces exact failing test IDs/traces on a CI runner, or records timeout/unknown honestly. Final commit must restore the original full unit command and remove timeout if no longer necessary; no diagnostic commit may be deployed. Budget 1 workflow + card, <= 12 workflow lines, <= 1h active; tools graph=none (single CI command), context7=not-needed (pytest CLI --maxfail documented in pytest help).
