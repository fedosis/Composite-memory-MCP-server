# CMMS-CI-CUTOVER-01 — CI recovery

Risk S2: package dependency metadata is an external install contract. Base: 19bcc7cf574b820a031bd13f0d25e8ca5ae0f0ec. User authorized fixing CI before production cutover.

Goal: fix the two observed causes of run 52914833428 failures without changing runtime implementation, muting tests, or touching live CMMS. Existing lint PASS; five remaining jobs failed on missing SQLAlchemy greenlet (all) and missing real Hermes `agent` host during collection (unit, integration, contract). Official SQLAlchemy 2.1 FAQ requires `sqlalchemy[asyncio]`; the four proxy test modules import real `MemoryProvider` using a local absolute path.

Allowed: pyproject.toml, .github/workflows/ci.yml, tests/test_proxy_provider.py, tests/test_proxy_hermes_loader_compat.py, tests/test_native_subprocess_e2e.py, tests/test_proxy_packaging.py, this card. Forbidden: production checkout/data/config, existing development checkout, runtime source, skips/mocks/weakened assertions, changes to other tests/workflows. Preserve test node coverage and pinned real host.

Acceptance: all six jobs of the existing CI workflow succeed on the same candidate SHA, including a real-host loader test PASS rather than SKIP; clean wheel smoke; no changed runtime code; `git diff --check`; secret scan; separate cross-provider PLAN/DETAIL/code reviews. No automatic Alembic migration. Stop on new unrelated failures or scope growth and reassess before changing further paths.

Budget: two metadata/workflow files and four test files, <=100 changed product/test lines; <=300 card lines; <=4 active hours. tools: graph=none (six-file CI metadata/test harness, no runtime symbol changes) context7=not-needed (official SQLAlchemy 2.1 FAQ checked directly).
