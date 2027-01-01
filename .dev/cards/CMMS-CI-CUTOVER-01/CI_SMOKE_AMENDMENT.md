# CI smoke amendment — synthetic wheel fixture only

Base and approved inputs: 19bcc7cf574b820a031bd13f0d25e8ca5ae0f0ec; SPEC/PLAN/ORCHESTRATION_PLAN/DETAIL at DETAIL_FREEZE_v2.sha256. Current six-file patch is uncommitted; author stopped before commit and CI. This amendment does not alter any earlier frozen bytes. tools: graph=none context7=not-needed (SQLite/SQLAlchemy docs checked, exact installed wheel exercised).

## SPEC/PLAN delta (independent PLAN review required)

Goal remains six existing CI jobs green, wheel MCP ping included. Expand allowed hunk within already allowed `.github/workflows/ci.yml` ONLY: the `release-artifacts` job's smoke snippet may create the expected SQLite parent `data/` inside its synthetic `TemporaryDirectory` before launching installed `memory-server serve`. Do not change runtime code, tests, configured DB URL, skipped checks, other jobs, live data or Hermes checkout. No added dependency. This is a fixture prerequisite, not a production schema migration. Budget remains <=100 changed product/test lines; original patch uses 49 additions/5 deletions. Stop if exact one-line fixture still fails or if more edits are necessary.

Evidence: local candidate wheel from scratch build installed in fresh wheel venv; current smoke without `data/` exits 1 with `sqlite3.OperationalError: unable to open database file` (IMPL_REPORT.md, original log out-1798700620-2215-5f30.log). Default SQLite URL `sqlite+aiosqlite:///data/memory.db` (`src/memory_server/settings.py:128`). Exact same installed wheel smoke with only `Path(tmpdir, 'data').mkdir()` before launch exits 0 and returns `{"status": "ok"}` through initialized MCP session. SQLite parent does not auto-create; use stdlib Path, do not change app behavior.

## DETAIL delta (independent DETAIL review after PLAN approval)

In `.github/workflows/ci.yml` under `release-artifacts` -> `Smoke install wheel` -> embedded `python - <<'PY'` block only, add `from pathlib import Path` alongside imports, then immediately after `with tempfile.TemporaryDirectory() as tmpdir:` add exactly `Path(tmpdir, "data").mkdir()`. Keep the rest byte-identical. Use the same clean scratch wheel, isolated HOME/TMPDIR and real stdio MCP ping before commit; assert exact response and exit 0. No production service access. Original author route openai-codex/gpt-6-sol-900k for this FIX; reviewer opencode-go/glm-5.3 observed cross-provider. Commit only after all local checks, then full CI on exact candidate SHA and fresh independent code review.
