Independent REVIEW_ONLY of S2 DETAIL v2, base 19bcc7cf574b820a031bd13f0d25e8ca5ae0f0ec. All complete frozen inputs are embedded below. Do NOT call any tools, execute commands, edit, fetch, install or access production. Previous review session local-a481c27dac818d32132be7205c6d41c22a3e42384be1cdd0786cc50a049d5133 concluded DETAIL_VERDICT: APPROVE but CLI exited 1, so that verdict alone is not a valid gate. Re-evaluate the exact complete text independently. Prior F1–F3 concern CI step placement, isolated pinned host and import precheck. Verify their closure, path allowance, 6 CI jobs, no disabled tests, and minimal dependency correction. The tests/CI anchors were cross-checked by orchestrator; state any gap that prevents approval. Output short severity/line/fix and exactly one final line DETAIL_VERDICT: APPROVE or DETAIL_VERDICT: CHANGES. Russian.

===== SPEC.md =====
# CMMS-CI-CUTOVER-01 — CI recovery

Risk S2: package dependency metadata is an external install contract. Base: 19bcc7cf574b820a031bd13f0d25e8ca5ae0f0ec. User authorized fixing CI before production cutover.

Goal: fix the two observed causes of run 52914833428 failures without changing runtime implementation, muting tests, or touching live CMMS. Existing lint PASS; five remaining jobs failed on missing SQLAlchemy greenlet (all) and missing real Hermes `agent` host during collection (unit, integration, contract). Official SQLAlchemy 2.1 FAQ requires `sqlalchemy[asyncio]`; the four proxy test modules import real `MemoryProvider` using a local absolute path.

Allowed: pyproject.toml, .github/workflows/ci.yml, tests/test_proxy_provider.py, tests/test_proxy_hermes_loader_compat.py, tests/test_native_subprocess_e2e.py, tests/test_proxy_packaging.py, this card. Forbidden: production checkout/data/config, existing development checkout, runtime source, skips/mocks/weakened assertions, changes to other tests/workflows. Preserve test node coverage and pinned real host.

Acceptance: all six jobs of the existing CI workflow succeed on the same candidate SHA, including a real-host loader test PASS rather than SKIP; clean wheel smoke; no changed runtime code; `git diff --check`; secret scan; separate cross-provider PLAN/DETAIL/code reviews. No automatic Alembic migration. Stop on new unrelated failures or scope growth and reassess before changing further paths.

Budget: two metadata/workflow files and four test files, <=100 changed product/test lines; <=300 card lines; <=4 active hours. tools: graph=none (six-file CI metadata/test harness, no runtime symbol changes) context7=not-needed (official SQLAlchemy 2.1 FAQ checked directly).

===== PLAN.md =====
# PLAN — S2 CI recovery

Base 19bcc7cf574b820a031bd13f0d25e8ca5ae0f0ec. Remaining gates: independent PLAN review, DETAIL, independent DETAIL review, IMPL with disposable tests, CI on exact commit, independent cross-provider code review, READY. DETAIL is needed because the host path must be bound consistently through pytest and subprocesses. No production authorization from this card.

Prior art: SQLAlchemy 2.1 official installation FAQ (https://docs.sqlalchemy.org/en/21/faq/installation.html) says greenlet is no longer installed by default and prescribes the `asyncio` extra. Adopt that extra in base dependencies, not an implicit CI-only pip install. The current CI runs broad test collection even when `-k` narrows selection; the tests explicitly insert `/home/shtorm/.hermes/hermes-agent`, which is absent on GitHub runners. Reuse real pinned NousResearch/hermes-agent source at a6a705983d77be85fa50121eb5f7768f4f6c321d, verified upstream, rather than faking `MemoryProvider` or skipping proxy tests.

1. Replace only `sqlalchemy>=2.0.0` with `sqlalchemy[asyncio]>=2.0.0` in base dependencies.
2. In each of unit-tests, integration-tests, contract-tests, check out the pinned public Hermes repository into `hermes-host/` using `actions/checkout@v4` with `repository`, exact `ref`, `path`, and `persist-credentials: false`. Set job environment `CMMS_TEST_HERMES_ROOT: ${{ github.workspace }}/hermes-host`; keep existing pytest commands/filters. Check host source exists and both `agent.memory_provider` and `plugins.memory` imports succeed in each job before tests.
3. In only the four proxy test modules, replace the hardcoded host path in sys.path tuples with `os.environ.get("CMMS_TEST_HERMES_ROOT", "/home/shtorm/.hermes/hermes-agent")`; in the loader test wrap that value in `Path`. Add `import os` where absent. Their existing local behavior and test assertions stay unchanged. Include `tests/test_proxy_packaging.py::test_register_returns_new_instance` in focused testing. For sys.path insertion, validate no shadow of the CMMS tests package or runtime source when the host source is prepended (compare actual module origin under isolated test run). CI must PASS the loader discovery test, not SKIP.
4. Exercise focused tests with isolated HOME/TMPDIR and candidate install, then run all six existing GitHub jobs on a frozen candidate commit; compare failed nodes and ensure target tests actually execute. Secret scan and code review of same commit before READY.

Dependency addition is necessary for clean installs; public pinned test checkout is necessary for the real host ABI. No new runtime dependency or testing framework. If public checkout or host imports need additional dependencies, stop and revisit DETAIL rather than add blanket installs or symlinks. No change to production until the separate cutover.

===== ORCHESTRATION_PLAN.md =====
# Orchestration

SPEC/PLAN freeze -> independent PLAN APPROVE -> DETAIL freeze -> independent DETAIL APPROVE -> author edits in isolated worktree -> local targeted tests + secret scan -> commit -> CI six jobs same SHA -> independent code APPROVE -> READY -> separately authorized cutover. Gate dependencies are hard; route probes and reference checks may run in parallel. On a changed input, re-freeze and re-review affected gate. Orchestrator writes card state, worker owns code/test edits and commit. Exact author: openai-codex/gpt-6-sol-900k; reviewer: opencode-go/glm-5.3 (probe and attest observed provider, no fallback). Owner decision if scope/budget expands, route unavailable, CI remains red, or security authority changes.

===== DETAIL.md =====
# DETAIL — draft, not approved for implementation

Base 19bcc7cf574b820a031bd13f0d25e8ca5ae0f0ec; author route openai-codex/gpt-6-sol-900k (mechanical hunks; cheaper adequate route standard GPT-6 Luna, but use this pinned author only after independent DETAIL approval); reviewer route opencode-go/glm-5.3. Scope and gates from SPEC/PLAN.

Exact edits: pyproject.toml dependencies: `"sqlalchemy>=2.0.0"` -> `"sqlalchemy[asyncio]>=2.0.0"`. In `.github/workflows/ci.yml` for jobs `unit-tests`, `integration-tests`, `contract-tests` only, set `env.CMMS_TEST_HERMES_ROOT: ${{ github.workspace }}/hermes-host`, insert immediately before the `Run unit tests` / `Run integration / e2e / benchmark tests` / `Run schema / contract tests` step respectively, after setup-python and Install dependencies (and after Start Qdrant in integration-tests):

```yaml
      - uses: actions/checkout@v4
        with:
          repository: NousResearch/hermes-agent
          ref: a6a705983d77be85fa50121eb5f7768f4f6c321d
          path: hermes-host
          persist-credentials: false
      - name: Verify real Hermes host
        run: |
          test -f "$CMMS_TEST_HERMES_ROOT/agent/memory_provider.py"
          PYTHONPATH="$CMMS_TEST_HERMES_ROOT" python -c 'from agent.memory_provider import MemoryProvider; import plugins.memory'
```

In tests/test_proxy_provider.py, tests/test_proxy_packaging.py and tests/test_native_subprocess_e2e.py replace the hardcoded host string in sys.path tuple with `os.environ.get("CMMS_TEST_HERMES_ROOT", "/home/shtorm/.hermes/hermes-agent")`; add `import os` in test_proxy_packaging.py; existing `os` imports present in the other two. In tests/test_proxy_hermes_loader_compat.py add `import os` and replace `HERMES_AGENT = Path("/home/shtorm/.hermes/hermes-agent")` with `HERMES_AGENT = Path(os.environ.get("CMMS_TEST_HERMES_ROOT", "/home/shtorm/.hermes/hermes-agent"))`. Do not modify test assertions or workflows for other jobs.

Verification: no broad local discovery in live profile. Create a fresh scratch venv, install ONLY candidate `.[dev]`, set isolated HOME and TMPDIR under scratch (never live profile), and set CMMS_TEST_HERMES_ROOT explicitly to a checkout of NousResearch/hermes-agent at verified `a6a705983d77be85fa50121eb5f7768f4f6c321d` (`git rev-parse HEAD` must match); in that environment first verify `from agent.memory_provider import MemoryProvider; import plugins.memory`, record interpreter and import origins, then run exact four proxy modules including `tests/test_proxy_packaging.py::test_register_returns_new_instance`, loader `test_find_provider_dir_finds_plugin` PASS (not SKIP), wheel import/CLI smoke; `git diff --check`; `gitleaks detect --source . --log-opts "19bcc7c..HEAD"` with redacted output and producer exit; full six jobs on exact committed SHA. Compare CI failure node sets and debug new failures before further code edits. Confirm test module origin remains in CMMS checkout, Hermes agent/loader origins in pinned host; host source prepended in test sys.path must not shadow the already-imported CMMS tests package. Preserve exit codes/log URLs.

===== FREEZE SHA256 =====
cbb90f8938f2066bde8c3f5e25d1375f354899d56565556ab1646f55c3590bee  .dev/cards/CMMS-CI-CUTOVER-01/SPEC.md
beb93285645ba56cca7611765d1e4d2218c7e759eda1b0eaa02ce5d738c7eb90  .dev/cards/CMMS-CI-CUTOVER-01/PLAN.md
f9ca10aebd38578053314bce44b8f3d597300792248467b7dacad4a422caea49  .dev/cards/CMMS-CI-CUTOVER-01/ORCHESTRATION_PLAN.md
8b9b92e5615aae5cae2789826f4feee3269c38b5292dc55acce371d6c3c44bc1  .dev/cards/CMMS-CI-CUTOVER-01/DETAIL.md
