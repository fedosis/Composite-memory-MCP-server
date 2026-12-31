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
