# DETAIL — S2 CI fixture recovery (no implementation before independent approval)

Approved SPEC/PLAN freeze: PLAN_FREEZE_v2.sha256. Current HEAD 5865042a80b70a4187a045f5b6ce8251be6b7576 is TEMP diagnostics, final production candidate must revert `timeout-minutes: 25` and `--maxfail=120 --tb=short` (leave original unit -k exactly). Author openai-codex/gpt-6-sol-900k; reviewer opencode-go/glm-5.3 (verify actual billed provider). Only `.github/workflows/ci.yml` and this card. No runtime/test/script edits; no live profile data or model cache reads in worker tests except read-only pinned source metadata.

For **unit-tests**, **integration-tests**, **contract-tests** only:
- Main checkout `with: fetch-depth: 0`; host checkout already pinned, no change to its full SHA/path/persist-credentials. `Install dependencies` step: `python -m venv .venv` and `.venv/bin/python -m pip install -e ".[dev]"`; in integration's separate Alembic step call `.venv/bin/python -m pip install alembic`. Host precheck: keep `PYTHONPATH="$CMMS_TEST_HERMES_ROOT"`, replace bare `python -c` with `.venv/bin/python -c` (both `agent.memory_provider` and `plugins.memory` still imported).
- Exact pytest selection stays byte-for-byte; replace `run: pytest tests/ ...` by `run: ./scripts/run-tests.sh tests/ ...` (same original `-k` expression). This script supplies isolated HOME/TMPDIR/HERMES_HOME/PYTHONPATH, and passes job env variables through. Add `HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1` to each unit/integration test *step* `env:` (do NOT set before model download). No test skips, no xfail, no threshold edit.

For **unit-tests** and **contract-tests** (same job-level env on each, expressions not shell literals):
```
S16A_BASE_ROOT: ${{ github.workspace }}/s16a-base
CMMS_C00_SOURCE_ROOT: ${{ github.workspace }}
CMMS_C00_SCRATCH_ROOT: ${{ runner.temp }}/cmms-c00
CMMS_C00_SCRATCH: ${{ runner.temp }}/cmms-c00/C00
CMMS_C00_PY: ${{ github.workspace }}/.venv/bin/python
CMMS_C00_SERVER_BIN: ${{ github.workspace }}/.venv/bin/memory-server
```
After main checkout, add a second `actions/checkout@v4` with `repository: fedosis/Composite-memory-MCP-server`, `ref: 48611fb11b5386f85cd10e3ec6aa333b99cd3ae9`, `path: s16a-base`, `persist-credentials: false`. Before test step: `mkdir -p "$CMMS_C00_SCRATCH_ROOT"; test "$(git -C "$S16A_BASE_ROOT" rev-parse HEAD)" = 48611fb11b5386f85cd10e3ec6aa333b99cd3ae9`. Use checkout's normal shallow depth for historical source (the test only imports old code; `git rev-parse HEAD` needs no ancestors). Main checkout full history satisfies `git show 009a38f...`, `9b07be...`, `646b87f` and other frozen ancestry, not a local hard-coded source path.

For **unit-tests** and **integration-tests**, job env `CMMS_TEST_EMBEDDING_MODEL: ${{ runner.temp }}/cmms-model`. Add before test step (after venv install) a model preparation step using `.venv/bin/python - <<'PY'` that imports `hashlib,json,os`, `Path`, `snapshot_download`. Use `snapshot_download('sentence-transformers/all-MiniLM-L6-v2', revision='1110a243fdf4706b3f48f1d95db1a4f5529b4d41', local_dir=os.environ['CMMS_TEST_EMBEDDING_MODEL'], allow_patterns=list(want), token=False)` with `want` the **exact** path, size, hash table below. All downloads belong to runner.temp; no live HF cache, no runtime remote code. Snapshot uses full commit without unpinned rev. Values from upstream API response SHA-256 `0e770d657ed69db2dbf697c0432bc9ceea2ed2215af8266cb30826ce3bdf8029` (license metadata apache-2.0):

```
1_Pooling/config.json            190       d1514c3162bbe87b343f565fadc62e6c06f04f03
README.md                       10502       44af2e3b0fa3a0b6239e48422972bf755f28fde0
config.json                       612       72b987fd805cfa2b58c4c8c952b274a11bfd5a00
config_sentence_transformers.json 116      fd1b291129c607e5d49799f87cb219b27f98acdf
model.safetensors              90868376    53aa51172d142c89d9012cce15ae4d6cc0ca6895895114379cacb4fab128d9db (SHA-256)
modules.json                      349       952a9b81c0bfd99800fabf352f69c7ccd46c5e43
tokenizer.json                 466247       cb202bfe2e3c98645018a6d12f182a434c9d3e02
sentence_bert_config.json          53       59d594003bf59880a884c574bf88ef7555bb0202
special_tokens_map.json           112       e7b0375001f109a6b8873d756ad4f7bbb15fbaa5
tokenizer_config.json              350       c79f2b6a0cea6f4b564fed1938984bace9d30ff0
vocab.txt                       231508      fb140275c155a9c7c5a3b3e0e77a9e839594a938
```

Validate total bytes <=120_000_000; returned path equals the requested local directory, all 11 files present, no other non-metadata files, no symlinks/hardlinks; `.cache/huggingface/` local_dir metadata may exist but is NOT a model input. For each file check literal size, then `sha256` for safetensors or Git blob SHA-1 (`sha1(b'blob '+str(len(data)).encode()+b'\0'+data)`) for ordinary file. Check `modules.json` type list equals stock `sentence_transformers.models.Transformer`, `.Pooling`, `.Normalize` in that order. Do not fetch duplicate model.bin, ONNX/TF/OpenVINO files. Do not call `.encode()` in prefetch; already existing tests exercise inference after offline flags. Model needs this in unit because tests/test_embedding_provider.py uses CMMS_TEST_EMBEDDING_MODEL, and in integration because tests/test_v05_integration.py reads it for offline MCP subprocess. Duplicated inline snippet in two steps is acceptable, under 130 workflow changed lines.

Before commit, use disposable scratch fixtures to test only named modules (historical read tests, C00 baseline, real model test, v05 integration); never broad-discover/run old tests on a live profile. Check `git diff --check`, workflow parse, exact changed paths; secret scan candidate commit with redaction, check six CI jobs on exact SHA and no new skips of target tests. STOP if a new failure, missing old commit, offline model bytes/schema mismatch, benchmark >2000ms, line budget or route failure; return to reviewed contract before any further code/test edit. Coding worker commits locally; orchestrator alone pushes/merges/deploys. The diagnostic card remains historical but flags MUST be absent from final ci.yml.
