# Quickstart

## Setup

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -e ".[dev]"
```

## Run

```bash
.venv/bin/memory-server serve
```

## Test

Use the repository runner, which supplies the isolated HOME/TMPDIR and
PYTHONPATH expected by the tests:

```bash
./scripts/run-tests.sh
```

The full suite also has historical fixture/oracle and interpreter requirements;
see [Test harnesses](test-harnesses.md). The runner alone does not provide those
external prerequisites.

## Hermes native proxy

For the native service deployment route and local canonical paths, see
[Native proxy deployment](native-proxy.md).
