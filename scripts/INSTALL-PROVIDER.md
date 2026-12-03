# Hermes provider installation notes

This file describes the historical **in-process provider helper** workflow. It
is not the installer or deployment procedure for the current native-proxy
service. Do not use the fixed paths, `rsync` migration, automatic Alembic
upgrade, or gateway-restart steps from the former instructions as a native
installation workflow.

The canonical local deployment instructions are in
[Native proxy deployment](../docs/native-proxy.md). The native owner is the
separate `cmms-native.service` user unit; its executable is
`~/memory-server/.venv/bin/memory-server native-serve --config
~/.hermes/native-proxy/service.json`. The data root and socket remain
`~/.hermes/data` and `~/.hermes/run/native.sock`; the existing `store_id` is
preserved.

The in-process provider route remains optional and distinct from the native
proxy. Its runtime requirements are documented in the
[Hermes Integration Guide](../docs/INTEGRATION.md).
