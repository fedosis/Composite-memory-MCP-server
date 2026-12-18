# CMMS usage skill — S0 documentation/package data + operator activation

Goal: ship a portable CMMS usage skill with source, sdist and wheel, reviewed by
DeepSeek; then connect it to all CMMS profiles and activate lander/invest-agent.
Owner explicitly excludes security checks/review for this task.
Author: openai-codex/gpt-6.1-sol-900k. Reviewer: deepseek/deepseek-v4-pro (live models API verified).
Budget: at most 6 deliverable files / 400 added lines, 45 minutes active work.
Allowed: README.md, pyproject.toml, src/memory_server/skills/memory-server/**,
this card. Operator scope: default/lander/invest-agent skills configuration;
lander/invest-agent CMMS plugin/provider settings and CMMS allow_homes additions.
No code/API/schema changes; no other agents, no data migration or second owner,
no push/release. Backend stays native/proxy, existing store identity preserved.
Acceptance: concise skill with recall/write/correct/verify/error workflows,
actual tool arguments, provenance and uncertainty, no MEMORY.md fallback;
real wheel/sdist contain identical skill assets; documented install works in a
synthetic Hermes home; DeepSeek factual/package review has no open findings;
three target profiles discover and auto-load skill; lander and invest-agent
perform real read calls through their configured native proxy.
Checks: YAML/links/example-schema validation, git diff --check, wheel/sdist build,
archive inspection + documented install rehearsal. No unrelated runtime tests.
Activation: backed-up exact settings; documented proxy installer; service config
validation + native-status + profile-scoped proxy calls; gateway lifecycle only
through a delegated operator if reload is required.
tools: graph=none (documentation/assets only) context7=not-needed (local schema
and stdlib/setuptools package-data contract; no runtime API changes).
