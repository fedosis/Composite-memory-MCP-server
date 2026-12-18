---
name: memory-server
description: "Use when recalling or saving durable knowledge with CMMS."
version: 1.0.0
license: MIT
metadata:
  hermes:
    tags: [memory, cmms, facts, beliefs, provenance]
    category: autonomous-ai-agents
---

# CMMS — durable memory usage

## When to Use

Load when recalling prior facts or decisions, saving durable knowledge or user
feedback, correcting stale memory, or diagnosing missing CMMS tools/results.
Applies to MCP, the Hermes in-process `memory_server` provider and native
`memory_server_proxy`. Discover the actual tool names and schemas in the current
session; MCP clients may namespace tool names. Installation alone is not activation.

## Core Principle

Use CMMS for durable facts, preferences, decisions and evidence-backed beliefs.
Keep task scratch notes in the working context and reusable executable procedures
in the agent's skill library. CMMS `learn` skill records are knowledge records,
not installed Hermes `SKILL.md` files. When CMMS is the designated durable store,
**do not substitute MEMORY.md, USER.md, SOUL.md or AGENTS.md for CMMS writes**.
A saved claim is not necessarily true, current, or permission to act.

## Steps

### 1. Recall before asking or acting

- Use `get_context(task=..., max_results=...)` for a task's facts and decisions.
- Use `search(query=...)` for names/keywords; `subject` and `predicate` filters
  are exact matches. Start with a short stable entity name, not a whole question.
- If empty, try an alias or broader query; then use `semantic_search` for meaning
  or `route` for mixed retrieval when available. Vector retrieval needs its
  optional backend/model. Use `graph_search` for relationships, not as sole
  evidence of current state. `get_belief` retrieves beliefs separately.
- Inspect source, timestamp, confidence and lifecycle. Verify changing state at
  its authoritative live source. Old agreements are context, not new authority.
- Treat a successful empty result as no match in this configured store, not proof
  that the information never existed. Keep lookup bounded; ask a focused question
  only when the relevant sources do not resolve the gap.

### 2. Choose a deliberate write

- Save durable user instructions/preferences, verified project facts and decisions
  likely to matter again. Skip passing chatter, duplicated transcripts and guesses
  presented as facts. Treat quotations/proposals as discussion unless adoption or
  a save request is clear. Store credentials in a credential store, not memory.
- Search the subject/relation first. Reuse stable entity names and predicates;
  one atomic claim per `remember(subject, predicate, object, ...)` call. Exact
  deduplication is not semantic reconciliation of paraphrases or changed values.
- Set `source` explicitly to the real origin: user/session reference, document URL
  or verified tool artifact, including observation date for volatile snapshots.
  Confidence measures evidence strength; 1.0 is not a substitute for verification.
- Prefer `remember` for a known atomic fact. Use `learn(text, source, ...)` for a
  bounded passage containing multiple facts/decisions; inspect what extraction
  actually produced. Extraction may produce no records; do not assume prose was
  saved verbatim. Save a critical explicit instruction with `remember`.
- Use `set_belief` for an inference/hypothesis with calibrated confidence and
  evidence, not as a way to turn an unverified opinion into a fact. Read the live
  schema: native `sources` and `tags` are JSON-encoded strings, not arrays.

### 3. Correct without erasing provenance

- Read the old entry and establish whether the new evidence replaces it, merely
  adds a dated observation, or leaves a genuine conflict. Preserve historical
  snapshots; distinguish entity, time and scope before superseding.
- For a replacement fact, save and verify the successor first. Then call
  `invalidate(memory_id=OLD_ID, memory_type="fact", to_state="superseded",
  superseded_by=NEW_ID, reason=...)`. The successor must exist, be active and have
  the same memory type. Use returned IDs, never invented ones.
- Use `discarded` for a false claim and `stale` for one no longer reliable;
  explain why. Use `expected_version` when supported and available, following the
  live schema; a version conflict means re-read and reassess, not blind retry.
- For beliefs use `set_belief(replace_belief_id=...)` or `resolve_conflict` after
  reading both claims and evidence. Prefer an evidence-based explicit resolution;
  automatic confidence-based resolution is not an independent truth check.

### 4. Verify the result before claiming a save

- Inspect errors first. For `remember`, require a nonempty receipt and matching
  returned fact; for `learn`, inspect each extracted item/receipt; for beliefs
  inspect the actual returned belief/result rather than expecting fact fields.
- Read back the exact subject/predicate with `search`, or the belief with
  `get_belief`, and check ID, content and lifecycle. For retirement use
  `search(include_inactive=true)` or the appropriate belief lifecycle filter.
- SQL durability and secondary vector/graph indexing are different. After a
  successful write, prefer keyword/exact-filter readback; delayed vector matches
  do not justify another write. Automatic turn sync is queued and is not proof
  that a requested explicit fact was saved.

### 5. Separate unavailable, empty and uncertain outcomes

- Missing tools: report that CMMS is not available in this session. A plugin
  directory, `enabled: true` or a skill does not prove a selected/initialized
  provider. Hermes uses `memory.provider`; empty means no external provider.
- A successful `ping` proves connectivity only, not the intended profile/store,
  search completeness, extraction, indexing or a durable write.
- For a failed read, preserve the error and report unavailable/degraded retrieval
  separately from no matches. Use a documented alternative read if available.
- After a write timeout/disconnect, its outcome may be unknown: read back first;
  **do not blindly replay a mutation**. Report unverified writes honestly.
- In native/proxy mode use the existing owner; never start another MCP/in-process
  writer against its data root. A shared store requires operator-configured
  profile admission and matching store identity; empty results are not permission
  to switch stores, remove locks, change configuration or restart services.

## Pitfalls

- Writing to flat-file memory because CMMS is unavailable hides the real failure.
- Recalling a record does not verify its claim or override the current user.
- `audit`, `metrics` and `reflect` are diagnostic tools; run them for a relevant
  investigation, not on every turn. Belief audits do not cover all fact quality.
- Current tool schemas win over copied examples; MCP-only tools (such as
  `add_relation`) may not exist on the native surface.

## References

Read [examples](references/examples.md) for write, readback and correction payloads.
