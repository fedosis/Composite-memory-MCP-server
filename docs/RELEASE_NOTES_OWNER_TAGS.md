# Release Notes — Owner Tags Series

This series adds authorship/ownership, canonical tags, pending owner conflicts,
owner-aware gateway access, and local administrative controls. Migration head is
`0014`; the revision chain continues `0007` → `0008_owner_identity` →
`0009_owner_fact_dedup` → `0010_owner_decision_dedup` → `0011_canonical_tags` →
`0012_pending_conflicts` → `0013_fact_decision_tags` → `0014_admin_audit`.

## Features delivered

### Ownership and owner-partitioned dedup
- Facts, decisions, and beliefs carry immutable creator/creator_kind metadata and
  a mutable owner. Existing rows are not retroactively attributed: migration
  `0008` marks pre-existing `owner IS NULL` rows as `legacy_label` (legacy
  common), while new unidentified writes remain `unclassified`.
- Direct stdio clients use `direct:<client_id>` from `memory-server serve
  --client-id`; authenticated HTTP gateway requests use `gateway:<profile_id>`
  minted inside an admitted lease.
- Dedup is owner-partitioned: migration `0009` replaces global fact uniqueness
  with separate common (`owner IS NULL`) and per-owner active unique indexes;
  migration `0010` applies the same owner-partitioned active uniqueness to
  decisions (beliefs dedup in their own partition without a new migration).
  Repeated writes reinforce only the same owner partition and never rewrite a
  common or foreign-owner row.

### Reads and `all_owners`
- Default identified reads return the caller's own rows plus legacy-common rows,
  with filters applied in SQL before ranking/limit. An explicit `all_owners`
  flag is available on `search`, `get_context`, `get_belief`,
  `semantic_search`, `graph_search`, and `route`; it takes effect only for identified callers (inert otherwise) and
  stays inside the admitted store.
- Read results expose owner/creator metadata where the surface supports it.
  Owner labels are grouping/visibility scope, not an access-control boundary.

### Canonical tags
- Global registry tables `tags` and `tag_aliases` with normalized unique names;
  no punctuation folding, no silent merging, explicit creation only. A new MCP
  `tag` tool supports `resolve`, `create`, `rename`, and `add_alias`.
- Migration `0011` adds canonical belief tags and backfills every distinct
  legacy belief tag spelling as its own registry tag/membership without merging
  or rewriting `beliefs.tags`. Migration `0013` adds `fact_tags` and
  `decision_tags` over the same registry.
- `remember`, `learn`, `set_belief`, `search`, and `get_context` accept tag
  inputs. Multiple tags are ANDed in SQL before limit/ranking; direct writes
  reject unknown/ambiguous tags, while `learn` drops unresolved tags with
  warnings. Canonical membership is authoritative; `beliefs.tags` remains a
  legacy/display mirror and renames change display without rewriting rows.

### Pending conflicts
- Migration `0012` adds `pending_conflicts`. Active fact rows in different
  partitions (legacy common vs one profile owner) with the same normalized
  `(subject, predicate)` and opposite boolean objects create a pending conflict
  in the same SQL transaction as the conflicting write; the write still
  succeeds and the common row is never modified.
- Pending rows are unique per `(kind, common_record_id, profile_record_id,
  rule)` for their lifetime and have `open`/`resolved` states. A new MCP
  `conflicts` tool lists conflicts for the caller's profile partition and marks
  one resolved without modifying memory rows.

### HTTP gateway
- Gateway writes stamp `owner=gateway:<profile_id>` and `creator_kind=
  'known_identity'`. Gateway reads are scoped to own plus legacy-common rows
  before limit/rank/budget/keyset; skills are hidden from scoped reads.
- Gateway lifecycle mutations and relation create/delete are own-only: legacy
  common and other-owner rows are read-only for gateway mutations (`E_NOT_FOUND`).
- Gateway diagnostics operations `audit`, `indexes.status`, `outbox.list`,
  `overview`, and `reflect` fail closed with HTTP 503 `E_CAPABILITY_UNAVAILABLE`.

### Admin CLI and audit
- Migration `0014` adds append-only `admin_audit` with `BEFORE UPDATE` and
  `BEFORE DELETE` triggers.
- Local-only CLI commands: `memory-server admin owner-transfer`,
  `conflicts-list` (all owners, status filter), and `conflicts-resolve`.
  They require an exact `0014` schema, explicit `--actor`/`--reason`, and
  `--dry-run` or confirmation; transfer confirmation also requires
  `--acknowledge-projection-rebuild`. Confirmed writes take the exclusive local
  storage lock and are audited in the same SQLite transaction.
- `owner-transfer` accepts concrete non-NULL `known_identity` owner tokens only
  (`direct:...` or `gateway:...`), never common/ownerless rows, batches up to
  100 items atomically with expected-owner/version CAS, rejects target
  collisions, and refuses records referenced by an open pending conflict until
  resolved via `conflicts-resolve`. Skills are excluded.

## Behavior changes and operational notes

- `reflect` topic/tag filtering now matches exact tag membership instead of
  substring matching.
- A canonical tag query does not match a raw legacy alias string stored in the
  `beliefs.tags` mirror. The alias resolves to the canonical tag; raw mirror
  matching is only a fallback for beliefs with no canonical membership row.
- Pending conflicts are detected only on fact writes after migration `0012`;
  there is no backfill for pre-existing rows. Migration creates an empty table.
- Identified callers of `semantic_search`, `graph_search`, and `route` fail
  closed with `E_PROJECTION_UNAVAILABLE` until projections contain owner
  metadata: LanceDB schema v2 with an `owner` column, Qdrant payload `owner`
  field plus capability marker/index, and graph nodes/edges with an `owners`
  attribute. `all_owners` and unidentified callers keep legacy unscoped
  behavior. `get_context` drops an unavailable owner-scoped secondary lane and
  degrades to the owner-scoped SQL lanes (same behavior as a missing
  projection); only the dedicated tools fail explicitly.
- `get_context` with a tag filter uses the SQL lanes only (facts and decisions);
  semantic/graph secondary lanes are not consulted for tagged requests.
- Gateway diagnostics routes listed above return 503 `E_CAPABILITY_UNAVAILABLE`
  after authentication/permission checks and request validation; no unscoped
  diagnostics data is returned.
- Gateway mutations are own-only; legacy-common rows remain readable where
  visible but read-only for gateway mutations. Skills have no owner columns and
  are hidden by scoped reads.
- The native Hermes provider and plugin remain unidentified by decision: no
  caller ID, owner, `all_owners`, or canonical tag parameters were added there.
  Direct MCP and gateway surfaces carry the owner-tags features.
- Admin owner transfer changes only the owner column. It does not refresh
  vector or graph projections; projections must be rebuilt after transfer with
  a stopped runtime (`projection_rebuild_required` is always reported).
- Admin audit triggers block ordinary `UPDATE`/`DELETE`, but `INSERT OR REPLACE`
  with an existing primary key bypasses the DELETE trigger while SQLite
  `recursive_triggers` is off. This, direct database/file edits, and trigger
  drops are documented residuals: the audit is deterrence, not cryptographic
  tamper evidence, and the admin CLI is not user-level access control.

## Migration upgrade and downgrade cautions

- Use the official `alembic.ini` entrypoint and back up the SQLite database;
  never `stamp head` to bypass schema work. Upgrades are idempotent on exact
  existing shapes and fail closed on partial/malformed shapes.
- `0008` adds owner/creator_kind and marks pre-existing rows `legacy_label`;
  downgrade refuses if identified owner writes exist rather than losing them.
- `0009`/`0010` replace global active uniqueness with owner-partitioned
  uniqueness; downgrade only succeeds when old global uniqueness can be
  restored without loss and otherwise fails atomically without deleting rows.
- `0011` adds `tags`, `tag_aliases`, and `belief_tags` and backfills legacy
  belief tag strings. Downgrade drops `belief_tags`, `tag_aliases`, and `tags`;
  tag IDs created after `0011` are lost and a re-upgrade recreates deterministic
  IDs for legacy names. `beliefs.tags` rows are preserved.
- `0012` adds `pending_conflicts`; downgrade drops it, discarding pending
  conflict state. `0013` adds `fact_tags` and `decision_tags`; downgrade drops
  those two tables. `0014` adds `admin_audit` and triggers; downgrade drops them
  only when the table is empty and refuses if any audit rows exist.
- `INSERT OR REPLACE` and other same-UID direct SQLite access can bypass audit
  triggers; restrict store access to trusted operators and retain backups.
