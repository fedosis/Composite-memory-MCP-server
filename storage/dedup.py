"""Normalized decision dedup keys — shared by the write path, read path, and DB.

Why a normalized key (W1)
-------------------------
The exact ``(context, choice)`` match is too brittle for the observed
production recurrence: the regex extractor captures a *growing parenthetical*
into ``choice`` (e.g. the travel-agent decision re-ingested with choice
lengths 1381/1393/3610/6401 chars), so exact equality never fires and the
context block floods with near-duplicates of the same decision. The dedup key
collapses whitespace and truncates to a stable prefix so variants of the same
decision collapse, while genuinely different decisions (different prefixes)
are never merged.

Why a 200-char prefix
---------------------
The live travel-agent variants share their first 200 collapsed characters and
differ only in the tail (the growing parenthetical list), so a 200-char prefix
absorbs the observed drift. 200 chars is also long enough that two genuinely
distinct decisions essentially never share their first ~200 collapsed
characters, making false merges vanishingly unlikely. This is a conservative
default: truncation only merges rows whose first 200 collapsed chars are
byte-identical. Note the flip side: choices SHORTER than 200 chars keep
exact-match semantics (a 40-char choice and a 300-char choice whose text
starts identically do NOT collapse) — that is intentional, since collapsing
short choices that merely start alike risks merging genuinely different
decisions (e.g. "use Caddy" vs "use Caddy and Nginx").

Consistency contract
--------------------
The DB-level uniqueness guard is a *partial unique index* on
``(context, dedup_key)`` restricted to ACTIVE lifecycle states (see
``storage.models.decision.DecisionORM`` and the
``add_decision_unique_constraint`` migration). ``find_existing()`` and the
read-path dedup in ``get_context.py`` must use the SAME key
(``decision_dedup_key``) so the write-path check, the read-path collapse, and
the DB constraint all agree. The index is partial so a rejected/archived row
does NOT block re-ingestion of the same key (W3).
"""

#: Stable prefix length (in chars) used for the normalized choice key.
DECISION_DEDUP_PREFIX_LEN = 200

#: Lifecycle states that participate in dedup / uniqueness (W3).
ACTIVE_LIFECYCLE_STATES = ("candidate", "validated", "active")


def normalize_spo_component(value: object) -> str:
    """Strip outer and collapse internal whitespace; preserve case."""
    if value is None:
        return ""
    return " ".join(str(value).split())


def fact_boolean_value(value: object) -> bool | None:
    """Return True/False only for strict textual booleans; otherwise None."""
    text = "" if value is None else str(value).strip().casefold()
    if text == "true":
        return True
    if text == "false":
        return False
    return None


def fact_dedup_key(subject: object, predicate: object, object: object) -> str:
    """Canonical fact key; unit separator avoids component ambiguity."""
    return "\x1f".join(
        normalize_spo_component(part) for part in (subject, predicate, object)
    )


def canonical_context(context: object) -> str:
    """Return the canonical (outer-stripped) decision context.

    Contract (DB-4): the canonical context is ``str.strip()`` — Python
    Unicode-whitespace semantics. SQLite's ``trim()`` only removes ASCII
    spaces, so it is NOT equivalent for tabs/newlines/Unicode whitespace and
    must never be used where this canonical value is required. Data
    migrations must repeat this exact contract (see the
    canonical_decision_context migration).

    This is applied at every persistence/query seam: ORM write
    (``DecisionORM.from_pydantic``), ``DecisionRepository.update`` /
    ``search``, ``decision_dedup_key``, and the backfill migration — so the
    stored ``context`` column, the partial unique index on
    ``(context, dedup_key)``, write-path dedup, read-path collapse and search
    all agree.
    """
    return str(context or "").strip()


def normalize_choice(choice: object, prefix_len: int = DECISION_DEDUP_PREFIX_LEN) -> str:
    """Collapse whitespace and truncate ``choice`` to a stable prefix.

    ``None`` (emitted by some LLM extractors) is coerced to ``""`` so the
    dedup key construction never crashes on an explicit ``None`` value.
    """
    if choice is None:
        return ""
    return normalize_spo_component(choice)[:prefix_len]


def decision_dedup_key(context: object, choice: object) -> tuple[str, str]:
    """Return the normalized dedup key ``(canonical_context, choice_normalized)``.

    This is the single source of truth used by:
    - ``DecisionRepository.find_existing`` (write-path dedup)
    - ``get_context`` read-path dedup
    - the ``dedup_key`` column + partial unique index in ``DecisionORM``

    Since DB-4 the context part is the SAME canonical value that is stored in
    the ``context`` column (see ``canonical_context``), so padded/Unicode-
    whitespace variants never split a logical key.
    """
    return (canonical_context(context), normalize_choice(choice))
