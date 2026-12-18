# CMMS payload examples

These are illustrative payloads, **not real user facts or executed results**.
Use the actual session's tool name (possibly MCP-prefixed) and schema. Replace
all illustrative names, dates, source references and ID placeholders before use.

## Atomic user preference

Search first; write only when this is new durable user guidance:

```json
{"tool":"search","arguments":{"subject":"user:example","predicate":"response_language","limit":10}}
```

```json
{"tool":"remember","arguments":{"subject":"user:example","predicate":"response_language","object":"Russian","confidence":1.0,"source":"user:example/session:example/message:example"}}
```

Inspect `receipt.id` and the matching `fact`, then repeat the exact-filter search
and match the returned fact ID/content. A `candidate` verification status is not
independent validation. Do not copy illustrative source strings into real writes.

## Multi-claim passage

```json
{"tool":"learn","arguments":{"text":"Example project decided to use PostgreSQL because transactional writes are required.","source":"document:example/decision:example","extract_beliefs":false}}
```

Inspect the returned `facts`, `decisions`, `skills` and `receipts`; empty arrays
mean no extracted records of that type. Extracted skills are not installed agent
skills. This call does not promise to preserve the entire passage verbatim.

## Uncertain inference (native surface)

```json
{"tool":"set_belief","arguments":{"proposition":"Example service slowness may be caused by database contention.","confidence":0.6,"sources":"[{\"source_type\": \"fact\", \"source_id\": \"REAL_SUPPORTING_FACT_ID\", \"weight\": 0.6}]","tags":"[\"example-service\", \"hypothesis\"]","source":"investigation:example"}}
```

Here `sources` and `tags` are JSON strings as required by the native schema.
Replace `REAL_SUPPORTING_FACT_ID` with an existing evidence record and justify
its weight. Inspect the returned belief, then read it back:

```json
{"tool":"get_belief","arguments":{"proposition":"Example service slowness","limit":10}}
```

## Supersede a wrong current-state fact

Confirm the replacement against the live authoritative source, then save it:

```json
{"tool":"remember","arguments":{"subject":"service:example","predicate":"current_endpoint","object":"https://new.example.invalid (observed 2026-01-15)","confidence":1.0,"source":"verified-config:example/observed:2026-01-15"}}
```

Read back and verify the new fact. Substitute its actual ID and the old fact's
actual ID in this payload. Do not retire a still-valid historical observation.

```json
{"tool":"invalidate","arguments":{"memory_id":"REAL_OLD_FACT_ID","memory_type":"fact","to_state":"superseded","superseded_by":"REAL_NEW_FACT_ID","reason":"Verified configuration now uses the replacement endpoint."}}
```

Verify the old ID's lifecycle/successor and the new active record:

```json
{"tool":"search","arguments":{"subject":"service:example","predicate":"current_endpoint","include_inactive":true,"limit":20}}
```

If the tool reports a version conflict or times out, re-read before attempting
another mutation. Lack of a response is not proof of rollback.
