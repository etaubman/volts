# ADR 0008: Latest-state view batch protocol

**Status:** Accepted. P11 activates the live sender for opted-in latest-state queries.  
**Date:** 2026-12-31

## Context

P01 froze opt-in switches and kept exact query delivery. Track C needs a versioned latest-state contract before any conflated frame is emitted. Existing live queries already stage snapshot and diff groups. Changefeeds and protected events stay exact.

## Decision

- Capability name: `dx_view_batch_v1`. It requires `dx_extensions_v1` and `dx_live_query_v1`.
- Advertise the capability only after the broker emits `QUERY_DIFF_BATCH`, the TypeScript reducer accepts it, and a real client agrees. P11 does that for opted-in latest-state queries. Exact subscriptions stay unchanged.
- An echoed HELLO name is not proof. Clients accept optimized frames only after a positive `WELCOME.extensions.dx_view_batch_v1.version` of 1.
- Per-request activation uses `SUBSCRIBE_QUERY` with `delivery: "latest"`, `scope: "replaceable_state"` and `periodMs` in `{50, 100, 250, 500}`. Default period is 250 ms.
- Eligibility is a positive server list of replaceable topics. Topic names are not inferred from spelling. The default list is empty.
- `SUBSCRIBE_CHANGES`, aggregates, joins, windows, transactions as streams and unapproved topics refuse latest-state fields. Exact delivery is unchanged.
- Snapshot stays on `ACCEPTED` and `SNAPSHOT_BEGIN` / `ROWS` / `SNAPSHOT_END`. Edits keep legacy ACK and `QUERY_DIFF_*` framing. `QUERY_DIFF_BATCH` is reserved for same-revision periodic updates.
- Group identity is the first `dseq` of the group. Parts are consecutive, at most 16, whole rows only, at most 256 changed keys and 4 MiB. Clients stage privately and publish only after the last part validates. A gap, mixed generation, conflicting count or duplicate touched key marks the last complete window stale and does not advance the checkpoint.
- Quote replacements are replaceable state. Deletes, filter exits, window exits, fills and both cancellation spellings (`CANCELED`, `CANCELLED`) are fences.
- Unnegotiated latest-state fields return `UNSUPPORTED_CAPABILITY`. Negotiated but inactive, unapproved or ineligible requests return `UNSUPPORTED`. There is no silent fallback to a different delivery mode.

## Consequences

Default JSON and existing DX clients keep the previous snapshot and exact diff path. Fixture consumers in TypeScript and Python validate good and broken groups before a sender exists.

## Rollback

Leave `--dx-view-batches` off. Omit `delivery: "latest"`. Exact live queries continue unchanged.
