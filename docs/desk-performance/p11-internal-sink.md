# P11 internal latest-state sink

P11 conflates typed quote changes at a complete cut. This revision adds the private sink, fence classifier, deadline and encoder. It does not attach the sink to live DX streams.

Live attachment waits on Track B P09. Until that lands, `--dx-view-batches` still emits no `QUERY_DIFF_BATCH` frames.

## Sink

`crates/volts-broker/src/view_batch.rs` keeps processed, emitted and pending cuts, a versioned delivered window and a bounded dirty set. Quote replacements stay dirty until the fixed deadline. A later tick cannot slide that deadline. Deletes, filter exits and critical statuses flush the pending prefix, emit the fence, and drop superseded versions.

The sink counts observations, projections, fences and dirty overflows. Rank changes rebuild the authorized window from the complete cut, including a previously invisible row that crosses the rank boundary.

## Encoder

The same module encodes a flushed diff as one or more `QUERY_DIFF_BATCH` frames with consecutive `dseq` values, whole-row chunks and an authoritative final count. Live delivery stays off.

## Tests

```bash
cargo test --locked -p volts-broker --lib view_batch
```

P11-AC1, P11-AC2 and P11-AC3 run against the internal sink. Wire delivery and paired C benchmarks wait on P09 and the later P12 sender.
