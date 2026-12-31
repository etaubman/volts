# P16 subscriber cursors and slow-member isolation

P16 adds subscriber-local cursors against the shared revision ring. Exact live delivery stays on the private path until Track B P09 lands and `--dx-share-plans` can switch authoritative output.

Each cursor keeps its own `sid`, epoch, policy revision, next cut and debt. A lagging member that leaves retention is closed with an explicit recovery fault. Healthy members keep polling. Revoking one formerly equivalent member purges that cursor and leaves the other attached. A plan switch prepares the destination at a common cut, then releases the old reservation before ACK.

## Tests

```bash
cargo test --locked -p volts-broker --lib shared_cursor
```

| Case | Cursor-layer result | Live switchover |
| --- | --- | --- |
| P16-AC1 | PASS. A stalled member hits retention. The healthy reader stays exact. | Waiting on P09 |
| P16-AC2 | PASS. Destination prepare plus detach releases the old reservation. | Waiting on P09 |
| P16-AC3 | PASS. Revoking one member purges it. The other continues. | Waiting on P09 |

`--dx-share-plans` still serves private output. No shared-plan capability is advertised.
