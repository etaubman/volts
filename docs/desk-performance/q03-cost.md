# Q03-06 publisher cost attribution

The original Desk driver multiplexes both publishers on one event loop. This
diagnostic runs one process per active lane. All 100 reader sockets authenticate
before a common monotonic start. The publisher-only control keeps the sockets
idle. The three subscribed points run fills, quotes and both against the same
seeded books. Readers stay on their initial view to isolate subscription cost.

The scheduled Linux check uses Python 3.12 and websockets 16.0. Run
`python -B scripts/desk_cost.py target/debug/volts-broker` after building the
broker. The workflow saves the command, host, Git revision, broker digest and
four JSON records in the desk-cost artifact. Errors, missing receipts, wrong
offsets and unreconciled books fail the check. The scheduled 2 s sample at
400 fills/s and 1,000 quotes/s checks the instrumentation. It cannot establish
capacity or exercise the entire credit window.

For Q03-B2 on an isolated Linux host with those dependencies and enough file
descriptors for 500 users, run

```bash
cargo build --locked --release -p volts-broker --bin volts-broker && python -B scripts/desk_cost.py target/release/volts-broker --matrix > desk-cost.jsonl
```

This requests three 30 s rounds of all four points at 100 and 500 users with
20,000 fills/s and 50,000 quotes/s. Preserve every record. Compare like points
in paired runs using the same CPU allocation and build flags, starting with
A/A and alternating A/B. No host results are included here.

Read `firstAtMessage` in each lane as zero-based message indices. A late batch
means a whole batch is overdue. Check the independent 10 ms loop timer for
scheduler stalls and the publisher CPU time for driver saturation. If the
credit window fills first, compare ACK latency and total blocked time against
the idle control. Compare broker CPU nanoseconds per receipt across points
to estimate service demand including delivery and background work. Linux
process accounting is tick-quantized and cannot isolate wall time inside a
specific request. Concurrent pressure or ambiguous attribution warrants a
profile before drawing conclusions. All points leave capacity unrated.
