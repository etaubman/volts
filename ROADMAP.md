# Volts roadmap

This file is generated from [website/data/roadmap.json](website/data/roadmap.json). Status values are Planned, In progress, Blocked, Shipped, behind flag, or Default. Measured results stay empty until a sourced number is recorded.

Browse the same roadmap on the [user guide](https://volts.ethantaubman.com/#roadmap).

## Overview

| Name | What it gives you | Track | Phases | Status | PRs |
| --- | --- | --- | --- | --- | --- |
| Multi-topic publish batching | Lets a publisher that declares independent topics stage work by topic while keeping same-topic order. | Desk Performance A | P03–P06 | In progress | [#296](https://github.com/etaubman/volts/pull/296), [#297](https://github.com/etaubman/volts/pull/297), [#298](https://github.com/etaubman/volts/pull/298), [#299](https://github.com/etaubman/volts/pull/299) |
| Event-driven live subscriptions | Wakes exact live queries and changefeeds from a complete commit signal instead of a periodic poll. | Desk Performance B | P07–P09 | Shipped, behind flag | [#284](https://github.com/etaubman/volts/pull/284), [#290](https://github.com/etaubman/volts/pull/290), [#295](https://github.com/etaubman/volts/pull/295) |
| Pre-serialization conflation with viewport batches | Sends opted-in replaceable state as timed viewport batches after conflating typed quote changes. | Desk Performance C | P10–P13 | In progress | [#285](https://github.com/etaubman/volts/pull/285), [#287](https://github.com/etaubman/volts/pull/287), [#289](https://github.com/etaubman/volts/pull/289) |
| Shared live queries | Shares one authorized evaluation and rank plan across matching live queries, with private delivery per subscriber. | Desk Performance D | P14–P16 | In progress | [#286](https://github.com/etaubman/volts/pull/286), [#292](https://github.com/etaubman/volts/pull/292), [#294](https://github.com/etaubman/volts/pull/294) |
| SBE and pluggable codecs | Adds an opt-in native SBE codec and a codec registry. Protobuf is a later adapter under the same registry. | Enhancements 05–15 · E05 | P21–P23, S00–S16 | Planned | — |
| Partitioning and core affinity | Runs bounded owner pools on assigned cores with explicit key partitions. | Enhancements 05–15 · E06 | P24–P26 | Planned | — |
| Shared memory and Aeron IPC | Adds a Linux shared-memory session path and a qualified Aeron IPC comparison. | Enhancements 05–15 · E07 | P27–P29 | Planned | — |
| Columnar state | Keeps an exact-cut column replica beside authoritative rows for eligible scans. | Enhancements 05–15 · E08 | P30–P32 | Planned | — |
| Zero-copy message lifecycle | Shares immutable payload bodies across fan-out and replay after ownership is proved. | Enhancements 05–15 · E09 | P33–P35 | Planned | — |
| Incremental views | Maintains aggregates, joins and windows by delta and publishes revisioned materializations. | Enhancements 05–15 · E10 | P36–P38 | Planned | — |
| Adaptive WAL group commit | Allows bounded early group commit while keeping the existing receipt rules. | Enhancements 05–15 · E11 | P39–P41 | Planned | — |
| SIMD filtering | Runs eligible column filters with guarded vector kernels after scalar masks match. | Enhancements 05–15 · E12 | P42–P44 | Planned | — |
| Native framed TCP | Adds a length-delimited TCP session that reuses the existing semantic decoder. | Enhancements 05–15 · E13 | P45–P47 | Planned | — |
| Adaptive batching and backpressure | Adapts ready-prefix drains and admission from measured pressure, including persistence and desk traffic. | Enhancements 05–15 · E14 | P48–P50 | Planned | — |
| Hardware-aware profiles | Applies a host-specific placement profile from a topology and capability manifest. | Enhancements 05–15 · E15 | P51–P53 | Planned | — |
| VOLTS Connect platform | Provides the shared connector runtime, contracts, recovery store and operator surfaces for adapters. | VOLTS Connect | F00–F13 | In progress | [#279](https://github.com/etaubman/volts/pull/279), [#280](https://github.com/etaubman/volts/pull/280), [#282](https://github.com/etaubman/volts/pull/282), [#283](https://github.com/etaubman/volts/pull/283), [#303](https://github.com/etaubman/volts/pull/303), [#304](https://github.com/etaubman/volts/pull/304), [#305](https://github.com/etaubman/volts/pull/305), [#306](https://github.com/etaubman/volts/pull/306) |
| Apache Kafka · both | Makes a compacted order topic queryable and exports committed changes to a distinct audit topic. | VOLTS Connect A01 | A01A–A01D | Planned | — |
| Aeron and SBE · both | Consumes a dedicated execution copy and publishes VOLTS-derived state on a separate analytics stream. | VOLTS Connect A02 | A02A–A02D | Planned | — |
| Apache Flink · both | Exposes VOLTS to Table/SQL and DataStream jobs. | VOLTS Connect A03 | A03A–A03D | Planned | — |
| PostgreSQL CDC via Debezium · in | Turns relational rows into state with an initial snapshot, streaming changes and reconstruction. | VOLTS Connect A04 | A04A–A04D | Planned | — |
| FIX drop copy · in | Creates a read-only execution and order history feed. | VOLTS Connect A05 | A05A–A05D | Planned | — |
| ClickHouse · out | Exports append-only VOLTS changes for execution analytics and reconstructs current state. | VOLTS Connect A06 | A06A–A06D | Planned | — |
| Redis and Redis Streams · both | Bridges recoverable Redis streams in both directions and can maintain a hash projection. | VOLTS Connect A07 | A07A–A07D | Planned | — |
| NATS and JetStream · both | Bridges durable JetStream routes and optional best-effort Core NATS telemetry. | VOLTS Connect A08 | A08A–A08D | Planned | — |
| Apache Arrow Flight · both | Exposes authorized bounded snapshots as DoGet and ingests columnar DoPut batches. | VOLTS Connect A09 | A09A–A09D | Planned | — |
| Parquet and Amazon S3 · both | Publishes immutable change files and snapshots, then restores or backfills from a committed manifest. | VOLTS Connect A10 | A10A–A10D | Planned | — |
| REST and webhooks · both | Receives authenticated webhooks, polls cursor-based APIs and posts outbound notifications. | VOLTS Connect A11 | A11A–A11D | Planned | — |
| MQTT · both | Ingests device telemetry and publishes state back to distinct topics. | VOLTS Connect A12 | A12A–A12D | Planned | — |
| RabbitMQ and AMQP · both | Consumes durable queues and publishes routed events with confirms. | VOLTS Connect A13 | A13A–A13D | Planned | — |
| kdb+ and q IPC · both | Consumes tickerplant updates and exports typed batches to a restricted q service. | VOLTS Connect A14 | A14A–A14D | Planned | — |
| AWS Kinesis Data Streams · both | Moves events between Kinesis shards and VOLTS while preserving declared ordering. | VOLTS Connect A15 | A15A–A15D | Planned | — |
| Azure Event Hubs · both | Offers Event Hubs ingestion and export with managed identity and durable checkpoints. | VOLTS Connect A16 | A16A–A16D | Planned | — |
| Snowflake · out | Loads committed Parquet manifests into an analytical event table with replayable backfill. | VOLTS Connect A17 | A17A–A17D | Planned | — |
| QuestDB · out | Exports timestamped quote and execution events with deterministic replay identity. | VOLTS Connect A18 | A18A–A18D | Planned | — |
| Solace PubSub+ · both | Bridges guaranteed queues and persistent topic publishers with explicit settlement. | VOLTS Connect A19 | A19A–A19D | Planned | — |
| IBM MQ · both | Bridges persistent enterprise queue messages using local MQ units of work. | VOLTS Connect A20 | A20A–A20D | Planned | — |

## Test coverage

Working copy of the review backlog at bed55bb. Each of the 200 cases is mapped to existing tests. Status is existing, partial, new or blocked.

Source: [testing/review-backlog.csv](testing/review-backlog.csv) at revision `bed55bb3c028b20a024fb8aff80fe85509439343`.

| Group | Cases | Existing | Partial | New | Blocked |
| --- | ---: | ---: | ---: | ---: | ---: |
| All cases | 200 | 9 | 128 | 38 | 25 |
| PR checks | 98 | 8 | 68 | 22 | 0 |
| Nightly checks | 78 | 1 | 60 | 16 | 1 |
| Release checks | 24 | 0 | 0 | 0 | 24 |

## Execution order

- Desk Performance P00–P02 run first. Tracks A–D then run in parallel.
- VOLTS Connect platform, Kafka and HTTP run in parallel with Desk Performance.
- Enhancements 05–15 start at P19 after Desk Performance.
- SBE S00–S16 sit behind the codec_registry capability.
- The Aeron and SBE adapter waits on F10 and on the SBE S-phases.

## Related reading

- [Changelog](https://volts.ethantaubman.com/#changelog)
- [Performance](https://volts.ethantaubman.com/#performance)
- [Requirements](docs/REQUIREMENTS.md)
