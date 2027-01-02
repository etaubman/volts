# Unreleased

## Experimental native broker codecs

[Fixed SBE and Protobuf messages](../native-codecs.md) can share an operator-declared topic with JSON clients. Both codecs start disabled. A journaled pilot requires a [new native root and a compatible reader](../native-storage.md). Retain that reader when withdrawing write access. The [qualification record](../native-qualification.md) lists open hardware, endurance and desk checks. No production or throughput claim accompanies this pilot.

## Neutral default names

The broker, application CLI, Python SDK defaults, simulator stream, and console fallbacks now use neutral names.

| Surface | Previous default | New default | Deprecated alias |
| --- | --- | --- | --- |
| Broker topic | `orders` | `events` | `orders` |
| `volts init --template` | `trading` | `starter` | `trading` |
| Starter demo fields | `qty`, `status` on `orders` | `value`, `state` on `events` | Trading template still writes `qty` and `status` on `orders` |

`events` is the default topic because Volts stores the latest document for each key and then streams later changes. The name is independent of any one application domain. `documents` was not used: replication tests already treat `documents` as a separate topic.

### Compatibility for one release

- A broker started with no topic flag serves `events`. Clients that omit the topic use `events`.
- Clients that still name `orders` reach the same default topic. The broker logs one deprecation warning the first time that alias is used.
- Auth grants for either `orders` or `events` authorize the default topic during this release.
- `volts init --template trading` still scaffolds the previous `orders` project and prints a deprecation warning. `volts init` without `--template` uses `starter`.
- Existing SDK examples that publish to `orders` keep working through the alias.

### Migration

1. Point new publishers, subscribers, and admin queries at `events` instead of `orders`.
2. Run `volts init <dir> --template starter` and use `record.json` on topic `events`.
3. Replace `--template trading` with `--template starter` before the alias is removed.
4. Update Python calls that relied on the implicit `orders` topic, or pass `topic="orders"` only while the alias remains.

Engine row fields `orderId`, `filled`, `status`, and `region` are unchanged. Schema fixtures under `examples/generated/orders` and `examples/manifests/orders.yaml` stay as they are because tests compile against them.
