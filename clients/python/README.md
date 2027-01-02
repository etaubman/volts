# Volts for Python

## Five-minute quickstart

From the repository root, use a disposable local broker at the URL below. With the broker binary built, start it in another terminal with `target/debug/volts-broker`.

```sh
python3 -m pip install -r clients/python/requirements.txt
python3 clients/python/quickstart.py ws://127.0.0.1:9000/v1/ws
```

The example prints the applied offset and the next change. Use one consumer for send_frame replies and deliveries. Inspect VoltsError.frame for broker refusals. After a disconnect, open a fresh session and subscribe from the last processed bookmark. Never resend an uncertain write automatically. See the [live matrix](../../docs/SDK_CONFORMANCE.md).


Use one async session to publish an order, read its current state and follow live changes. The [order example](../../examples/python/orders.py) checks that the snapshot contains the original order and the next delivery has a fill of `25` at the acknowledged offset.

Run from the repository root with Python 3.11+, venv, pip and the [local broker build tools](../../examples/README.md).

```sh
./examples/run python
```

The launcher creates `target/examples/python`, installs the SDK there and starts a temporary broker. To write to a [development broker you started](../../examples/README.md#use-a-broker-you-started), run `VOLTS_WS_URL=ws://127.0.0.1:9000/v1/ws ./examples/python/run.sh`.

[Explore the Python examples](../../examples/README.md#python) to update a quote, select working orders, observe a filter exit or stop one subscription while another keeps receiving updates.

## Install in an application

From the repository root, activate your application's virtual environment and run `python -m pip install ./clients/python`. The [package](pyproject.toml) pulls in `websockets`. With a local development broker on port 9000, run this script to take a filtered snapshot.

```python
import asyncio
from uuid import uuid4
from volts_client import VoltsSession

async def main():
    key = f"PY-{uuid4()}"
    async with VoltsSession("ws://127.0.0.1:9000/v1/ws") as session:
        ack = await session.publish(key, {"region": "EMEA", "status": "WORKING"})
        rows = await session.subscribe_sow("book", where=f"/key = '{key}'")
        print(rows[0]["key"], rows[0]["version"], ack["offset"])
        await session.unsubscribe("book")

asyncio.run(main())
```

The two numbers should match. Both calls default to the `events` topic. Set `topic=` on both to use a different one. The previous default `orders` remains a deprecated alias on the broker for one release. Pass `token=` to `VoltsSession` over `wss://` for a protected listener. To inspect the opening `WELCOME`, use `await session.open()` and `await session.close()` in `finally`.

## Keep the subscription live

- `subscribe_sow` collects all matching rows in memory and returns at `SNAPSHOT_END`. A successful empty snapshot returns `[]`. Leave the subscription open to receive changes.
- Keep one consumer of `await session.receive()` or `await session.on_data(handler)`. Route events by `sid` and `op`. Apply `UPSERT` by key and remove a key from your local view on `REMOVE`. After `unsubscribe(sid)` returns its `ACK`, the consumer can still encounter the `END` frame.
- `publish` waits for its matching `ACK` even if a delivery arrives first. Check `achieved` for [durability](../../docs/RECEIPT_LEVELS.md). Request IDs are generated automatically. A custom `rid=` must be nonempty and unique among pending requests.

## Recover a desk after a disconnect

Run one task per distinct subscription ID with `asyncio.gather`. The session routes interleaved snapshots and writes through one reader. Keep one consumer for subsequent live events. After socket loss, open a fresh session, stage both snapshots and publish the pair together. The replacement owns its own queues and capability registry.

```py
import asyncio
from decimal import Decimal
from volts_client import fixed_decimal

price = fixed_decimal(Decimal("9007199254740993.00"), 18, 2)
fresh = await session.reconnect()
try:
    east, west = await asyncio.gather(
        fresh.subscribe_sow("east", where="/desk = 'east'"),
        fresh.subscribe_sow("west", where="/desk = 'west'"),
    )
finally:
    await fresh.close()
```

Use the returned price string for a decimal-string field. A different scale, negative zero, overflow or a float raises ValueError before writing. For a large result use subscribe_sow_sink and keep the staged pages private until the final count arrives.

## Handle failures

Requests default to a 10-second timeout. Override it with `timeout=` on construction. Bound a live receive loop separately with `asyncio.timeout(...)`. The SDK never retries writes automatically. A timed-out write may have committed. Reconcile it before retrying.

Inspect `VoltsError.frame` for broker refusals. Deadline overruns raise `VoltsTimeoutError` (`code` `TIMEOUT`) with `op`, `rid`, `sid`, `stage`, and the monotonic `deadline` that expired; unrelated live traffic does not extend that budget. Socket loss while requests or snapshots are pending raises `VoltsDisconnectError` (`code` `DISCONNECTED`) with the same routing fields plus `rows_received` when a snapshot was partial. If the reader queues 1,024 unsolicited frames and another arrives, it closes the connection with `BufferError`. On overflow, a delivery gap, a lost connection or an incomplete snapshot, create a fresh session and take another snapshot before trusting the view.

See the [client capability matrix](../../docs/CLIENT_CAPABILITY_MATRIX.md) for how the Python session compares to Rust, TypeScript, and the native bindings.

## Measure test coverage

After installation, run `python -m unittest discover -s clients/python -p 'test_session.py'`. For statement and branch coverage, start from the repository root in your virtual environment.

```sh
cd clients/python
python -m pip install . 'coverage>=7,<8'
python -m coverage run --branch --source=volts_client -m unittest discover -p 'test_session.py'
python -m coverage report -m
```

The loopback tests drive controlled replies, timeouts and disconnects. The [native test suite](../c/README.md#native-test-suite) also checks the Python bindings against the binary fixture.
