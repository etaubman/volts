# Volts for Python

Python 3.11+ and `websockets` are sufficient for a live session. From the repository root, install in a virtual environment with `python -m pip install ./clients/python`. Run the [orders example](../../examples/python/orders.py) with a temporary local broker and a dedicated virtual environment using

```sh
./examples/run python
```

Use `async with VoltsSession(url) as session` for one connection. Alternatively, await `session.open()` to inspect the WELCOME frame and await `session.close()` in a finally block. Supply `token=` for an authenticated broker over `wss://`.

- `await session.publish(key, data, topic="orders")` returns the matching ACK. Check its level and offset. Pass a unique `rid=` to choose a request ID.
- `await session.subscribe_sow("book", topic="orders", where="/region = 'EMEA'")` returns a list of snapshot rows once that subscription finishes its snapshot. Each row has a key, version and data. The list is held in memory. To stop the subscription, use `await session.unsubscribe("book")` for the ACK. The END frame arrives on the live stream.
- Use a single consumer of `await session.receive()` or `await session.on_data(handler)` for live frames. Check `sid` and `op` before applying a change. A delivery can arrive before its ACK. The reader queues up to 1,024 unsolicited frames, then disconnects with `BufferError`.
- Requests time out after 10 seconds by default. Set `timeout=` on construction to change this. Wrap a live receive in `asyncio.timeout(...)` for an idle deadline. A timeout leaves a write's outcome uncertain.
- Inspect `VoltsError.frame` for broker refusals. On a gap, timeout, overflow or lost connection, create a fresh session and take another snapshot before relying on the view. The client does not retry writes.

With the package installed, run the loopback tests using `python -m unittest discover -s clients/python -p 'test_session.py'`. The separate `test_conformance.py` harness also needs the Rust native library.

## Measure test coverage

Run these commands from the repository root in your virtual environment. The tests use loopback WebSocket peers with controlled replies and disconnects.

```sh
cd clients/python
python -m pip install . 'coverage>=7,<8'
python -m coverage run --branch --source=volts_client -m unittest discover -p 'test_session.py'
python -m coverage report -m
```
