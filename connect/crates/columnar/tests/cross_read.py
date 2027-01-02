"""Independent client for the deterministic million-row transfer."""
import hashlib
import json
import pathlib
import sys

import pyarrow as pa
import pyarrow.parquet as pq


def expected(i):
    deleted = i % 17 == 0
    if deleted or i % 13 == 0:
        quantity = None
    elif i % 2:
        quantity = (1 << 63) - 1 - i
    else:
        quantity = i - (1 << 63)
    return (
        (1 << 64) - 1 - i,
        "hot" if i % 10 else f"order-{i}",
        quantity,
        deleted,
        f"東京-{i // 3000}",
    )


def verify(root, count):
    data = json.loads((root / "manifest.json").read_text())
    assert data["version"] == 1
    assert data["cut"] == {"generation": "fixture-v1", "offset": count}
    assert data["rows"] == count
    pos = 0
    previous = None
    replaced = False
    for index, part in enumerate(data["segments"]):
        assert part["first"] == pos
        ipc = root / f"{index}.arrow"
        parquet = root / f"{index}.parquet"
        for path, key in [(ipc, "ipc"), (parquet, "parquet")]:
            assert hashlib.sha256(path.read_bytes()).hexdigest() == part[key]
        with pa.memory_map(str(ipc), "r") as source:
            batch = pa.ipc.open_file(source).get_batch(0)
            names = batch.column("desk").dictionary.to_pylist()
            replaced |= previous is not None and previous != names
            previous = names
            reader = pq.ParquetFile(parquet)
            assert part["groups"] == [
                reader.metadata.row_group(i).num_rows
                for i in range(reader.num_row_groups)
            ]
            table = reader.read()
            assert reader.read(columns=["order_key", "quantity"]).equals(
                table.select(["order_key", "quantity"])
            )
            for obj in [batch, table]:
                meta = obj.schema.metadata
                assert meta[b"connect.cut"] == str(count).encode()
                assert meta[b"connect.first"] == str(pos).encode()
                assert meta[b"connect.generation"] == b"fixture-v1"
                assert meta[b"connect.version"] == b"1"
                assert obj.num_rows == part["rows"]
                assert obj.schema.names == ["id", "order_key", "quantity", "delete", "desk"]
                columns = [c.to_pylist() for c in obj.columns]
                for i, values in enumerate(zip(*columns, strict=True), pos):
                    if values != expected(i):
                        raise ValueError(f"first incorrect ordinal {i}")
        pos += part["rows"]
    assert pos == count
    assert replaced or not count
    print(json.dumps({"rows": count, "segments": len(data["segments"]), "formats": ["IPC", "Parquet"], "verdict": "pass"}))


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("assertions required")
    for n in [0, 1_000_000]:
        verify(pathlib.Path(sys.argv[1]) / str(n), n)
