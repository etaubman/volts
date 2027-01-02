"""Independent struct/Decimal check of the generated Java and supplied quote."""
from decimal import Decimal
import json
from pathlib import Path
import struct
import sys

HERE = Path(__file__).resolve().parent
SOURCE = HERE / "provisional"


def check(ok, label):
    if not ok:
        raise ValueError(f"Unexpected AAPL {label}")


def main(generated):
    corpus = json.loads((SOURCE / "vectors.json").read_text())
    original = json.loads((SOURCE / "binding.json").read_text())
    layout = json.loads((HERE / "aapl.layout.json").read_text())
    for name in ("schemaId", "templateId", "blockLength", "byteOrder"):
        check(layout[name] == original[name], name)
    check(layout["layoutVersion"] == original["version"], "layout version")
    for field, old in zip(layout["fields"], original["fields"], strict=True):
        for name in ("name", "id", "offset", "width", "scale"):
            check(field.get(name) == old.get(name), f"{field['name']} {name}")
    check(layout["fields"][3]["excludeSignedMin"] is True, "timestamp domain")
    wire = struct.Struct("<HHHH8sqqq")
    logical = corpus["logical"]
    manual = wire.pack(32, 1, 71, 0, logical["symbol"].encode("ascii"),
                       int(Decimal(logical["bid"]).scaleb(6)),
                       int(Decimal(logical["ask"]).scaleb(6)), int(logical["eventTime"]))
    supplied = (SOURCE / "quote.sbe").read_bytes()
    java = generated.read_bytes()
    check(manual == supplied == java, "Python, fixture and Java encoding")
    block, template, schema, version, symbol, bid, ask, event_time = wire.unpack(java)
    check((block, template, schema, version) == (32, 1, 71, 0), "SBE header")
    check(symbol == b"AAPL\0\0\0\0", "symbol padding")
    decoded = dict(symbol=symbol.rstrip(b"\0").decode("ascii"),
                   bid=str(Decimal(bid).scaleb(-6)), ask=str(Decimal(ask).scaleb(-6)),
                   eventTime=str(event_time))
    check(decoded == logical, "decoded values and price scale")
    for record in corpus["vectors"]:
        frame = bytes.fromhex(record["hex"])
        check(len(frame) == record["bytes"], record["id"])
        if not record["expected"].startswith("accept"):
            continue
        ext_len = struct.unpack_from(">I", frame, 40)[0]
        body = frame[44 + ext_len:]
        check(body == (b"" if record["id"] in ("delete", "remove") else java), record["id"])
        if record["id"] in ("replace", "upsert"):
            path = "publish.bin" if record["id"] == "replace" else "upsert.bin"
            check(frame == (SOURCE / path).read_bytes(), path)
    print("Independent Python AAPL check passed", json.dumps(decoded))


if __name__ == "__main__":
    main(Path(sys.argv[1]))
