"""P06-A04 on two fresh stores with independent SBE and Protobuf primary layouts."""
import hashlib
import http.client
import json
from pathlib import Path
import struct
import subprocess
import sys
import tempfile

from native_recovery import (LAYOUT, MANIFEST, OPEN, PROTO, broker, check, check_first_image,
                             json_snapshot, peer, publish, receive, request)


def stats(port, label):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        conn.request("GET", "/admin/v1/stats?topic=quotes")
        response = conn.getresponse()
        check(response.status == 200, response.status)
        report = json.load(response)["topics"][0]
    finally:
        conn.close()
    keys = ("codec", "committedOffset", "sbeInputs", "protobufInputs", "sbeOutputs", "protobufOutputs",
            "binaryIngressConversions", "binaryEgressConversions", "receiptControls", "liveRows",
            "jsonInputs", "jsonConversions")
    counters = {k: report[k] for k in keys}
    print(label, json.dumps(counters, sort_keys=True))
    return counters


def trial(bins, folder, codec, other):
    raw = {"sbe": OPEN, "protobuf": PROTO}
    descriptor = json.loads(LAYOUT.read_bytes())
    descriptor["codecs"] = [codec, other]
    layout = folder / (codec + ".layout.json")
    layout.write_text(json.dumps(descriptor))
    fp = json.loads(subprocess.check_output([bins / "volts-layout", MANIFEST, layout]))["fingerprint"]
    root = folder / codec
    with broker(bins / "volts-broker", folder, codec, root, layout=layout, create=True) as (url, _, admin):
        initial = stats(admin, "initial")
        check(initial["codec"] == codec and all(v == 0 for k, v in initial.items() if k != "codec"), initial)
        with peer(url, fp, codec, access="subscribe") as (reader, handle):
            request(reader, "ACCEPTED", op="SUBSCRIBE", rid="sub", sid="stream", mode="live",
                    topicHandle=handle)
            with peer(url, fp, codec) as writer:
                publish(writer, 1, raw[codec], sys.stdout)
                delivery = receive(reader)
                check(isinstance(delivery, bytes) and delivery[72:] == raw[codec], delivery)
                check(struct.unpack_from(">Q", delivery, 16)[0] == 1, delivery)
                check_first_image(root, raw[codec])
                after = stats(admin, "canonical")
                expected = dict(initial, committedOffset=1, receiptControls=1, liveRows=1)
                expected[codec + "Inputs"] = expected[codec + "Outputs"] = 1
                check(after == expected, after)
            with peer(url, fp, other) as writer:
                publish(writer, 2, raw[other], sys.stdout)
                check(receive(reader)[72:] == raw[codec], "incorrect cross-codec payload")
                json_snapshot(url, 2)
                control = stats(admin, "cross-codec + JSON positive control")
                check(control["receiptControls"] == 2 and control["binaryIngressConversions"] == 1
                      and control["jsonConversions"] == 1, control)


if __name__ == "__main__":
    bins = Path(sys.argv[1]).resolve()
    print("broker", hashlib.sha256((bins / "volts-broker").read_bytes()).hexdigest())
    with tempfile.TemporaryDirectory() as tmp:
        for codec, other in [("sbe", "protobuf"), ("protobuf", "sbe")]:
            trial(bins, Path(tmp), codec, other)
    print("P06-A04 canonical byte and conversion checks PASS")
