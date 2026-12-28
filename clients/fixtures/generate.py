#!/usr/bin/env python3
"""Independent flux.bin.v1 fixture generator (spec/v1 wire + volts-protocol binary layout).

Does not import Volts bindings or round-trip through client decoders.
"""

from __future__ import annotations

import hashlib
import json
import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent
BIN = ROOT / "bin"
HEADER_LEN = 40
MAJOR = 1

COMMANDS = {
    "HELLO": 1,
    "WELCOME": 2,
    "PUBLISH": 10,
    "ACK": 11,
    "ROWS": 20,
    "ERROR": 127,
}


class WireGenError(Exception):
    pass


def be32(n: int) -> bytes:
    return struct.pack(">I", n)


def be16(n: int) -> bytes:
    return struct.pack(">H", n)


def be64(n: int) -> bytes:
    return struct.pack(">Q", n)


def encode_extensions(fields: list[tuple[int, bytes]]) -> bytes:
    body = bytearray()
    seen_singleton = False
    for ty, value in fields:
        if ty & 0x8000:
            if seen_singleton:
                raise WireGenError("duplicate singleton extension")
            seen_singleton = True
        if len(value) > 0xFFFF:
            raise WireGenError("extension value too long")
        body += be16(ty) + be16(len(value)) + value
    return be32(len(body)) + bytes(body)


def encode_frame(
    command: int,
    *,
    flags: int = 0,
    topic_handle: int = 0,
    sub_handle: int = 0,
    source_offset: int = 0,
    ingest_ns: int = 0,
    correlation: int = 0,
    extensions: list[tuple[int, bytes]] | None = None,
    payload: bytes = b"",
    major: int = MAJOR,
) -> bytes:
    ext_blob = encode_extensions(extensions or [])
    total = HEADER_LEN + len(ext_blob) + len(payload)
    if total > 0xFFFFFFFF:
        raise WireGenError("frame overflow")
    if total < HEADER_LEN:
        raise WireGenError("invalid length")
    out = bytearray(total)
    out[0:4] = be32(total)
    out[4] = major
    out[5] = command
    out[6:8] = be16(flags)
    out[8:12] = be32(topic_handle)
    out[12:16] = be32(sub_handle)
    out[16:24] = be64(source_offset)
    out[24:32] = be64(ingest_ns)
    out[32:40] = be64(correlation)
    out[40 : 40 + len(ext_blob)] = ext_blob
    out[40 + len(ext_blob) :] = payload
    return bytes(out)


def header_dict(
    frame: bytes, *, command: int, ingest_ns: int, correlation: int, **kw: int
) -> dict[str, Any]:
    return {
        "totalLen": len(frame),
        "major": frame[4],
        "command": command,
        "flags": kw.get("flags", 0),
        "topicHandle": kw.get("topic_handle", 0),
        "subHandle": kw.get("sub_handle", 0),
        "sourceOffset": str(kw.get("source_offset", 0)),
        "ingestNs": str(ingest_ns),
        "correlation": str(correlation),
    }


@dataclass
class Case:
    rel: str
    data: bytes
    meta: dict[str, Any]


def valid_case(
    name: str,
    op: str,
    payload_obj: dict[str, Any],
    *,
    ingest_ns: int = 0,
    correlation: int = 0,
    flags: int = 0,
    topic_handle: int = 0,
    sub_handle: int = 0,
    source_offset: int = 0,
    extensions: list[tuple[int, bytes]] | None = None,
    payload_bytes: bytes | None = None,
) -> Case:
    cmd = COMMANDS[op]
    payload = (
        payload_bytes
        if payload_bytes is not None
        else json.dumps(payload_obj, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    )
    frame = encode_frame(
        cmd,
        flags=flags,
        topic_handle=topic_handle,
        sub_handle=sub_handle,
        source_offset=source_offset,
        ingest_ns=ingest_ns,
        correlation=correlation,
        extensions=extensions,
        payload=payload,
    )
    meta = {
        "id": name,
        "file": f"bin/valid/{name}.bin",
        "expect": "complete",
        "header": header_dict(
            frame,
            command=cmd,
            ingest_ns=ingest_ns,
            correlation=correlation,
            flags=flags,
            topic_handle=topic_handle,
            sub_handle=sub_handle,
            source_offset=source_offset,
        ),
        "extensions": [
            {"type": ty, "valueHex": val.hex()} for ty, val in (extensions or [])
        ],
        "payload": payload_obj,
        "payloadWire": payload.decode("utf-8"),
    }
    return Case(f"valid/{name}.bin", frame, meta)


def reject_payload_frame(
    name: str,
    op: str,
    payload: bytes,
    code: str,
    *,
    note: str = "",
) -> Case:
    cmd = COMMANDS[op]
    data = encode_frame(cmd, payload=payload)
    return reject_case(name, data, code, note=note)


def reject_case(name: str, data: bytes, code: str, *, note: str = "") -> Case:
    meta = {
        "id": name,
        "file": f"bin/reject/{name}.bin",
        "expect": "error",
        "code": code,
    }
    if note:
        meta["note"] = note
    return Case(f"reject/{name}.bin", data, meta)


def build_cases() -> list[Case]:
    cases: list[Case] = []

    cases.append(
        valid_case(
            "welcome_golden",
            "WELCOME",
            {
                "op": "WELCOME",
                "version": 1,
                "sessionId": "bin-fixture",
                "limits": {"maxFrameBytes": 1048576},
            },
            ingest_ns=9_007_199_254_740_993,
            correlation=42,
            topic_handle=1,
        )
    )

    cases.append(
        valid_case(
            "hello_minimal",
            "HELLO",
            {
                "op": "HELLO",
                "rid": "1",
                "versions": [1],
                "client": "p02-fixture",
            },
        )
    )

    cases.append(
        valid_case(
            "publish_unicode_key",
            "PUBLISH",
            {
                "op": "PUBLISH",
                "rid": "pub-1",
                "topic": "orders",
                "key": "a\"b\\u0000c",
                "data": {"qty": 0, "label": "東京"},
            },
            correlation=7,
        )
    )

    cases.append(
        valid_case(
            "ack_boundary_offset",
            "ACK",
            {
                "op": "ACK",
                "rid": "pub-1",
                "offset": "9007199254740993",
                "level": "APPLIED",
            },
            source_offset=2**64 - 1,
            ingest_ns=1 << 63,
        )
    )

    cases.append(
        valid_case(
            "rows_empty",
            "ROWS",
            {"op": "ROWS", "sid": "s1", "rows": []},
            sub_handle=99,
        )
    )

    cases.append(
        valid_case(
            "error_version",
            "ERROR",
            {
                "op": "ERROR",
                "rid": "1",
                "code": "UNSUPPORTED_VERSION",
                "retryable": False,
            },
        )
    )

    cases.append(
        valid_case(
            "welcome_with_extension",
            "WELCOME",
            {
                "op": "WELCOME",
                "version": 1,
                "sessionId": "ext",
                "limits": {"maxFrameBytes": 65536},
            },
            extensions=[(1, bytes([0xDE, 0xAD])), (0x8001, b"singleton")],
        )
    )

  # Header / integer boundaries
    cases.append(
        valid_case(
            "header_max_fields",
            "WELCOME",
            {"op": "WELCOME", "version": 1, "sessionId": "max"},
            flags=0xFFFF,
            topic_handle=0xFFFFFFFF,
            sub_handle=0xFFFFFFFF,
            source_offset=2**64 - 1,
            ingest_ns=2**64 - 1,
            correlation=2**64 - 1,
        )
    )

    golden = cases[0].data
    dup = golden + golden
    cases.append(
        Case(
            "valid/concat_two_welcome.bin",
            dup,
            {
                "id": "concat_two_welcome",
                "file": "bin/valid/concat_two_welcome.bin",
                "expect": "complete",
                "frames": 2,
                "frameDetails": [cases[0].meta, cases[0].meta],
            },
        )
    )

    # --- reject / malformed ---
    cases.append(reject_case("truncated_header", golden[:20], "TOO_SHORT"))

    bad_len = bytearray(golden)
    bad_len[0:4] = be32(HEADER_LEN - 1)
    cases.append(reject_case("length_below_header", bytes(bad_len), "INVALID_LENGTH"))

    short_ext = bytearray(golden)
    short_ext[0:4] = be32(len(short_ext) - 5)
    cases.append(
        reject_case(
            "length_mismatch_short",
            bytes(short_ext),
            "TRAILING_BYTES",
            note="declared total shorter than file",
        )
    )

    long_hdr = bytearray(golden)
    long_hdr[0:4] = be32(len(long_hdr) + 10)
    cases.append(reject_case("length_mismatch_long", bytes(long_hdr), "TOO_SHORT"))

    ver0 = bytearray(golden)
    ver0[4] = 0
    cases.append(reject_case("version_zero", bytes(ver0), "UNSUPPORTED_VERSION"))

    ver2 = bytearray(golden)
    ver2[4] = 2
    cases.append(
        reject_case("version_future", bytes(ver2), "UNSUPPORTED_VERSION", note="major=2")
    )

    bad_cmd = bytearray(golden)
    bad_cmd[5] = 99
    cases.append(reject_case("unknown_command", bytes(bad_cmd), "UNKNOWN_COMMAND"))

    ext_overflow = encode_frame(
        COMMANDS["WELCOME"],
        payload=golden[44:],
        extensions=[(1, b"x")],
    )
    corrupt_ext = bytearray(ext_overflow)
    struct.pack_into(">I", corrupt_ext, 40, 0xFFFFFFFE)
    cases.append(
        reject_case("extension_length_overflow", bytes(corrupt_ext), "INVALID_LENGTH")
    )

    trunc_ext = bytearray(ext_overflow)
    struct.pack_into(">I", trunc_ext, 40, 8)
    cases.append(reject_case("extension_truncated", bytes(trunc_ext), "TOO_SHORT"))

    ext_overflow_payload = b'{"op":"WELCOME","version":1,"sessionId":"x"}'
    ext_content = bytes([0, 1, 0, 6, 0xAA, 0xBB, 0xCC, 0xDD])
    ext_blob = be32(len(ext_content)) + ext_content
    total = HEADER_LEN + len(ext_blob) + len(ext_overflow_payload)
    ext_over = bytearray(total)
    ext_over[0:4] = be32(total)
    ext_over[4] = MAJOR
    ext_over[5] = COMMANDS["WELCOME"]
    ext_over[40 : 40 + len(ext_blob)] = ext_blob
    ext_over[40 + len(ext_blob) :] = ext_overflow_payload
    cases.append(reject_case("extension_field_overflow", bytes(ext_over), "TOO_SHORT"))

    trailing = golden + b"\x00garbage"
    cases.append(reject_case("trailing_garbage", trailing, "TRAILING_BYTES"))

    invalid_utf8 = encode_frame(
        COMMANDS["WELCOME"], payload=b'{"op":"WELCOME","sessionId":"\xff"}'
    )
    cases.append(reject_case("payload_invalid_utf8", invalid_utf8, "INVALID_UTF8"))

    bad_json = encode_frame(COMMANDS["WELCOME"], payload=b"{not json")
    cases.append(reject_case("payload_invalid_json", bad_json, "INVALID_JSON"))

    op_mismatch = encode_frame(
        COMMANDS["WELCOME"],
        payload=json.dumps({"op": "HELLO", "rid": "1"}).encode(),
    )
    cases.append(reject_case("payload_op_mismatch", op_mismatch, "OP_MISMATCH"))

    missing_rid = encode_frame(
        COMMANDS["PUBLISH"],
        payload=json.dumps({"op": "PUBLISH", "topic": "t", "key": "k", "data": {}}).encode(),
    )
    cases.append(reject_case("publish_missing_rid", missing_rid, "FIELD_REQUIRED"))

    empty_rid = encode_frame(
        COMMANDS["HELLO"],
        payload=json.dumps({"op": "HELLO", "rid": "", "versions": [1]}).encode(),
    )
    cases.append(reject_case("hello_empty_rid", empty_rid, "FIELD_BOUNDARY"))

    oversized_topic = encode_frame(
        COMMANDS["PUBLISH"],
        payload=json.dumps(
            {
                "op": "PUBLISH",
                "rid": "1",
                "topic": "x" * 300,
                "key": "k",
                "data": {},
            }
        ).encode(),
    )
    cases.append(reject_case("publish_oversized_topic", oversized_topic, "FIELD_BOUNDARY"))

    embedded_nul = encode_frame(
        COMMANDS["ACK"],
        payload=b'{"op":"ACK","rid":"a\x00b","offset":"1"}',
    )
    cases.append(reject_case("payload_embedded_nul", embedded_nul, "INVALID_UTF8"))

    # --- strict JSON rejects ---
    cases.append(
        reject_payload_frame(
            "json_trailing_comma",
            "WELCOME",
            b'{"op":"WELCOME","version":1,"sessionId":"x","limits":{"maxFrameBytes":1},}',
            "INVALID_JSON",
        )
    )
    cases.append(
        reject_payload_frame(
            "json_missing_comma",
            "WELCOME",
            b'{"op":"WELCOME","version":1 "sessionId":"x","limits":{"maxFrameBytes":1}}',
            "INVALID_JSON",
        )
    )
    cases.append(
        reject_payload_frame(
            "json_invalid_escape",
            "WELCOME",
            b'{"op":"WELCOME","version":1,"sessionId":"\\q","limits":{"maxFrameBytes":1}}',
            "INVALID_JSON",
        )
    )
    cases.append(
        reject_payload_frame(
            "json_bareword_value",
            "WELCOME",
            b'{"op":abc,"version":1,"sessionId":"x","limits":{"maxFrameBytes":1}}',
            "INVALID_JSON",
        )
    )
    cases.append(
        reject_payload_frame(
            "json_trailing_junk",
            "WELCOME",
            b'{"op":"WELCOME","version":1,"sessionId":"x","limits":{"maxFrameBytes":1}} extra',
            "INVALID_JSON",
        )
    )
    cases.append(
        reject_payload_frame(
            "json_array_top_level",
            "WELCOME",
            b'[1,2,3]',
            "INVALID_JSON",
        )
    )
    cases.append(
        reject_payload_frame(
            "json_duplicate_keys",
            "WELCOME",
            b'{"op":"WELCOME","op":"HELLO","version":1,"sessionId":"x","limits":{"maxFrameBytes":1}}',
            "INVALID_JSON",
        )
    )

    # --- nested spoofing / wrong types / ROWS shape ---
    cases.append(
        reject_payload_frame(
            "publish_nested_rid_spoof",
            "PUBLISH",
            json.dumps(
                {
                    "op": "PUBLISH",
                    "topic": "t",
                    "key": "k",
                    "data": {"rid": "nested", "payload": 1},
                },
                separators=(",", ":"),
            ).encode(),
            "FIELD_REQUIRED",
            note="rid only inside data object",
        )
    )
    cases.append(
        reject_payload_frame(
            "hello_rid_wrong_type",
            "HELLO",
            b'{"op":"HELLO","rid":99,"versions":[1]}',
            "INVALID_JSON",
        )
    )
    cases.append(
        reject_payload_frame(
            "publish_topic_wrong_type",
            "PUBLISH",
            b'{"op":"PUBLISH","rid":"1","topic":123,"key":"k","data":{}}',
            "INVALID_JSON",
        )
    )
    cases.append(
        reject_payload_frame(
            "rows_missing_rows",
            "ROWS",
            b'{"op":"ROWS","sid":"s1"}',
            "FIELD_REQUIRED",
        )
    )

    # --- valid JSON edge cases ---
    cases.append(
        valid_case(
            "welcome_string_with_keylike_escape",
            "WELCOME",
            {
                "op": "WELCOME",
                "version": 1,
                "sessionId": 'text \"rid\":\"spoof\" inside',
                "limits": {"maxFrameBytes": 65536},
            },
        )
    )
    hello_inner = json.dumps(
        {"op": "HELLO", "rid": "pad", "versions": [1], "client": "ws"},
        separators=(",", ":"),
    ).encode("utf-8")
    cases.append(
        valid_case(
            "hello_whitespace_padded_json",
            "HELLO",
            {"op": "HELLO", "rid": "pad", "versions": [1], "client": "ws"},
            payload_bytes=b"  \t\r\n" + hello_inner + b"\n  ",
        )
    )

    # --- invalid UTF-8 sequences (RFC 3629) in payload ---
    welcome_prefix = b'{"op":"WELCOME","version":1,"sessionId":"'
    welcome_suffix = b'","limits":{"maxFrameBytes":1}}'
    cases.append(
        reject_payload_frame(
            "utf8_overlong_nul",
            "WELCOME",
            welcome_prefix + b"\xc0\x80" + welcome_suffix,
            "INVALID_UTF8",
        )
    )
    cases.append(
        reject_payload_frame(
            "utf8_lone_surrogate",
            "WELCOME",
            welcome_prefix + b"\xed\xa0\x80" + welcome_suffix,
            "INVALID_UTF8",
        )
    )
    cases.append(
        reject_payload_frame(
            "utf8_above_unicode_max",
            "WELCOME",
            welcome_prefix + b"\xf4\x90\x80\x80" + welcome_suffix,
            "INVALID_UTF8",
        )
    )

    # --- large valid publish and extension stress ---
    blob_len = 4400
    large_pub = {
        "op": "PUBLISH",
        "rid": "large",
        "topic": "bulk",
        "key": "k0",
        "data": {"blob": "Z" * blob_len},
    }
    cases.append(valid_case("publish_large_payload", "PUBLISH", large_pub, correlation=99))

    ten_ext = [(i, bytes([0xA0 + i, i])) for i in range(1, 11)]
    cases.append(
        valid_case(
            "welcome_ten_extensions",
            "WELCOME",
            {
                "op": "WELCOME",
                "version": 1,
                "sessionId": "ten-ext",
                "limits": {"maxFrameBytes": 1048576},
            },
            extensions=ten_ext,
            correlation=10,
        )
    )

    f1 = encode_frame(
        COMMANDS["WELCOME"],
        payload=json.dumps(
            {
                "op": "WELCOME",
                "version": 1,
                "sessionId": "concat-a",
                "limits": {"maxFrameBytes": 4096},
            },
            separators=(",", ":"),
        ).encode(),
        extensions=[(1, b"\x01")],
        correlation=1,
    )
    f2 = encode_frame(
        COMMANDS["WELCOME"],
        payload=json.dumps(
            {
                "op": "WELCOME",
                "version": 1,
                "sessionId": "concat-b",
                "limits": {"maxFrameBytes": 8192},
            },
            separators=(",", ":"),
        ).encode(),
        extensions=[(2, b"\x02\x03"), (0x8002, b"single-b")],
        correlation=2,
    )
    mixed_concat = f1 + f2
    cases.append(
        Case(
            "valid/concat_two_mixed_extensions.bin",
            mixed_concat,
            {
                "id": "concat_two_mixed_extensions",
                "file": "bin/valid/concat_two_mixed_extensions.bin",
                "expect": "complete",
                "frames": 2,
                "frameDetails": [
                    valid_case(
                        "_a",
                        "WELCOME",
                        {
                            "op": "WELCOME",
                            "version": 1,
                            "sessionId": "concat-a",
                            "limits": {"maxFrameBytes": 4096},
                        },
                        extensions=[(1, b"\x01")],
                        correlation=1,
                    ).meta,
                    valid_case(
                        "_b",
                        "WELCOME",
                        {
                            "op": "WELCOME",
                            "version": 1,
                            "sessionId": "concat-b",
                            "limits": {"maxFrameBytes": 8192},
                        },
                        extensions=[(2, b"\x02\x03"), (0x8002, b"single-b")],
                        correlation=2,
                    ).meta,
                ],
            },
        )
    )

    nested_49 = {f"k{i}": str(i) for i in range(49)}
    cases.append(
        valid_case(
            "publish_nested_49_keys",
            "PUBLISH",
            {
                "op": "PUBLISH",
                "rid": "many",
                "topic": "bulk",
                "key": "k",
                "data": nested_49,
            },
            correlation=50,
        )
    )
    top40 = {
        "op": "WELCOME",
        "version": 1,
        "sessionId": "many-keys",
        "limits": {"maxFrameBytes": 4096},
    }
    for i in range(36):
        top40[f"extra{i}"] = i
    cases.append(valid_case("welcome_top_40_keys", "WELCOME", top40, correlation=51))

    cases.append(
        reject_payload_frame(
            "publish_topic_520_chars",
            "PUBLISH",
            json.dumps(
                {
                    "op": "PUBLISH",
                    "rid": "1",
                    "topic": "t" * 520,
                    "key": "k",
                    "data": {},
                },
                separators=(",", ":"),
            ).encode(),
            "FIELD_BOUNDARY",
        )
    )
    cases.append(
        reject_payload_frame(
            "publish_empty_rid",
            "PUBLISH",
            b'{"op":"PUBLISH","rid":"","topic":"t","key":"k","data":{}}',
            "FIELD_BOUNDARY",
        )
    )
    cases.append(
        reject_payload_frame(
            "publish_empty_topic",
            "PUBLISH",
            b'{"op":"PUBLISH","rid":"1","topic":"","key":"k","data":{}}',
            "FIELD_BOUNDARY",
        )
    )
    oversize_inner = json.dumps(
        {"op": "PUBLISH", "rid": "big", "topic": "t", "key": "k", "data": {"x": "y" * 262100}},
        separators=(",", ":"),
    ).encode("utf-8")
    if len(oversize_inner) <= 262144:
        oversize_inner = oversize_inner + b" " * (262145 - len(oversize_inner))
    cases.append(
        reject_case(
            "payload_over_max_bytes",
            encode_frame(COMMANDS["PUBLISH"], payload=oversize_inner),
            "FIELD_BOUNDARY",
        )
    )

    return cases


def c_escape(s: str) -> str:
    return (
        s.replace("\\", "\\\\")
        .replace('"', '\\"')
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
    )


def write_fixture_expectations(cases: list[Case]) -> None:
    static_parts: list[str] = []
    case_rows: list[str] = []
    for ci, case in enumerate(cases):
        meta = case.meta
        expect = 1 if meta["expect"] == "complete" else 0
        code = c_escape(meta.get("code", ""))
        if meta.get("expect") == "complete":
            frames_meta: list[dict[str, Any]] = meta.get("frameDetails") or [meta]
        else:
            frames_meta = []
        frame_rows: list[str] = []
        frames_ptr = "NULL"
        for fi, fm in enumerate(frames_meta):
            ext_name = f"VOLTS_FE_{ci}_EXT_{fi}"
            exts = fm.get("extensions") or []
            if exts:
                ext_items = ",\n    ".join(
                    f'{{(uint16_t){e["type"]}, "{c_escape(e["valueHex"])}"}}' for e in exts
                )
                static_parts.append(
                    f"static const volts_fixture_ext_expect {ext_name}[] = {{\n    {ext_items}\n}};"
                )
                ext_ptr = ext_name
            else:
                ext_ptr = "NULL"
            h = fm.get("header")
            has_h = 1 if h else 0
            wire_json = fm.get("payloadWire")
            if not wire_json and fm.get("payload") is not None:
                wire_json = json.dumps(fm["payload"], separators=(",", ":"), ensure_ascii=False)
            pj_s = c_escape(wire_json or "")
            if h:
                so = int(h["sourceOffset"])
                ingest = int(h["ingestNs"])
                corr = int(h["correlation"])
                frame_rows.append(
                    f"  {{ {has_h}, {h['command']}, {h['flags']}, {h['topicHandle']}, "
                    f"{h['subHandle']}, {so}ULL, {ingest}ULL, {corr}ULL, "
                    f'"{pj_s}", {ext_ptr}, {len(exts)} }}'
                )
            else:
                frame_rows.append(
                    f'  {{ 0, 0, 0, 0, 0, 0ULL, 0ULL, 0ULL, "{pj_s}", {ext_ptr}, {len(exts)} }}'
                )
        if frame_rows:
            frames_name = f"VOLTS_FE_{ci}_FRAMES"
            static_parts.append(
                f"static const volts_fixture_frame_expect {frames_name}[] = {{\n"
                + ",\n".join(frame_rows)
                + "\n};"
            )
            frames_ptr = frames_name
        case_rows.append(
            f'  {{"{c_escape(meta["id"])}", "{c_escape(meta["file"])}", {expect}, "{code}", '
            f"{len(frames_meta)}, {frames_ptr} }}"
        )
    text = f"""/* Generated by clients/fixtures/generate.py — do not edit. */
#ifndef VOLTS_FIXTURE_EXPECTATIONS_H
#define VOLTS_FIXTURE_EXPECTATIONS_H

#include <stddef.h>
#include <stdint.h>

typedef struct volts_fixture_ext_expect {{
  uint16_t type;
  const char *value_hex;
}} volts_fixture_ext_expect;

typedef struct volts_fixture_frame_expect {{
  int has_header;
  uint8_t command;
  uint16_t flags;
  uint32_t topic_handle;
  uint32_t sub_handle;
  unsigned long long source_offset;
  unsigned long long ingest_ns;
  unsigned long long correlation;
  const char *payload_json;
  const volts_fixture_ext_expect *extensions;
  uint8_t extension_count;
}} volts_fixture_frame_expect;

typedef struct volts_fixture_expect {{
  const char *id;
  const char *file;
  int expect_complete;
  const char *error_code;
  uint8_t frame_count;
  const volts_fixture_frame_expect *frames;
}} volts_fixture_expect;

{chr(10).join(static_parts)}

static const volts_fixture_expect VOLTS_FIXTURE_EXPECTS[] = {{
{",\n".join(case_rows)}
}};

static const size_t VOLTS_FIXTURE_EXPECT_COUNT =
    sizeof(VOLTS_FIXTURE_EXPECTS) / sizeof(VOLTS_FIXTURE_EXPECTS[0]);

#endif
"""
    (ROOT.parent / "c" / "fixture_expectations.h").write_text(text, encoding="utf-8")


def write_c_registry(cases: list[Case]) -> None:
    rows = []
    for case in cases:
        meta = case.meta
        expect = 1 if meta["expect"] == "complete" else 0
        code = meta.get("code", "")
        meta_json = json.dumps(meta, separators=(",", ":"))
        rows.append(
            f'  {{"{c_escape(meta["id"])}","{c_escape(meta["file"])}",{expect},'
            f'"{c_escape(code)}","{c_escape(meta_json)}"}}'
        )
    body = ",\n".join(rows)
    text = f"""/* Generated by clients/fixtures/generate.py — do not edit. */
#ifndef VOLTS_FIXTURE_REGISTRY_H
#define VOLTS_FIXTURE_REGISTRY_H

#include <stddef.h>

typedef struct volts_fixture_case {{
  const char *id;
  const char *file;
  int expect_complete; /* 1 complete+validate, 0 expect wire error */
  const char *error_code;
  const char *meta_json;
}} volts_fixture_case;

static const volts_fixture_case VOLTS_FIXTURE_CASES[] = {{
{body}
}};

static const size_t VOLTS_FIXTURE_CASE_COUNT = sizeof(VOLTS_FIXTURE_CASES) / sizeof(VOLTS_FIXTURE_CASES[0]);

#endif
"""
    (ROOT.parent / "c" / "fixture_registry.h").write_text(text, encoding="utf-8")


def write_outputs(cases: list[Case]) -> None:
    for sub in ("valid", "reject"):
        (BIN / sub).mkdir(parents=True, exist_ok=True)
    catalog_cases = []
    lines: list[str] = []
    for case in cases:
        path = BIN / case.rel
        path.write_bytes(case.data)
        catalog_cases.append(case.meta)
        digest = hashlib.sha256(case.data).hexdigest()
        lines.append(f"{case.meta['file']}\t{digest}")

    catalog = {"version": 1, "protocol": "flux.bin.v1", "cases": catalog_cases}
    catalog_bytes = json.dumps(catalog, indent=2, sort_keys=True).encode() + b"\n"
    (ROOT / "catalog.json").write_bytes(catalog_bytes)
    lines.append(f"catalog.json\t{hashlib.sha256(catalog_bytes).hexdigest()}")
    (ROOT / "MANIFEST.sha256").write_text("\n".join(sorted(lines)) + "\n", encoding="utf-8")
    write_c_registry(cases)
    write_fixture_expectations(cases)


def main() -> None:
    cases = build_cases()
    write_outputs(cases)
    golden_path = Path(__file__).resolve().parents[2] / "fixtures/binary/golden-welcome.bin"
    ours = next(c for c in cases if c.meta["id"] == "welcome_golden")
    if golden_path.is_file():
        ref = golden_path.read_bytes()
        if ref != ours.data:
            raise SystemExit(
                f"welcome_golden diverges from fixtures/binary/golden-welcome.bin "
                f"({len(ref)} vs {len(ours.data)} bytes)"
            )
    print(f"p02_fixtures_ok cases={len(cases)}")


if __name__ == "__main__":
    main()