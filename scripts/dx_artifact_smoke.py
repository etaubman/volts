"""Stage private browser and Python artifacts and exercise them outside the checkout.

Requires Python 3.11+, build, setuptools, wheel and cryptography,
Node 22.12+, npm, npm ci in both binding directories and a local broker binary.
The wheelhouse needs setuptools, wheel and websockets.
The one-run signing identity is discarded. No credential or registry upload is used.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
import tomllib
import venv
from zipfile import ZipFile

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)

PROJECT = Path(__file__).resolve().parents[1]
NPM = "npm.cmd" if os.name == "nt" else "npm"
ROOT = json.loads((PROJECT / "spec/dx/capabilities.json").read_bytes())
READ = "dx_read_v1"
QUERY = "dx_query_v1"
if sys.version_info < (3, 11):
    raise SystemExit("The staging check needs Python 3.11 or newer")


def run(*argv, cwd, clean=False):
    env = os.environ.copy()
    if clean:
        for key in (
            "NODE_PATH",
            "NODE_OPTIONS",
            "PYTHONHOME",
            "PYTHONPATH",
            "VIRTUAL_ENV",
        ):
            env.pop(key, None)
    cmd = list(map(str, argv))
    result = subprocess.run(
        cmd,
        cwd=cwd,
        env=env,
        text=True,
        encoding="utf8",
        errors="replace",
        capture_output=True,
        timeout=120,
    )
    if result.returncode:
        raise RuntimeError(
            f"{Path(cmd[0]).name} failed ({result.returncode})\n"
            f"{result.stdout[-1400:]}\n{result.stderr[-1400:]}"
        )
    return result.stdout.strip()


def sha(data):
    return hashlib.sha256(data).hexdigest()


def document(out, obj):
    out.write_bytes((json.dumps(obj, sort_keys=True, indent=2) + "\n").encode())


def require(condition, why):
    if not condition:
        raise RuntimeError(why)


def pack_js(work, destination, name):
    base = PROJECT / "clients" / name
    package = json.loads((base / "package.json").read_bytes())
    require(
        package["private"] is True and package["type"] == "module",
        "private ESM required",
    )
    run(NPM, "run", "build", cwd=base)
    # Include the project license without editing the SDK's build tree.
    source = work / name
    shutil.copytree(base / "dist", source / "dist")
    for path in ("package.json", "README.md"):
        if (base / path).is_file():
            shutil.copy2(base / path, source)
    shutil.copy2(PROJECT / "LICENSE", source)
    options = ("--json", "--ignore-scripts", "--pack-destination", destination)
    (plan,) = json.loads(run(NPM, "pack", "--dry-run", *options, cwd=source))
    (actual,) = json.loads(run(NPM, "pack", *options, cwd=source))
    require(plan["files"] == actual["files"], "npm pack diverged from dry run")
    package_file = destination / actual["filename"]
    with tarfile.open(package_file, "r:gz") as archive:
        names = set(archive.getnames())
        needed = {"package/" + package[k] for k in ("main", "types")} | {
            "package/LICENSE"
        }
        require(
            needed <= names
            and not any(".test." in f or "node_modules/" in f for f in names),
            f"{name} has unexpected files or missing entry points",
        )
        packed = json.load(archive.extractfile("package/package.json"))
        require(packed == package, f"{name} package metadata drift")
    return package_file, package["name"], package["version"]


def pack_python(work, out):
    source = work / "python"
    shutil.copytree(
        PROJECT / "clients/python",
        source,
        ignore=shutil.ignore_patterns(
            "__pycache__", "*.egg-info", "*.pyc", "build", "dist", ".venv"
        ),
    )
    run(sys.executable, "-m", "build", "--no-isolation", "--outdir", out, cwd=source)
    (wheel,) = out.glob("*.whl")
    (sdist,) = out.glob("*.tar.gz")
    with ZipFile(wheel) as bundle:
        from email.parser import BytesParser

        (name,) = (
            member
            for member in bundle.namelist()
            if member.endswith(".dist-info/METADATA")
        )
        meta = BytesParser().parsebytes(bundle.read(name))
        require("volts_client/py.typed" in bundle.namelist(), "wheel lacks type marker")
        require(
            any(k.endswith("/licenses/LICENSE") for k in bundle.namelist()),
            "wheel lacks license",
        )
        require(
            meta["License-Expression"] == "MIT" and meta["Requires-Python"] == ">=3.11",
            "wheel license or interpreter requirement",
        )
        require(
            meta["Name"] == "volts-client"
            and meta["Version"]
            == tomllib.loads((source / "pyproject.toml").read_text())["project"][
                "version"
            ],
            "wheel identity",
        )
    with tarfile.open(sdist) as archive:
        require(
            any(k.endswith("/volts_client/py.typed") for k in archive.getnames()),
            "sdist lacks type marker",
        )
    return (
        (wheel, meta["Name"], meta["Version"]),
        (sdist, meta["Name"], meta["Version"]),
    )


def pack_peers(workspace):
    peers = {}
    for name in ("react", "@types/react", "csstype", "typescript"):
        (info,) = json.loads(
            run(
                NPM,
                "pack",
                "--ignore-scripts",
                "--offline",
                "--json",
                "--pack-destination",
                workspace,
                cwd=PROJECT / "clients/react/node_modules" / name,
            )
        )
        peers[name] = workspace / info["filename"]
    return peers


def component(ref, name, version, digest, license_id):
    return {
        "type": "library",
        "bom-ref": ref,
        "name": name,
        "version": version,
        "hashes": [{"alg": "SHA-256", "content": digest}],
        "licenses": [{"license": {"id": license_id}}],
    }


def runtime_inventory(artifacts, react_archive, wheelhouse):
    """Bind the external runtime inputs before either installer runs."""
    from email.parser import BytesParser

    with tarfile.open(react_archive, "r:gz") as bundle:
        react = json.load(bundle.extractfile("package/package.json"))
    (websockets,) = wheelhouse.glob("websockets-*.whl")
    with ZipFile(websockets) as bundle:
        (metadata,) = (
            n for n in bundle.namelist() if n.endswith(".dist-info/METADATA")
        )
        ws = BytesParser().parsebytes(bundle.read(metadata))
    require(
        react["name"] == "react" and react["license"] == "MIT", "React identity drift"
    )
    require(
        ws["Name"] == "websockets" and ws["License-Expression"] == "BSD-3-Clause",
        "websockets identity drift",
    )
    items = [
        component(a["file"], a["name"], a["version"], a["sha256"], a["license"])
        for a in artifacts
    ]
    items.extend(
        [
            component(
                "peer:react",
                "react",
                react["version"],
                sha(react_archive.read_bytes()),
                react["license"],
            ),
            component(
                "runtime:websockets",
                "websockets",
                ws["Version"],
                sha(websockets.read_bytes()),
                ws["License-Expression"],
            ),
        ]
    )
    return {
        "bomFormat": "CycloneDX",
        "specVersion": "1.5",
        "version": 1,
        "components": items,
        "dependencies": runtime_edges(artifacts),
    }


def runtime_edges(artifacts):
    client, provider, wheel, sdist = [a["file"] for a in artifacts]
    return [
        {"ref": client, "dependsOn": []},
        {"ref": provider, "dependsOn": [client, "peer:react"]},
        {"ref": wheel, "dependsOn": ["runtime:websockets"]},
        {"ref": sdist, "dependsOn": ["runtime:websockets"]},
        {"ref": "peer:react", "dependsOn": []},
        {"ref": "runtime:websockets", "dependsOn": []},
    ]


def stage(work, out, broker, react_archive, wheelhouse):
    packages = [pack_js(work, out, kind) for kind in ("typescript", "react")]
    packages.extend(pack_python(work, out))
    artifacts = []
    for path, name, version in packages:
        artifacts.append(
            dict(
                name=name,
                version=version,
                file=path.name,
                license="MIT",
                bytes=path.stat().st_size,
                sha256=sha(path.read_bytes()),
            )
        )
    evidence = {
        "format": 1,
        "scope": "private-install-test",
        "platform": sys.platform,
        "sourceRevision": run("git", "rev-parse", "HEAD", cwd=PROJECT),
        "brokerSha256": sha(broker.read_bytes()),
        "artifacts": artifacts,
        "catalogSha256": sha((PROJECT / "spec/dx/capabilities.json").read_bytes()),
        "wireSchemaSha256": sha(
            (PROJECT / "spec/dx/extension.schema.json").read_bytes()
        ),
        "testedReadSurface": {
            "@volts/client": ["GET", "COUNT", "QUERY"],
            "volts-client": ["GET", "COUNT", "QUERY"],
        },
    }
    document(out / "bom.json", runtime_inventory(artifacts, react_archive, wheelhouse))
    evidence["sbomSha256"] = sha((out / "bom.json").read_bytes())
    document(out / "manifest.json", evidence)
    signer = Ed25519PrivateKey.generate()
    trusted = signer.public_key().public_bytes(
        serialization.Encoding.Raw, serialization.PublicFormat.Raw
    )
    (out / "manifest.sig").write_bytes(
        signer.sign((out / "manifest.json").read_bytes())
    )
    (out / "staging.pub").write_bytes(trusted)
    return trusted


def verify(out, expected, broker):
    raw = (out / "manifest.json").read_bytes()
    verifier = Ed25519PublicKey.from_public_bytes(expected)
    verifier.verify((out / "manifest.sig").read_bytes(), raw)
    meta = json.loads(raw)
    require(
        meta["scope"] == "private-install-test" and meta["format"] == 1,
        "wrong signing scope",
    )
    require(meta["brokerSha256"] == sha(broker.read_bytes()), "broker changed")
    require(
        meta["catalogSha256"]
        == sha((PROJECT / "spec/dx/capabilities.json").read_bytes()),
        "catalog changed",
    )
    require(
        meta["wireSchemaSha256"]
        == sha((PROJECT / "spec/dx/extension.schema.json").read_bytes()),
        "wire schema changed",
    )
    bom = (out / "bom.json").read_bytes()
    require(meta["sbomSha256"] == sha(bom), "component index changed")
    graph = json.loads(bom)
    entries = {item["bom-ref"]: item for item in graph["components"]}
    archives = {a["file"] for a in meta["artifacts"]}
    require(
        len(archives) == len(meta["artifacts"]) == 4
        and len(graph["components"]) == len(entries) == 6,
        "unexpected component count",
    )
    require(
        set(entries) == archives | {"peer:react", "runtime:websockets"}
        and graph["dependencies"] == runtime_edges(meta["artifacts"]),
        "dependency graph mismatch",
    )
    expected_files = archives | {
        "manifest.json",
        "manifest.sig",
        "staging.pub",
        "bom.json",
    }
    require(
        {path.name for path in out.iterdir()} == expected_files,
        "unexpected staging contents",
    )
    require((out / "staging.pub").read_bytes() == expected, "staging identity changed")
    files = []
    for record in meta["artifacts"]:
        filename = record["file"]
        file = out / filename
        require(
            file.parent == out and not file.is_symlink() and file.is_file(),
            "non-local artifact",
        )
        data = file.read_bytes()
        require(
            len(data) == record["bytes"] and sha(data) == record["sha256"],
            "artifact digest mismatch",
        )
        entry = entries[filename]
        require(
            record["name"] == entry["name"]
            and record["version"] == entry["version"]
            and entry["hashes"] == [{"alg": "SHA-256", "content": record["sha256"]}],
            "SBOM mismatch",
        )
        files.append(file)
    claims = {
        op for cap in (READ, QUERY) for op in ROOT["capabilities"][cap]["requests"]
    }
    require(
        all(set(ops) <= claims for ops in meta["testedReadSurface"].values()),
        "unknown request claim",
    )
    return files


def check_tampering(out, key, broker, archive):
    # Test a copy, preserving the files that will be installed.
    with TemporaryDirectory() as folder:
        copy = Path(folder) / "tampered"
        shutil.copytree(out, copy)
        for name, error in (
            ("manifest.json", InvalidSignature),
            ("bom.json", RuntimeError),
            (archive.name, RuntimeError),
            ("extra.tgz", RuntimeError),
        ):
            path = copy / name
            original = path.read_bytes() if path.exists() else None
            path.write_bytes((original or b"") + b" ")
            try:
                verify(copy, key, broker)
            except error:
                pass
            else:
                raise AssertionError(f"tamper check accepted {name}")
            if original is not None:
                path.write_bytes(original)


def exercise(broker, workspace, packages, wheelhouse, peers):
    client, react, wheel, sdist = packages
    consumer = workspace / "consumer"
    consumer.mkdir()
    document(
        consumer / "package.json",
        {"name": "volts-staging-consumer", "private": True, "type": "module"},
    )
    run(
        NPM,
        "install",
        "--ignore-scripts",
        "--no-audit",
        "--no-fund",
        "--offline",
        client,
        react,
        *peers.values(),
        cwd=consumer,
        clean=True,
    )
    run(NPM, "ls", "--all", "--offline", cwd=consumer, clean=True)
    graph = json.loads((client.parent / "bom.json").read_bytes())
    verify_installed_js(consumer, graph, peers["react"])
    (consumer / "read_orders.ts").write_text(TYPESCRIPT, encoding="utf8")
    run(
        "node",
        "node_modules/typescript/bin/tsc",
        "--strict",
        "--noEmit",
        "--target",
        "ES2022",
        "--module",
        "NodeNext",
        "read_orders.ts",
        cwd=consumer,
        clean=True,
    )
    (consumer / "read_orders.py").write_text(PYTHON, encoding="utf8")
    (consumer / "read_orders.mjs").write_text(JAVASCRIPT, encoding="utf8")
    for archive in (wheel, sdist):
        exercise_python(broker, consumer, archive, wheelhouse, graph)


def verify_installed_js(consumer, graph, react_peer):
    entries = {c["bom-ref"]: c for c in graph["components"]}
    for ref in ("peer:react", *(name for name in entries if name.endswith(".tgz"))):
        record = entries[ref]
        installed = json.loads(
            (consumer / "node_modules" / record["name"] / "package.json").read_bytes()
        )
        require(
            installed["name"] == record["name"]
            and installed["version"] == record["version"],
            "installed npm identity mismatch",
        )
        children = next(
            e["dependsOn"] for e in graph["dependencies"] if e["ref"] == ref
        )
        dependencies = {
            name
            for group in ("dependencies", "optionalDependencies", "peerDependencies")
            for name in installed.get(group, {})
        }
        require(
            dependencies == {entries[key]["name"] for key in children},
            "unrecorded npm dependency",
        )
    require(
        entries["peer:react"]["hashes"][0]["content"] == sha(react_peer.read_bytes()),
        "React archive changed",
    )


def exercise_python(broker, consumer, archive, wheelhouse, graph):
    virtual = consumer / ("wheel-env" if archive.suffix == ".whl" else "source-env")
    venv.EnvBuilder(with_pip=True).create(virtual)
    python = virtual / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    run(
        python,
        "-I",
        "-m",
        "pip",
        "install",
        "--disable-pip-version-check",
        "--no-index",
        "--find-links",
        wheelhouse,
        "--no-cache-dir",
        "--report",
        consumer / "installed.json",
        archive,
        cwd=consumer,
        clean=True,
    )
    run(python, "-I", "-m", "pip", "check", cwd=consumer, clean=True)
    installed = json.loads((consumer / "installed.json").read_bytes())["install"]
    entries = {entry["bom-ref"]: entry for entry in graph["components"]}
    require(len(installed) == 2, "unrecorded runtime dependency")
    for item in installed:
        meta = item["metadata"]
        ref = archive.name if meta["name"] == "volts-client" else "runtime:websockets"
        record = entries[ref]
        require(
            meta["name"] == record["name"]
            and meta["version"] == record["version"]
            and item["download_info"]["archive_info"]["hashes"]["sha256"]
            == record["hashes"][0]["content"],
            "installed Python dependency differs from inventory",
        )
    # Fail on checkout imports and exercise both forms of the installed client.
    run(python, "-I", consumer / "read_orders.py", broker, cwd=consumer, clean=True)


PYTHON = """
import asyncio
from pathlib import Path
import subprocess
import sys
import volts_client
from volts_client.testkit import VoltsTestBroker

async def read(broker):
    async with broker.client() as desk:
        if not all(desk.supports(name) for name in ["dx_read_v1","dx_query_v1"]):
            raise RuntimeError("missing negotiated read capability")
        orders = desk.topic("orders")
        reply = await desk.publish("A", {"qty":100,"state":"WORKING"})
        if reply.get("level")!="APPLIED":
            raise AssertionError(reply)
        order = await orders.get("A")
        if order.value.data["qty"]!=100 or (await orders.count()).value!=1:
            raise AssertionError("typed read mismatch")
        pages = [part async for part in orders.pages({},page_size=1)]
        if len(pages)!=1 or pages[0].value[0]!=order.value:
            raise AssertionError("page mismatch")

if not Path(volts_client.__file__).resolve().is_relative_to(Path(sys.prefix).resolve()):
    raise RuntimeError("checkout import")
with VoltsTestBroker(sys.argv[1]) as broker:
    asyncio.run(read(broker))
    subprocess.run(["node","read_orders.mjs",broker.endpoint],check=True,timeout=20)
"""


TYPESCRIPT = """
import { type Client, fixedDecimal, u64 } from "@volts/client";
import { VoltsProvider, useVoltsQuery } from "@volts/react";

export const hooks = { VoltsProvider, useVoltsQuery };
export async function read(client: Client) {
  const orders = client.topic<{ qty: number }>("orders");
  const first = await orders.get("A");
  const page = await orders.query().limit(1).get();
  const qty: number | undefined = first.row?.data.qty;
  const count: bigint = (await orders.count()).count;
  return [qty, count, page.rows[0]?.key, fixedDecimal("1.00", 12, 2), u64("100")];
}
"""


JAVASCRIPT = """
import assert from "node:assert/strict";
import {Client, fixedDecimal, u64} from "@volts/client";
import {VoltsProvider, useVoltsQuery} from "@volts/react";
assert.equal(typeof VoltsProvider,"function");
assert.equal(typeof useVoltsQuery,"function");
assert.equal(fixedDecimal("9007199254740993.00",18,2),"9007199254740993.00");
assert.equal(u64("18446744073709551615"),"18446744073709551615");
const client = await Client.connect({url:process.argv[2], hello:{rid:"hello",client:"artifact-test"}});
try {
  assert.ok(client.supports("dx_read_v1") && client.supports("dx_query_v1"));
  const orders = client.topic("orders");
  const first = await orders.get("A");
  assert.equal(first.row.data.qty,100);
  assert.equal((await orders.count()).count,1n);
  const result = await orders.query().limit(1).get();
  assert.equal(result.rows[0].key,first.row.key);
} finally {client.close();}
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--broker", required=True, type=Path)
    parser.add_argument("--wheelhouse", required=True, type=Path)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    broker = args.broker.resolve(strict=True)
    wheels = args.wheelhouse.resolve(strict=True)
    out = args.out.resolve()
    out.mkdir(parents=True, exist_ok=False)
    with TemporaryDirectory(prefix="volts-offline-sdk-") as folder:
        scratch = Path(folder)
        peers = pack_peers(scratch)
        key = stage(scratch, out, broker, peers["react"], wheels)
        packages = verify(out, key, broker)
        check_tampering(out, key, broker, packages[0])
        exercise(broker, scratch, packages, wheels, peers)
        document(
            out / "smoke.json",
            {
                "scope": "ephemeral-local-signing-test",
                "status": "verified",
                "manifestSha256": sha((out / "manifest.json").read_bytes()),
                "platform": sys.platform,
                "python": sys.version.split()[0],
                "node": run("node", "--version", cwd=scratch),
            },
        )
    print("Verified sdist, wheel, npm archives and strict TypeScript consumers")


if __name__ == "__main__":
    main()
