"""Build private SDK packages, then compile consumers outside the source tree.

Run after scripts/test-dx-sdks.sh. Uses local caches and a private broker.
The Go module proxy, Cargo patches and NuGet source exist only for this run.
"""

import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import shutil
import shlex
import subprocess
import sys
import tarfile
from tempfile import TemporaryDirectory
import tomllib
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
VERSION = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["package"][
    "version"
]
sys.path.insert(0, str(ROOT / "clients/python"))
from volts_client.testkit import VoltsTestBroker  # noqa: E402


def run(*args, cwd, env=None):
    print(Path(args[0]).name, *args[1:3], flush=True)
    subprocess.run(args, cwd=cwd, env=env, check=True, timeout=360)


def rust(work, out):
    names = ["volts-types", "volts-instrument", "volts-protocol", "volts-client"]
    version = VERSION
    packages = [arg for name in names for arg in ("-p", name)]
    # None of the sibling packages are in the public index. Verify them together
    # below, using only the extracted archives for the private dependencies.
    run(
        "cargo",
        "package",
        "--offline",
        "--no-verify",
        "--exclude-lockfile",
        "--target-dir",
        work / "pack",
        *packages,
        cwd=ROOT,
    )
    installed = work / "installed"
    installed.mkdir()
    manifest = f"""[package]
name = "consumer"
version = "0.1.0"
edition = "2021"

[dependencies]
volts-client = "={version}"
tokio = {{ version = "1", features = ["rt", "macros"] }}

[patch.crates-io]
"""
    for name in names:
        stem = f"{name}-{version}"
        archive = out / (stem + ".crate")
        shutil.copy2(work / "pack/package" / archive.name, archive)
        with tarfile.open(archive) as tar:
            tar.extractall(installed, filter="data")
        metadata = tomllib.loads((installed / stem / "Cargo.toml").read_text())
        for dep, info in metadata["dependencies"].items():
            if "path" in info or (
                dep in names and info.get("version") != "=" + version
            ):
                raise ValueError(f"unpackaged Rust dependency {dep}")
        manifest += f'{name} = {{ path = "installed/{stem}" }}\n'
    (work / "Cargo.toml").write_text(manifest)
    shutil.copy2(ROOT / "Cargo.lock", work)
    (work / "src").mkdir()
    (work / "src/main.rs").write_text(RUST)
    # Ignore workspace build paths. Registry dependency sources may be cached.
    env = dict(
        os.environ, CARGO_TARGET_DIR=str(work / "target"), CARGO_NET_OFFLINE="true"
    )
    run("cargo", "build", "--offline", cwd=work, env=env)
    return [work / "target/debug/consumer"]


RUST = """
use volts_client::failover::{FailoverClient, FailoverConfig};

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let url = std::env::args().nth(1).unwrap();
    let mut client = FailoverClient::connect_dx(FailoverConfig::new([url])).await.unwrap();
    let row = client.topic("orders").get("A").await.unwrap().value.unwrap();
    assert_eq!(row.data["qty"], 100);
}
"""


def native(work, out, binaries):
    if not sys.platform.startswith("linux"):
        raise RuntimeError(
            "The .so archive check requires a Linux producer and consumer"
        )
    package = work / "sdk"
    include = package / "include"
    include.mkdir(parents=True)
    (package / "lib/pkgconfig").mkdir(parents=True)
    (package / "bin").mkdir()
    shutil.copy2(ROOT / "crates/volts-ffi/include/volts.h", include)
    shutil.copy2(ROOT / "clients/cpp/volts.hpp", include)
    shutil.copy2(binaries / "libvolts_ffi.so", package / "lib")
    shutil.copy2(binaries / "volts", package / "bin")
    shutil.copy2(ROOT / "LICENSE", package)
    version = VERSION
    (package / "lib/pkgconfig/volts.pc").write_text(
        "prefix=${pcfiledir}/../..\nName: Volts\nDescription: Volts client ABI\n"
        f"Version: {version}\n"
        + "Libs: -L${prefix}/lib -lvolts_ffi\nCflags: -I${prefix}/include\n"
    )
    archive = out / f"volts-{version}-linux-{os.uname().machine}.tar.gz"
    with tarfile.open(archive, "w:gz") as tar:
        tar.add(package, arcname="volts")
    prefix = work / "prefix"
    with tarfile.open(archive) as tar:
        tar.extractall(prefix, filter="data")
    lib = prefix / "volts/lib"
    env = dict(os.environ, PKG_CONFIG_LIBDIR=str(lib / "pkgconfig"), PKG_CONFIG_PATH="")
    flags = subprocess.check_output(
        ["pkg-config", "--cflags", "--libs", "volts"], env=env, text=True
    )
    commands = []
    for sdk, compiler, standard, ext in [
        ("c", "cc", "c11", "c"),
        ("cpp", "g++", "c++17", "cpp"),
    ]:
        src = shutil.copy2(ROOT / f"clients/{sdk}/dx_live.{ext}", work)
        exe = work / sdk
        run(
            compiler,
            "-std=" + standard,
            "-Wall",
            "-Wextra",
            "-Werror",
            src,
            *shlex.split(flags),
            "-Wl,-rpath," + str(lib),
            "-o",
            exe,
            cwd=work,
        )
        commands.append([exe])
    return commands


def java(work, out):
    # build.sh already checked the pinned Gson digest. The application sees only jars.
    (dependency,) = (ROOT / "target/java").glob("gson-*.jar")
    gson = shutil.copy2(dependency, work)
    jar = shutil.copy2(ROOT / "target/java/volts.jar", out)
    with ZipFile(jar) as bundle:
        if "LICENSE" not in bundle.namelist() or any(
            name.endswith("Test.class") for name in bundle.namelist()
        ):
            raise ValueError("Check the license and production classes in volts.jar")
    source = shutil.copy2(ROOT / "clients/java/tests/DxLiveTest.java", work)
    cp = os.pathsep.join([str(jar), str(gson), str(work)])
    run("javac", "--release", "17", "-cp", cp, source, cwd=work)
    return ["java", "-ea", "-cp", cp, "DxLiveTest"]


def dotnet(work, out):
    version = "0.0.0-local.1"
    env = dict(
        os.environ,
        NUGET_PACKAGES=str(work / "cache"),
        DOTNET_CLI_TELEMETRY_OPTOUT="1",
        DOTNET_GENERATE_ASPNET_CERTIFICATE="false",
        DOTNET_SKIP_FIRST_TIME_EXPERIENCE="1",
    )
    run(
        "dotnet",
        "pack",
        ROOT / "clients/csharp/Volts/Volts.csproj",
        "-c",
        "Release",
        "--source",
        out,
        "-o",
        out,
        "-p:PackageVersion=" + version,
        "-p:IncludeSymbols=true",
        "-p:SymbolPackageFormat=snupkg",
        "-p:GenerateDocumentationFile=true",
        "-p:NoWarn=1591",
        cwd=work,
        env=env,
    )
    with ZipFile(out / f"Volts.{version}.nupkg") as bundle:
        for name in ["LICENSE", "lib/net8.0/Volts.dll", "lib/net8.0/Volts.xml"]:
            if not bundle.read(name):
                raise ValueError(f"Missing {name}")
    with ZipFile(out / f"Volts.{version}.snupkg") as symbols:
        if not symbols.read("lib/net8.0/Volts.pdb"):
            raise ValueError("Missing portable debug information")
    shutil.copy2(ROOT / "clients/csharp/Volts.Tests/DxLiveTest.cs", work)
    (work / "Consumer.csproj").write_text(f"""<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <TargetFramework>net8.0</TargetFramework>
    <OutputType>Exe</OutputType>
    <ImplicitUsings>enable</ImplicitUsings>
    <Nullable>enable</Nullable>
  </PropertyGroup>
  <ItemGroup>
    <PackageReference Include="Volts" Version="[{version}]" />
  </ItemGroup>
</Project>
""")
    run("dotnet", "restore", "--source", out, "--no-cache", cwd=work, env=env)
    run("dotnet", "build", "--no-restore", cwd=work, env=env)
    return ["dotnet", work / "bin/Debug/net8.0/Consumer.dll"]


def go(work, out):
    source = ROOT / "clients/go"
    mod = (source / "go.mod").read_text()
    module = mod.splitlines()[0].split()[1]
    version = "v0.0.0-local.1"
    proxy = work / "proxy"
    index = proxy / module / "@v"
    index.mkdir(parents=True)
    (index / "list").write_text(version + "\n")
    (index / (version + ".info")).write_text(
        json.dumps({"Version": version, "Time": "1970-01-01T00:00:00Z"})
    )
    shutil.copy2(source / "go.mod", index / (version + ".mod"))
    archive = out / "volts-go.zip"
    with ZipFile(archive, "w") as bundle:
        for f in [
            source / "go.mod",
            source / "go.sum",
            ROOT / "LICENSE",
            *source.glob("*.go"),
        ]:
            if not f.name.endswith("_test.go"):
                bundle.write(f, f"{module}@{version}/{f.name}")
    shutil.copy2(archive, index / (version + ".zip"))
    sample = work / "consumer"
    sample.mkdir()
    (sample / "go.mod").write_text(
        f"module example.test/desk\n\ngo 1.23.0\n\nrequire {module} {version}\n"
    )
    shutil.copy2(source / "go.sum", sample)
    (sample / "main.go").write_text(GO.replace("MODULE", module))
    # Supply the locked third-party module through a read-only file proxy.
    cache = Path(
        subprocess.check_output(["go", "env", "GOMODCACHE"], text=True).strip()
    )
    env = dict(
        os.environ,
        GOPROXY=proxy.as_uri() + "," + (cache / "cache/download").as_uri(),
        GOWORK="off",
        GONOSUMDB=module,
        GOMODCACHE=str(work / "cache"),
        GOTOOLCHAIN="local",
    )
    run("go", "mod", "tidy", cwd=sample, env=env)
    run("go", "mod", "verify", cwd=sample, env=env)
    run("go", "build", "-mod=readonly", "-o", work / "desk", ".", cwd=sample, env=env)
    return [work / "desk"]


GO = """
package main

import (
    "context"
    "os"
    "time"
    volts "MODULE"
)

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
    defer cancel()
    client, err := volts.Connect(ctx, os.Args[1], "")
    if err != nil { panic(err) }
    defer client.Close()
    type Order struct{ Qty int }
    row, err := volts.OpenTopic[Order](client, "orders").Get(ctx, "A")
    if err != nil { panic(err) }
    if row.Value == nil || row.Value.Data.Qty != 100 { panic("wrong installed Go row") }
}
"""


async def seed(broker):
    async with broker.client() as client:
        for key, qty in [("A", 100), ("B", 200), ("C", 100)]:
            receipt = await client.publish(key, {"qty": qty, "state": "WORKING"})
            if receipt["level"] != "APPLIED":
                raise ValueError(receipt)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--bin-dir",
        type=Path,
        required=True,
        help="Cargo output directory for this host",
    )
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument(
        "bindings", choices=["rust", "native", "go", "java", "dotnet"], nargs="+"
    )
    args = parser.parse_args()
    binaries = args.bin_dir.resolve(strict=True)
    destination = args.out.resolve()
    destination.mkdir(parents=True, exist_ok=False)
    with TemporaryDirectory(prefix="volts-install-") as scratch:
        root = Path(scratch)
        commands = []
        for name in args.bindings:
            work = root / name
            work.mkdir()
            if name == "native":
                commands.extend(native(work, destination, binaries))
            else:
                build = {"rust": rust, "java": java, "dotnet": dotnet, "go": go}[name]
                commands.append(build(work, destination))
        suffix = ".exe" if os.name == "nt" else ""
        with VoltsTestBroker(binaries / ("volts-broker" + suffix)) as broker:
            asyncio.run(seed(broker))
            for command in commands:
                run(*command, broker.endpoint, cwd=root)
            if "native" in args.bindings:
                cli = root / "native/prefix/volts/bin/volts"
                data = subprocess.check_output(
                    [cli, "--endpoint", broker.endpoint, "get", "orders", "A"],
                    cwd=root,
                    text=True,
                    timeout=20,
                )
                if json.loads(data)["row"]["data"]["qty"] != 100:
                    raise ValueError("installed CLI returned an unexpected image")
    hashes = {}
    for f in sorted(destination.iterdir()):
        with f.open("rb") as stream:
            hashes[f.name] = hashlib.file_digest(stream, "sha256").hexdigest()
    (destination / "installs.json").write_text(
        json.dumps(
            {
                "scope": "private-install-test",
                "status": "verified",
                "revision": subprocess.check_output(
                    ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True
                ).strip(),
                "platform": sys.platform,
                "bindings": args.bindings,
                "sha256": hashes,
            },
            indent=2,
        )
        + "\n",
        encoding="utf8",
    )
    print("Installed and exercised:", ", ".join(args.bindings))


if __name__ == "__main__":
    main()
