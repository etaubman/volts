"""Build private Linux SDK artifacts twice, compare bytes and retain one set."""
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import tomllib
from zipfile import ZIP_DEFLATED, ZipFile, ZipInfo

ROOT = Path(__file__).resolve().parents[2]
VERSION = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["package"]["version"]
LICENSE = (ROOT / "LICENSE").read_bytes()


def run(*cmd, cwd=ROOT):
    subprocess.run(cmd, cwd=cwd, check=True)


def archive(path, entries):
    with ZipFile(path, "w") as output:
        for name, data in sorted(entries.items()):
            entry = ZipInfo(name)  # Fixed ZIP epoch, independent of checkout time.
            entry.external_attr = 0o100644 << 16
            output.writestr(entry, data, compress_type=ZIP_DEFLATED)


def nuget(out, work):
    run("dotnet", "pack", "clients/csharp/Volts", "-c", "Release", "--source", out,
        "-o", work, f"-p:PackageVersion={VERSION}", "-p:ContinuousIntegrationBuild=true",
        f"-p:PathMap={work}=/src", cwd=work)
    package, = work.glob("*.nupkg")
    with ZipFile(package) as source:
        entries = {name: source.read(name) for name in source.namelist()}
    # NuGet creates random OPC relationship IDs and a random properties filename.
    props, = [name for name in entries if name.endswith(".psmdcp")]
    fixed = props.rsplit("/", 1)[0] + "/volts.psmdcp"
    entries[fixed] = entries.pop(props)
    ids = iter([b'Id="manifest"', b'Id="metadata"'])
    entries["_rels/.rels"] = re.sub(rb'Id="[^"]+"', lambda _: next(ids),
                                    entries["_rels/.rels"].replace(props.encode(), fixed.encode()))
    if entries["LICENSE"] != LICENSE or not entries["lib/net8.0/Volts.dll"]:
        raise ValueError("Incomplete .NET package")
    archive(out / package.name, entries)


def maven(out, work):
    dependency = ROOT / "target/java/gson-2.13.2.jar"
    if dependency.is_file():
        (work / "target/java").mkdir(parents=True)
        shutil.copyfile(dependency, work / "target/java" / dependency.name)
    run("bash", "clients/java/build.sh", cwd=work)
    folder = out / "maven/local/volts/volts-client" / VERSION
    folder.mkdir(parents=True)
    stem = folder / f"volts-client-{VERSION}"
    classes = work / "target/java/classes"
    entries = {str(p.relative_to(classes)): p.read_bytes() for p in classes.rglob("*.class")}
    if "volts/client/VoltsSession.class" not in entries:
        raise ValueError("Missing client classes")
    archive(f"{stem}.jar", {**entries, "LICENSE": LICENSE})
    Path(f"{stem}.pom").write_text(f"""<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>local.volts</groupId>
  <artifactId>volts-client</artifactId>
  <version>{VERSION}</version>
  <licenses><license><name>MIT</name></license></licenses>
  <dependencies><dependency>
    <groupId>com.google.code.gson</groupId>
    <artifactId>gson</artifactId>
    <version>2.13.2</version>
  </dependency></dependencies>
</project>
""")


def go_proxy(out, work):
    source = work / "clients/go"
    module = (source / "go.mod").read_text().split()[1]
    version = "v" + VERSION
    index = out / "go" / module / "@v"
    index.mkdir(parents=True)
    (index / "list").write_text(version + "\n")
    (index / f"{version}.info").write_text(json.dumps(
        {"Version": version, "Time": "2000-01-01T00:00:00Z"}))
    shutil.copyfile(source / "go.mod", index / f"{version}.mod")
    entries = {str(p.relative_to(source)): p.read_bytes() for p in source.rglob("*") if p.is_file()}
    entries["LICENSE"] = LICENSE
    archive(index / f"{version}.zip", {f"{module}@{version}/{k}": v for k, v in entries.items()})


def build(out, work):
    out.mkdir()
    shutil.copyfile(ROOT / "LICENSE", work / "LICENSE")
    for sdk in ("python", "java", "csharp", "go", "typescript", "react"):
        shutil.copytree(ROOT / "clients" / sdk, work / "clients" / sdk,
                        ignore=shutil.ignore_patterns("node_modules", "dist", "build", "bin", "obj",
                                                      "*.egg-info", "__pycache__", ".venv"))
    for sdk in ("typescript", "react"):
        folder = work / "clients" / sdk
        (folder / "LICENSE").write_bytes(LICENSE)
        run("npm", "ci", "--ignore-scripts", "--no-audit", cwd=folder)
        run("npm", "run", "build", cwd=folder)
        run("npm", "pack", "--ignore-scripts", "--silent", "--pack-destination", out, cwd=folder)
    run("python3", "-m", "build", "--wheel", "--no-isolation", "--outdir", out,
        cwd=work / "clients/python")
    maven(out, work)
    nuget(out, work)
    go_proxy(out, work)
    # Separate target trees force an independent native build for each archive.
    target = work / "native"
    run("cargo", "build", "--locked", "--target-dir", target, "-p", "volts-ffi")
    native = {"LICENSE": LICENSE, "include/volts.h": (ROOT / "crates/volts-ffi/include/volts.h").read_bytes(),
              "lib/libvolts_ffi.so": (target / "debug/libvolts_ffi.so").read_bytes()}
    for sdk in ("c", "cpp"):
        if sdk == "cpp":
            native["include/volts.hpp"] = (ROOT / "clients/cpp/volts.hpp").read_bytes()
        archive(out / f"volts-{sdk}-{VERSION}-linux-{os.uname().machine}.zip", native)


def digest(folder):
    return {str(p.relative_to(folder)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(folder.rglob("*")) if p.is_file()}


def main():
    os.environ.update(SOURCE_DATE_EPOCH="946684800", TZ="UTC", DOTNET_CLI_TELEMETRY_OPTOUT="1",
                      CARGO_PROFILE_DEV_DEBUG="0", CARGO_INCREMENTAL="0")
    with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
        a, b = Path(first), Path(second)
        build(a / "packages", a)
        build(b / "packages", b)
        left, right = digest(a / "packages"), digest(b / "packages")
        if left != right:
            raise ValueError([name for name in left.keys() | right.keys() if left.get(name) != right.get(name)])
        dest = ROOT / "target/sdk-packages"
        dest.mkdir(parents=True, exist_ok=True)
        for name in left:
            target = dest / name
            target.parent.mkdir(exist_ok=True, parents=True)
            shutil.copyfile(a / "packages" / name, target)
        (dest / "SHA256SUMS").write_text("".join(f"{value}  {key}\n" for key, value in left.items()))
        print(f"Matched {len(left)} files across two builds.")


if __name__ == "__main__":
    main()
