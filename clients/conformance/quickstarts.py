"""Exercise the SDK examples after the conformance builds."""
import asyncio
import os
from pathlib import Path
import subprocess

from run import broker, ROOT


async def main():
    os.chdir(ROOT)
    lib = Path(os.environ.get("CARGO_TARGET_DIR", "target")).resolve() / "debug"
    for sdk, cc in (("c", "cc"), ("cpp", "c++")):
        subprocess.run([cc, "-Icrates/volts-ffi/include", f"clients/{sdk}/quickstart.{sdk}",
                        f"-L{lib}", f"-Wl,-rpath,{lib}", "-lvolts_ffi", "-o", f"target/demo-{sdk}"],
                       check=True)
    examples = [
        ["python3", "clients/python/quickstart.py"],
        ["java", "-cp", "target/java/*", "clients/java/Quickstart.java"],
        ["dotnet", "run", "--project", "clients/csharp/Quickstart", "--"],
        ["go", "run", "./cmd/quickstart"],
        ["target/demo-c"],
        ["target/demo-cpp"],
        ["node", "clients/conformance/quickstart.mjs"],
        ["node", "clients/react/quickstart.mjs"],
    ]
    for command in examples:
        print("Running", *command, flush=True)
        async with broker({}) as url:
            cwd = ROOT / "clients/go" if command[0] == "go" else ROOT
            await asyncio.to_thread(subprocess.run, [*command, url], cwd=cwd, check=True, timeout=120)


if __name__ == "__main__":
    asyncio.run(main())
