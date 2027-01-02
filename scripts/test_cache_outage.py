"""Linux sccache fault injection on a private ephemeral loopback port."""

import os
from pathlib import Path
import shutil
import socket
import struct
import subprocess
from tempfile import TemporaryDirectory


def reset_control(src, dest):
    with socket.socket() as server:
        server.bind(("127.0.0.1", 0))
        server.listen()
        server.settimeout(10)
        env = dict(os.environ, SCCACHE_SERVER_PORT=str(server.getsockname()[1]))
        env.pop("SCCACHE_SERVER_UDS", None)
        env.pop("SCCACHE_IGNORE_SERVER_IO_ERROR", None)
        with subprocess.Popen(
            ["sccache", shutil.which("rustc"), "--crate-type=lib", str(src), "-o", str(dest)],
            env=env, stderr=subprocess.PIPE, text=True,
        ) as child:
            peer, _ = server.accept()
            with peer:
                peer.settimeout(10)
                assert peer.recv(4)
                peer.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
            _, error = child.communicate(timeout=30)
            return child.returncode, error


def main():
    with TemporaryDirectory() as tmp:
        folder = Path(tmp)
        source = folder / "probe.rs"
        source.write_text("pub fn value() -> u32 { 7 }")
        status, err = reset_control(source, folder / "control.rlib")
        assert status and "Connection reset by peer" in err, (status, err)
        (folder / "Cargo.toml").write_text(
            '[package]\nname="probe"\nversion="0.0.1"\nedition="2021"\n'
            '[lib]\npath="probe.rs"\n'
        )
        workflow = Path(".github/workflows/ci.yml").read_text()
        assert '\n  RUSTC_WRAPPER: ""\n' in workflow
        env = dict(os.environ, RUSTC_WRAPPER="", CARGO_TARGET_DIR=str(folder / "target"))

        def compile_probe():
            return subprocess.run(
                ["cargo", "build", "--offline"], cwd=folder, env=env,
                capture_output=True, text=True, timeout=60,
            )

        for n in range(50):
            source.write_text(f"pub fn value() -> u32 {{ {n} }}")
            result = compile_probe()
            assert result.returncode == 0 and "Compiling probe" in result.stderr, result.stderr
        source.write_text('compile_error!("negative compiler control");')
        result = compile_probe()
        assert result.returncode and "negative compiler control" in result.stderr, result.stderr
        print("50/50 direct Cargo builds, both negative controls failed as expected")


if __name__ == "__main__":
    main()
