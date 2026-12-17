"""Reproduce the two full public snapshot 0.1 reference receipts."""

from __future__ import annotations

import argparse
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

TOOLS = Path(__file__).resolve().parent
REPOSITORY = TOOLS.parents[1]
REFERENCE = "33b2809f9eaead478a3eb6f3040c4555710c1134"
SNAPSHOT = "poem-cts-v1-snapshot-0.1"
RUST_EXAMPLES = (
    "public_cts", "http_staged_cts", "public_websocket_cts",
    "public_websocket_staged_cts", "websocket_session_cts",
)
DRIVERS = {
    "ts": ("typescript", "adeb32c7434cd970aa3fb5d9e4648d3e33f6bdb13d69f7441839a268af0cc1b9"),
    "rust": ("rust", "ea4adbd856c605ffea996dd7c4e7e6e80b72b12f6ceeb55e270ae1fe23719b45"),
}


def build(source: Path, env: dict[str, str]) -> None:
    typescript = source / "implementations/typescript"
    rust_target = source / "implementations/rust/target"
    subprocess.run(["npm", "--prefix", str(typescript), "ci", "--ignore-scripts", "--no-audit", "--no-fund"],
                   check=True, cwd=source, env=env)
    subprocess.run(["npm", "--prefix", str(typescript), "run", "build"], check=True, cwd=source, env=env)
    subprocess.run([
        "cargo", "build", "--locked", "--manifest-path", "implementations/rust/Cargo.toml",
        "--target-dir", str(rust_target), "--target", "host-tuple",
        *(argument for name in RUST_EXAMPLES for argument in ("--example", name)),
    ], check=True, cwd=source, env=env)
    # Keep the sealed driver launcher path independent of the host triple.
    (host_examples,) = rust_target.glob("*/debug/examples")
    driver_path = rust_target / "debug/examples"
    driver_path.mkdir(parents=True, exist_ok=True)
    for name in RUST_EXAMPLES:
        (host_examples / name).replace(driver_path / name)


def verify(source: Path, runner: Path, specs: Path, receipts: Path, env: dict[str, str]) -> int:
    statuses = []
    for driver, (name, expected_digest) in DRIVERS.items():
        adapter = [sys.executable, str(source / "dispatch.py")]
        digest = subprocess.check_output([*adapter, "revision", driver], text=True, cwd=source).strip()
        if digest != expected_digest:
            raise ValueError(f"{name} adapter inputs differ from the recorded qualification")
        with (receipts / f"{name}-0.1.json").open("x") as output:
            result = subprocess.run([
                sys.executable, str(runner), "--specs-root", str(specs), "--snapshot", SNAPSHOT,
                "--qualify", "full", "--sut", shlex.join([*adapter, driver]),
                "--implementation-revision", REFERENCE, "--adapter-revision", digest,
            ], stdout=output, cwd=source, env=env)
        statuses.append(result.returncode)
    return 1 if any(statuses) else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cts-root", type=Path, required=True)
    parser.add_argument("--specs-root", type=Path, required=True)
    parser.add_argument("--receipts", type=Path, required=True, help="new directory for the two receipts")
    args = parser.parse_args()
    runners = args.cts_root.resolve() / "runners"
    sys.path.insert(0, str(runners))
    from run_poem import stage_reference

    with tempfile.TemporaryDirectory(prefix="poem-cts-0.1-") as tmp:
        source = Path(tmp).resolve()
        service_scratch = source / "service-scratch"
        service_scratch.mkdir()
        env = dict(os.environ, TMPDIR=str(service_scratch), NODE_COMPILE_CACHE=str(source / "node-compile-cache"))
        env["CARGO_BUILD_BUILD_DIR"] = str(source / "cargo-build")
        stage_reference(REPOSITORY, REFERENCE, source)
        shutil.copytree(TOOLS / "drivers", source, dirs_exist_ok=True)
        subprocess.run(["git", "apply", str(TOOLS / "rust-test-support.patch")], check=True, cwd=source)
        build(source, env)
        receipts = args.receipts.resolve()
        receipts.mkdir()
        return verify(source, runners / "run_poem.py", args.specs_root.resolve(), receipts, env)


if __name__ == "__main__":
    raise SystemExit(main())
