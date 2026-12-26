"""Run candidate-only Rust checks without changing binding 1's dependency lock."""
import argparse
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["test", "adapter", "clippy"])
    options = parser.parse_args()
    config = []
    for package, variable, suffix in [
        ("altopelago-aeon-core", "AEON_ROOT", "crates/aeon-core"),
        ("altopelago-aes-telex", "AES_ROOT", ""),
    ]:
        path = (Path(os.environ[variable]) / "implementations/rust" / suffix).resolve(strict=True)
        if not path.is_dir():
            raise ValueError(variable)
        config.extend(["--config", f"patch.crates-io.{package}.path={json.dumps(str(path), ensure_ascii=False)}"])
    tasks = {
        "test": ["test", "--locked"],
        "adapter": ["build", "--locked", "--example", "poem_cts"],
        "clippy": ["clippy", "--locked", "--all-targets", "--", "-D", "warnings"],
    }
    command, *flags = tasks[options.command]
    subprocess.run(["cargo", command, *config, *flags], check=True, cwd=ROOT)


if __name__ == "__main__":
    main()
