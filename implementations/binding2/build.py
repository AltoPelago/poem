"""Run candidate-only Rust checks without changing binding 1's dependency lock."""
import argparse
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parent


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["test", "adapter", "clippy"])
    options = parser.parse_args()
    tasks = {
        "test": ["test", "--locked"],
        "adapter": ["build", "--locked", "--example", "poem_cts"],
        "clippy": ["clippy", "--locked", "--all-targets", "--", "-D", "warnings"],
    }
    command, *flags = tasks[options.command]
    subprocess.run(["cargo", command, *flags], check=True, cwd=ROOT)


if __name__ == "__main__":
    main()
