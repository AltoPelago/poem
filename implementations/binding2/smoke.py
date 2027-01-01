"""Verify generated POEM JavaScript against the packaged binding 2 providers."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent
TS = ROOT.parent / "typescript"
SNAPSHOT = "poem-cts-v1-snapshot-0.3"


def stage(work):
    packages = Path(os.environ["AEON_NPM_ARCHIVES"]).resolve(strict=True)
    archives = [
        packages / f"altopelago-aeon-{name}-0.22.0-rc.1.tgz"
        for name in ("lexer", "parser", "aes", "annotation-stream", "core")
    ]
    archives.append(Path(os.environ["SANSA_NPM_ARCHIVE"]).resolve(strict=True))
    # Keep the frozen codec for binding 1. Only the explicitly supplied provider
    # and source adapter resolve the RC packages.
    runtime = work / "typescript"
    shutil.copytree(TS / "dist", runtime / "dist")
    for name in ("package.json", "package-lock.json"):
        shutil.copyfile(TS / name, runtime / name)
    flags = ["--ignore-scripts", "--no-audit", "--no-fund"]
    subprocess.run(["npm", "ci", "--omit=dev", *flags], cwd=runtime, check=True)
    tests = work / "binding2"
    tests.mkdir()
    (tests / "package.json").write_text('{"private":true}\n')
    subprocess.run(["npm", "install", "--offline", "--cache", work / "cache", *flags, *archives],
                   cwd=tests, check=True)
    for source in ROOT.glob("*.mjs"):
        shutil.copyfile(source, tests / source.name)


def main():
    subprocess.run(["npm", "run", "build"], cwd=TS, check=True)
    with tempfile.TemporaryDirectory(prefix="poem-binding2-") as directory:
        work = Path(directory)
        stage(work)
        environment = dict(os.environ, POEM_PROVIDER="installed")
        subprocess.run(["node", "--test", "binding2/binding.test.mjs"],
                       cwd=work, env=environment, check=True)
        if "CTS_ROOT" in os.environ:
            runner = Path(os.environ["CTS_ROOT"]).resolve(strict=True) / "runners/run_downstream.py"
            specs = Path(os.environ["AEONITE_SPECS_ROOT"]).resolve(strict=True)
            subprocess.run(["python3", "-B", runner, "--lane", "poem", "--snapshot", SNAPSHOT,
                            "--specs-root", specs, "--sut", "node", "binding2/poem-cts.mjs"],
                           cwd=work, env=environment, check=True)


if __name__ == "__main__":
    main()
