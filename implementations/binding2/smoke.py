"""Verify generated POEM JavaScript against explicitly packed AEON dependencies."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parent
TS = ROOT.parent / "typescript"
PACKAGES = Path(os.environ["AEON_ROOT"]).resolve(strict=True) / "implementations/typescript/packages"


def main():
    subprocess.run(["npm", "run", "build"], cwd=TS, check=True)
    with tempfile.TemporaryDirectory(prefix="poem-binding2-") as directory:
        work = Path(directory)
        for package in ("lexer", "parser", "aes", "annotation-stream", "core"):
            subprocess.run(["pnpm", "pack", "--pack-destination", directory],
                           cwd=PACKAGES / package, check=True)
        for name in ("package.json", "package-lock.json"):
            shutil.copyfile(TS / name, work / name)
        archives = sorted(work.glob("*.tgz"))
        if len(archives) != 5:
            raise RuntimeError("Expected all five candidate archives")
        subprocess.run(["npm", "install", "--ignore-scripts", "--no-audit", "--no-fund", *archives],
                       cwd=work, check=True)
        shutil.copytree(TS / "dist", work / "typescript/dist")
        tests = work / "binding2"
        tests.mkdir()
        for source in ROOT.glob("*.mjs"):
            shutil.copyfile(source, tests / source.name)
        environment = dict(os.environ, POEM_PROVIDER="installed")
        subprocess.run(["node", "--test", "binding2/binding.test.mjs"],
                       cwd=work, env=environment, check=True)
        if "CTS_ROOT" in os.environ:
            runner = Path(os.environ["CTS_ROOT"]).resolve(strict=True) / "runners/run_downstream.py"
            specs = Path(os.environ["AEONITE_SPECS_ROOT"]).resolve(strict=True)
            subprocess.run(["python3", "-B", runner, "--lane", "poem", "--specs-root", specs,
                            "--sut", "node", "binding2/poem-cts.mjs"],
                           cwd=work, env=environment, check=True)


if __name__ == "__main__":
    main()
