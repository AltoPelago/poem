"""Dispatch a public adapter case to one of the five native profile drivers."""
import hashlib
import json
import subprocess
import sys
from pathlib import Path
from threading import Thread

ROOT = Path(__file__).resolve().parent
NAMES = {
    "ts": (
        "public-adapter.mjs", "http-cts.mjs", "public-websocket-adapter.mjs",
        "public-websocket-staged-adapter.mjs", "session-cts.mjs",
    ),
    "rust": (
        "public_cts", "http_staged_cts", "public_websocket_cts",
        "public_websocket_staged_cts", "websocket_session_cts",
    ),
}

def revision(language):
    impl = ROOT / "implementations"
    if language == "ts":
        files = [impl / "typescript" / name for name in (*NAMES[language], "package-lock.json")]
    else:
        rust = impl / "rust"
        files = [rust / "examples" / (name + ".rs") for name in NAMES[language]]
        files += [rust / name for name in (
            "Cargo.toml", "Cargo.lock", "src/http/mod.rs", "src/http/client.rs",
            "src/websocket/mod.rs", "src/websocket/session.rs",
        )]
    return hashlib.sha256(b"".join(
        str(path.relative_to(ROOT)).encode() + b"\0" + hashlib.sha256(path.read_bytes()).digest()
        for path in sorted([Path(__file__).resolve(), *files])
    )).hexdigest()

def run(language):
    first = sys.stdin.buffer.readline(32769)
    case = json.loads(first)["case_id"]
    profile = next(
        (number for prefix, number in (
            ("http/staged-", 1), ("websocket/staged-", 3),
            ("websocket/session-", 4), ("websocket/", 2), ("http/", 0), ("decode/", 0),
        ) if case.startswith(prefix)),
        None,
    )
    if profile is None:
        raise ValueError(f"unknown qualification case {case}")
    impl = ROOT / "implementations"
    name = NAMES[language][profile]
    command = (["node", str(impl / "typescript" / name)] if language == "ts" else
               [str(impl / "rust/target/debug/examples" / name)])
    with subprocess.Popen(command, stdin=subprocess.PIPE) as native:
        def forward():
            try:
                with native.stdin as destination:
                    destination.write(first)
                    destination.flush()
                    for line in sys.stdin.buffer:
                        destination.write(line)
                        destination.flush()
            except BrokenPipeError:
                pass
        Thread(target=forward, daemon=True).start()
        return native.wait()

if __name__ == "__main__":
    if sys.argv[1] == "revision":
        print(revision(sys.argv[2]))
    else:
        raise SystemExit(run(sys.argv[1]))
