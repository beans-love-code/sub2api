"""Publish the standalone pelican board on the ingress host using an atomic HTML switch."""
import argparse
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile

ASSETS = ("board.js", "board.css")
ALL_FILES = (*ASSETS, "index.html")


def digest(data):
    return hashlib.sha256(data).hexdigest()


def atomic(path, data):
    fd, temporary = tempfile.mkstemp(prefix=".pelican-board-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
            os.fchmod(stream.fileno(), 0o644)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def request(path, status, expected=None):
    result = subprocess.run([
        "curl", "--noproxy", "*", "--silent", "--show-error", "--max-time", "10",
        "--resolve", "ddl.ddpapi.top:443:127.0.0.1", "--write-out", "\n%{http_code}",
        "https://ddl.ddpapi.top" + path
    ], check=True, capture_output=True, timeout=12)
    body, code = result.stdout.rsplit(b"\n", 1)
    if code != str(status).encode() or (expected is not None and digest(body) != expected):
        raise RuntimeError(f"Unexpected HTTP status or content at {path}: {code!r}")
    return body


def run(root, stage, expected_old, mode):
    for entry in (root, stage, root / "index.html"):
        if entry.is_symlink():
            raise ValueError(f"Unexpected symlink: {entry}")
    payload = {name: (stage / name).read_bytes() for name in ALL_FILES}
    original = (root / "index.html").read_bytes()
    backup = stage / f"index.before.{expected_old[:16]}.html"
    html = payload["index.html"]
    names = {}
    for source in ASSETS:
        old = f'/pelican-test/{source}'.encode()
        if html.count(old) != 1:
            raise ValueError(f"Expected exactly one reference to {source}")
        path = Path(source)
        fingerprint = digest(payload[source])[:16]
        name = f"{path.stem}-{fingerprint}{path.suffix}"
        names[name] = payload[source]
        html = html.replace(old, f'/pelican-test/{name}'.encode())

    if mode == "rollback":
        if not backup.is_file() or digest(backup.read_bytes()) != expected_old:
            raise ValueError("Rollback file missing or checksum mismatch")
        if original not in (html, backup.read_bytes()):
            raise ValueError("Active file no longer belongs to this release")
        atomic(root / "index.html", backup.read_bytes())
        request("/pelican-test/?embedded=1", 200, expected_old)
        request("/health", 200)
        print(f"restored {expected_old}")
        return

    if digest(original) != expected_old:
        raise ValueError("The active page changed since preflight")
    for name, data in names.items():
        target = root / name
        if target.is_symlink() or (target.exists() and target.read_bytes() != data):
            raise ValueError(f"Asset filename already taken: {name}")
    request("/health", 200)
    request("/api/v1/settings/public", 200)
    request("/pelican-test/?embedded=1", 200, expected_old)
    request("/pelican-test/api/public", 200)
    request("/pelican-test/api/admin/board", 401)
    if mode == "check":
        print(f"preflight ok: active={expected_old}; candidate={digest(html)}")
        return

    if backup.exists():
        if backup.read_bytes() != original:
            raise ValueError("Existing backup is from a different version")
    else:
        with backup.open("xb") as stream:
            stream.write(original)
            stream.flush()
            os.fsync(stream.fileno())
    if digest(backup.read_bytes()) != expected_old:
        raise RuntimeError("Could not verify the rollback file")
    for name, data in names.items():
        atomic(root / name, data)
        request(f"/pelican-test/{name}", 200, digest(data))
    if (root / "index.html").read_bytes() != original:
        raise RuntimeError("The live page changed while staging assets")
    atomic(root / "index.html", html)
    try:
        request("/pelican-test/?embedded=1", 200, digest(html))
        request("/pelican-test/", 200, digest(html))
        request("/pelican-test/api/public", 200)
        request("/pelican-test/api/admin/board", 401)
        request("/health", 200)
        request("/api/v1/settings/public", 200)
    except Exception:
        atomic(root / "index.html", original)
        request("/pelican-test/?embedded=1", 200, expected_old)
        raise
    print(f"published {digest(html)}; rollback={backup}")
    print("assets: " + ", ".join(names))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("check", "publish", "rollback"))
    parser.add_argument("stage", type=Path)
    parser.add_argument("expected_old")
    args = parser.parse_args()
    run(Path("/var/www/sub2api-pelican"), args.stage, args.expected_old, args.mode)


if __name__ == "__main__":
    main()
