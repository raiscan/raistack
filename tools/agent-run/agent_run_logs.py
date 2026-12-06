"""Append-only JSONL logs kept indefinitely as gzip-compressed segments.

A writer appends to the live log while holding its own lock. Once the live
log passes its size limit the writer renames it to ``<stem>-<ns>.jsonl``
under that same lock, then compresses pending segments to
``<stem>-<ns>.jsonl.gz`` outside it, so other writers wait for a rename, not
for gzip. Readers see segments oldest first, then the live log. A segment
caught between steps by a crash is read uncompressed and compressed by the
next rotation.
"""
import fcntl
import gzip
import json
import os
from pathlib import Path
import re
import shutil
import time

SEGMENT = re.compile(r"-(\d+)\.jsonl(\.gz)?$")


def stem(name):
    return name.removesuffix(".jsonl")


def segments(root, name):
    """Archived segments of a log, oldest first, preferring compressed copies."""
    found = {}
    for path in Path(root).glob(f"{stem(name)}-*.jsonl*"):
        match = SEGMENT.search(path.name)
        if not match or path.name != f"{stem(name)}-{match.group(1)}.jsonl{match.group(2) or ''}":
            continue
        key = int(match.group(1))
        if match.group(2) or key not in found:
            found[key] = path
    return [found[key] for key in sorted(found)]


def paths(root, name):
    return [*segments(root, name), Path(root) / name]


def open_text(path):
    return gzip.open(path, "rt", encoding="utf-8") if path.suffix == ".gz" else open(path, encoding="utf-8")


def records(root, name, since=None):
    """Yield JSON objects from every segment and the live log, oldest first.

    With ``since``, segments last written before it are skipped: a segment's
    mtime is no earlier than its newest record.
    """
    for path in paths(root, name):
        try:
            if since is not None and path.name != name and path.stat().st_mtime < since:
                continue
            with open_text(path) as log:
                for line in log:
                    try:
                        item = json.loads(line)
                    except ValueError:
                        continue  # A killed writer can leave a partial record.
                    if isinstance(item, dict):
                        yield item
        except (OSError, EOFError):
            continue  # A segment removed or compressed while reading, or truncated gzip.


def rotate(root, name, size, limit):
    """Rename a full live log into a pending segment. Call under the writer's lock."""
    if size < limit:
        return False
    try:
        os.rename(Path(root) / name, Path(root) / f"{stem(name)}-{time.time_ns()}.jsonl")
    except FileNotFoundError:
        return False
    return True


def compress(root, name):
    """Compress pending segments. Only one process compresses at a time."""
    root = Path(root)
    fd = os.open(root / f"{stem(name)}-archive.lock", os.O_RDWR | os.O_CREAT, 0o600)
    with os.fdopen(fd) as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
        for path in root.glob(f"{stem(name)}-*.jsonl"):
            if not SEGMENT.search(path.name):
                continue
            target = path.with_name(path.name + ".gz")
            if not target.exists():
                partial = target.with_name(target.name + ".tmp")
                out = os.open(partial, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
                with open(path, "rb") as source, os.fdopen(out, "wb") as raw, \
                        gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as packed:
                    shutil.copyfileobj(source, packed, 1 << 20)
                os.utime(partial, (os.stat(path).st_atime, os.stat(path).st_mtime))
                partial.replace(target)
            path.unlink(missing_ok=True)
