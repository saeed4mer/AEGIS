"""Publish committed outbox ranges. A completed manifest is the checkpoint."""

import argparse
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime, timezone
from hashlib import sha256
import os
from pathlib import Path
from tempfile import mkstemp

from .store import (
    EvidenceError, EvidenceStore, Identity, SCHEMA_VERSION, SOURCE_KIND, check_unique_identities, data_name,
    is_integer, json_bytes, manifest_name, row_counts, validate_records,
)


@contextmanager
def export_lock(path):
    # Closing the handle releases this process lock after normal exit or a crash.
    with path.open("a+b") as handle:
        handle.seek(0)
        if os.name == "nt":
            import msvcrt
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def sync_directory(directory):
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def publish_file(path, content):
    """Install a fully flushed file without replacing an existing publication."""
    if path.exists():
        if path.read_bytes() != content:
            raise EvidenceError(f"Conflicting immutable file: {path.name}")
        if os.name != "nt":
            sync_directory(path.parent)
        return

    fd, name = mkstemp(prefix=".partial-", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "wb") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        if os.name == "nt":
            import ctypes
            from ctypes import wintypes
            move = ctypes.WinDLL("kernel32", use_last_error=True).MoveFileExW
            move.argtypes = (wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD)
            move.restype = wintypes.BOOL
            movefile_write_through = 0x00000008
            if not move(str(temporary.resolve()), str(path.resolve()), movefile_write_through):
                raise ctypes.WinError(ctypes.get_last_error())
        else:
            os.link(temporary, path)
            sync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def export(source, store, *, through=None):
    """Export a contiguous suffix and return the completed checkpoint (0 for explicit empty)."""
    if through is not None and not is_integer(through):
        raise ValueError("Expected a nonnegative integer export cut")
    store.root.mkdir(exist_ok=True)
    if os.name != "nt":
        sync_directory(store.root.parent)
    with export_lock(store.root / ".export.lock"):
        published = store.prefix()
        head, records = source.read_outbox(store.identity)
        validate_records(records, 1, head)
        check_unique_identities(records)
        if published.head is not None and (published.head > head or published.records != records[:published.head]):
            raise EvidenceError("Published evidence conflicts with the committed PostgreSQL prefix")
        last = head if through is None else through
        if last > head:
            raise EvidenceError(f"Export cut {last} exceeds committed source head {head}")
        if published.head is not None and last <= published.head:
            return published.head

        first = (published.head or 0) + 1
        batch = records[first - 1:last]
        payload = b"".join(json_bytes(row) for row in batch)
        digest = sha256(payload).hexdigest()
        filename = data_name(first, last, digest)
        manifest = {
            "schema_version": SCHEMA_VERSION, "identity": asdict(store.identity), "source_kind": SOURCE_KIND,
            "first_seq": first, "last_seq": last, "row_counts": row_counts(batch), "file": filename,
            "sha256": digest, "exported_at": datetime.now(timezone.utc).isoformat(),
        }
        publish_file(store.root / filename, payload)
        publish_file(store.root / manifest_name(first, last), json_bytes(manifest))
        return last


def main():
    from .source import Source

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--credentials", type=Path, required=True)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--source-id", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--through", type=int)
    args = parser.parse_args()
    store = EvidenceStore(args.evidence, Identity(args.source_id, args.run_id))
    checkpoint = export(Source.from_credentials(args.credentials), store, through=args.through)
    print(json_bytes({"identity": asdict(store.identity), "checkpoint": checkpoint}).decode(), end="")


if __name__ == "__main__":
    main()
