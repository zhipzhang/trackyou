"""Atomic JSON I/O, UTC timestamps, and POSIX exclusive file locking."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from trackyou.errors import LockContentionError
from trackyou.paths import normalize_lexical_path

try:
    import fcntl
except ImportError:  # pragma: no cover - non-POSIX fallback
    fcntl = None  # type: ignore[assignment]


def utc_now_iso() -> str:
    """Return the current UTC timestamp as an ISO-8601 string with ``Z`` suffix."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _fsync_directory(directory: Path) -> None:
    """Best-effort ``fsync`` on ``directory`` so atomic renames survive power loss."""
    if not hasattr(os, "O_DIRECTORY"):
        return
    try:
        dir_fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return
    try:
        os.fsync(dir_fd)
    except OSError:
        pass
    finally:
        os.close(dir_fd)


def atomic_write_text(path: Path | str, content: str) -> Path:
    """Write UTF-8 text atomically via a same-directory temp file, ``fsync``, and ``os.replace``."""
    target = normalize_lexical_path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    mode = target.stat().st_mode & 0o777 if target.exists() else 0o644

    fd, tmp_name = tempfile.mkstemp(
        dir=target.parent,
        prefix=f".{target.name}.",
        suffix=".tmp",
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(tmp_path, mode)
        os.replace(tmp_path, target)
        _fsync_directory(target.parent)
    except BaseException:
        if tmp_path.exists():
            try:
                tmp_path.unlink()
            except OSError:
                pass
        raise
    return target


def atomic_write_json(path: Path | str, payload: Any) -> Path:
    """Atomically write pretty-printed UTF-8 JSON with ``allow_nan=False``."""
    serialized = json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    return atomic_write_text(path, serialized)


def read_json(path: Path | str) -> Any:
    """Read and parse a UTF-8 JSON file."""
    return json.loads(Path(path).read_text(encoding="utf-8"))


@contextmanager
def exclusive_lock(lock_path: Path | str) -> Iterator[None]:
    """Acquire a non-blocking exclusive POSIX ``flock`` lock on ``lock_path``.

    Raises :class:`~trackyou.errors.LockContentionError` immediately if another
    process holds the lock.
    """
    target = normalize_lexical_path(lock_path)
    if fcntl is None:  # pragma: no cover - non-POSIX fallback
        yield
        return

    target.parent.mkdir(parents=True, exist_ok=True)
    with target.open("a+", encoding="utf-8") as handle:
        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise LockContentionError(
                f"Another process already holds the Trackyou lock: {target}"
            ) from exc
        try:
            yield
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
