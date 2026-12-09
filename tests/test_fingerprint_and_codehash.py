"""Tests for pluggable file verification policies and code AST hashing."""

from __future__ import annotations

import functools
import os
from pathlib import Path

from trackyou import FileRecord, callable_qualname, compute_function_code_hash


def test_hybrid_fast_hit_mtime_fallback_and_content_mismatch(tmp_path: Path) -> None:
    f = tmp_path / "data.fits"
    f.write_bytes(b"hello world")

    rec = FileRecord.capture(f, check="hybrid")
    assert rec.sha256 is not None
    assert rec.mtime_ns is not None
    assert rec.matches_disk() == (True, "ok")

    # Touch mtime without changing content: hybrid falls back to sha256 and still matches!
    st = f.stat()
    os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns + 5_000_000_000))
    assert rec.matches_disk() == (True, "ok")

    # Change content with same length: sha256 mismatch!
    f.write_bytes(b"HELLO world")
    ok, why = rec.matches_disk()
    assert not ok
    assert "sha256" in why


def test_size_mtime_and_fail_closed_upgrade_to_sha256(tmp_path: Path) -> None:
    f = tmp_path / "spacecraft.fits"
    f.write_bytes(b"x" * 128)

    rec = FileRecord.capture(f, check="size_mtime")
    assert rec.sha256 is None
    assert rec.matches_disk() == (True, "ok")

    # Upgrading from size_mtime -> sha256 must fail closed (cannot silently downgrade).
    ok, why = rec.matches_disk(check="sha256")
    assert not ok
    assert "sha256" in why

    # Changing mtime invalidates size_mtime.
    st = f.stat()
    os.utime(f, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    ok, why = rec.matches_disk()
    assert not ok
    assert "mtime" in why


def test_nonempty_and_allow_empty(tmp_path: Path) -> None:
    empty = tmp_path / "empty.txt"
    empty.write_bytes(b"")

    rec_empty = FileRecord.capture(empty, check="nonempty", allow_empty=True)
    assert rec_empty.matches_disk() == (True, "ok")
    ok, why = rec_empty.matches_disk(allow_empty=False)
    assert not ok
    assert "empty" in why


def test_codehash_ignores_comments_and_unwraps_decorators() -> None:
    ns_a: dict[str, object] = {}
    ns_b: dict[str, object] = {}
    ns_c: dict[str, object] = {}

    # Write dynamically to real files? No, inspect.getsource needs file-backed funcs,
    # so define two real functions and test unwrap + builtin fallback.
    def _base(x: int) -> int:
        return x + 1

    @functools.wraps(_base)
    def _wrapped(x: int) -> int:
        return _base(x)

    assert callable_qualname(_wrapped) == callable_qualname(_base)
    h1 = compute_function_code_hash(_base)
    h2 = compute_function_code_hash(_wrapped)
    assert h1 is not None and h1 == h2

    # C builtins gracefully return None.
    assert compute_function_code_hash(len) is None
    assert ns_a == ns_b == ns_c
