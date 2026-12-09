"""Tests for portable path encoding, atomic JSON I/O, and exclusive locking."""

from __future__ import annotations

import multiprocessing
from pathlib import Path

import pytest

from trackyou import (
    LockContentionError,
    atomic_write_json,
    exclusive_lock,
    normalize_lexical_path,
    read_json,
    resolve_workspace_path,
    workspace_relative_path,
)


def _hold_lock_in_child(
    lock_path: str,
    ready_q: multiprocessing.Queue,
    release_ev: multiprocessing.Event,
) -> None:
    with exclusive_lock(lock_path):
        ready_q.put("locked")
        release_ev.wait(timeout=10.0)


def test_workspace_relative_path_preserves_leaf_symlink(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    flare = ws / "flare"
    cheese = ws / "cheese"
    flare.mkdir(parents=True)
    cheese.mkdir(parents=True)

    real_file = flare / "_work" / "espfilt" / "mos1.fits"
    real_file.parent.mkdir(parents=True)
    real_file.write_bytes(b"data")

    link = flare / "mos1-allevc.fits"
    link.symlink_to(real_file)

    assert workspace_relative_path(link, flare, workspace=ws) == "mos1-allevc.fits"
    assert workspace_relative_path(link, cheese, workspace=ws) == "../flare/mos1-allevc.fits"

    outside = tmp_path / "external" / "caldb.ccf"
    outside.parent.mkdir(parents=True)
    outside.write_bytes(b"ccf")
    assert (
        workspace_relative_path(outside, cheese, workspace=ws)
        == normalize_lexical_path(outside).as_posix()
    )


def test_resolve_workspace_path(tmp_path: Path) -> None:
    base = tmp_path / "ws" / "cheese"
    resolved = resolve_workspace_path(base, "../flare/mos1.fits")
    assert resolved == normalize_lexical_path(tmp_path / "ws" / "flare" / "mos1.fits")


def test_atomic_write_json_roundtrip_and_rejects_nan(tmp_path: Path) -> None:
    target = tmp_path / "sub" / "manifest.json"
    atomic_write_json(target, {"a": 1, "b": "ok"})
    assert read_json(target) == {"a": 1, "b": "ok"}

    with pytest.raises(ValueError):
        atomic_write_json(target, {"bad": float("nan")})
    # Previous valid file remains intact after failed write.
    assert read_json(target) == {"a": 1, "b": "ok"}


def test_exclusive_lock_contention_across_processes(tmp_path: Path) -> None:
    lock_file = tmp_path / ".manifest.json.lock"
    ctx = multiprocessing.get_context("spawn")
    ready_q = ctx.Queue()
    release_ev = ctx.Event()
    proc = ctx.Process(
        target=_hold_lock_in_child, args=(str(lock_file), ready_q, release_ev)
    )
    proc.start()
    try:
        assert ready_q.get(timeout=5.0) == "locked"
        with pytest.raises(LockContentionError):
            with exclusive_lock(lock_file):
                pass
    finally:
        release_ev.set()
        proc.join(timeout=5.0)

    # Lock is released once the child exits.
    with exclusive_lock(lock_file):
        pass
