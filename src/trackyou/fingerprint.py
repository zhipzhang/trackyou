"""File specifications and pluggable disk fingerprinting for inputs and outputs."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from trackyou.errors import InputMutationError
from trackyou.paths import (
    normalize_lexical_path,
    resolve_workspace_path,
    workspace_relative_path,
)

FileCheck = Literal["hybrid", "sha256", "size_mtime", "nonempty"]

VALID_FILE_CHECKS: frozenset[str] = frozenset({"hybrid", "sha256", "size_mtime", "nonempty"})


def validate_file_check(check: str) -> FileCheck:
    """Validate a ``file_check`` strategy string."""
    if check not in VALID_FILE_CHECKS:
        valid = ", ".join(sorted(VALID_FILE_CHECKS))
        raise ValueError(f"Unsupported file_check {check!r}; expected one of: {valid}.")
    return check  # type: ignore[return-value]


def _hash_with_stat(path: Path) -> tuple[str, int, int]:
    """Compute SHA-256 while ensuring size and mtime remain constant during the read."""
    st_before = path.stat()
    with path.open("rb") as handle:
        if hasattr(hashlib, "file_digest"):
            digest = hashlib.file_digest(handle, "sha256").hexdigest()
        else:
            hasher = hashlib.sha256()
            for chunk in iter(lambda: handle.read(65536), b""):
                hasher.update(chunk)
            digest = hasher.hexdigest()
    st_after = path.stat()
    if st_before.st_size != st_after.st_size or st_before.st_mtime_ns != st_after.st_mtime_ns:
        raise InputMutationError(f"File changed while computing SHA-256 digest: {path}")
    return digest, int(st_before.st_size), int(st_before.st_mtime_ns)


def compute_sha256(path: Path | str) -> str:
    """Compute the SHA-256 hex digest of ``path`` with pre/post stat stability guard."""
    digest, _, _ = _hash_with_stat(Path(path))
    return digest


@dataclass(frozen=True)
class FileSpec:
    """Declaration of an input or output file with an optional per-file check strategy.

    Parameters
    ----------
    path:
        File path (absolute or relative to the manifest/step base directory).
    check:
        Override the tracker's default ``file_check`` strategy for this file
        (``"hybrid"``, ``"sha256"``, ``"size_mtime"``, or ``"nonempty"``).
    allow_empty:
        When ``True``, permits a 0-byte regular file to be accepted as a valid
        output (or ``"nonempty"`` check).
    """

    path: Path | str
    check: FileCheck | None = None
    allow_empty: bool = False

    def __post_init__(self) -> None:
        if self.check is not None:
            validate_file_check(self.check)


@dataclass(frozen=True)
class FileRecord:
    """Captured disk identity of a tracked input or output file."""

    path: Path
    check: FileCheck
    size_bytes: int
    mtime_ns: int | None = None
    sha256: str | None = None
    allow_empty: bool = False
    _capture_mtime_ns: int | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        validate_file_check(self.check)

    @classmethod
    def capture(
        cls,
        path: Path | str,
        *,
        check: FileCheck = "hybrid",
        allow_empty: bool = False,
    ) -> FileRecord:
        """Capture a ``FileRecord`` from disk using ``check``.

        Always records an internal ``_capture_mtime_ns`` for mid-execution input
        stability verification without polluting ``manifest.json`` for
        ``"sha256"`` / ``"nonempty"`` policies.
        """
        mode = validate_file_check(check)
        norm = normalize_lexical_path(path)
        if not norm.is_file():
            raise FileNotFoundError(f"File not found or not a regular file: {norm}")

        if mode in {"hybrid", "sha256"}:
            sha256, size_bytes, raw_mtime_ns = _hash_with_stat(norm)
            mtime_ns = raw_mtime_ns if mode == "hybrid" else None
        else:
            st = norm.stat()
            size_bytes = int(st.st_size)
            raw_mtime_ns = int(st.st_mtime_ns)
            mtime_ns = raw_mtime_ns if mode == "size_mtime" else None
            sha256 = None

        return cls(
            path=norm,
            check=mode,
            size_bytes=size_bytes,
            mtime_ns=mtime_ns,
            sha256=sha256,
            allow_empty=allow_empty,
            _capture_mtime_ns=raw_mtime_ns,
        )

    def matches_disk(
        self,
        *,
        check: FileCheck | None = None,
        allow_empty: bool | None = None,
    ) -> tuple[bool, str]:
        """Verify whether the file on disk still matches this record.

        Returns ``(True, "ok")`` on match, or ``(False, reason)`` explaining the
        mismatch. Upgrading from a weaker strategy (such as ``"size_mtime"`` or
        ``"nonempty"``) to ``"hybrid"`` or ``"sha256"`` fails closed whenever
        ``sha256`` is absent from the previous record.
        """
        mode = validate_file_check(check) if check is not None else self.check
        empty_ok = self.allow_empty if allow_empty is None else allow_empty

        if not self.path.is_file():
            return False, "missing on disk"
        try:
            st = self.path.stat()
        except OSError as exc:
            return False, f"stat failed ({exc})"

        cur_size = int(st.st_size)
        cur_mtime = int(st.st_mtime_ns)

        if not empty_ok and cur_size == 0:
            return False, "empty file on disk"

        if mode == "nonempty":
            return True, "ok"

        if cur_size != self.size_bytes:
            return False, f"size changed ({self.size_bytes} -> {cur_size})"

        if mode == "size_mtime":
            if self.mtime_ns is None:
                return False, "previous record lacks mtime_ns"
            if cur_mtime != self.mtime_ns:
                return False, "mtime changed"
            return True, "ok"

        if mode == "sha256":
            if self.sha256 is None:
                return False, "upgraded to sha256 check but previous record lacks sha256"
            try:
                cur_sha = compute_sha256(self.path)
            except (OSError, InputMutationError) as exc:
                return False, f"sha256 read failed ({exc})"
            if cur_sha != self.sha256:
                return False, "sha256 mismatch"
            return True, "ok"

        # mode == "hybrid": fail closed if upgrading from a record without sha256.
        if self.sha256 is None:
            return False, "upgraded to hybrid check but previous record lacks sha256"
        if self.mtime_ns is not None and cur_mtime == self.mtime_ns:
            return True, "ok"
        try:
            cur_sha = compute_sha256(self.path)
        except (OSError, InputMutationError) as exc:
            return False, f"sha256 fallback failed ({exc})"
        if cur_sha != self.sha256:
            return False, "sha256 mismatch"
        return True, "ok"

    def check_stable_since_capture(self) -> tuple[bool, str]:
        """Verify that this input was not modified during step execution.

        Checks ``(size_bytes, mtime_ns)`` for all policies, and additionally
        re-verifies ``sha256`` for ``check="sha256"`` so even same-size edits
        (or preserved-mtime edits under ``sha256``) are caught.
        """
        if not self.path.is_file():
            return False, "missing on disk"
        try:
            st = self.path.stat()
        except OSError as exc:
            return False, f"stat failed ({exc})"
        if int(st.st_size) != self.size_bytes:
            return False, f"size changed during execution ({self.size_bytes} -> {st.st_size})"
        expected_mtime = (
            self._capture_mtime_ns if self._capture_mtime_ns is not None else self.mtime_ns
        )
        if expected_mtime is not None and int(st.st_mtime_ns) != expected_mtime:
            return False, "mtime changed during execution"
        if self.check == "sha256" and self.sha256 is not None:
            try:
                cur_sha = compute_sha256(self.path)
            except (OSError, InputMutationError) as exc:
                return False, f"sha256 re-check failed during execution ({exc})"
            if cur_sha != self.sha256:
                return False, "sha256 changed during execution"
        return True, "ok"

    def to_dict(
        self,
        base_dir: Path | str,
        *,
        workspace: Path | str | None = None,
    ) -> dict[str, Any]:
        """Serialize with workspace-portable relative path, omitting absent fields."""
        payload: dict[str, Any] = {
            "path": workspace_relative_path(self.path, base_dir, workspace=workspace),
            "check": self.check,
            "size_bytes": self.size_bytes,
        }
        if self.mtime_ns is not None:
            payload["mtime_ns"] = self.mtime_ns
        if self.sha256 is not None:
            payload["sha256"] = self.sha256
        if self.allow_empty:
            payload["allow_empty"] = True
        return payload

    @classmethod
    def from_dict(cls, base_dir: Path | str, raw: Mapping[str, Any]) -> FileRecord:
        """Deserialize a ``FileRecord``, resolving its relative path against ``base_dir``."""
        check = validate_file_check(str(raw.get("check", "hybrid")))
        raw_mtime = raw.get("mtime_ns")
        raw_sha = raw.get("sha256")
        return cls(
            path=resolve_workspace_path(base_dir, str(raw["path"])),
            check=check,
            size_bytes=int(raw["size_bytes"]),
            mtime_ns=int(raw_mtime) if raw_mtime is not None else None,
            sha256=str(raw_sha) if raw_sha is not None else None,
            allow_empty=bool(raw.get("allow_empty", False)),
        )
