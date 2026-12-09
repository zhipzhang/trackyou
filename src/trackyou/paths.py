"""Portable lexical path normalization and workspace-relative encoding."""

from __future__ import annotations

import os
from pathlib import Path, PurePosixPath


def normalize_lexical_path(path: Path | str) -> Path:
    """Return an absolute path with ``..`` collapsed without dereferencing symlinks."""
    return Path(os.path.abspath(os.path.expanduser(str(path))))


def _to_posix(raw: str | Path) -> str:
    return PurePosixPath(str(raw).replace(os.sep, "/")).as_posix()


def _real_parent_path(path: Path) -> Path:
    """Resolve ancestor directory symlinks while preserving a leaf symlink name."""
    return Path(os.path.realpath(path.parent)) / path.name


def workspace_relative_path(
    path: Path | str,
    base_dir: Path | str,
    *,
    workspace: Path | str | None = None,
) -> str:
    """Encode ``path`` as a portable POSIX string relative to ``base_dir`` when inside workspace.

    Paths inside ``base_dir`` are always encoded relative to ``base_dir``. When
    ``workspace`` is given and both ``path`` and ``base_dir`` reside within
    ``workspace``, sibling relative POSIX paths (e.g. ``"../flare/mos1.fits"``)
    are emitted so manifests survive directory relocation and Docker mounts.
    Ancestor OS symlinks (such as macOS ``/var -> /private/var``) are handled
    without dereferencing leaf artifact symlinks.
    """
    norm_path = normalize_lexical_path(path)
    norm_base = normalize_lexical_path(base_dir)
    norm_root = normalize_lexical_path(workspace) if workspace is not None else None

    if norm_path.is_relative_to(norm_base):
        return _to_posix(os.path.relpath(norm_path, norm_base))

    if (
        norm_root is not None
        and norm_path.is_relative_to(norm_root)
        and norm_base.is_relative_to(norm_root)
    ):
        return _to_posix(os.path.relpath(norm_path, norm_base))

    real_path = _real_parent_path(norm_path)
    real_base = Path(os.path.realpath(norm_base))
    if real_path.is_relative_to(real_base):
        return _to_posix(os.path.relpath(real_path, real_base))

    if norm_root is not None:
        real_root = Path(os.path.realpath(norm_root))
        if real_path.is_relative_to(real_root) and real_base.is_relative_to(real_root):
            return _to_posix(os.path.relpath(real_path, real_base))

    return norm_path.as_posix()


def resolve_workspace_path(base_dir: Path | str, raw_path: Path | str) -> Path:
    """Resolve ``raw_path`` lexically against ``base_dir`` unless already absolute."""
    expanded = Path(os.path.expanduser(str(raw_path)))
    if expanded.is_absolute():
        return normalize_lexical_path(expanded)
    return normalize_lexical_path(Path(base_dir) / expanded)


def is_nonempty_file(path: Path | str) -> bool:
    """Return ``True`` if ``path`` resolves to an existing regular file with size > 0."""
    p = Path(path)
    try:
        return p.is_file() and p.stat().st_size > 0
    except OSError:
        return False
