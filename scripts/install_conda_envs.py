#!/usr/bin/env python3
"""Install Trackyou into all (or selected) local conda/mamba environments.

By default, performs an editable install (``pip install -e --no-deps``) so
changes in this repository are immediately available across scientific
environments (e.g. ``fermi``, ``lst_env``, ``ciao-4.18``, ``heasoft``) without
touching any pinned scientific packages.
"""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

MIN_PYTHON = (3, 10)
REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class CondaEnv:
    """Discovered conda environment prefix and display name."""

    name: str
    prefix: Path


@dataclass(frozen=True)
class InstallOutcome:
    """Result of inspecting or installing Trackyou into one conda environment."""

    env: CondaEnv
    python_version: str
    status: str  # installed | would_install | skipped | failed
    detail: str


def _find_conda_executable(explicit: str | None) -> str:
    if explicit:
        return explicit
    for candidate in ("conda", "mamba", "micromamba"):
        found = shutil.which(candidate)
        if found:
            return found
    raise RuntimeError(
        "Could not find 'conda', 'mamba', or 'micromamba' on PATH. "
        "Pass --conda-exe /path/to/conda explicitly."
    )


def discover_conda_envs(conda_exe: str) -> list[CondaEnv]:
    """Query ``conda info --json`` and return all discovered environments."""
    proc = subprocess.run(
        [conda_exe, "info", "--json"],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0:
        raise RuntimeError(
            f"'{conda_exe} info --json' failed (exit {proc.returncode}): {proc.stderr.strip()}"
        )
    payload = json.loads(proc.stdout)
    root_prefix = Path(payload["root_prefix"]).resolve() if payload.get("root_prefix") else None
    raw_envs = payload.get("envs", [])

    envs: list[CondaEnv] = []
    seen: set[Path] = set()
    for raw in raw_envs:
        prefix = Path(raw).resolve()
        if prefix in seen or not prefix.is_dir():
            continue
        seen.add(prefix)
        if root_prefix is not None and prefix == root_prefix:
            name = "base"
        else:
            name = prefix.name
        envs.append(CondaEnv(name=name, prefix=prefix))
    return envs


def _env_python(prefix: Path) -> Path | None:
    for rel in ("bin/python", "bin/python3", "python.exe"):
        candidate = prefix / rel
        if candidate.is_file():
            return candidate
    return None


def _probe_python(python_exe: Path) -> tuple[tuple[int, int, int] | None, bool, bool]:
    """Return ``(version_tuple, has_pip, has_setuptools)`` for ``python_exe``."""
    probe_code = (
        "import importlib.util, json, sys; "
        "print(json.dumps({"
        "'v': list(sys.version_info[:3]), "
        "'pip': bool(importlib.util.find_spec('pip')), "
        "'setuptools': bool(importlib.util.find_spec('setuptools'))"
        "}))"
    )
    proc = subprocess.run(
        [str(python_exe), "-c", probe_code],
        capture_output=True,
        text=True,
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        return None, False, False
    try:
        info = json.loads(proc.stdout.strip().splitlines()[-1])
        ver = tuple(int(x) for x in info["v"])
        return (ver[0], ver[1], ver[2]), bool(info["pip"]), bool(info["setuptools"])
    except (ValueError, KeyError, IndexError):
        return None, False, False


def _matches_filter(env: CondaEnv, tokens: Sequence[str]) -> bool:
    for token in tokens:
        if token == env.name or str(env.prefix) == token or Path(token).resolve() == env.prefix:
            return True
    return False


def install_into_env(
    env: CondaEnv,
    *,
    repo_root: Path,
    editable: bool,
    dry_run: bool,
    verify: bool,
    force_no_build_isolation: bool,
) -> InstallOutcome:
    """Install Trackyou into a single conda environment."""
    py = _env_python(env.prefix)
    if py is None:
        return InstallOutcome(env, "-", "skipped", "no python executable found")

    version, has_pip, has_setuptools = _probe_python(py)
    if version is None:
        return InstallOutcome(env, "?", "skipped", "failed to query python version")

    ver_str = f"{version[0]}.{version[1]}.{version[2]}"
    if version[:2] < MIN_PYTHON:
        return InstallOutcome(
            env,
            ver_str,
            "skipped",
            f"Python < {MIN_PYTHON[0]}.{MIN_PYTHON[1]} (requires >= 3.10)",
        )
    if not has_pip:
        return InstallOutcome(env, ver_str, "skipped", "pip is not installed in this env")

    cmd = [str(py), "-m", "pip", "install", "--no-deps"]
    if has_setuptools or force_no_build_isolation:
        cmd.append("--no-build-isolation")
    if editable:
        cmd.append("-e")
    cmd.append(str(repo_root))

    if dry_run:
        return InstallOutcome(env, ver_str, "would_install", " ".join(cmd))

    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        err_tail = (proc.stderr or proc.stdout).strip().splitlines()[-3:]
        return InstallOutcome(
            env,
            ver_str,
            "failed",
            f"pip exit {proc.returncode}: {' | '.join(err_tail)}",
        )

    if verify:
        check = subprocess.run(
            [str(py), "-c", "import trackyou; print(trackyou.__version__, trackyou.__file__)"],
            capture_output=True,
            text=True,
            check=False,
        )
        if check.returncode != 0:
            return InstallOutcome(
                env,
                ver_str,
                "failed",
                f"import check failed: {check.stderr.strip()}",
            )
        return InstallOutcome(env, ver_str, "installed", check.stdout.strip())

    return InstallOutcome(env, ver_str, "installed", "ok")


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Install Trackyou into all (or selected) conda environments."
    )
    parser.add_argument(
        "--conda-exe",
        default=None,
        help="Path to conda/mamba/micromamba executable (auto-detected by default).",
    )
    parser.add_argument(
        "--include",
        nargs="+",
        default=None,
        help="Install only into these environment names or prefix paths.",
    )
    parser.add_argument(
        "--exclude",
        nargs="+",
        default=[],
        help="Skip these environment names or prefix paths.",
    )
    parser.add_argument(
        "--no-editable",
        action="store_true",
        help="Perform a standard wheel install instead of editable (-e) install.",
    )
    parser.add_argument(
        "--no-build-isolation",
        action="store_true",
        help="Force --no-build-isolation even if setuptools check fails.",
    )
    parser.add_argument(
        "--no-verify",
        action="store_true",
        help="Skip post-install 'import trackyou' verification.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show planned installs without modifying any conda environment.",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    conda_exe = _find_conda_executable(args.conda_exe)
    all_envs = discover_conda_envs(conda_exe)
    if not all_envs:
        print("No conda environments discovered.", file=sys.stderr)
        return 1

    selected: list[CondaEnv] = []
    for env in all_envs:
        if args.include and not _matches_filter(env, args.include):
            continue
        if args.exclude and _matches_filter(env, args.exclude):
            continue
        selected.append(env)

    if not selected:
        print("No conda environments matched the provided --include/--exclude filters.")
        return 0

    outcomes: list[InstallOutcome] = []
    for env in selected:
        outcome = install_into_env(
            env,
            repo_root=REPO_ROOT,
            editable=not args.no_editable,
            dry_run=args.dry_run,
            verify=not args.no_verify,
            force_no_build_isolation=args.no_build_isolation,
        )
        outcomes.append(outcome)

    print(f"{'ENV':<16} {'PYTHON':<10} {'STATUS':<15} {'PREFIX'}")
    print("-" * 78)
    for out in outcomes:
        print(f"{out.env.name:<16} {out.python_version:<10} {out.status:<15} {out.env.prefix}")
        if out.detail:
            print(f"  -> {out.detail}")

    n_failed = sum(1 for o in outcomes if o.status == "failed")
    n_ok = sum(1 for o in outcomes if o.status in {"installed", "would_install"})
    n_skip = sum(1 for o in outcomes if o.status == "skipped")
    print(f"\nSummary: {n_ok} ready/installed, {n_skip} skipped, {n_failed} failed.")
    return 1 if n_failed > 0 else 0


if __name__ == "__main__":
    raise SystemExit(main())
