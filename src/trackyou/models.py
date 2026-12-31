"""Serializable data models for commands, steps, manifests, and reuse decisions."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Literal

from trackyou.errors import (
    ManifestCorruptError,
    ManifestNotReadyError,
    SchemaVersionError,
)
from trackyou.fingerprint import FileRecord
from trackyou.io import read_json, utc_now_iso
from trackyou.paths import (
    normalize_lexical_path,
    resolve_workspace_path,
    workspace_relative_path,
)
from trackyou.sanitize import sanitize_value

MANIFEST_SCHEMA_VERSION = 1

_NATURAL_SPLIT_RE = re.compile(r"(\d+)")


def _natural_sort_key(text: str) -> tuple[tuple[int, int, str], ...]:
    """Deterministic natural sort key so ``files[2]`` precedes ``files[10]``."""
    parts: list[tuple[int, int, str]] = []
    for chunk in _NATURAL_SPLIT_RE.split(text):
        if not chunk:
            continue
        if chunk.isdigit():
            parts.append((1, int(chunk), chunk))
        else:
            parts.append((0, 0, chunk))
    return tuple(parts)


def find_stale_steps(
    steps: Mapping[str, StepRecord],
    base_dir: Path | str,
    *,
    workspace: Path | str | None = None,
) -> dict[str, str]:
    """Return ``{step_id: reason}`` for ready steps whose upstream ``depends_on`` chain is stale.

    Preserves the insertion order of ``steps``. Only steps whose own status is
    in ``READY_STATUSES`` are included (steps that are already ``failed``,
    ``running``, or ``dry_run`` are already non-ready by status).
    """
    digest_cache: dict[str, str] = {}
    state: dict[str, str | None] = {}

    def _digest(sid: str) -> str:
        if sid not in digest_cache:
            digest_cache[sid] = steps[sid].content_digest(base_dir, workspace=workspace)
        return digest_cache[sid]

    def _stale_reason(sid: str, visiting: set[str]) -> str | None:
        if sid in state:
            return state[sid]
        rec = steps.get(sid)
        if rec is None or not rec.is_ready or not rec.depends_on:
            state[sid] = None
            return None
        if sid in visiting:
            return f"cyclic dependency involving {sid!r}"

        visiting.add(sid)
        try:
            for dep_id in rec.depends_on:
                dep_rec = steps.get(dep_id)
                if dep_rec is None:
                    reason = f"upstream step {dep_id!r} is missing"
                    state[sid] = reason
                    return reason
                if dep_rec.status == "dry_run":
                    reason = f"upstream step {dep_id!r} would rerun"
                    state[sid] = reason
                    return reason
                if not dep_rec.is_ready:
                    reason = f"upstream step {dep_id!r} has status {dep_rec.status!r}"
                    state[sid] = reason
                    return reason
                recorded_digest = rec.dep_digests.get(dep_id)
                if recorded_digest != _digest(dep_id):
                    reason = f"upstream step {dep_id!r} changed"
                    state[sid] = reason
                    return reason
                if _stale_reason(dep_id, visiting) is not None:
                    reason = f"upstream step {dep_id!r} is stale"
                    state[sid] = reason
                    return reason
        finally:
            visiting.remove(sid)

        state[sid] = None
        return None

    stale: dict[str, str] = {}
    for sid, rec in steps.items():
        if not rec.is_ready:
            continue
        reason = _stale_reason(sid, set())
        if reason is not None:
            stale[sid] = reason
    return stale


StepKind = Literal["command", "function", "custom"]
StepStatus = Literal["running", "completed", "reused", "failed", "dry_run"]
ManifestStatus = Literal["running", "completed", "reused", "failed", "dry_run"]

READY_STATUSES: frozenset[str] = frozenset({"completed", "reused"})
VALID_STEP_KINDS: frozenset[str] = frozenset({"command", "function", "custom"})
VALID_STEP_STATUSES: frozenset[str] = frozenset(
    {"running", "completed", "reused", "failed", "dry_run"}
)
VALID_MANIFEST_STATUSES: frozenset[str] = frozenset(
    {"running", "completed", "reused", "failed", "dry_run"}
)


@dataclass
class CommandRecord:
    """Execution record for a single external command invocation inside a step."""

    program: str
    argv: list[str] = field(default_factory=list)
    shell: str = ""
    cwd: str | None = None
    returncode: int | None = None
    log_file: str | None = None
    elapsed_seconds: float | None = None

    def __post_init__(self) -> None:
        if self.elapsed_seconds is not None:
            self.elapsed_seconds = round(float(self.elapsed_seconds), 4)

    def to_dict(self) -> dict[str, Any]:
        """Serialize this command record, omitting empty optional fields."""
        payload: dict[str, Any] = {"program": self.program}
        if self.argv:
            payload["argv"] = list(self.argv)
        if self.shell:
            payload["shell"] = self.shell
        if self.cwd is not None:
            payload["cwd"] = self.cwd
        if self.returncode is not None:
            payload["returncode"] = self.returncode
        if self.log_file is not None:
            payload["log_file"] = self.log_file
        if self.elapsed_seconds is not None:
            payload["elapsed_seconds"] = round(float(self.elapsed_seconds), 4)
        return payload

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> CommandRecord:
        """Deserialize a ``CommandRecord`` from JSON."""
        raw_rc = raw.get("returncode")
        raw_elapsed = raw.get("elapsed_seconds")
        return cls(
            program=str(raw["program"]),
            argv=[str(a) for a in raw.get("argv", [])],
            shell=str(raw.get("shell", "")),
            cwd=str(raw["cwd"]) if raw.get("cwd") is not None else None,
            returncode=int(raw_rc) if raw_rc is not None else None,
            log_file=str(raw["log_file"]) if raw.get("log_file") is not None else None,
            elapsed_seconds=float(raw_elapsed) if raw_elapsed is not None else None,
        )


@dataclass
class StepRecord:
    """Persistent execution record for one reusable step inside a manifest."""

    step_id: str
    kind: StepKind
    status: StepStatus
    params: dict[str, Any] = field(default_factory=dict)
    inputs: dict[str, FileRecord] = field(default_factory=dict)
    outputs: dict[str, FileRecord] = field(default_factory=dict)
    program: str | None = None
    callable: str | None = None
    code_hash: str | None = None
    version: str | None = None
    depends_on: list[str] = field(default_factory=list)
    dep_digests: dict[str, str] = field(default_factory=dict)
    result: Any = None
    commands: list[CommandRecord] = field(default_factory=list)
    started_at: str | None = None
    finished_at: str | None = None
    elapsed_seconds: float | None = None
    error: str | None = None
    reason: str | None = None

    def __post_init__(self) -> None:
        if self.kind not in VALID_STEP_KINDS:
            raise ValueError(f"Invalid step kind {self.kind!r}.")
        if self.status not in VALID_STEP_STATUSES:
            raise ValueError(f"Invalid step status {self.status!r}.")
        if self.elapsed_seconds is not None:
            self.elapsed_seconds = round(float(self.elapsed_seconds), 4)

    @property
    def is_ready(self) -> bool:
        """Return ``True`` when the step finished successfully (completed or reused)."""
        return self.status in READY_STATUSES

    def content_digest(
        self,
        base_dir: Path | str,
        *,
        workspace: Path | str | None = None,
    ) -> str:
        """Compute a portable SHA-256 digest representing this step's produced state.

        Used to propagate changes along ``depends_on`` links (covering both file
        outputs and JSON ``result`` payloads) without embedding absolute paths.
        """
        outputs_repr = {
            key: {
                "path": workspace_relative_path(rec.path, base_dir, workspace=workspace),
                "size_bytes": rec.size_bytes,
                "sha256": rec.sha256,
                "mtime_ns": rec.mtime_ns if rec.sha256 is None else None,
            }
            for key, rec in sorted(self.outputs.items())
        }
        digest_payload = {
            "step_id": self.step_id,
            "kind": self.kind,
            "program": self.program,
            "callable": self.callable,
            "version": self.version,
            "outputs": outputs_repr,
            "result": self.result,
        }
        encoded = json.dumps(
            digest_payload, sort_keys=True, ensure_ascii=False, allow_nan=False
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()

    def to_dict(
        self,
        base_dir: Path | str,
        *,
        workspace: Path | str | None = None,
    ) -> dict[str, Any]:
        """Serialize cleanly, omitting empty optional fields."""
        payload: dict[str, Any] = {
            "step_id": self.step_id,
            "kind": self.kind,
            "status": self.status,
        }
        if self.program is not None:
            payload["program"] = self.program
        if self.callable is not None:
            payload["callable"] = self.callable
        if self.code_hash is not None:
            payload["code_hash"] = self.code_hash
        if self.version is not None:
            payload["version"] = self.version
        if self.depends_on:
            payload["depends_on"] = list(self.depends_on)
        if self.dep_digests:
            payload["dep_digests"] = dict(sorted(self.dep_digests.items()))
        if self.params:
            payload["params"] = dict(self.params)
        if self.inputs:
            payload["inputs"] = {
                k: ident.to_dict(base_dir, workspace=workspace)
                for k, ident in sorted(
                    self.inputs.items(), key=lambda item: _natural_sort_key(item[0])
                )
            }
        if self.outputs:
            payload["outputs"] = {
                k: ident.to_dict(base_dir, workspace=workspace)
                for k, ident in sorted(
                    self.outputs.items(), key=lambda item: _natural_sort_key(item[0])
                )
            }
        if self.result is not None:
            payload["result"] = sanitize_value(self.result, base_dir, workspace=workspace)
        if self.commands:
            payload["commands"] = [cmd.to_dict() for cmd in self.commands]
        if self.started_at is not None:
            payload["started_at"] = self.started_at
        if self.finished_at is not None:
            payload["finished_at"] = self.finished_at
        if self.elapsed_seconds is not None:
            payload["elapsed_seconds"] = round(float(self.elapsed_seconds), 4)
        if self.error is not None:
            payload["error"] = self.error
        if self.reason is not None:
            payload["reason"] = self.reason
        return payload

    @classmethod
    def from_dict(cls, base_dir: Path | str, raw: Mapping[str, Any]) -> StepRecord:
        """Deserialize a ``StepRecord``, resolving file paths relative to ``base_dir``."""
        raw_inputs = raw.get("inputs", {})
        raw_outputs = raw.get("outputs", {})
        raw_cmds = raw.get("commands", [])
        raw_elapsed = raw.get("elapsed_seconds")
        return cls(
            step_id=str(raw["step_id"]),
            kind=raw["kind"],
            status=raw["status"],
            params=dict(raw.get("params", {})),
            inputs={
                str(k): FileRecord.from_dict(base_dir, v)
                for k, v in raw_inputs.items()
            },
            outputs={
                str(k): FileRecord.from_dict(base_dir, v)
                for k, v in raw_outputs.items()
            },
            program=str(raw["program"]) if raw.get("program") is not None else None,
            callable=str(raw["callable"]) if raw.get("callable") is not None else None,
            code_hash=str(raw["code_hash"]) if raw.get("code_hash") is not None else None,
            version=str(raw["version"]) if raw.get("version") is not None else None,
            depends_on=[str(d) for d in raw.get("depends_on", [])],
            dep_digests={str(k): str(v) for k, v in raw.get("dep_digests", {}).items()},
            result=raw.get("result"),
            commands=[CommandRecord.from_dict(c) for c in raw_cmds],
            started_at=str(raw["started_at"]) if raw.get("started_at") is not None else None,
            finished_at=str(raw["finished_at"]) if raw.get("finished_at") is not None else None,
            elapsed_seconds=float(raw_elapsed) if raw_elapsed is not None else None,
            error=str(raw["error"]) if raw.get("error") is not None else None,
            reason=str(raw["reason"]) if raw.get("reason") is not None else None,
        )


@dataclass(frozen=True)
class ReuseDecision:
    """Outcome of checking whether a step can safely reuse its previous record."""

    reusable: bool
    record: StepRecord | None
    reason: str
    diffs: tuple[str, ...] = ()
    code_changed_warning: str | None = None


@dataclass
class Manifest:
    """Clean, latest-state manifest corresponding to one ``manifest.json`` file."""

    name: str
    status: ManifestStatus = "running"
    schema_version: int = MANIFEST_SCHEMA_VERSION
    updated_at: str = field(default_factory=utc_now_iso)
    metadata: dict[str, Any] = field(default_factory=dict)
    last_run_steps: list[str] = field(default_factory=list)
    stale_steps: list[str] = field(default_factory=list)
    steps: dict[str, StepRecord] = field(default_factory=dict)
    products: dict[str, Any] = field(default_factory=dict)
    summary: dict[str, Any] = field(default_factory=dict)
    error: str | None = None
    manifest_path: Path | None = field(default=None, repr=False, compare=False)
    workspace: Path | None = field(default=None, repr=False, compare=False)

    def __post_init__(self) -> None:
        if self.status not in VALID_MANIFEST_STATUSES:
            raise ValueError(f"Invalid manifest status {self.status!r}.")

    @property
    def is_ready(self) -> bool:
        """Return ``True`` when the manifest and all of its steps are ready and synchronized."""
        return (
            self.status in READY_STATUSES
            and not self.stale_steps
            and all(rec.is_ready for rec in self.steps.values())
        )

    @property
    def base_dir(self) -> Path:
        """Return the directory containing ``manifest_path``."""
        if self.manifest_path is None:
            raise ValueError("Manifest has no manifest_path attached.")
        return self.manifest_path.parent

    def resolve_path(self, raw_path: Path | str) -> Path:
        """Resolve a portable relative path stored in ``products`` or ``metadata``."""
        return resolve_workspace_path(self.base_dir, raw_path)

    def find_stale_steps(self) -> dict[str, str]:
        """Compute ``{step_id: reason}`` for ready steps whose upstream dependencies are stale."""
        return find_stale_steps(self.steps, self.base_dir, workspace=self.workspace)

    def verify_outputs(
        self,
        *,
        last_run_only: bool = False,
        active_only: bool | None = None,
    ) -> list[str]:
        """Verify recorded step statuses, staleness, and output files on disk.

        An empty list means every checked step is ready, synchronized with its
        upstream dependencies, and matches its recorded output fingerprints on disk.
        """
        only_last_run = active_only if active_only is not None else last_run_only
        issues: list[str] = []
        stale_set = set(self.stale_steps)
        target_ids = (
            list(self.last_run_steps)
            if only_last_run and self.last_run_steps
            else list(self.steps.keys())
        )
        for sid in target_ids:
            rec = self.steps.get(sid)
            if rec is None:
                issues.append(f"step {sid!r}: listed in last_run_steps but missing from steps")
                continue
            if not rec.is_ready:
                issues.append(f"step {sid!r}: status is {rec.status!r} (not completed/reused)")
                continue
            if sid in stale_set:
                issues.append(
                    f"step {sid!r}: stale (upstream dependency changed; rerun to synchronize)"
                )
            for out_key, ident in sorted(rec.outputs.items()):
                ok, reason = ident.matches_disk()
                if not ok:
                    issues.append(
                        f"step {sid!r} output {out_key!r} ({ident.path}): {reason}"
                    )
        return issues

    def to_dict(
        self,
        base_dir: Path | str,
        *,
        workspace: Path | str | None = None,
    ) -> dict[str, Any]:
        """Serialize this manifest with workspace-portable relative paths."""
        norm_base = normalize_lexical_path(base_dir)
        norm_root = normalize_lexical_path(workspace) if workspace is not None else None
        payload: dict[str, Any] = {
            "schema_version": self.schema_version,
            "name": self.name,
            "status": self.status,
            "updated_at": self.updated_at,
        }
        if self.metadata:
            payload["metadata"] = sanitize_value(
                self.metadata, norm_base, workspace=norm_root
            )
        if self.last_run_steps:
            payload["last_run_steps"] = list(self.last_run_steps)
        if self.stale_steps:
            payload["stale_steps"] = list(self.stale_steps)
        payload["steps"] = {
            sid: rec.to_dict(norm_base, workspace=norm_root)
            for sid, rec in self.steps.items()
        }
        if self.products:
            payload["products"] = sanitize_value(
                self.products, norm_base, workspace=norm_root
            )
        if self.summary:
            payload["summary"] = sanitize_value(
                self.summary, norm_base, workspace=norm_root
            )
        if self.error is not None:
            payload["error"] = self.error
        return payload

    @classmethod
    def from_dict(
        cls,
        base_dir: Path | str,
        raw: Mapping[str, Any],
        *,
        manifest_path: Path | None = None,
        workspace: Path | str | None = None,
    ) -> Manifest:
        """Deserialize and validate a v1 manifest dictionary."""
        if not isinstance(raw, Mapping):
            raise ManifestCorruptError("Manifest JSON root must be an object.")
        raw_version = raw.get("schema_version")
        if (
            isinstance(raw_version, bool)
            or not isinstance(raw_version, int)
            or raw_version != MANIFEST_SCHEMA_VERSION
        ):
            raise SchemaVersionError(
                f"Unsupported manifest schema_version {raw_version!r} "
                f"(expected {MANIFEST_SCHEMA_VERSION})."
            )
        if "name" not in raw or not isinstance(raw["name"], str) or not raw["name"].strip():
            raise ManifestCorruptError("Manifest is missing a valid string 'name'.")
        raw_steps = raw.get("steps", {})
        if not isinstance(raw_steps, Mapping):
            raise ManifestCorruptError("Manifest 'steps' field must be an object.")
        try:
            steps: dict[str, StepRecord] = {}
            for sid, sraw in raw_steps.items():
                key_str = str(sid)
                rec = StepRecord.from_dict(base_dir, sraw)
                if rec.step_id != key_str:
                    raise ManifestCorruptError(
                        f"Step key {key_str!r} does not match record step_id {rec.step_id!r}."
                    )
                steps[key_str] = rec
            raw_status = raw.get("status", "completed")
            if raw_status not in VALID_MANIFEST_STATUSES:
                raise ManifestCorruptError(f"Invalid manifest status {raw_status!r}.")
            raw_meta = raw.get("metadata", {})
            raw_products = raw.get("products", {})
            raw_summary = raw.get("summary", {})
            if "last_run_steps" in raw:
                raw_last_run = raw["last_run_steps"]
            else:
                # Backward compatibility for manifests with legacy 'active_steps'.
                raw_last_run = raw.get("active_steps", [])
            raw_stale = raw.get("stale_steps", [])
            if (
                not isinstance(raw_meta, Mapping)
                or not isinstance(raw_products, Mapping)
                or not isinstance(raw_summary, Mapping)
            ):
                raise ManifestCorruptError(
                    "Manifest metadata, products, and summary must be JSON objects."
                )
            if not isinstance(raw_last_run, list):
                raise ManifestCorruptError(
                    "Manifest last_run_steps/active_steps must be a JSON array."
                )
            if not isinstance(raw_stale, list):
                raise ManifestCorruptError("Manifest stale_steps must be a JSON array.")
            return cls(
                name=str(raw["name"]),
                status=raw_status,
                schema_version=raw_version,
                updated_at=str(raw.get("updated_at", "")),
                metadata=dict(raw_meta),
                last_run_steps=[str(s) for s in raw_last_run],
                stale_steps=[str(s) for s in raw_stale],
                steps=steps,
                products=dict(raw_products),
                summary=dict(raw_summary),
                error=str(raw["error"]) if raw.get("error") is not None else None,
                manifest_path=normalize_lexical_path(manifest_path) if manifest_path else None,
                workspace=normalize_lexical_path(workspace) if workspace else None,
            )
        except ManifestCorruptError:
            raise
        except (KeyError, TypeError, ValueError) as exc:
            raise ManifestCorruptError(f"Invalid manifest structure: {exc}") from exc

    @classmethod
    def load(
        cls,
        path: Path | str,
        *,
        workspace: Path | str | None = None,
        require_ready: bool = False,
    ) -> Manifest:
        """Load a ``manifest.json`` file from disk for downstream consumption or inspection."""
        mpath = normalize_lexical_path(path)
        if not mpath.is_file():
            raise FileNotFoundError(f"Manifest file not found: {mpath}")
        try:
            raw = read_json(mpath)
        except (OSError, UnicodeDecodeError, ValueError) as exc:
            raise ManifestCorruptError(f"Failed to parse manifest JSON at {mpath}: {exc}") from exc
        manifest = cls.from_dict(
            mpath.parent, raw, manifest_path=mpath, workspace=workspace
        )
        if require_ready and not manifest.is_ready:
            if manifest.stale_steps:
                raise ManifestNotReadyError(
                    f"Manifest {manifest.name!r} at {mpath} is not ready: "
                    f"stale downstream steps {manifest.stale_steps!r} must be rerun to synchronize."
                )
            raise ManifestNotReadyError(
                f"Manifest {manifest.name!r} at {mpath} is not ready "
                f"(status={manifest.status!r}; expected 'completed' or 'reused')."
            )
        return manifest
