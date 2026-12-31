"""Trackyou: lightweight manifest provenance and in-place incremental reuse."""

from __future__ import annotations

from trackyou.codehash import CodeCheck, callable_qualname, compute_function_code_hash
from trackyou.decorator import track
from trackyou.errors import (
    CommandExecutionError,
    DependencyError,
    InputMutationError,
    LockContentionError,
    ManifestCorruptError,
    ManifestError,
    ManifestMismatchError,
    ManifestNotReadyError,
    OutputValidationError,
    SchemaVersionError,
    TrackyouError,
)
from trackyou.fingerprint import FileCheck, FileRecord, FileSpec, compute_sha256
from trackyou.io import atomic_write_json, atomic_write_text, exclusive_lock, read_json, utc_now_iso
from trackyou.matching import StepSpec
from trackyou.models import (
    MANIFEST_SCHEMA_VERSION,
    CommandRecord,
    Manifest,
    ManifestStatus,
    ReuseDecision,
    StepKind,
    StepRecord,
    StepStatus,
    find_stale_steps,
)
from trackyou.parallel import ParallelPool
from trackyou.paths import (
    is_nonempty_file,
    normalize_lexical_path,
    resolve_workspace_path,
    workspace_relative_path,
)
from trackyou.runner import format_shell_command, run_isolated_step
from trackyou.sanitize import FloatTolerance, diff_params, sanitize_params, sanitize_value
from trackyou.tracker import Step, Tracker, current_tracker

__version__ = "0.3.0"

__all__ = [
    "MANIFEST_SCHEMA_VERSION",
    "CodeCheck",
    "CommandExecutionError",
    "CommandRecord",
    "DependencyError",
    "FileCheck",
    "FileRecord",
    "FileSpec",
    "FloatTolerance",
    "InputMutationError",
    "LockContentionError",
    "Manifest",
    "ManifestCorruptError",
    "ManifestError",
    "ManifestMismatchError",
    "ManifestNotReadyError",
    "ManifestStatus",
    "OutputValidationError",
    "ParallelPool",
    "ReuseDecision",
    "SchemaVersionError",
    "Step",
    "StepKind",
    "StepRecord",
    "StepSpec",
    "StepStatus",
    "Tracker",
    "TrackyouError",
    "__version__",
    "atomic_write_json",
    "atomic_write_text",
    "callable_qualname",
    "compute_function_code_hash",
    "compute_sha256",
    "current_tracker",
    "diff_params",
    "exclusive_lock",
    "find_stale_steps",
    "format_shell_command",
    "is_nonempty_file",
    "normalize_lexical_path",
    "read_json",
    "resolve_workspace_path",
    "run_isolated_step",
    "sanitize_params",
    "sanitize_value",
    "track",
    "utc_now_iso",
    "workspace_relative_path",
]
