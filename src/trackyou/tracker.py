"""Core ``Tracker`` and ``Step`` context manager for manifest-backed incremental reuse."""

from __future__ import annotations

import os
import time
import uuid
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import Executor
from contextlib import ExitStack
from contextvars import ContextVar, Token
from pathlib import Path
from typing import Any

from trackyou.codehash import (
    CodeCheck,
    callable_qualname,
    compute_function_code_hash,
    validate_code_check,
)
from trackyou.decorator import FileDecl, track
from trackyou.errors import (
    CommandExecutionError,
    ManifestCorruptError,
    ManifestMismatchError,
    SchemaVersionError,
    TrackyouError,
)
from trackyou.fingerprint import FileCheck, FileRecord, FileSpec, validate_file_check
from trackyou.io import atomic_write_json, exclusive_lock, read_json, utc_now_iso
from trackyou.matching import (
    MatchOverrideFn,
    ResolvedFileSpec,
    ReuseVetoFn,
    StepSpec,
    evaluate_reuse,
    resolve_dependencies,
    resolve_file_specs,
    validate_no_input_output_overlap,
)
from trackyou.models import (
    MANIFEST_SCHEMA_VERSION,
    READY_STATUSES,
    CommandRecord,
    Manifest,
    ManifestStatus,
    ReuseDecision,
    StepKind,
    StepRecord,
    find_stale_steps,
)
from trackyou.parallel import ExecutorKind, OnCompleteFn, ParallelPool
from trackyou.paths import (
    normalize_lexical_path,
    resolve_workspace_path,
    workspace_relative_path,
)
from trackyou.runner import (
    capture_outputs_from_specs,
    execute_subprocess,
    verify_inputs_stable,
)
from trackyou.sanitize import FloatTolerance, sanitize_params, sanitize_value

_CURRENT_TRACKER: ContextVar[Tracker | None] = ContextVar(
    "trackyou_current_tracker", default=None
)


def current_tracker() -> Tracker | None:
    """Return the active :class:`Tracker` inside a ``with Tracker(...)`` block, or ``None``."""
    return _CURRENT_TRACKER.get()


class Step:
    """Context manager handle returned by :meth:`Tracker.step`.

    Inspect :attr:`should_run` inside the ``with`` block to decide whether to
    execute work. In ``dry_run=True`` mode, :attr:`should_run` is always
    ``False`` (check :attr:`would_run` to inspect whether a real run would
    execute the step).
    """

    def __init__(
        self,
        tracker: Tracker,
        spec: StepSpec,
        decision: ReuseDecision,
        *,
        clean_before_rerun: bool,
    ) -> None:
        self._tracker = tracker
        self._spec = spec
        self._decision = decision
        self._clean_before_rerun = clean_before_rerun

        self._output_specs: dict[str, ResolvedFileSpec] = (
            dict(spec.outputs) if spec.outputs is not None else {}
        )
        self._commands: list[CommandRecord] = []
        self._staged_temps: list[tuple[Path, Path]] = []
        self._result: Any = decision.record.result if decision.record is not None else None
        self._inputs: dict[str, FileRecord] = (
            dict(decision.record.inputs) if decision.record is not None else {}
        )
        self._outputs: dict[str, FileRecord] = (
            dict(decision.record.outputs) if decision.record is not None else {}
        )
        self._record: StepRecord | None = decision.record
        self._started_at: str | None = None
        self._t0: float = 0.0

    @property
    def step_id(self) -> str:
        """Unique identifier of this step within the manifest."""
        return self._spec.step_id

    @property
    def reused(self) -> bool:
        """``True`` if this step matched a valid previous execution on disk."""
        return self._decision.reusable

    @property
    def dry_run(self) -> bool:
        """``True`` when the parent :class:`Tracker` is in ``dry_run`` mode."""
        return self._tracker.dry_run

    @property
    def would_run(self) -> bool:
        """``True`` if this step is not reusable (would execute in a real run)."""
        return not self._decision.reusable

    @property
    def should_run(self) -> bool:
        """``True`` iff the step body should execute (always ``False`` in ``dry_run``)."""
        return (not self._decision.reusable) and (not self._tracker.dry_run)

    @property
    def reason(self) -> str:
        """Human-readable explanation for reuse or rerun."""
        return self._decision.reason

    @property
    def diffs(self) -> tuple[str, ...]:
        """Tuple of individual invalidation reasons (empty when reused)."""
        return self._decision.diffs

    @property
    def inputs(self) -> dict[str, FileRecord]:
        """Captured input :class:`FileRecord` mapping."""
        return dict(self._inputs)

    @property
    def outputs(self) -> dict[str, FileRecord]:
        """Captured output :class:`FileRecord` mapping (available on reuse or after step exit)."""
        return dict(self._outputs)

    @property
    def result(self) -> Any:
        """Structured JSON result produced by (or reused from) this step."""
        return self._result

    @property
    def record(self) -> StepRecord | None:
        """Final :class:`StepRecord` (available on reuse or after exiting the ``with`` block)."""
        return self._record

    def set_outputs(
        self,
        outputs: Mapping[str, Path | str | FileSpec],
        *,
        file_check: FileCheck | None = None,
    ) -> None:
        """Declare or replace this step's output file mapping."""
        mode = file_check if file_check is not None else self._tracker.file_check
        resolved = resolve_file_specs(outputs, self._tracker.base_dir, default_check=mode)
        validate_no_input_output_overlap(self._spec.inputs, resolved, step_id=self.step_id)
        self._tracker._check_output_conflicts(self.step_id, resolved)
        self._tracker._claim_outputs(self.step_id, resolved)
        self._output_specs = resolved

    def add_output(
        self,
        name: str,
        path: Path | str,
        *,
        check: FileCheck | None = None,
        allow_empty: bool = False,
    ) -> None:
        """Register one output file by logical ``name``."""
        mode = check if check is not None else self._tracker.file_check
        resolved = resolve_file_specs(
            {name: FileSpec(path, check=mode, allow_empty=allow_empty)},
            self._tracker.base_dir,
            default_check=mode,
        )
        validate_no_input_output_overlap(self._spec.inputs, resolved, step_id=self.step_id)
        self._tracker._check_output_conflicts(self.step_id, resolved)
        self._tracker._claim_outputs(self.step_id, resolved)
        self._output_specs.update(resolved)

    def set_result(self, value: Any) -> None:
        """Attach a JSON-serializable scientific summary/result payload to this step."""
        self._result = sanitize_value(
            value, self._tracker.base_dir, workspace=self._tracker.workspace
        )

    def record_command(
        self,
        *,
        program: str,
        argv: Sequence[str] = (),
        shell: str = "",
        cwd: Path | str | None = None,
        returncode: int | None = None,
        log_file: Path | str | None = None,
        elapsed_seconds: float | None = None,
    ) -> CommandRecord:
        """Attach an external command invocation record to this step."""
        cwd_str: str | None = None
        if cwd is not None:
            cwd_str = workspace_relative_path(
                resolve_workspace_path(self._tracker.base_dir, cwd),
                self._tracker.base_dir,
                workspace=self._tracker.workspace,
            )
        log_str: str | None = None
        if log_file is not None:
            log_str = workspace_relative_path(
                resolve_workspace_path(self._tracker.base_dir, log_file),
                self._tracker.base_dir,
                workspace=self._tracker.workspace,
            )
        cmd_rec = CommandRecord(
            program=str(program),
            argv=[str(a) for a in argv],
            shell=str(shell),
            cwd=cwd_str,
            returncode=returncode,
            log_file=log_str,
            elapsed_seconds=elapsed_seconds,
        )
        self._commands.append(cmd_rec)
        return cmd_rec

    def temp_path(self, final_path: Path | str) -> Path:
        """Allocate a non-existing sibling temporary path that promotes atomically on step success.

        May only be called when :attr:`should_run` is ``True`` (raises
        :class:`~trackyou.errors.TrackyouError` during ``dry_run`` or reuse so
        no directories or temp files are ever leaked).
        """
        if not self.should_run:
            raise TrackyouError(
                f"step.temp_path() cannot be called for step {self.step_id!r} when "
                f"should_run is False (reused={self.reused}, dry_run={self.dry_run})."
            )
        dest = resolve_workspace_path(self._tracker.base_dir, final_path)
        self._tracker._check_single_output_conflict(self.step_id, dest)
        if any(s.path == dest for s in self._spec.inputs.values()):
            raise ValueError(
                f"Step {self.step_id!r} cannot stage temp_path targeting its own input: {dest}"
            )
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(f".{dest.name}.{uuid.uuid4().hex[:10]}.tmp")
        self._staged_temps.append((tmp, dest))
        return tmp

    def _cleanup_staged_temps(self) -> None:
        for tmp, _ in self._staged_temps:
            if tmp.is_symlink() or tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass
        self._staged_temps.clear()

    def _promote_staged_temps(self) -> None:
        for tmp, dest in self._staged_temps:
            if not (tmp.is_file() or tmp.is_symlink()):
                raise FileNotFoundError(
                    f"Step {self.step_id!r} did not write expected staged temp file: {tmp}"
                )
            dest.parent.mkdir(parents=True, exist_ok=True)
            os.replace(tmp, dest)
        self._staged_temps.clear()

    def __enter__(self) -> Step:
        if self._decision.reusable:
            assert self._decision.record is not None
            self._record = self._decision.record
            self._tracker._store_step(self._record, checkpoint=not self._tracker.dry_run)
            return self

        if self._tracker.dry_run:
            dry_inputs: dict[str, FileRecord] = {}
            for key, in_spec in self._spec.inputs.items():
                if in_spec.path.is_file():
                    dry_inputs[key] = FileRecord.capture(
                        in_spec.path, check=in_spec.check, allow_empty=in_spec.allow_empty
                    )
            self._inputs = dry_inputs
            self._record = StepRecord(
                step_id=self._spec.step_id,
                kind=self._spec.kind,
                status="dry_run",
                program=self._spec.program,
                callable=self._spec.callable,
                code_hash=self._spec.code_hash,
                version=self._spec.version,
                depends_on=list(self._spec.depends_on),
                dep_digests=dict(self._spec.dep_digests or {}),
                params=dict(self._spec.params),
                inputs=dry_inputs,
                reason=self._decision.reason,
            )
            self._tracker._store_step(self._record, checkpoint=False)
            return self

        # Real execution: write crash-safe 'running' checkpoint BEFORE touching outputs.
        self._started_at = utc_now_iso()
        self._t0 = time.monotonic()
        running_rec = StepRecord(
            step_id=self._spec.step_id,
            kind=self._spec.kind,
            status="running",
            program=self._spec.program,
            callable=self._spec.callable,
            code_hash=self._spec.code_hash,
            version=self._spec.version,
            depends_on=list(self._spec.depends_on),
            dep_digests=dict(self._spec.dep_digests or {}),
            params=dict(self._spec.params),
            started_at=self._started_at,
            reason=self._decision.reason,
        )
        self._tracker._store_step(running_rec, checkpoint=True)

        try:
            if self._clean_before_rerun:
                self._tracker._clean_step_outputs(
                    self.step_id,
                    declared_outputs=self._output_specs,
                    current_inputs=self._spec.inputs,
                )
            self._inputs = {
                k: FileRecord.capture(s.path, check=s.check, allow_empty=s.allow_empty)
                for k, s in self._spec.inputs.items()
            }
        except BaseException as exc:
            self._record_failure(exc)
            raise

        return self

    def _record_failure(self, exc: BaseException) -> None:
        self._cleanup_staged_temps()
        elapsed = time.monotonic() - self._t0 if self._t0 else 0.0
        fail_rec = StepRecord(
            step_id=self._spec.step_id,
            kind=self._spec.kind,
            status="failed",
            program=self._spec.program,
            callable=self._spec.callable,
            code_hash=self._spec.code_hash,
            version=self._spec.version,
            depends_on=list(self._spec.depends_on),
            dep_digests=dict(self._spec.dep_digests or {}),
            params=dict(self._spec.params),
            inputs=dict(self._inputs),
            outputs={},
            commands=list(self._commands),
            started_at=self._started_at,
            finished_at=utc_now_iso(),
            elapsed_seconds=elapsed,
            error=f"{type(exc).__name__}: {exc}",
            reason=self._decision.reason,
        )
        self._record = fail_rec
        if isinstance(exc, CommandExecutionError) and exc.record is None:
            exc.record = fail_rec
        self._tracker._store_step(
            fail_rec, checkpoint=True, status_override="failed", error=fail_rec.error
        )

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        if self._decision.reusable or self._tracker.dry_run:
            self._cleanup_staged_temps()
            return None

        if exc_val is not None:
            self._record_failure(exc_val)
            return None

        try:
            # Verify output conflicts BEFORE promoting any staged temp files!
            self._tracker._check_output_conflicts(self.step_id, self._output_specs)
            for _, dest in self._staged_temps:
                self._tracker._check_single_output_conflict(self.step_id, dest)
            self._promote_staged_temps()
            captured_outputs = capture_outputs_from_specs(
                self.step_id,
                self._output_specs,
                require_outputs=self._spec.require_outputs,
                has_result=self._result is not None,
            )
            verify_inputs_stable(self.step_id, self._inputs)
            elapsed = time.monotonic() - self._t0
            self._outputs = captured_outputs
            completed_rec = StepRecord(
                step_id=self._spec.step_id,
                kind=self._spec.kind,
                status="completed",
                program=self._spec.program,
                callable=self._spec.callable,
                code_hash=self._spec.code_hash,
                version=self._spec.version,
                depends_on=list(self._spec.depends_on),
                dep_digests=dict(self._spec.dep_digests or {}),
                params=dict(self._spec.params),
                inputs=dict(self._inputs),
                outputs=captured_outputs,
                result=self._result,
                commands=list(self._commands),
                started_at=self._started_at,
                finished_at=utc_now_iso(),
                elapsed_seconds=elapsed,
                reason=self._decision.reason,
            )
            self._record = completed_rec
            self._tracker._store_step(completed_rec, checkpoint=True)
        except BaseException as exc:
            self._record_failure(exc)
            raise
        return None


class Tracker:
    """Manifest-backed execution tracker with crash-safe in-place incremental reuse.

    Parameters
    ----------
    manifest_path:
        Path to the ``manifest.json`` file managed by this tracker.
    name:
        Logical name of the stage, target, or analysis run (e.g. ``"flare"``).
    workspace:
        Optional workspace root directory used to encode sibling relative POSIX
        paths (defaults to ``manifest_path.parent``).
    metadata:
        Optional descriptive background info stored at the top of
        ``manifest.json`` (never participates in cache invalidation).
    file_check:
        Default disk verification policy: ``"hybrid"``, ``"sha256"``,
        ``"size_mtime"``, or ``"nonempty"``.
    code_check:
        Default Python function AST hash policy: ``"record"``, ``"invalidate"``,
        or ``"off"``.
    float_tol:
        Optional absolute tolerance (``float`` or ``{param_name: abs_tol}``)
        applied to finite ``float`` values when comparing ``params``.
    clean_before_rerun:
        When ``True``, removes previously recorded (and pre-declared) output
        files owned exclusively by a step right before rerunning it.
    lock:
        When ``True``, acquires an exclusive POSIX lock in ``with Tracker(...)``
        *before* reading any existing ``manifest.json``.
    dry_run:
        When ``True``, evaluates reuse and cascades ``depends_on`` plans without
        creating directories, acquiring locks, writing files, or running steps.
    force:
        When ``True``, forces every step in this run to execute instead of
        reusing previous records.
    """

    def __init__(
        self,
        manifest_path: Path | str,
        name: str,
        *,
        workspace: Path | str | None = None,
        metadata: Mapping[str, Any] | None = None,
        file_check: FileCheck = "hybrid",
        code_check: CodeCheck = "record",
        float_tol: FloatTolerance = None,
        clean_before_rerun: bool = False,
        lock: bool = False,
        lock_path: Path | str | None = None,
        dry_run: bool = False,
        force: bool = False,
    ) -> None:
        if not isinstance(name, str) or not name.strip():
            raise ValueError("Tracker 'name' must be a non-empty string.")
        self.manifest_path = normalize_lexical_path(manifest_path)
        self.base_dir = self.manifest_path.parent
        self.name = name.strip()
        self.workspace = (
            normalize_lexical_path(workspace) if workspace is not None else self.base_dir
        )
        self._metadata_arg: dict[str, Any] | None = (
            dict(metadata) if metadata is not None else None
        )
        self.metadata = dict(self._metadata_arg) if self._metadata_arg is not None else {}
        self.file_check: FileCheck = validate_file_check(file_check)
        self.code_check: CodeCheck = validate_code_check(code_check)
        self.float_tol: FloatTolerance = float_tol
        self.clean_before_rerun = bool(clean_before_rerun)
        self.lock = bool(lock)
        self.lock_path = (
            normalize_lexical_path(lock_path)
            if lock_path is not None
            else self.base_dir / f".{self.manifest_path.name}.lock"
        )
        self.dry_run = bool(dry_run)
        self.force = bool(force)

        self._lock_stack: ExitStack | None = None
        self._locked: bool = False
        self._finished: bool = False
        self._steps: dict[str, StepRecord] = {}
        self._active_order: list[str] = []
        self._claimed_outputs: dict[Path, str] = {}
        self._pending_specs: dict[str, StepSpec] = {}
        self._pending_reasons: dict[str, str] = {}
        self._started_pending: set[str] = set()
        self._products: dict[str, Any] | None = None
        self._summary: dict[str, Any] | None = None
        self._ctx_tokens: list[Token[Tracker | None]] = []
        self.previous: Manifest | None = None

        if not self.lock:
            self.previous = self._load_previous()
            self._sync_previous_metadata()

    def _sync_previous_metadata(self) -> None:
        if self._metadata_arg is None and self.previous is not None:
            self.metadata = dict(self.previous.metadata)

    def _ensure_open(self) -> None:
        if self.lock and not self._locked and not self.dry_run:
            raise TrackyouError(
                "Tracker(lock=True) must be used as a context manager: "
                "'with Tracker(..., lock=True) as tracker:'."
            )
        if self._finished:
            raise TrackyouError(
                f"Tracker {self.name!r} is already finalized; cannot add or modify steps."
            )

    def _load_previous(self) -> Manifest | None:
        if not self.manifest_path.is_file():
            return None
        try:
            raw = read_json(self.manifest_path)
            prev = Manifest.from_dict(
                self.base_dir,
                raw,
                manifest_path=self.manifest_path,
                workspace=self.workspace,
            )
        except SchemaVersionError:
            raise
        except (OSError, UnicodeDecodeError, ValueError, ManifestCorruptError) as exc:
            if self.force:
                return None
            if isinstance(exc, ManifestCorruptError):
                raise
            raise ManifestCorruptError(
                f"Failed to load existing manifest at {self.manifest_path}: {exc}"
            ) from exc

        if prev.name != self.name:
            raise ManifestMismatchError(
                f"Manifest at {self.manifest_path} belongs to {prev.name!r}, "
                f"expected {self.name!r}."
            )
        return prev

    def __enter__(self) -> Tracker:
        if self.lock and not self.dry_run:
            stack = ExitStack()
            stack.enter_context(exclusive_lock(self.lock_path))
            self._lock_stack = stack
            self._locked = True
            try:
                self.previous = self._load_previous()
                self._sync_previous_metadata()
            except BaseException:
                self._release_lock()
                raise
        elif self.lock and self.dry_run:
            self.previous = self._load_previous()
            self._sync_previous_metadata()
        self._ctx_tokens.append(_CURRENT_TRACKER.set(self))
        return self

    def _release_lock(self) -> None:
        if self._lock_stack is not None:
            self._lock_stack.close()
            self._lock_stack = None
        self._locked = False

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        try:
            if exc_val is not None:
                # Any started-but-unrecorded pending worker steps must be marked failed.
                for sid in list(self._started_pending):
                    self._mark_unfinished_pending_failed(
                        sid, f"Coordinator aborted: {type(exc_val).__name__}: {exc_val}"
                    )
                # Always persist failed status on uncaught exception, even after finish().
                self.fail(f"{type(exc_val).__name__}: {exc_val}")
            elif not self._finished:
                self.finish()
        finally:
            if self._ctx_tokens:
                _CURRENT_TRACKER.reset(self._ctx_tokens.pop())
            self._release_lock()
        return None

    def _mark_unfinished_pending_failed(self, step_id: str, error: str) -> None:
        self._started_pending.discard(step_id)
        pending = self._pending_specs.pop(step_id, None)
        self._pending_reasons.pop(step_id, None)
        rec = StepRecord(
            step_id=step_id,
            kind=pending.kind if pending is not None else "custom",
            status="failed",
            program=pending.program if pending is not None else None,
            callable=pending.callable if pending is not None else None,
            code_hash=pending.code_hash if pending is not None else None,
            version=pending.version if pending is not None else None,
            depends_on=list(pending.depends_on) if pending is not None else [],
            dep_digests=dict(pending.dep_digests or {}) if pending is not None else {},
            params=dict(pending.params) if pending is not None else {},
            finished_at=utc_now_iso(),
            error=error,
            reason="ran: aborted before completion",
        )
        self._steps[step_id] = rec
        if step_id not in self._active_order:
            self._active_order.append(step_id)

    def _check_step_id_unique(self, step_id: str, *, allow_started_pending: bool = False) -> None:
        if step_id in self._steps:
            if allow_started_pending and step_id in self._started_pending:
                return
            raise ValueError(
                f"Step {step_id!r} was already recorded in this Tracker run."
            )
        if not allow_started_pending and step_id in self._pending_specs:
            raise ValueError(
                f"Step {step_id!r} already has a pending check_step() reservation in this run."
            )

    def _check_single_output_conflict(self, step_id: str, path: Path) -> None:
        owner = self._claimed_outputs.get(path)
        if owner is not None and owner != step_id:
            raise ValueError(
                f"Output path {path} is declared by both step {owner!r} and step {step_id!r}."
            )
        if self.previous is not None:
            for prev_sid, prev_rec in self.previous.steps.items():
                if prev_sid == step_id:
                    continue
                if prev_sid in self._steps:
                    # Superseded by current run; its current outputs are in _claimed_outputs.
                    continue
                for out_rec in prev_rec.outputs.values():
                    if out_rec.path == path:
                        raise ValueError(
                            f"Output path {path} is already owned by retained step "
                            f"{prev_sid!r} in the existing manifest."
                        )

    def _check_output_conflicts(
        self,
        step_id: str,
        output_specs: Mapping[str, ResolvedFileSpec],
    ) -> None:
        for out_spec in output_specs.values():
            self._check_single_output_conflict(step_id, out_spec.path)

    def _claim_outputs(
        self,
        step_id: str,
        output_specs: Mapping[str, ResolvedFileSpec],
    ) -> None:
        for out_spec in output_specs.values():
            self._claimed_outputs[out_spec.path] = step_id

    def _clean_step_outputs(
        self,
        step_id: str,
        *,
        declared_outputs: Mapping[str, ResolvedFileSpec],
        current_inputs: Mapping[str, ResolvedFileSpec],
    ) -> None:
        # Only clean on an actual rerun (when step_id existed in previous manifest).
        if self.previous is None or step_id not in self.previous.steps:
            return

        # Protect current step's inputs AND every other step's inputs & outputs!
        protected: set[Path] = {s.path for s in current_inputs.values()}
        for sid, rec in self.previous.steps.items():
            if sid != step_id:
                protected.update(i.path for i in rec.inputs.values())
                protected.update(o.path for o in rec.outputs.values())
        for sid, rec in self._steps.items():
            if sid != step_id:
                protected.update(i.path for i in rec.inputs.values())
                protected.update(o.path for o in rec.outputs.values())
        for sid, spec in self._pending_specs.items():
            if sid != step_id:
                protected.update(i.path for i in spec.inputs.values())
                if spec.outputs:
                    protected.update(o.path for o in spec.outputs.values())

        candidates: set[Path] = set()
        candidates.update(
            o.path for o in self.previous.steps[step_id].outputs.values()
        )
        candidates.update(s.path for s in declared_outputs.values())

        for target in sorted(candidates):
            if target in protected:
                continue
            if target.is_symlink() or target.is_file():
                target.unlink()

    def _build_step_spec(
        self,
        step_id: str,
        *,
        kind: StepKind,
        params: Mapping[str, Any] | None,
        inputs: Mapping[str, Path | str | FileSpec] | None,
        outputs: Mapping[str, Path | str | FileSpec] | None,
        depends_on: Sequence[str] | None,
        program: str | None,
        callable_name: str | None,
        code_hash: str | None,
        code_check: CodeCheck | None,
        version: str | None,
        file_check: FileCheck | None,
        float_tol: FloatTolerance,
        require_outputs: bool,
        path_base_dir: Path | None = None,
    ) -> tuple[StepSpec, str | None]:
        if not isinstance(step_id, str) or not step_id.strip():
            raise ValueError("step_id must be a non-empty string.")
        eff_file_check = (
            validate_file_check(file_check) if file_check is not None else self.file_check
        )
        eff_code_check = (
            validate_code_check(code_check) if code_check is not None else self.code_check
        )
        eff_float_tol = self.float_tol if float_tol is None else float_tol
        eff_base = path_base_dir if path_base_dir is not None else self.base_dir

        norm_params = sanitize_params(params, self.base_dir, workspace=self.workspace)
        resolved_inputs = resolve_file_specs(inputs, eff_base, default_check=eff_file_check)
        resolved_outputs = (
            resolve_file_specs(outputs, eff_base, default_check=eff_file_check)
            if outputs is not None
            else None
        )
        validate_no_input_output_overlap(resolved_inputs, resolved_outputs, step_id=step_id)
        if resolved_outputs is not None:
            self._check_output_conflicts(step_id, resolved_outputs)

        prev_steps = self.previous.steps if self.previous is not None else {}
        dep_ids, dep_digests, cascade_msg = resolve_dependencies(
            depends_on,
            step_id=step_id,
            current_steps=self._steps,
            previous_steps=prev_steps,
            base_dir=self.base_dir,
            workspace=self.workspace,
            dry_run=self.dry_run,
        )
        spec = StepSpec(
            step_id=step_id,
            kind=kind,
            params=norm_params,
            inputs=resolved_inputs,
            outputs=resolved_outputs,
            program=program,
            callable=callable_name,
            code_hash=code_hash,
            code_check=eff_code_check,
            version=version,
            depends_on=dep_ids,
            dep_digests=dep_digests,
            require_outputs=require_outputs,
            float_tol=eff_float_tol,
        )
        return spec, cascade_msg

    def _merge_steps(self, *, prune_unseen_steps: bool = False) -> dict[str, StepRecord]:
        if prune_unseen_steps or self.previous is None:
            return dict(self._steps)
        merged = dict(self.previous.steps)
        merged.update(self._steps)
        return merged

    def _build_manifest(
        self,
        *,
        status: ManifestStatus,
        error: str | None = None,
        prune_unseen_steps: bool = False,
    ) -> Manifest:
        merged_steps = self._merge_steps(prune_unseen_steps=prune_unseen_steps)

        if self._products is not None:
            products = dict(self._products)
        elif self.previous is not None:
            products = dict(self.previous.products)
        else:
            products = {}

        if self._summary is not None:
            summary = dict(self._summary)
        elif self.previous is not None:
            summary = dict(self.previous.summary)
        else:
            summary = {}

        stale_steps = list(
            find_stale_steps(merged_steps, self.base_dir, workspace=self.workspace).keys()
        )

        return Manifest(
            name=self.name,
            status=status,
            schema_version=MANIFEST_SCHEMA_VERSION,
            updated_at=utc_now_iso(),
            metadata=dict(self.metadata),
            last_run_steps=list(self._active_order),
            stale_steps=stale_steps,
            steps=merged_steps,
            products=products,
            summary=summary,
            error=error,
            manifest_path=self.manifest_path,
            workspace=self.workspace,
        )

    def _write_checkpoint(
        self,
        *,
        status: ManifestStatus,
        error: str | None = None,
        prune_unseen_steps: bool = False,
    ) -> Manifest:
        manifest = self._build_manifest(
            status=status,
            error=error,
            prune_unseen_steps=prune_unseen_steps,
        )
        if not self.dry_run:
            atomic_write_json(
                self.manifest_path,
                manifest.to_dict(self.base_dir, workspace=self.workspace),
            )
        return manifest

    def _store_step(
        self,
        record: StepRecord,
        *,
        checkpoint: bool,
        status_override: ManifestStatus | None = None,
        error: str | None = None,
    ) -> None:
        self._steps[record.step_id] = record
        if record.step_id not in self._active_order:
            self._active_order.append(record.step_id)
        for out_rec in record.outputs.values():
            self._claimed_outputs[out_rec.path] = record.step_id
        if checkpoint:
            st: ManifestStatus = status_override if status_override is not None else "running"
            self._write_checkpoint(status=st, error=error)

    def check_step(
        self,
        step_id: str,
        *,
        kind: StepKind = "custom",
        params: Mapping[str, Any] | None = None,
        inputs: Mapping[str, Path | str | FileSpec] | None = None,
        outputs: Mapping[str, Path | str | FileSpec] | None = None,
        depends_on: Sequence[str] | None = None,
        program: str | None = None,
        fn: Callable[..., Any] | None = None,
        version: str | None = None,
        file_check: FileCheck | None = None,
        code_check: CodeCheck | None = None,
        float_tol: FloatTolerance = None,
        require_outputs: bool = True,
        force: bool = False,
        reuse_if: ReuseVetoFn | None = None,
        match_override: MatchOverrideFn | None = None,
        reserve: bool = True,
    ) -> ReuseDecision:
        """Check whether ``step_id`` can reuse its previous manifest record without executing.

        When ``reserve=True`` (default) and the step is not reusable, reserves
        ``step_id`` and its declared output paths immediately so duplicate IDs
        or conflicting parallel outputs fail before submitting workers.
        """
        self._ensure_open()
        if reserve:
            self._check_step_id_unique(step_id)

        eff_kind: StepKind = kind
        callable_name: str | None = None
        code_hash: str | None = None
        eff_code_check = (
            validate_code_check(code_check) if code_check is not None else self.code_check
        )
        if fn is not None:
            eff_kind = "function"
            callable_name = callable_qualname(fn)
            code_hash = None if eff_code_check == "off" else compute_function_code_hash(fn)
        elif program is not None and kind == "custom":
            eff_kind = "command"

        spec, cascade_msg = self._build_step_spec(
            step_id,
            kind=eff_kind,
            params=params,
            inputs=inputs,
            outputs=outputs,
            depends_on=depends_on,
            program=program,
            callable_name=callable_name,
            code_hash=code_hash,
            code_check=eff_code_check,
            version=version,
            file_check=file_check,
            float_tol=float_tol,
            require_outputs=require_outputs,
        )
        prev = self.previous.steps.get(step_id) if self.previous is not None else None
        decision = evaluate_reuse(
            spec,
            prev,
            force=self.force or force,
            dry_run=self.dry_run,
            dry_run_cascade=cascade_msg,
            reuse_if=reuse_if,
            match_override=match_override,
        )
        if reserve and not decision.reusable:
            self._pending_specs[step_id] = spec
            self._pending_reasons[step_id] = decision.reason
            if spec.outputs is not None:
                self._claim_outputs(step_id, spec.outputs)
        return decision

    def start_step(
        self,
        step_id: str,
        *,
        clean_before_rerun: bool | None = None,
    ) -> StepRecord:
        """Persist a crash-safe ``running`` checkpoint before submitting an isolated worker.

        Call this in the coordinator process after :meth:`check_step` returns a
        non-reusable decision and *before* ``pool.submit(run_isolated_step, ...)``.
        When ``clean_before_rerun`` is enabled, safely cleans owned stale outputs
        under coordinator ownership rules before the worker touches disk.
        """
        self._ensure_open()
        spec = self._pending_specs.get(step_id)
        if spec is None:
            raise ValueError(
                f"Step {step_id!r} has no pending check_step() reservation; "
                "call check_step() before start_step()."
            )
        if step_id in self._started_pending:
            raise ValueError(f"Step {step_id!r} was already started.")

        reason = self._pending_reasons.get(step_id, "ran: parallel worker")
        if self.dry_run:
            dry_rec = StepRecord(
                step_id=step_id,
                kind=spec.kind,
                status="dry_run",
                program=spec.program,
                callable=spec.callable,
                code_hash=spec.code_hash,
                version=spec.version,
                depends_on=list(spec.depends_on),
                dep_digests=dict(spec.dep_digests or {}),
                params=dict(spec.params),
                reason=reason,
            )
            self._pending_specs.pop(step_id, None)
            self._pending_reasons.pop(step_id, None)
            self._store_step(dry_rec, checkpoint=False)
            return dry_rec

        running_rec = StepRecord(
            step_id=step_id,
            kind=spec.kind,
            status="running",
            program=spec.program,
            callable=spec.callable,
            code_hash=spec.code_hash,
            version=spec.version,
            depends_on=list(spec.depends_on),
            dep_digests=dict(spec.dep_digests or {}),
            params=dict(spec.params),
            started_at=utc_now_iso(),
            reason=reason,
        )
        self._started_pending.add(step_id)
        self._store_step(running_rec, checkpoint=True)

        eff_clean = (
            self.clean_before_rerun
            if clean_before_rerun is None
            else bool(clean_before_rerun)
        )
        if eff_clean:
            self._clean_step_outputs(
                step_id,
                declared_outputs=spec.outputs or {},
                current_inputs=spec.inputs,
            )
        return running_rec

    def reuse_step(self, decision: ReuseDecision) -> StepRecord:
        """Record a reusable :class:`ReuseDecision` returned by :meth:`check_step`."""
        self._ensure_open()
        if not decision.reusable or decision.record is None:
            raise ValueError("Cannot call reuse_step() on a non-reusable ReuseDecision.")
        self._check_step_id_unique(decision.record.step_id)
        for out_rec in decision.record.outputs.values():
            self._check_single_output_conflict(decision.record.step_id, out_rec.path)
        self._store_step(decision.record, checkpoint=not self.dry_run)
        return decision.record

    def _validate_worker_record(self, pending: StepSpec, record: StepRecord) -> None:
        if record.kind != pending.kind:
            raise ValueError(
                f"Worker record for {record.step_id!r} kind mismatch: "
                f"expected {pending.kind!r}, got {record.kind!r}."
            )
        if record.program != pending.program:
            raise ValueError(
                f"Worker record for {record.step_id!r} program mismatch: "
                f"expected {pending.program!r}, got {record.program!r}."
            )
        if record.callable != pending.callable:
            raise ValueError(
                f"Worker record for {record.step_id!r} callable mismatch: "
                f"expected {pending.callable!r}, got {record.callable!r}."
            )
        if record.code_hash != pending.code_hash:
            raise ValueError(
                f"Worker record for {record.step_id!r} code_hash mismatch."
            )
        if record.version != pending.version:
            raise ValueError(
                f"Worker record for {record.step_id!r} version mismatch: "
                f"expected {pending.version!r}, got {record.version!r}."
            )
        if record.params != pending.params:
            raise ValueError(
                f"Worker record for {record.step_id!r} params do not match pending spec."
            )
        if record.status in READY_STATUSES:
            expected_in = {k: (s.path, s.check) for k, s in pending.inputs.items()}
            actual_in = {k: (r.path, r.check) for k, r in record.inputs.items()}
            if expected_in != actual_in:
                raise ValueError(
                    f"Worker record for {record.step_id!r} inputs do not match pending spec."
                )
            if pending.outputs is not None:
                expected_out = {k: (s.path, s.check) for k, s in pending.outputs.items()}
                actual_out = {k: (r.path, r.check) for k, r in record.outputs.items()}
                if expected_out != actual_out:
                    raise ValueError(
                        f"Worker record for {record.step_id!r} outputs do not match pending spec."
                    )

    def record_step(self, record: StepRecord) -> StepRecord:
        """Merge a worker-produced :class:`StepRecord` (from ``run_isolated_step``) atomically."""
        self._ensure_open()
        self._check_step_id_unique(record.step_id, allow_started_pending=True)
        pending = self._pending_specs.get(record.step_id)
        if pending is not None:
            # Validate completely BEFORE popping pending reservation!
            self._validate_worker_record(pending, record)

        for out_rec in record.outputs.values():
            self._check_single_output_conflict(record.step_id, out_rec.path)

        # All checks passed: consume pending reservation and propagate dependencies.
        if pending is not None:
            self._pending_specs.pop(record.step_id, None)
            self._pending_reasons.pop(record.step_id, None)
            self._started_pending.discard(record.step_id)
            if pending.depends_on:
                record.depends_on = list(pending.depends_on)
                record.dep_digests = dict(pending.dep_digests or {})

        if record.status == "failed":
            self._store_step(
                record,
                checkpoint=not self.dry_run,
                status_override="failed",
                error=record.error,
            )
        else:
            self._store_step(record, checkpoint=not self.dry_run)
        return record

    def record_step_failure(self, step_id: str, error: str) -> StepRecord:
        """Record a failed step when a worker crashed externally (e.g. ``BrokenProcessPool``)."""
        self._ensure_open()
        pending = self._pending_specs.pop(step_id, None)
        self._pending_reasons.pop(step_id, None)
        self._started_pending.discard(step_id)
        rec = StepRecord(
            step_id=step_id,
            kind=pending.kind if pending is not None else "custom",
            status="failed",
            program=pending.program if pending is not None else None,
            callable=pending.callable if pending is not None else None,
            code_hash=pending.code_hash if pending is not None else None,
            version=pending.version if pending is not None else None,
            depends_on=list(pending.depends_on) if pending is not None else [],
            dep_digests=dict(pending.dep_digests or {}) if pending is not None else {},
            params=dict(pending.params) if pending is not None else {},
            finished_at=utc_now_iso(),
            error=error,
            reason="ran: worker crashed",
        )
        self._store_step(
            rec,
            checkpoint=not self.dry_run,
            status_override="failed",
            error=error,
        )
        return rec

    def _cancel_pending_step(self, step_id: str) -> None:
        """Release an unstarted ``check_step()`` reservation and its claimed output paths."""
        if step_id in self._started_pending:
            return
        pending = self._pending_specs.pop(step_id, None)
        self._pending_reasons.pop(step_id, None)
        if pending is not None and pending.outputs is not None:
            for out_spec in pending.outputs.values():
                if self._claimed_outputs.get(out_spec.path) == step_id:
                    self._claimed_outputs.pop(out_spec.path, None)

    def parallel(
        self,
        max_workers: int | None = None,
        *,
        kind: ExecutorKind = "process",
        executor: Executor | None = None,
        on_complete: OnCompleteFn | None = None,
        raise_on_error: bool = False,
        mp_context: Any | None = None,
    ) -> ParallelPool:
        """Open a coordinator-managed :class:`~trackyou.ParallelPool` for fan-out steps.

        Example::

            with tracker.parallel(max_workers=4) as pool:
                for chunk in chunks:
                    pool.submit(
                        f"chunk:{chunk.id}",
                        build_chunk,
                        call_args=(chunk.id, chunk.path),
                        params={"id": chunk.id},
                        outputs={"cube": chunk.path},
                    )
        """
        self._ensure_open()
        return ParallelPool(
            self,
            max_workers=max_workers,
            kind=kind,
            executor=executor,
            on_complete=on_complete,
            raise_on_error=raise_on_error,
            mp_context=mp_context,
        )

    def step(
        self,
        step_id: str,
        *,
        params: Mapping[str, Any] | None = None,
        inputs: Mapping[str, Path | str | FileSpec] | None = None,
        outputs: Mapping[str, Path | str | FileSpec] | None = None,
        depends_on: Sequence[str] | None = None,
        program: str | None = None,
        version: str | None = None,
        file_check: FileCheck | None = None,
        float_tol: FloatTolerance = None,
        clean_before_rerun: bool | None = None,
        require_outputs: bool = True,
        force: bool = False,
        reuse_if: ReuseVetoFn | None = None,
        match_override: MatchOverrideFn | None = None,
    ) -> Step:
        """Open a tracked step context manager for custom code or custom runners."""
        self._ensure_open()
        self._check_step_id_unique(step_id)
        kind: StepKind = "command" if program is not None else "custom"
        spec, cascade_msg = self._build_step_spec(
            step_id,
            kind=kind,
            params=params,
            inputs=inputs,
            outputs=outputs,
            depends_on=depends_on,
            program=program,
            callable_name=None,
            code_hash=None,
            code_check="off",
            version=version,
            file_check=file_check,
            float_tol=float_tol,
            require_outputs=require_outputs,
        )
        if spec.outputs is not None:
            self._claim_outputs(step_id, spec.outputs)
        prev = self.previous.steps.get(step_id) if self.previous is not None else None
        decision = evaluate_reuse(
            spec,
            prev,
            force=self.force or force,
            dry_run=self.dry_run,
            dry_run_cascade=cascade_msg,
            reuse_if=reuse_if,
            match_override=match_override,
        )
        eff_clean = (
            self.clean_before_rerun
            if clean_before_rerun is None
            else bool(clean_before_rerun)
        )
        return Step(self, spec, decision, clean_before_rerun=eff_clean)

    def run_command(
        self,
        step_id: str,
        argv: Sequence[str],
        *,
        params: Mapping[str, Any] | None = None,
        inputs: Mapping[str, Path | str | FileSpec] | None = None,
        outputs: Mapping[str, Path | str | FileSpec] | None = None,
        depends_on: Sequence[str] | None = None,
        cwd: Path | str | None = None,
        env: Mapping[str, str] | None = None,
        log_file: Path | str | None = None,
        timeout: float | None = None,
        version: str | None = None,
        file_check: FileCheck | None = None,
        float_tol: FloatTolerance = None,
        clean_before_rerun: bool | None = None,
        require_outputs: bool = True,
        force: bool = False,
        reuse_if: ReuseVetoFn | None = None,
        match_override: MatchOverrideFn | None = None,
    ) -> StepRecord:
        """Execute (or reuse) an external command via ``subprocess.run``."""
        self._ensure_open()
        self._check_step_id_unique(step_id)
        argv_list = [str(arg) for arg in argv]
        if not argv_list:
            raise ValueError("argv must contain at least the program name.")

        norm_cwd = (
            resolve_workspace_path(self.base_dir, cwd)
            if cwd is not None
            else self.base_dir
        )
        eff_params: Mapping[str, Any] = (
            params if params is not None else {"argv": argv_list}
        )
        spec, cascade_msg = self._build_step_spec(
            step_id,
            kind="command",
            params=eff_params,
            inputs=inputs,
            outputs=outputs,
            depends_on=depends_on,
            program=argv_list[0],
            callable_name=None,
            code_hash=None,
            code_check="off",
            version=version,
            file_check=file_check,
            float_tol=float_tol,
            require_outputs=require_outputs,
            path_base_dir=norm_cwd,
        )
        if spec.outputs is not None:
            self._claim_outputs(step_id, spec.outputs)
        prev = self.previous.steps.get(step_id) if self.previous is not None else None
        decision = evaluate_reuse(
            spec,
            prev,
            force=self.force or force,
            dry_run=self.dry_run,
            dry_run_cascade=cascade_msg,
            reuse_if=reuse_if,
            match_override=match_override,
        )
        eff_clean = (
            self.clean_before_rerun
            if clean_before_rerun is None
            else bool(clean_before_rerun)
        )
        step = Step(self, spec, decision, clean_before_rerun=eff_clean)
        with step:
            if step.should_run:
                cmd_rec, err_msg = execute_subprocess(
                    argv_list,
                    cwd=norm_cwd,
                    base_dir=self.base_dir,
                    workspace=self.workspace,
                    env=env,
                    log_file=log_file,
                    timeout=timeout,
                )
                step._commands.append(cmd_rec)
                if err_msg is not None:
                    raise CommandExecutionError(err_msg)
        assert step.record is not None
        return step.record

    def run(
        self,
        step_id: str,
        fn: Callable[..., Any],
        *,
        call_args: Sequence[Any] = (),
        call_kwargs: Mapping[str, Any] | None = None,
        params: Mapping[str, Any] | None = None,
        inputs: Mapping[str, Path | str | FileSpec] | None = None,
        outputs: Mapping[str, Path | str | FileSpec] | None = None,
        depends_on: Sequence[str] | None = None,
        version: str | None = None,
        code_check: CodeCheck | None = None,
        file_check: FileCheck | None = None,
        float_tol: FloatTolerance = None,
        clean_before_rerun: bool | None = None,
        require_outputs: bool = True,
        force: bool = False,
        reuse_if: ReuseVetoFn | None = None,
        match_override: MatchOverrideFn | None = None,
    ) -> StepRecord:
        """Execute (or reuse) a core Python function and persist its outputs and JSON result."""
        self._ensure_open()
        self._check_step_id_unique(step_id)
        eff_code_check = (
            validate_code_check(code_check) if code_check is not None else self.code_check
        )
        fn_name = callable_qualname(fn)
        fn_hash = None if eff_code_check == "off" else compute_function_code_hash(fn)

        spec, cascade_msg = self._build_step_spec(
            step_id,
            kind="function",
            params=params,
            inputs=inputs,
            outputs=outputs,
            depends_on=depends_on,
            program=None,
            callable_name=fn_name,
            code_hash=fn_hash,
            code_check=eff_code_check,
            version=version,
            file_check=file_check,
            float_tol=float_tol,
            require_outputs=require_outputs,
        )
        if spec.outputs is not None:
            self._claim_outputs(step_id, spec.outputs)
        prev = self.previous.steps.get(step_id) if self.previous is not None else None
        decision = evaluate_reuse(
            spec,
            prev,
            force=self.force or force,
            dry_run=self.dry_run,
            dry_run_cascade=cascade_msg,
            reuse_if=reuse_if,
            match_override=match_override,
        )
        eff_clean = (
            self.clean_before_rerun
            if clean_before_rerun is None
            else bool(clean_before_rerun)
        )
        step = Step(self, spec, decision, clean_before_rerun=eff_clean)
        with step:
            if step.should_run:
                res = fn(*call_args, **dict(call_kwargs or {}))
                if res is not None:
                    step.set_result(res)
        assert step.record is not None
        return step.record

    def task(
        self,
        _fn: Callable[..., Any] | None = None,
        *,
        step_id: str | Callable[..., str] | None = None,
        inputs: FileDecl | None = None,
        outputs: FileDecl | None = None,
        ignore: str | Sequence[str] | None = None,
        depends_on: str | Sequence[str] | Callable[..., Sequence[str]] | None = None,
        version: str | None = None,
        code_check: CodeCheck | None = None,
        file_check: FileCheck | None = None,
        float_tol: FloatTolerance = None,
        clean_before_rerun: bool | None = None,
        require_outputs: bool = True,
        force: bool = False,
        reuse_if: ReuseVetoFn | None = None,
        match_override: MatchOverrideFn | None = None,
        return_record: bool = False,
    ) -> Any:
        """Bind a :func:`~trackyou.track` decorator directly to this :class:`Tracker` instance."""
        return track(
            _fn,
            step_id=step_id,
            inputs=inputs,
            outputs=outputs,
            ignore=ignore,
            depends_on=depends_on,
            version=version,
            code_check=code_check,
            file_check=file_check,
            float_tol=float_tol,
            clean_before_rerun=clean_before_rerun,
            require_outputs=require_outputs,
            force=force,
            reuse_if=reuse_if,
            match_override=match_override,
            return_record=return_record,
            require_tracker=True,
            tracker=self,
        )

    def fail(self, error: str) -> Manifest:
        """Persist a ``status="failed"`` manifest checkpoint."""
        self._finished = True
        return self._write_checkpoint(status="failed", error=error)

    def finish(
        self,
        *,
        products: Mapping[str, Any] | None = None,
        summary: Mapping[str, Any] | None = None,
        prune_unseen_steps: bool = False,
    ) -> Manifest:
        """Finalize and atomically persist the manifest.

        Inspects the **final merged** step set (after applying
        ``prune_unseen_steps``). If any step in the resulting manifest has
        status ``"failed"`` or ``"running"``, the manifest status is recorded as
        ``"failed"`` rather than ``"completed"``. When zero steps ran and no
        retained failures exist, status is ``"completed"`` (never ``"reused"``).
        """
        self._ensure_open()
        if products is not None:
            self._products = sanitize_value(
                dict(products), self.base_dir, workspace=self.workspace
            )
        if summary is not None:
            self._summary = sanitize_value(
                dict(summary), self.base_dir, workspace=self.workspace
            )

        merged_steps = self._merge_steps(prune_unseen_steps=prune_unseen_steps)
        bad_steps = [
            rec for rec in merged_steps.values() if rec.status in {"failed", "running"}
        ]
        status: ManifestStatus
        error_msg: str | None = None
        if bad_steps:
            status = "failed"
            details = "; ".join(
                f"{rec.step_id}: {rec.error or rec.status}" for rec in bad_steps
            )
            error_msg = f"One or more steps did not complete: {details}"
        elif self.dry_run:
            status = "dry_run"
        elif self._steps and all(rec.status == "reused" for rec in self._steps.values()):
            status = "reused"
        else:
            status = "completed"

        self._finished = True
        return self._write_checkpoint(
            status=status,
            error=error_msg,
            prune_unseen_steps=prune_unseen_steps,
        )
