"""Built-in subprocess execution and isolated worker helper for parallel fan-out."""

from __future__ import annotations

import os
import shlex
import subprocess
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from trackyou.codehash import (
    CodeCheck,
    callable_qualname,
    compute_function_code_hash,
    validate_code_check,
)
from trackyou.errors import InputMutationError, OutputValidationError
from trackyou.fingerprint import FileCheck, FileRecord, FileSpec, validate_file_check
from trackyou.io import utc_now_iso
from trackyou.matching import (
    ResolvedFileSpec,
    resolve_file_specs,
    validate_no_input_output_overlap,
)
from trackyou.models import CommandRecord, StepRecord
from trackyou.paths import normalize_lexical_path, workspace_relative_path
from trackyou.sanitize import sanitize_params, sanitize_value


def format_shell_command(argv: Sequence[str]) -> str:
    """Format an ``argv`` sequence into a copy-pasteable POSIX shell string."""
    return shlex.join([str(arg) for arg in argv])


def _read_log_tail(log_path: Path, max_bytes: int = 8192, max_chars: int = 2000) -> str:
    if not log_path.is_file():
        return ""
    try:
        with log_path.open("rb") as handle:
            handle.seek(0, os.SEEK_END)
            size = handle.tell()
            handle.seek(max(0, size - max_bytes))
            raw = handle.read()
        return raw.decode("utf-8", errors="replace")[-max_chars:].strip()
    except OSError:
        return ""


def _combine_output(stdout: str | bytes | None, stderr: str | bytes | None) -> str:
    parts: list[str] = []
    for stream in (stdout, stderr):
        if not stream:
            continue
        text = stream.decode("utf-8", errors="replace") if isinstance(stream, bytes) else stream
        parts.append(text)
    if len(parts) == 2 and parts[0] and not parts[0].endswith("\n"):
        return parts[0] + "\n" + parts[1]
    return "".join(parts)


def execute_subprocess(
    argv: Sequence[str],
    *,
    cwd: Path | str,
    base_dir: Path | str,
    workspace: Path | str | None = None,
    env: Mapping[str, str] | None = None,
    log_file: Path | str | None = None,
    timeout: float | None = None,
) -> tuple[CommandRecord, str | None]:
    """Execute ``argv`` synchronously and return ``(CommandRecord, error_or_None)``.

    When ``log_file`` is provided, stdout and stderr are streamed directly to the
    log file on disk instead of buffering unbounded output in memory.
    """
    argv_list = [str(arg) for arg in argv]
    if not argv_list:
        raise ValueError("argv must contain at least the program name.")

    norm_cwd = normalize_lexical_path(cwd)
    norm_cwd.mkdir(parents=True, exist_ok=True)
    shell_str = format_shell_command(argv_list)
    cwd_rel = workspace_relative_path(norm_cwd, base_dir, workspace=workspace)

    resolved_log: Path | None = None
    log_rel: str | None = None
    if log_file is not None:
        raw_log = Path(log_file)
        resolved_log = (
            normalize_lexical_path(raw_log)
            if raw_log.is_absolute()
            else normalize_lexical_path(norm_cwd / raw_log)
        )
        resolved_log.parent.mkdir(parents=True, exist_ok=True)
        log_rel = workspace_relative_path(resolved_log, base_dir, workspace=workspace)

    proc_env = None
    if env is not None:
        proc_env = dict(os.environ)
        proc_env.update({str(k): str(v) for k, v in env.items()})

    t0 = time.monotonic()
    returncode: int | None = None
    captured_tail = ""
    try:
        if resolved_log is not None:
            with resolved_log.open("wb") as log_handle:
                proc = subprocess.run(
                    argv_list,
                    cwd=norm_cwd,
                    env=proc_env,
                    stdout=log_handle,
                    stderr=subprocess.STDOUT,
                    timeout=timeout,
                    check=False,
                )
            returncode = proc.returncode
        else:
            proc_txt = subprocess.run(
                argv_list,
                cwd=norm_cwd,
                env=proc_env,
                text=True,
                capture_output=True,
                timeout=timeout,
                check=False,
            )
            returncode = proc_txt.returncode
            captured_tail = _combine_output(proc_txt.stdout, proc_txt.stderr)[-2000:].strip()
    except subprocess.TimeoutExpired as exc:
        elapsed = time.monotonic() - t0
        err_msg = f"{argv_list[0]} timed out after {timeout}s"
        if resolved_log is not None:
            err_msg += f" (log: {resolved_log})"
        else:
            tail = _combine_output(exc.stdout, exc.stderr)[-2000:].strip()
            if tail:
                err_msg += f"\n{tail}"
        return (
            CommandRecord(
                program=argv_list[0],
                argv=argv_list,
                shell=shell_str,
                cwd=cwd_rel,
                returncode=None,
                log_file=log_rel,
                elapsed_seconds=elapsed,
            ),
            err_msg,
        )
    except OSError as exc:
        elapsed = time.monotonic() - t0
        err_msg = f"Failed to execute {argv_list[0]}: {exc}"
        if resolved_log is not None:
            try:
                resolved_log.write_text(f"{err_msg}\n", encoding="utf-8")
                err_msg += f" (log: {resolved_log})"
            except OSError:
                pass
        return (
            CommandRecord(
                program=argv_list[0],
                argv=argv_list,
                shell=shell_str,
                cwd=cwd_rel,
                returncode=None,
                log_file=log_rel,
                elapsed_seconds=elapsed,
            ),
            err_msg,
        )

    elapsed = time.monotonic() - t0
    cmd_rec = CommandRecord(
        program=argv_list[0],
        argv=argv_list,
        shell=shell_str,
        cwd=cwd_rel,
        returncode=returncode,
        log_file=log_rel,
        elapsed_seconds=elapsed,
    )
    if returncode != 0:
        tail = _read_log_tail(resolved_log) if resolved_log is not None else captured_tail
        err_msg = f"{argv_list[0]} failed with exit code {returncode}"
        if resolved_log is not None:
            err_msg += f" (log: {resolved_log})"
        if tail:
            err_msg += f"\n{tail}"
        return cmd_rec, err_msg

    return cmd_rec, None


def capture_outputs_from_specs(
    step_id: str,
    specs: Mapping[str, ResolvedFileSpec],
    *,
    require_outputs: bool,
    has_result: bool,
) -> dict[str, FileRecord]:
    """Validate and capture disk fingerprints for declared output files."""
    if require_outputs and not specs and not has_result:
        raise OutputValidationError(
            f"Step {step_id!r} completed without producing any outputs or result."
        )
    captured: dict[str, FileRecord] = {}
    for key, spec in sorted(specs.items()):
        if not spec.path.is_file():
            raise OutputValidationError(
                f"Step {step_id!r} output {key!r} is missing: {spec.path}"
            )
        rec = FileRecord.capture(
            spec.path, check=spec.check, allow_empty=spec.allow_empty
        )
        if not spec.allow_empty and rec.size_bytes == 0:
            raise OutputValidationError(
                f"Step {step_id!r} output {key!r} is empty (0 bytes): {spec.path}"
            )
        captured[key] = rec
    return captured


def verify_inputs_stable(step_id: str, inputs: Mapping[str, FileRecord]) -> None:
    """Raise :class:`~trackyou.errors.InputMutationError` if any input changed during execution."""
    for key, rec in sorted(inputs.items()):
        ok, why = rec.check_stable_since_capture()
        if not ok:
            raise InputMutationError(
                f"Step {step_id!r} input {key!r} ({rec.path}) was modified during execution: {why}"
            )


def run_isolated_step(
    step_id: str,
    fn: Callable[..., Any],
    *,
    call_args: Sequence[Any] = (),
    call_kwargs: Mapping[str, Any] | None = None,
    params: Mapping[str, Any] | None = None,
    inputs: Mapping[str, Path | str | FileSpec] | None = None,
    outputs: Mapping[str, Path | str | FileSpec] | None = None,
    base_dir: Path | str | None = None,
    workspace: Path | str | None = None,
    version: str | None = None,
    file_check: FileCheck = "hybrid",
    code_check: CodeCheck = "record",
    require_outputs: bool = True,
    reason: str | None = None,
) -> StepRecord:
    """Execute a function step in an isolated worker process without touching ``manifest.json``.

    Designed for :class:`concurrent.futures.ProcessPoolExecutor` fan-out: catches
    normal execution errors and returns a picklable ``StepRecord`` with
    ``status="failed"`` so the coordinator process can safely checkpoint every
    worker's outcome via :meth:`~trackyou.Tracker.record_step`.

    Note:
        Pre-execution ``running`` checkpoints and stale output cleanup
        (``clean_before_rerun``) must be performed by the coordinator via
        :meth:`~trackyou.Tracker.start_step` *before* submitting the worker,
        since isolated workers do not have global ownership visibility.
    """
    validate_file_check(file_check)
    code_mode = validate_code_check(code_check)

    eff_base = normalize_lexical_path(base_dir if base_dir is not None else Path.cwd())
    eff_ws = normalize_lexical_path(workspace) if workspace is not None else None
    fn_name = callable_qualname(fn)
    fn_hash = None if code_mode == "off" else compute_function_code_hash(fn)
    norm_params = sanitize_params(params, eff_base, workspace=eff_ws)
    in_specs = resolve_file_specs(inputs, eff_base, default_check=file_check)
    out_specs = (
        resolve_file_specs(outputs, eff_base, default_check=file_check)
        if outputs is not None
        else {}
    )
    validate_no_input_output_overlap(in_specs, out_specs, step_id=step_id)

    started_at = utc_now_iso()
    t0 = time.monotonic()
    captured_inputs: dict[str, FileRecord] = {}
    try:
        captured_inputs = {
            k: FileRecord.capture(s.path, check=s.check, allow_empty=s.allow_empty)
            for k, s in in_specs.items()
        }
        raw_result = fn(*call_args, **dict(call_kwargs or {}))
        sanitized_result = (
            sanitize_value(raw_result, eff_base, workspace=eff_ws)
            if raw_result is not None
            else None
        )
        captured_outputs = capture_outputs_from_specs(
            step_id,
            out_specs,
            require_outputs=require_outputs,
            has_result=sanitized_result is not None,
        )
        verify_inputs_stable(step_id, captured_inputs)
        elapsed = time.monotonic() - t0
        return StepRecord(
            step_id=step_id,
            kind="function",
            status="completed",
            callable=fn_name,
            code_hash=fn_hash,
            version=version,
            params=norm_params,
            inputs=captured_inputs,
            outputs=captured_outputs,
            result=sanitized_result,
            started_at=started_at,
            finished_at=utc_now_iso(),
            elapsed_seconds=elapsed,
            reason=reason or "ran: isolated worker completed",
        )
    except Exception as exc:
        elapsed = time.monotonic() - t0
        return StepRecord(
            step_id=step_id,
            kind="function",
            status="failed",
            callable=fn_name,
            code_hash=fn_hash,
            version=version,
            params=norm_params,
            inputs=captured_inputs,
            outputs={},
            started_at=started_at,
            finished_at=utc_now_iso(),
            elapsed_seconds=elapsed,
            error=f"{type(exc).__name__}: {exc}",
            reason=reason or "ran: isolated worker failed",
        )
