"""Reuse decision engine, dependency checks, and human-readable invalidation reasons."""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from trackyou.codehash import CodeCheck, validate_code_check
from trackyou.errors import DependencyError
from trackyou.fingerprint import FileCheck, FileSpec, validate_file_check
from trackyou.models import (
    READY_STATUSES,
    ReuseDecision,
    StepKind,
    StepRecord,
    find_stale_steps,
)
from trackyou.paths import resolve_workspace_path
from trackyou.sanitize import FloatTolerance, diff_params

logger = logging.getLogger("trackyou")


@dataclass(frozen=True)
class ResolvedFileSpec:
    """Normalized file declaration resolved to a lexical absolute path."""

    key: str
    path: Path
    check: FileCheck
    allow_empty: bool = False


@dataclass(frozen=True)
class StepSpec:
    """Normalized specification of a step prior to reuse evaluation or execution."""

    step_id: str
    kind: StepKind
    params: dict[str, Any]
    inputs: dict[str, ResolvedFileSpec]
    outputs: dict[str, ResolvedFileSpec] | None
    program: str | None = None
    callable: str | None = None
    code_hash: str | None = None
    code_check: CodeCheck = "record"
    version: str | None = None
    depends_on: tuple[str, ...] = ()
    dep_digests: dict[str, str] | None = None
    require_outputs: bool = True
    float_tol: FloatTolerance = None


ReuseVetoFn = Callable[[StepRecord], bool | tuple[bool, str]]
MatchOverrideFn = Callable[[StepRecord, StepSpec], tuple[bool, str] | None]


def resolve_file_specs(
    files: Mapping[str, Path | str | FileSpec] | None,
    base_dir: Path | str,
    *,
    default_check: FileCheck,
) -> dict[str, ResolvedFileSpec]:
    """Normalize a mapping of paths or ``FileSpec`` objects into ``ResolvedFileSpec`` entries."""
    if not files:
        return {}
    default_mode = validate_file_check(default_check)
    resolved: dict[str, ResolvedFileSpec] = {}
    seen_keys: dict[str, Any] = {}
    for raw_key, item in sorted(files.items(), key=lambda kv: str(kv[0])):
        key = str(raw_key)
        if key in seen_keys:
            raise ValueError(
                f"File key collision after converting keys to str: "
                f"{seen_keys[key]!r} vs {raw_key!r} -> {key!r}."
            )
        seen_keys[key] = raw_key
        if isinstance(item, FileSpec):
            check = item.check if item.check is not None else default_mode
            path = resolve_workspace_path(base_dir, item.path)
            allow_empty = item.allow_empty
        else:
            check = default_mode
            path = resolve_workspace_path(base_dir, item)
            allow_empty = False
        resolved[key] = ResolvedFileSpec(
            key=key,
            path=path,
            check=check,
            allow_empty=allow_empty,
        )
    return resolved


def validate_no_input_output_overlap(
    inputs: Mapping[str, ResolvedFileSpec],
    outputs: Mapping[str, ResolvedFileSpec] | None,
    *,
    step_id: str,
) -> None:
    """Reject steps that declare the same file path as both an input and an output."""
    if not inputs or not outputs:
        return
    input_paths = {spec.path: key for key, spec in inputs.items()}
    for out_key, out_spec in outputs.items():
        if out_spec.path in input_paths:
            in_key = input_paths[out_spec.path]
            raise ValueError(
                f"Step {step_id!r} lists the same path as both input {in_key!r} and "
                f"output {out_key!r}: {out_spec.path}. In-place mutation of an input "
                "breaks incremental reuse."
            )


def resolve_dependencies(
    depends_on: Sequence[str] | None,
    *,
    step_id: str,
    current_steps: Mapping[str, StepRecord],
    previous_steps: Mapping[str, StepRecord],
    base_dir: Path,
    workspace: Path | None,
    dry_run: bool,
) -> tuple[tuple[str, ...], dict[str, str], str | None]:
    """Validate ``depends_on`` steps and compute their content digests.

    Returns ``(dep_ids, dep_digests, dry_run_cascade_reason)``. Raises
    :class:`~trackyou.errors.DependencyError` if a dependency is missing or not ready.
    """
    if not depends_on:
        return (), {}, None

    dep_ids = tuple(dict.fromkeys(str(dep) for dep in depends_on))
    dep_digests: dict[str, str] = {}
    cascade_reasons: list[str] = []

    effective_steps: dict[str, StepRecord] = dict(previous_steps)
    effective_steps.update(current_steps)
    stale_steps: dict[str, str] | None = None

    for dep_id in dep_ids:
        if dep_id == step_id:
            raise DependencyError(f"Step {step_id!r} cannot depend on itself.")
        rec = effective_steps.get(dep_id)
        if rec is None:
            raise DependencyError(
                f"Step {step_id!r} depends on {dep_id!r}, which has not been recorded."
            )
        if dry_run and rec.status == "dry_run":
            cascade_reasons.append(f"upstream step {dep_id!r} would rerun")
            continue
        if rec.status not in READY_STATUSES:
            raise DependencyError(
                f"Step {step_id!r} depends on {dep_id!r}, whose status is {rec.status!r} "
                "(expected 'completed' or 'reused')."
            )
        if rec.depends_on:
            if stale_steps is None:
                stale_steps = find_stale_steps(
                    effective_steps, base_dir, workspace=workspace
                )
            if dep_id in stale_steps:
                raise DependencyError(
                    f"Step {step_id!r} depends on {dep_id!r}, which is stale "
                    f"({stale_steps[dep_id]}); rerun {dep_id!r} first."
                )
        dep_digests[dep_id] = rec.content_digest(base_dir, workspace=workspace)

    cascade_msg = "; ".join(cascade_reasons) if cascade_reasons else None
    return dep_ids, dep_digests, cascade_msg


def _build_reused_record(
    prev: StepRecord,
    *,
    reason: str,
    depends_on: tuple[str, ...],
    dep_digests: dict[str, str],
) -> StepRecord:
    return StepRecord(
        step_id=prev.step_id,
        kind=prev.kind,
        status="reused",
        params=dict(prev.params),
        inputs=dict(prev.inputs),
        outputs=dict(prev.outputs),
        program=prev.program,
        callable=prev.callable,
        code_hash=prev.code_hash,
        version=prev.version,
        depends_on=list(depends_on),
        dep_digests=dict(dep_digests),
        result=prev.result,
        commands=list(prev.commands),
        started_at=prev.started_at,
        finished_at=prev.finished_at,
        elapsed_seconds=prev.elapsed_seconds,
        error=None,
        reason=reason,
    )


def evaluate_reuse(
    spec: StepSpec,
    previous: StepRecord | None,
    *,
    force: bool = False,
    dry_run: bool = False,
    dry_run_cascade: str | None = None,
    reuse_if: ReuseVetoFn | None = None,
    match_override: MatchOverrideFn | None = None,
) -> ReuseDecision:
    """Evaluate whether ``spec`` can safely reuse ``previous`` under strict v1 rules."""
    prefix = "dry_run" if dry_run else "ran"

    if dry_run_cascade is not None:
        return ReuseDecision(
            reusable=False,
            record=None,
            reason=f"dry_run: {dry_run_cascade}",
            diffs=(dry_run_cascade,),
        )

    if force:
        return ReuseDecision(
            reusable=False,
            record=None,
            reason=f"{prefix}: forced",
            diffs=("forced",),
        )

    if previous is None:
        return ReuseDecision(
            reusable=False,
            record=None,
            reason=f"{prefix}: no previous record",
            diffs=("no previous record",),
        )

    if previous.status not in READY_STATUSES:
        msg = f"previous status was {previous.status!r}"
        return ReuseDecision(
            reusable=False,
            record=None,
            reason=f"{prefix}: {msg}",
            diffs=(msg,),
        )

    # 1. Execution identity (cannot be bypassed by any callback).
    identity_diffs: list[str] = []
    if previous.kind != spec.kind:
        identity_diffs.append(f"kind changed ({previous.kind!r} -> {spec.kind!r})")
    if previous.program != spec.program:
        identity_diffs.append(f"program changed ({previous.program!r} -> {spec.program!r})")
    if previous.callable != spec.callable:
        identity_diffs.append(f"callable changed ({previous.callable!r} -> {spec.callable!r})")
    if previous.version != spec.version:
        identity_diffs.append(f"version changed ({previous.version!r} -> {spec.version!r})")
    if identity_diffs:
        return ReuseDecision(
            reusable=False,
            record=None,
            reason=f"{prefix}: {'; '.join(identity_diffs)}",
            diffs=tuple(identity_diffs),
        )

    # 2. Function code AST check.
    code_mode = validate_code_check(spec.code_check)
    code_warning: str | None = None
    if spec.kind == "function":
        if code_mode == "invalidate":
            if spec.code_hash is None or previous.code_hash is None:
                msg = "function code_hash unavailable under code_check='invalidate'"
                return ReuseDecision(
                    reusable=False,
                    record=None,
                    reason=f"{prefix}: {msg}",
                    diffs=(msg,),
                )
            if previous.code_hash != spec.code_hash:
                msg = "function code changed"
                return ReuseDecision(
                    reusable=False,
                    record=None,
                    reason=f"{prefix}: {msg}",
                    diffs=(msg,),
                )
        elif (
            code_mode == "record"
            and spec.code_hash is not None
            and previous.code_hash is not None
            and previous.code_hash != spec.code_hash
        ):
            code_warning = (
                f"Step {spec.step_id!r} function code changed "
                f"({previous.code_hash[:8]} -> {spec.code_hash[:8]}), "
                "but reusing because code_check='record'."
            )

    # 3. Upstream depends_on content digests.
    cur_deps = list(spec.depends_on)
    cur_dep_digests = dict(spec.dep_digests or {})
    if list(previous.depends_on) != cur_deps or dict(previous.dep_digests) != cur_dep_digests:
        dep_diffs: list[str] = []
        all_deps = sorted(set(previous.depends_on) | set(cur_deps))
        for dep_id in all_deps:
            if dep_id not in previous.depends_on:
                dep_diffs.append(f"dependency {dep_id!r} added")
            elif dep_id not in cur_deps:
                dep_diffs.append(f"dependency {dep_id!r} removed")
            elif previous.dep_digests.get(dep_id) != cur_dep_digests.get(dep_id):
                dep_diffs.append(f"upstream step {dep_id!r} changed")
        return ReuseDecision(
            reusable=False,
            record=None,
            reason=f"{prefix}: {'; '.join(dep_diffs)}",
            diffs=tuple(dep_diffs),
        )

    # 4. Params and inputs comparison (with optional explicit match_override).
    override_reason: str | None = None
    skip_default_params_inputs = False
    if match_override is not None:
        decision_override = match_override(previous, spec)
        if decision_override is not None:
            allow, msg = decision_override
            if not allow:
                reason_text = msg or "rejected by match_override"
                return ReuseDecision(
                    reusable=False,
                    record=None,
                    reason=f"{prefix}: {reason_text}",
                    diffs=(reason_text,),
                )
            skip_default_params_inputs = True
            override_reason = msg or "accepted by match_override"

    if not skip_default_params_inputs:
        diffs: list[str] = []
        diffs.extend(diff_params(previous.params, spec.params, float_tol=spec.float_tol))

        # Check inputs key set, path, and disk fingerprint.
        prev_in_keys = set(previous.inputs.keys())
        cur_in_keys = set(spec.inputs.keys())
        for missing_key in sorted(prev_in_keys - cur_in_keys):
            diffs.append(f"input {missing_key!r} removed")
        for added_key in sorted(cur_in_keys - prev_in_keys):
            diffs.append(f"input {added_key!r} added")
        for key in sorted(prev_in_keys & cur_in_keys):
            prev_ident = previous.inputs[key]
            cur_spec = spec.inputs[key]
            if cur_spec.path != prev_ident.path:
                diffs.append(
                    f"input {key!r} path changed ({prev_ident.path} -> {cur_spec.path})"
                )
                continue
            ok, why = prev_ident.matches_disk(
                check=cur_spec.check, allow_empty=cur_spec.allow_empty
            )
            if not ok:
                diffs.append(f"input {key!r} {why}")

        if diffs:
            return ReuseDecision(
                reusable=False,
                record=None,
                reason=f"{prefix}: {'; '.join(diffs)}",
                diffs=tuple(diffs),
            )

    # 5. Output integrity verification (never bypassed).
    out_diffs: list[str] = []
    if spec.outputs is not None:
        prev_out_keys = set(previous.outputs.keys())
        cur_out_keys = set(spec.outputs.keys())
        for missing_key in sorted(prev_out_keys - cur_out_keys):
            out_diffs.append(f"output {missing_key!r} removed")
        for added_key in sorted(cur_out_keys - prev_out_keys):
            out_diffs.append(f"output {added_key!r} added")
        for key in sorted(prev_out_keys & cur_out_keys):
            prev_out = previous.outputs[key]
            cur_out = spec.outputs[key]
            if cur_out.path != prev_out.path:
                out_diffs.append(
                    f"output {key!r} path changed ({prev_out.path} -> {cur_out.path})"
                )
                continue
            ok, why = prev_out.matches_disk(
                check=cur_out.check, allow_empty=cur_out.allow_empty
            )
            if not ok:
                out_diffs.append(f"output {key!r} {why}")
    else:
        for key, prev_out in sorted(previous.outputs.items()):
            ok, why = prev_out.matches_disk()
            if not ok:
                out_diffs.append(f"output {key!r} {why}")

    if spec.require_outputs and not previous.outputs and previous.result is None:
        out_diffs.append("previous record has no outputs or result")

    if out_diffs:
        return ReuseDecision(
            reusable=False,
            record=None,
            reason=f"{prefix}: {'; '.join(out_diffs)}",
            diffs=tuple(out_diffs),
        )

    # 6. Additional veto hook reuse_if (can only narrow reuse, never widen it).
    if reuse_if is not None:
        veto_res = reuse_if(previous)
        if isinstance(veto_res, tuple):
            allowed, veto_msg = veto_res
        else:
            allowed, veto_msg = bool(veto_res), "rejected by reuse_if"
        if not allowed:
            reason_text = veto_msg or "rejected by reuse_if"
            return ReuseDecision(
                reusable=False,
                record=None,
                reason=f"{prefix}: {reason_text}",
                diffs=(reason_text,),
            )

    if override_reason is not None:
        reason = f"reused: {override_reason} (outputs verified)"
    else:
        reason = "reused: matched identity, params, inputs, and outputs"
    if code_warning is not None:
        reason += " (warning: function code changed, ignored by code_check='record')"
        logger.warning(code_warning)

    reused_rec = _build_reused_record(
        previous,
        reason=reason,
        depends_on=spec.depends_on,
        dep_digests=cur_dep_digests,
    )
    return ReuseDecision(
        reusable=True,
        record=reused_rec,
        reason=reason,
        diffs=(),
        code_changed_warning=code_warning,
    )
