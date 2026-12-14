"""Decorator API (``@track`` and ``@tracker.task``) for manifest-backed function reuse."""

from __future__ import annotations

import functools
import inspect
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypeVar, overload

from trackyou.codehash import CodeCheck
from trackyou.errors import TrackyouError
from trackyou.fingerprint import FileCheck, FileSpec
from trackyou.matching import MatchOverrideFn, ReuseVetoFn
from trackyou.models import StepRecord
from trackyou.sanitize import FloatTolerance

if TYPE_CHECKING:
    from trackyou.tracker import Tracker

F = TypeVar("F", bound=Callable[..., Any])

FileMapValue = str | Path | FileSpec | Callable[..., Path | str | FileSpec]
FileDecl = (
    str
    | Sequence[str]
    | Mapping[str, FileMapValue]
    | Callable[..., Mapping[str, Path | str | FileSpec] | None]
)


def _normalize_name_list(
    value: str | Sequence[str] | None,
    *,
    label: str,
) -> tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        return (value,)
    names = tuple(value)
    for item in names:
        if not isinstance(item, str):
            raise TypeError(f"{label} entries must be parameter name strings, got {type(item)!r}.")
    return names


def _validate_param_names(
    names: Sequence[str],
    sig: inspect.Signature,
    *,
    fn_name: str,
    label: str,
) -> None:
    has_var_kw = any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )
    if has_var_kw:
        return
    for name in names:
        if name not in sig.parameters:
            raise ValueError(
                f"@track {label} references unknown parameter {name!r} "
                f"for function {fn_name!r} (valid parameters: {list(sig.parameters)})."
            )


def _call_resolver(resolver: Callable[..., Any], arg_map: Mapping[str, Any]) -> Any:
    """Invoke a resolver callable with only the keyword arguments it accepts."""
    sig = inspect.signature(resolver)
    has_var_kw = any(
        p.kind == inspect.Parameter.VAR_KEYWORD for p in sig.parameters.values()
    )
    if has_var_kw:
        return resolver(**arg_map)
    accepted: dict[str, Any] = {}
    for pname, param in sig.parameters.items():
        if param.kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD,
            inspect.Parameter.KEYWORD_ONLY,
        ):
            if pname in arg_map:
                accepted[pname] = arg_map[pname]
    return resolver(**accepted)


def _format_path_template(template: str, arg_map: Mapping[str, Any]) -> str:
    if "{" not in template:
        return template
    return template.format(**arg_map)


def _resolve_file_decl(
    decl: FileDecl | None,
    arg_map: Mapping[str, Any],
) -> tuple[dict[str, Path | str | FileSpec] | None, set[str]]:
    """Resolve ``inputs`` or ``outputs`` declaration into Trackyou file mapping.

    Returns ``(resolved_files, consumed_param_names)`` where
    ``consumed_param_names`` are function parameters whose values represent
    file paths and therefore should not also be recorded in ``params``.
    """
    if decl is None:
        return None, set()

    if callable(decl):
        raw_map = _call_resolver(decl, arg_map)
        if raw_map is None:
            return None, set()
        if not isinstance(raw_map, Mapping):
            raise TypeError(
                "Callable inputs/outputs resolver must return a Mapping[str, Path | str | "
                f"FileSpec] or None; got {type(raw_map).__name__}."
            )
        resolved_callable: dict[str, Path | str | FileSpec] = {}
        for k, v in raw_map.items():
            if v is None:
                continue
            if not isinstance(v, (str, Path, FileSpec)):
                raise TypeError(
                    f"Resolved file entry {k!r} must be a str, Path, or FileSpec; "
                    f"got {type(v).__name__}."
                )
            resolved_callable[str(k)] = v
        return resolved_callable, set()

    if isinstance(decl, Mapping):
        resolved: dict[str, Path | str | FileSpec] = {}
        for logical_name, spec in decl.items():
            if callable(spec):
                val = _call_resolver(spec, arg_map)
                if val is not None:
                    resolved[logical_name] = val
            elif isinstance(spec, FileSpec):
                raw_path = str(spec.path)
                formatted = _format_path_template(raw_path, arg_map)
                resolved[logical_name] = FileSpec(
                    formatted,
                    check=spec.check,
                    allow_empty=spec.allow_empty,
                )
            elif isinstance(spec, Path):
                raw_path = str(spec)
                resolved[logical_name] = (
                    Path(_format_path_template(raw_path, arg_map))
                    if "{" in raw_path
                    else spec
                )
            elif isinstance(spec, str):
                resolved[logical_name] = _format_path_template(spec, arg_map)
            else:
                raise TypeError(
                    f"Unsupported file specification for {logical_name!r}: {type(spec)!r}."
                )
        return resolved, set()

    param_names = _normalize_name_list(decl, label="inputs/outputs")
    resolved_from_params: dict[str, Path | str | FileSpec] = {}
    consumed: set[str] = set()
    for name in param_names:
        consumed.add(name)
        val = arg_map.get(name)
        if val is None:
            continue
        if isinstance(val, (str, Path, FileSpec)):
            resolved_from_params[name] = val
        elif isinstance(val, Mapping):
            for k, item in val.items():
                if item is None:
                    continue
                if not isinstance(item, (str, Path, FileSpec)):
                    raise TypeError(
                        f"Mapping entry {k!r} in parameter {name!r} must be a str, Path, "
                        f"or FileSpec; got {type(item).__name__}."
                    )
                key = str(k) if str(k) not in resolved_from_params else f"{name}.{k}"
                resolved_from_params[key] = item
        elif isinstance(val, Sequence) and not isinstance(val, (bytes, bytearray)):
            for idx, item in enumerate(val):
                if item is None:
                    continue
                if not isinstance(item, (str, Path, FileSpec)):
                    raise TypeError(
                        f"Sequence entry [{idx}] in parameter {name!r} must be a str, Path, "
                        f"or FileSpec; got {type(item).__name__}."
                    )
                resolved_from_params[f"{name}[{idx}]"] = item
        else:
            raise TypeError(
                f"Parameter {name!r} declared as input/output must be a str, Path, "
                f"FileSpec, Sequence, Mapping, or None; got {type(val).__name__}."
            )
    return resolved_from_params, consumed


def _unwrap_value(val: Any) -> tuple[Any, bool]:
    if isinstance(val, FileSpec):
        return val.path, True
    if isinstance(val, list):
        items = [v.path if isinstance(v, FileSpec) else v for v in val]
        changed = any(isinstance(v, FileSpec) for v in val)
        return (items if changed else val), changed
    if isinstance(val, tuple):
        items_t = tuple(v.path if isinstance(v, FileSpec) else v for v in val)
        changed = any(isinstance(v, FileSpec) for v in val)
        return (items_t if changed else val), changed
    if isinstance(val, Mapping):
        changed = any(isinstance(v, FileSpec) for v in val.values())
        if changed:
            return {k: (v.path if isinstance(v, FileSpec) else v) for k, v in val.items()}, True
    return val, False


def _unwrap_file_specs(
    sig: inspect.Signature,
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    file_param_names: set[str],
) -> tuple[tuple[Any, ...], dict[str, Any]]:
    """Replace ``FileSpec`` values in file parameters with their underlying ``Path``."""
    if not file_param_names:
        return args, kwargs
    bound = sig.bind(*args, **kwargs)
    changed = False
    for name in file_param_names:
        if name in bound.arguments:
            new_val, did_change = _unwrap_value(bound.arguments[name])
            if did_change:
                bound.arguments[name] = new_val
                changed = True
    if not changed:
        return args, kwargs
    return bound.args, bound.kwargs


@overload
def track(_fn: F) -> F: ...


@overload
def track(
    _fn: None = None,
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
    require_tracker: bool = False,
    tracker: Tracker | None = None,
) -> Callable[[F], F]: ...


def track(
    _fn: F | None = None,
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
    require_tracker: bool = False,
    tracker: Tracker | None = None,
) -> Any:
    """Decorate a Python function for automatic manifest-backed incremental reuse.

    When called inside a ``with Tracker(...) as tracker:`` block (or bound to a
    specific ``tracker`` via ``@tracker.task(...)``), the decorator automatically:

    1. Binds call arguments via :func:`inspect.signature` (including defaults).
    2. Extracts ``inputs`` and ``outputs`` from either parameter names
       (e.g. ``inputs=("raw",)``, ``outputs=("out_path",)``) or path templates /
       callables (e.g. ``outputs={"clean": "{out_dir}/clean.fits"}``).
    3. Records all remaining parameters (excluding ``inputs``, ``outputs``, and
       ``ignore``) into step ``params``.
    4. Delegates execution and reuse checking to :meth:`Tracker.run` using the
       original unwrapped function so ``code_check`` hashes the real function.

    When called outside any active :class:`Tracker`, runs the original function
    directly (unless ``require_tracker=True``).
    """
    from trackyou.tracker import current_tracker

    ignore_names = _normalize_name_list(ignore, label="ignore")
    input_param_names = (
        ()
        if (isinstance(inputs, Mapping) or callable(inputs))
        else _normalize_name_list(inputs, label="inputs")
    )
    output_param_names = (
        ()
        if (isinstance(outputs, Mapping) or callable(outputs))
        else _normalize_name_list(outputs, label="outputs")
    )
    file_param_set = set(input_param_names) | set(output_param_names)

    def decorator(fn: F) -> F:
        sig = inspect.signature(fn)
        _validate_param_names(input_param_names, sig, fn_name=fn.__name__, label="inputs")
        _validate_param_names(output_param_names, sig, fn_name=fn.__name__, label="outputs")
        _validate_param_names(ignore_names, sig, fn_name=fn.__name__, label="ignore")

        ignore_set = set(ignore_names)

        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            active = tracker if tracker is not None else current_tracker()
            call_args, call_kwargs = _unwrap_file_specs(sig, args, kwargs, file_param_set)

            if active is None:
                if require_tracker:
                    raise TrackyouError(
                        f"Tracked function {fn.__name__!r} was called outside an active "
                        "'with Tracker(...) as tracker:' context."
                    )
                return fn(*call_args, **call_kwargs)

            bound = sig.bind(*args, **kwargs)
            bound.apply_defaults()
            arg_map = dict(bound.arguments)

            # For template formatting, unwrap FileSpec values to Path so "{raw}" formats cleanly.
            fmt_map = {
                k: (v.path if isinstance(v, FileSpec) else v) for k, v in arg_map.items()
            }

            resolved_inputs, consumed_in = _resolve_file_decl(
                inputs,
                fmt_map if (isinstance(inputs, Mapping) or callable(inputs)) else arg_map,
            )
            resolved_outputs, consumed_out = _resolve_file_decl(
                outputs,
                fmt_map if (isinstance(outputs, Mapping) or callable(outputs)) else arg_map,
            )

            if step_id is None:
                resolved_step_id = fn.__name__
            elif callable(step_id):
                resolved_step_id = str(_call_resolver(step_id, fmt_map))
            else:
                resolved_step_id = _format_path_template(step_id, fmt_map)

            resolved_depends_on: list[str] | None
            if depends_on is None:
                resolved_depends_on = None
            elif callable(depends_on):
                resolved_depends_on = [str(d) for d in _call_resolver(depends_on, fmt_map)]
            elif isinstance(depends_on, str):
                resolved_depends_on = [_format_path_template(depends_on, fmt_map)]
            else:
                resolved_depends_on = [
                    _format_path_template(str(d), fmt_map) for d in depends_on
                ]

            excluded = consumed_in | consumed_out | ignore_set
            step_params = {k: v for k, v in arg_map.items() if k not in excluded}

            rec: StepRecord = active.run(
                resolved_step_id,
                fn,
                call_args=call_args,
                call_kwargs=call_kwargs,
                params=step_params,
                inputs=resolved_inputs,
                outputs=resolved_outputs,
                depends_on=resolved_depends_on,
                version=version,
                code_check=code_check,
                file_check=file_check,
                float_tol=float_tol,
                clean_before_rerun=clean_before_rerun,
                require_outputs=require_outputs,
                force=force,
                reuse_if=reuse_if,
                match_override=match_override,
            )
            wrapper.last_record = rec  # type: ignore[attr-defined]
            return rec if return_record else rec.result

        wrapper.last_record = None  # type: ignore[attr-defined]
        return wrapper  # type: ignore[return-value]

    if _fn is not None:
        return decorator(_fn)
    return decorator
