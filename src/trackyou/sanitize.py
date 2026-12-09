"""Scientific value sanitization, strict parameter canonicalization, and diffing."""

from __future__ import annotations

import dataclasses
import json
import math
from collections.abc import Mapping
from enum import Enum
from pathlib import Path
from typing import Any

from trackyou.paths import (
    normalize_lexical_path,
    resolve_workspace_path,
    workspace_relative_path,
)

FloatTolerance = float | Mapping[str, float] | None


def _is_numpy_scalar(obj: Any) -> bool:
    item_method = getattr(obj, "item", None)
    return callable(item_method) and not isinstance(obj, (dict, list, tuple, set, frozenset))


def _sanitize_inner(
    value: Any,
    norm_base: Path,
    norm_root: Path | None,
    *,
    strict: bool,
    path_hint: str,
) -> Any:
    if value is None or isinstance(value, (bool, str)):
        return value

    if isinstance(value, Enum):
        return _sanitize_inner(
            value.value, norm_base, norm_root, strict=strict, path_hint=path_hint
        )

    if isinstance(value, int):
        return value

    if isinstance(value, float):
        if math.isfinite(value):
            return value
        if strict:
            raise ValueError(
                f"Non-finite float ({value!r}) is not allowed in params at {path_hint!r}."
            )
        return None

    if isinstance(value, bytes):
        if strict:
            raise TypeError(
                f"Raw bytes are not supported in params at {path_hint!r}; pass str or Path."
            )
        return value.decode("utf-8", errors="replace")

    if isinstance(value, Path):
        resolved = resolve_workspace_path(norm_base, value)
        return workspace_relative_path(resolved, norm_base, workspace=norm_root)

    if dataclasses.is_dataclass(value) and not isinstance(value, type):
        raw_fields = {f.name: getattr(value, f.name) for f in dataclasses.fields(value)}
        return _sanitize_inner(
            raw_fields, norm_base, norm_root, strict=strict, path_hint=path_hint
        )

    if isinstance(value, Mapping):
        converted_items: list[tuple[str, Any]] = []
        seen_keys: dict[str, Any] = {}
        for raw_key, raw_val in value.items():
            str_key = str(raw_key)
            if str_key in seen_keys:
                raise ValueError(
                    f"Key collision after converting mapping keys to str at {path_hint!r}: "
                    f"{seen_keys[str_key]!r} vs {raw_key!r} -> {str_key!r}."
                )
            seen_keys[str_key] = raw_key
            child_hint = f"{path_hint}.{str_key}" if path_hint else str_key
            converted_items.append(
                (
                    str_key,
                    _sanitize_inner(
                        raw_val, norm_base, norm_root, strict=strict, path_hint=child_hint
                    ),
                )
            )
        converted_items.sort(key=lambda kv: kv[0])
        return dict(converted_items)

    if isinstance(value, (list, tuple)):
        return [
            _sanitize_inner(
                item,
                norm_base,
                norm_root,
                strict=strict,
                path_hint=f"{path_hint}[{idx}]",
            )
            for idx, item in enumerate(value)
        ]

    if isinstance(value, (set, frozenset)):
        sanitized_items = [
            _sanitize_inner(
                item, norm_base, norm_root, strict=strict, path_hint=f"{path_hint}{{}}"
            )
            for item in value
        ]
        sanitized_items.sort(
            key=lambda x: json.dumps(x, sort_keys=True, ensure_ascii=False, allow_nan=False)
        )
        return sanitized_items

    # Duck-typed Astropy SkyCoord (no astropy import required); preserve frame when present.
    ra_attr = getattr(value, "ra", None)
    dec_attr = getattr(value, "dec", None)
    if (
        ra_attr is not None
        and dec_attr is not None
        and hasattr(ra_attr, "deg")
        and hasattr(dec_attr, "deg")
    ):
        coord_payload: dict[str, Any] = {
            "dec_deg": _sanitize_inner(
                dec_attr.deg,
                norm_base,
                norm_root,
                strict=strict,
                path_hint=f"{path_hint}.dec_deg",
            ),
            "ra_deg": _sanitize_inner(
                ra_attr.deg,
                norm_base,
                norm_root,
                strict=strict,
                path_hint=f"{path_hint}.ra_deg",
            ),
        }
        frame_obj = getattr(value, "frame", None)
        frame_name = getattr(frame_obj, "name", None) if frame_obj is not None else None
        if isinstance(frame_name, str) and frame_name:
            coord_payload["frame"] = frame_name
        return dict(sorted(coord_payload.items()))

    # Duck-typed Astropy Quantity: preserve physical unit alongside numeric value.
    if hasattr(value, "unit") and hasattr(value, "value"):
        return {
            "unit": str(value.unit),
            "value": _sanitize_inner(
                value.value,
                norm_base,
                norm_root,
                strict=strict,
                path_hint=f"{path_hint}.value",
            ),
        }

    # Duck-typed NumPy ndarray / sequence with .tolist().
    tolist_method = getattr(value, "tolist", None)
    if callable(tolist_method):
        converted = tolist_method()
        if converted is not value:
            return _sanitize_inner(
                converted, norm_base, norm_root, strict=strict, path_hint=path_hint
            )

    # Duck-typed NumPy scalar with .item().
    if _is_numpy_scalar(value):
        try:
            scalar = value.item()
        except (TypeError, ValueError):
            scalar = value
        if scalar is not value:
            return _sanitize_inner(
                scalar, norm_base, norm_root, strict=strict, path_hint=path_hint
            )

    if strict:
        raise TypeError(
            f"Unsupported non-serializable value of type {type(value).__name__!r} "
            f"in params at {path_hint!r}."
        )
    return str(value)


def sanitize_params(
    params: Mapping[str, Any] | None,
    base_dir: Path | str,
    *,
    workspace: Path | str | None = None,
) -> dict[str, Any]:
    """Strictly canonicalize a step ``params`` mapping for cache comparison and JSON storage.

    Rejects non-finite floats (``NaN``, ``±Inf``), mapping key collisions after
    string conversion, and arbitrary non-serializable Python objects.
    """
    if not params:
        return {}
    if not isinstance(params, Mapping):
        raise TypeError(f"params must be a mapping, got {type(params).__name__!r}.")
    norm_base = normalize_lexical_path(base_dir)
    norm_root = normalize_lexical_path(workspace) if workspace is not None else None
    result = _sanitize_inner(params, norm_base, norm_root, strict=True, path_hint="")
    assert isinstance(result, dict)
    return result


def sanitize_value(
    value: Any,
    base_dir: Path | str,
    *,
    workspace: Path | str | None = None,
) -> Any:
    """Permissively sanitize ``result``, ``metadata``, ``products``, or ``summary`` for JSON.

    Converts non-finite floats to ``None`` and falls back to ``str(obj)`` for
    unknown types while preserving workspace-portable ``Path`` encoding.
    """
    norm_base = normalize_lexical_path(base_dir)
    norm_root = normalize_lexical_path(workspace) if workspace is not None else None
    return _sanitize_inner(value, norm_base, norm_root, strict=False, path_hint="")


def _resolve_abs_tol(float_tol: FloatTolerance, dotted_path: str) -> float | None:
    if float_tol is None:
        return None
    if isinstance(float_tol, bool):
        raise TypeError("float_tol must be a float or mapping of parameter tolerances, not bool.")
    if isinstance(float_tol, (int, float)):
        tol = float(float_tol)
        if not math.isfinite(tol) or tol < 0.0:
            raise ValueError(f"float_tol must be finite and >= 0, got {float_tol!r}.")
        return tol
    if isinstance(float_tol, Mapping):
        if dotted_path in float_tol:
            raw = float_tol[dotted_path]
        else:
            leaf = dotted_path.rsplit(".", 1)[-1]
            if leaf in float_tol:
                raw = float_tol[leaf]
            else:
                return None
        if isinstance(raw, bool) or not isinstance(raw, (int, float)):
            raise TypeError(f"Invalid float_tol entry for {dotted_path!r}: {raw!r}.")
        tol = float(raw)
        if not math.isfinite(tol) or tol < 0.0:
            raise ValueError(f"float_tol for {dotted_path!r} must be finite and >= 0, got {raw!r}.")
        return tol
    raise TypeError(f"Unsupported float_tol type: {type(float_tol).__name__!r}.")


def _format_brief(value: Any, max_len: int = 48) -> str:
    rendered = repr(value)
    if len(rendered) > max_len:
        return rendered[: max_len - 3] + "..."
    return rendered


def _diff_recursive(
    prev: Any,
    current: Any,
    *,
    float_tol: FloatTolerance,
    path: str,
    out: list[str],
) -> None:
    label = f"param {path!r}" if path else "params"

    # Strict type equality: prevents True == 1 and 1 == 1.0 silent collisions.
    if type(prev) is not type(current):
        out.append(
            f"{label} type/value changed ({_format_brief(prev)} -> {_format_brief(current)})"
        )
        return

    if isinstance(prev, float):
        tol = _resolve_abs_tol(float_tol, path)
        if tol is not None:
            if not math.isclose(prev, current, rel_tol=0.0, abs_tol=tol):
                out.append(f"{label} changed ({prev!r} -> {current!r}, abs_tol={tol:g})")
        elif prev != current:
            out.append(f"{label} changed ({prev!r} -> {current!r})")
        return

    if isinstance(prev, dict):
        all_keys = sorted(set(prev.keys()) | set(current.keys()))
        for key in all_keys:
            child_path = f"{path}.{key}" if path else key
            if key not in prev:
                out.append(f"param {child_path!r} added ({_format_brief(current[key])})")
            elif key not in current:
                out.append(f"param {child_path!r} removed (was {_format_brief(prev[key])})")
            else:
                _diff_recursive(
                    prev[key],
                    current[key],
                    float_tol=float_tol,
                    path=child_path,
                    out=out,
                )
        return

    if isinstance(prev, list):
        if len(prev) != len(current):
            out.append(f"{label} length changed ({len(prev)} -> {len(current)})")
            return
        for idx, (p_item, c_item) in enumerate(zip(prev, current, strict=True)):
            _diff_recursive(
                p_item,
                c_item,
                float_tol=float_tol,
                path=f"{path}[{idx}]",
                out=out,
            )
        return

    if prev != current:
        out.append(f"{label} changed ({_format_brief(prev)} -> {_format_brief(current)})")


def diff_params(
    prev: Mapping[str, Any],
    current: Mapping[str, Any],
    *,
    float_tol: FloatTolerance = None,
) -> list[str]:
    """Compare two canonicalized parameter dicts and return human-readable diff strings.

    Comparison is strictly type-sensitive (``True != 1``, ``1 != 1.0``). When
    ``float_tol`` is provided, it is applied strictly as an absolute tolerance
    (``rel_tol=0.0``) to finite ``float`` values.
    """
    diffs: list[str] = []
    _diff_recursive(dict(prev), dict(current), float_tol=float_tol, path="", out=diffs)
    return diffs
