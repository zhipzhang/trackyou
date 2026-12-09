"""Python callable identity and AST-based function source fingerprinting."""

from __future__ import annotations

import ast
import hashlib
import inspect
import textwrap
from collections.abc import Callable
from typing import Any, Literal

CodeCheck = Literal["record", "invalidate", "off"]

VALID_CODE_CHECKS: frozenset[str] = frozenset({"record", "invalidate", "off"})


def validate_code_check(check: str) -> CodeCheck:
    """Validate a ``code_check`` strategy string."""
    if check not in VALID_CODE_CHECKS:
        valid = ", ".join(sorted(VALID_CODE_CHECKS))
        raise ValueError(f"Unsupported code_check {check!r}; expected one of: {valid}.")
    return check  # type: ignore[return-value]


def callable_qualname(fn: Callable[..., Any]) -> str:
    """Return ``"<module>:<qualname>"`` for ``fn`` (unwrapping ``functools.wraps``)."""
    target = inspect.unwrap(fn)
    module = getattr(target, "__module__", None) or "<unknown>"
    qualname = getattr(target, "__qualname__", None) or getattr(
        target, "__name__", type(target).__name__
    )
    return f"{module}:{qualname}"


def compute_function_code_hash(fn: Callable[..., Any]) -> str | None:
    """Return a SHA-256 digest of ``fn``'s parsed AST, or ``None`` if unavailable.

    Parsing to AST and dumping with ``include_attributes=False`` ignores
    comments, blank lines, and code formatting changes while reacting to
    structural edits inside the function body itself.

    Note:
        This hashes only the function's own AST (after ``inspect.unwrap``); it
        does not recursively hash imported helper functions, global variables,
        or compiled C extensions.
    """
    target = inspect.unwrap(fn)
    try:
        source = inspect.getsource(target)
    except (OSError, TypeError):
        return None
    dedented = textwrap.dedent(source)
    try:
        tree = ast.parse(dedented)
    except SyntaxError:
        return None
    # Strip decorator expressions so wrapping/re-decorating doesn't alter function body hash.
    for node in tree.body:
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            node.decorator_list = []
    canonical_ast = ast.dump(tree, include_attributes=False)
    return hashlib.sha256(canonical_ast.encode("utf-8")).hexdigest()
