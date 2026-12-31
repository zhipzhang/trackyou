Core Concepts & Semantics
=========================

Trackyou is designed around one strict invariant: **never silently reuse a stale
or half-written result**. This page explains the exact rules governing state
transitions, fingerprinting, parameters, dependencies, and dry runs.

Crash-Safe Step State Machine
-----------------------------

When a step cannot reuse its previous record (and ``dry_run=False``), Trackyou
executes the following mandatory sequence:

1. **Pre-execution checkpoint**: atomically writes ``step.status = "running"``
   and top-level ``status = "running"`` to ``manifest.json`` before touching any
   output files. A ``running`` record is **never** eligible for reuse, protecting
   against ``kill -9``, OOM kills, and power loss.
2. **Optional stale cleanup (``clean_before_rerun=True``)**: on an actual
   rerun (when ``step_id`` already existed in the previous manifest), removes
   previously recorded outputs and pre-declared outputs owned exclusively by
   this step—never directories, never inputs of *any* step, and never files
   owned by another step. First-time runs never delete preexisting user files.
3. **Input capture**: captures disk fingerprints for all declared ``inputs`` and
   rejects any path listed as both an input and an output.
4. **Execution**: runs the user block, subprocess, or Python callable.
5. **Atomic promotion**: promotes any temporary files created via
   :meth:`~trackyou.Step.temp_path` using :func:`os.replace`.
6. **Output validation & input stability guard**: verifies all declared outputs
   exist and are non-empty (unless ``allow_empty=True``), captures output
   fingerprints, and verifies that input files were not mutated mid-execution.
7. **Completed checkpoint**: atomically writes ``step.status = "completed"``.
8. **Failure fallback**: on any exception, cleans up unpromoted temporary files,
   persists ``step.status = "failed"`` with ``error`` and any recorded
   ``commands``, and re-raises.

On reuse, original ``started_at``, ``finished_at``, and ``elapsed_seconds`` are
preserved while ``status`` becomes ``"reused"`` so you always know how long the
step originally took.

File Checking Strategies (``file_check``)
-----------------------------------------

You can configure a default ``file_check`` on :class:`~trackyou.Tracker` and
override it per file with :class:`~trackyou.FileSpec`:

.. list-table::
   :header-rows: 1
   :widths: 16 26 58

   * - Strategy
     - Stored Fields
     - Verification Behavior
   * - ``"hybrid"`` *(default)*
     - ``size_bytes``, ``mtime_ns``, ``sha256``
     - Fast-hits when ``size_bytes`` and ``mtime_ns`` match; falls back to
       ``sha256`` if ``mtime_ns`` changed (e.g. after ``cp``, ``rsync``, or
       ``touch``).
   * - ``"sha256"``
     - ``size_bytes``, ``sha256``
     - Always verifies byte size and recomputes SHA-256.
   * - ``"size_mtime"``
     - ``size_bytes``, ``mtime_ns``
     - Checks only byte size and nanosecond mtime; never reads file bytes
       (ideal for multi-GB FITS or HDF5 datasets).
   * - ``"nonempty"``
     - ``size_bytes``
     - Verifies that a regular file exists with ``size_bytes > 0`` (or
       ``>= 0`` when ``FileSpec(..., allow_empty=True)``).

Upgrading a file from a weaker policy (such as ``"size_mtime"``) to a stronger
policy requiring ``sha256`` fails closed and triggers a rerun rather than
silently downgrading.

Strict ``params`` vs. Permissive ``result``
-------------------------------------------

- **``params``** is part of the cache key and is canonicalized **strictly**:

  - Non-finite floats (``NaN``, ``+Inf``, ``-Inf``) raise :class:`ValueError`
    so distinct invalid inputs can never collapse into ``None``.
  - Mapping key collisions after stringification (e.g. ``{1: "a", "1": "b"}``)
    raise :class:`ValueError`.
  - Parameter comparison is type-sensitive (``True != 1``, ``1 != 1.0``).
  - ``Path`` values are converted to workspace-portable relative POSIX strings.
  - Dataclasses, ``Enum``, ``set``, NumPy scalars/arrays (duck-typed), and
    Astropy ``Quantity`` (preserving ``{"value", "unit"}``) / ``SkyCoord``
    (preserving ``frame`` alongside ``ra_deg`` and ``dec_deg``) are normalized
    automatically without importing optional libraries. Container sequences
    (``list``, ``tuple``, ``set``) and ``Enum``/dataclass objects use clean JSON
    value semantics to keep ``manifest.json`` human-readable, while primitives
    remain strictly type-sensitive (``True != 1``, ``1 != 1.0``).
  - ``float_tol`` is an **optional** floating-point tolerance (defaults to
    ``None``, i.e. exact ``==`` comparison). Use it when parameters are
    *computed* floats (such as UTC-to-MET timestamps, unit conversions, or
    logarithmic bin edges) where ``1e-12`` rounding drift would otherwise
    trigger an unnecessary multi-hour rerun. It is applied strictly as an
    **absolute tolerance** (``rel_tol=0.0``) to finite ``float`` values—either
    globally (``float_tol=1e-6``) or per key
    (``float_tol={"tstart_met": 1e-6, "tend_met": 1e-6}``) so all other
    parameters remain exact.

- **``result``**, **``metadata``**, **``products``**, and **``summary``** are
  sanitized permissively: non-finite floats convert to ``None`` so scientific
  fit diagnostics always write valid JSON.

Function Code Tracking (``code_check``)
---------------------------------------

When invoking a Python function with :meth:`~trackyou.Tracker.run`:

- ``callable`` (``"<module>:<qualname>"`` after :func:`inspect.unwrap`) is
  **always** part of execution identity—switching from ``fit_a`` to ``fit_b``
  always invalidates the step.
- ``code_hash`` hashes the function's own AST (ignoring comments, blank lines,
  and formatting). It does not recursively hash imported helper functions or
  C extensions.
- ``code_check="record"`` *(default)* records ``code_hash`` and logs a warning
  if the function body changed while reusing.
- ``code_check="invalidate"`` invalidates the cache whenever ``code_hash``
  changes, failing closed when source code is unavailable (e.g. C builtins).
- ``code_check="off"`` disables AST hashing entirely.

Dependencies (``depends_on`` & Cross-Manifest Loading)
------------------------------------------------------

1. **Intra-manifest ``depends_on``**:

   - Validates that every listed upstream step exists, is ``completed`` or
     ``reused``, and is not itself stale along its transitive ``depends_on``
     chain (raising :class:`~trackyou.DependencyError` otherwise, so skipping a
     stale intermediate step is caught immediately).
   - Stores portable content digests covering upstream ``outputs`` and JSON
     ``result`` so downstream steps automatically invalidate even when upstream
     steps produce only JSON results and no files.
   - When an upstream step reruns and changes in a partial/multi-script run,
     any retained downstream steps whose ``dep_digests`` are now out of sync
     are recorded in top-level ``stale_steps`` (omitted when empty). While
     ``stale_steps`` is non-empty, ``Manifest.is_ready`` is ``False``,
     ``Manifest.load(..., require_ready=True)`` raises
     :class:`~trackyou.ManifestNotReadyError`, and ``Manifest.verify_outputs()``
     reports the stale steps.
   - Cascades accurately under ``dry_run=True``: if an upstream step would
     rerun, dependent steps report ``dry_run: upstream step '<id>' would rerun``.

2. **Cross-manifest dependencies**:

   - Load upstream manifests with ``Manifest.load(path, workspace=..., require_ready=True)``
     and pass resolved product paths into downstream step ``inputs``.

Dry-Run Guarantees
------------------

When ``Tracker(..., dry_run=True)`` is active:

- No directories, lock files, or ``manifest.json`` files are created or modified.
- ``step.should_run`` is **always ``False``** so ``if step.should_run:`` blocks
  never produce side effects.
- Inspect ``step.would_run`` (``not step.reused``) and ``step.reason`` to see
  what a real execution would do.
- Missing inputs from unrun upstream steps do not raise; they cleanly produce a
  ``dry_run`` plan.

Reuse Evaluation Order
----------------------

:meth:`~trackyou.Tracker.check_step` enforces a fixed safety order:

1. ``depends_on`` readiness and ``dry_run`` cascade check
2. ``force=True``
3. Previous record existence and ``status in {"completed", "reused"}``
4. Execution identity: ``kind``, ``program``, ``callable``, ``version`` *(cannot be bypassed)*
5. ``code_check == "invalidate"`` AST hash check *(fail-closed)*
6. ``depends_on`` upstream content digests
7. ``params`` + ``inputs`` comparison *(or explicit ``match_override``)*
8. Output existence and fingerprint verification *(cannot be bypassed)*
9. Optional ``reuse_if(prev_record)`` veto hook *(can only narrow reuse)*
