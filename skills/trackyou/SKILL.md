---
name: trackyou
description: >-
  Use this skill when adding, refactoring, or auditing manifest.json provenance
  and in-place incremental reuse in a scientific Python project using the
  trackyou library (e.g., fermi_dm_lst, xmm_tools, or new analysis pipelines).
  Covers choosing the right Tracker entry point, file_check / float_tol /
  depends_on / parallel fan-out patterns, and post-refactor verification.
---

# Trackyou Integration & Refactoring Guide

`trackyou` (PyPI package: `zzp-trackyou`, imported as `trackyou`) is a
zero-dependency Python (`>=3.10`) library providing clean, latest-state
`manifest.json` provenance and crash-safe in-place incremental reuse.
Source repository: `/Users/zhipz/CodeProjects/Trackyou` (`https://github.com/zhipzhang/trackyou`).

For full method signatures and edge-case rules, read
[api_cheatsheet.md](./references/api_cheatsheet.md).

## Step 1: Ensure `trackyou` Is Installed in the Target Environment

Check whether `trackyou` is importable in the target project's Python/conda
environment:

```bash
python -c "import trackyou; print(trackyou.__file__)"
```

If missing, install from PyPI (recommended on any machine, server, or new
virtual environment):

```bash
pip install zzp-trackyou
```

Or, for local development on this machine, install in editable mode:

```bash
pip install -e /Users/zhipz/CodeProjects/Trackyou
```

Or run the multi-environment helper script in the Trackyou repo to install into
all (or selected) conda environments:

```bash
python3 /Users/zhipz/CodeProjects/Trackyou/scripts/install_conda_envs.py --dry-run
python3 /Users/zhipz/CodeProjects/Trackyou/scripts/install_conda_envs.py
```

## Step 2: Map the Target Project's Structure to `Tracker` & `Manifest`

Do **not** force a rigid directory layout onto the target project:

- **One `Tracker` = one `manifest.json`**. Pass `tracker` freely into helper
  functions or modules; you never need to nest an entire stage inside one giant
  `with` block.
- **Per-stage or per-target manifests**: e.g., `flare/manifest.json`,
  `cheese/manifest.json`, `targets/<id>/extract_manifest.json`,
  `lat/<id>/01_baseline/manifest.json`.
- **Cross-manifest links**: downstream stages load upstream manifests via
  `Manifest.load(path, workspace=root, require_ready=True)` and feed resolved
  `products` paths into their own `inputs`.
- **Incremental multi-script appends**: `prune_unseen_steps=False` by default,
  so separate scripts can append new steps (including `depends_on` referencing
  earlier steps) into the same `manifest.json` while preserving existing
  `metadata` (when omitted). Top-level `last_run_steps` records the steps
  touched in the latest invocation, while `stale_steps` automatically flags any
  retained downstream steps whose upstream `depends_on` chain changed (and
  blocks skipping stale intermediates or `Manifest.load(..., require_ready=True)`).

## Step 3: Pick the Right Entry Point per Step

| Workload | Entry Point | Notes |
| :--- | :--- | :--- |
| Custom external runner (Docker, SAS, `PFILES`, multi-command composite like `gtselect` + `gtmktime`) | `with tracker.step(...) as step:` | Check `if step.should_run:`. Attach subprocess metadata with `step.record_command(...)`. Use `step.temp_path(dest)` for atomic output staging. |
| Direct external executable | `tracker.run_command(step_id, argv, ...)` | Always checks `program = argv[0]`. Pass structured `params={...}` to ignore non-semantic CLI flags like `chatter` or temp paths. Streams stdout/stderr to `log_file`. |
| Core Python computation (e.g. `fermipy`, `sherpa`, numpy/astropy analysis) | `tracker.run(step_id, fn, call_args=..., call_kwargs=..., ...)` | Explicit `call_args`/`call_kwargs` separate from tracking `params`/`inputs`/`outputs`. Captures JSON return value in `rec.result` and restores it on reuse! |
| Python-heavy modules (auto-capture all non-file params from signature) | `@track(...)` / `@tracker.task(...)` | Binds automatically to the active `with Tracker(...)` via `current_tracker()`. Supports param names, path templates/callables, multi-file sequences/dicts, `FileSpec` unwrapping, `step_id`/`depends_on` templates, and passthrough outside `Tracker`. |
| Parallel fan-out (e.g. livetime cube chunks, multi-band fits) | `with tracker.parallel(max_workers=...) as pool:` (`pool.submit(...)`) | Recommended for Python `ProcessPoolExecutor` / `ThreadPoolExecutor` / custom `Executor`. Eliminates duplicate params, skips spawning workers when 100% reused, checkpoints each finished step atomically, and exposes `pool.records` / `pool.results` / `pool.failed`. For external schedulers (Slurm/Dask), use the underlying `check_step` → `start_step` → `run_isolated_step` → `record_step` primitives directly (call `start_step` *before* submitting workers). |

## Step 4: Apply Scientific Pipeline Best Practices

1. **Choose `file_check` intentionally**:
   - Default `"hybrid"` (`size + mtime_ns`, `sha256` fallback on mtime change)
     fits normal outputs and small/medium inputs.
   - Use `FileSpec(path, check="size_mtime")` for multi-GB static datasets
     (Fermi spacecraft FITS, weekly photon lists, large cubes) to avoid hashing
     gigabytes on every check.
   - Use `FileSpec(path, check="sha256")` for small critical configs/regions
     requiring strict content verification.
2. **Use `float_tol` only for computed floats**:
   - Default `float_tol=None` (exact `==`).
   - For derived timestamps or converted coordinates (e.g. Fermi MET
     `tstart_met` / `tend_met`), set per-key absolute tolerances:
     `float_tol={"tstart_met": 1e-6, "tend_met": 1e-6}` (`rel_tol` is always
     `0.0`).
3. **Wire dependencies cleanly**:
   - Within one manifest: pass `depends_on=["upstream_step_id"]` whenever step B
     depends on step A's outputs or JSON `result`. This enforces readiness,
     propagates non-file `result` changes, and cascades `dry_run` plans.
   - Across manifests: call `Manifest.load(upstream_path, workspace=ws, require_ready=True)`.
4. **Prevent stale files and races**:
   - Use `with Tracker(..., lock=True) as tracker:` whenever multiple processes
     may target the same directory (lock is acquired *before* reading the
     existing manifest).
   - Enable `clean_before_rerun=True` when tools refuse to overwrite outputs or
     leave stale artifacts on rerun (Trackyou protects all other steps' inputs
     and outputs and never deletes pre-existing files on a first run).
   - Use `step.temp_path(final_path)` inside `if step.should_run:` so crashes
     never truncate existing files.
5. **Respect hard invariants**:
   - Never pass non-finite floats (`NaN`, `±Inf`) or non-serializable objects
     (e.g. `GTAnalysis`) in `params` (strictly rejected). Put fit diagnostics
     that may contain `NaN` in `result` / `summary` (permissively sanitized).
   - Never list the same path in both `inputs` and `outputs` of the same step.
   - Never call `step.temp_path()` outside `if step.should_run:`.
   - Use `reuse_if` strictly to *veto* reuse; use `match_override` only for
     domain exceptions like `forward_extend` (execution identity, `version`, and
     output integrity remain enforced).
   - Keep `metadata` purely descriptive (cover info like `target_id`,
     `time_range`, tool versions); every cache-affecting value must live in step
     `params`.

## Step 5: Verify After Refactoring

Run or add tests in the target project verifying these 5 behaviors:

1. **Fresh run**: produces clean `manifest.json` with `status == "completed"` and
   relative POSIX paths under `workspace`.
2. **Idempotent rerun**: identical inputs/params yield `status == "reused"`,
   skipping subprocesses/functions while restoring `outputs` and `result`.
3. **Invalidation**: changing one parameter, mutating an input, or deleting an
   output triggers rerun with an accurate `reason`.
4. **Dry-run**: `dry_run=True` performs zero disk writes/execs and cascades
   `depends_on` plans accurately (`step.should_run is False`, `step.would_run`
   reflects plan).
5. **Failure/crash safety**: failed step marks manifest `"failed"` so downstream
   `Manifest.load(..., require_ready=True)` rejects it and subsequent runs rerun
   the failed step.
