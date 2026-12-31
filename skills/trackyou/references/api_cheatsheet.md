# Trackyou API Cheatsheet

## `Tracker`

```python
from trackyou import FileSpec, Manifest, ParallelPool, Tracker, run_isolated_step

with Tracker(
    manifest_path,          # Path | str to manifest.json
    name="stage_name",      # Logical stage/target name (checked against existing manifest)
    workspace=workdir,      # Optional root for portable sibling relative POSIX paths
    metadata={"target": "J1234"},  # Descriptive cover info only (omitting preserves previous metadata)
    file_check="hybrid",    # "hybrid" | "sha256" | "size_mtime" | "nonempty"
    code_check="record",    # "record" | "invalidate" | "off" (for tracker.run)
    float_tol=None,         # None | float | {"param_name": abs_tol} (rel_tol=0.0)
    clean_before_rerun=False,
    lock=False,             # True requires `with Tracker(...) as tracker:` (lock-before-read)
    dry_run=False,
    force=False,
) as tracker:
    ...
    manifest = tracker.finish(
        products={"clean_events": clean_path},
        summary={"n_events": 1234},
        prune_unseen_steps=False,
    )
```

## Entry Point 1: `with tracker.step(...) as step:`

```python
with tracker.step(
    "extract",
    program="gtselect",             # Optional; sets kind="command" for execution identity
    params={"emin": 100.0, "rad": 15.0},
    inputs={"sc": FileSpec(sc_path, check="size_mtime"), "photons": list_path},
    outputs={"evfile": ev_gti_path},  # Pre-declaring is preferred; dynamic set_outputs also supported
    depends_on=None,                # Optional list of upstream step_ids in same manifest
    version="1",
    file_check=None,                # Optional step-level override
    float_tol=None,                 # Optional step-level override
    clean_before_rerun=None,        # Optional step-level override
    require_outputs=True,
    force=False,
    reuse_if=None,                  # Optional veto: (prev_record) -> bool | (bool, str)
    match_override=None,            # Optional override: (prev_record, step_spec) -> (bool, str) | None
) as step:
    if step.should_run:             # Always False in dry_run! Use step.would_run for plan
        tmp = step.temp_path(ev_gti_path)  # Only allowed when step.should_run is True
        ...
        step.record_command(
            program="gtselect",
            argv=argv,
            shell=shell_str,
            cwd=work_dir,
            returncode=0,
            log_file=log_path,
            elapsed_seconds=12.4,
        )
        step.set_result({"n_events": 48291})

ev_path = step.outputs["evfile"].path
n_events = step.result["n_events"]
```

## Entry Point 2: `tracker.run_command(...)`

```python
rec = tracker.run_command(
    "gtltcube",
    argv=["gtltcube", f"evfile={ev}", f"scfile={sc}", f"outfile={out}"],
    params={"zmax": 90.0, "dcostheta": 0.025, "binsz": 1.0},  # Omit to use argv as params
    inputs={"evfile": ev, "scfile": FileSpec(sc, check="size_mtime")},
    outputs={"ltcube": out},
    depends_on=["extract"],
    cwd=work_dir,
    env={"PFILES": f"{tmp_pfiles};{sys_pfiles}"},
    log_file=logs_dir / "gtltcube.log",
    timeout=None,
    version="1",
)
```

## Entry Point 3: `tracker.run(...)`

```python
rec = tracker.run(
    "baseline_fit",
    run_baseline_fn,
    call_args=(roi_dir,),
    call_kwargs={"emin": 100.0, "gta_verbosity": 2},  # Passed directly to fn
    params={"emin": 100.0, "free_radius": 5.0},       # Strictly canonicalized cache key
    inputs={"evfile": ev_path, "ltcube": FileSpec(ltcube_path, check="size_mtime")},
    outputs={"roi_xml": xml_path},
    depends_on=None,
    version="1",
    code_check="record",
)
fit_summary = rec.result  # Restored automatically from manifest.json on reuse
```

## Entry Point 4: `@track(...)` & `@tracker.task(...)` Decorators

```python
from pathlib import Path
from trackyou import FileSpec, Tracker, current_tracker, track

# Pattern A: param names (single str or tuple), auto-collects remaining params + defaults
@track(inputs="raw", outputs="clean_path", ignore=("n_jobs", "verbose"))
def extract(raw: Path, clean_path: Path, emin: float = 100.0, n_jobs: int = 1, verbose: bool = False):
    clean_path.write_text(f"emin={emin}\n")  # FileSpec is automatically unwrapped to Path
    return {"emin": emin}

# Pattern B: dynamic callable / path templates for multi-file inputs & outputs
@track(
    step_id="bkg_{band}",
    inputs=lambda dl3_files: {Path(p).stem: FileSpec(p, check="size_mtime") for p in dl3_files},
    outputs={"bkg2d": "{out_dir}/bkg_{band}.fits"},
    ignore=("dl3_files", "out_dir"),
    depends_on="extract",
)
def build_bkg2d(band: str, dl3_files: list[Path], out_dir: Path, emin: float = 0.1):
    ...
    return {"band": band}

# Pattern C: bare @track for pure JSON return (no disk outputs)
@track
def compute_metric(alpha: float, beta: float = 1.0) -> dict[str, float]:
    return {"score": alpha * 2.0 + beta}

# Sequence/Mapping file params also expand automatically (e.g. inputs="dl3_files" with list[Path] or dict[str, Path])
# Outside `with Tracker(...)`, @track runs the original function directly (set require_tracker=True to forbid).
# Inspect the last StepRecord via `extract.last_record` or pass `return_record=True`.
# Use `@tracker.task(...)` to bind directly to a specific Tracker instance.
```

## Entry Point 5: Parallel Fan-Out (`tracker.parallel()`)

Recommended for Python process/thread pools (`ProcessPoolExecutor`,
`ThreadPoolExecutor`, or custom `Executor`):

```python
with tracker.parallel(
    max_workers=n_jobs,       # None -> stdlib default
    kind="process",           # "process" (default) | "thread"
    executor=None,            # Optional pre-created Executor (caller owns shutdown)
    on_complete=None,         # Optional callback: (StepRecord) -> None (e.g. tqdm)
    raise_on_error=False,     # True -> record all outcomes first, then raise TrackyouError
    mp_context=None,          # Optional multiprocessing context (when kind="process")
) as pool:
    for chunk in planned_chunks:
        dec = pool.submit(
            f"chunk:{chunk.id}",
            build_chunk,
            call_args=(chunk.tstart, chunk.tend, chunk.path),
            params=chunk_params,
            inputs={"sc": FileSpec(sc_path, check="size_mtime")},
            outputs={"ltcube": chunk.path},
            depends_on=None,
            version="1",
            clean_before_rerun=True,
            match_override=forward_extend_override,
        )

# Available in submission order after exiting the `with` block (or calling `pool.wait()`):
records = pool.records        # dict[str, StepRecord]
results = pool.results        # dict[str, Any]
failed = pool.failed          # dict[str, StepRecord]
```

Key behaviors of `ParallelPool`:
- Evaluates `check_step` (reuse + duplicate/output conflict checks) during `pool.submit(...)`.
- Automatically forwards `tracker.file_check`, `tracker.code_check`, `tracker.base_dir`, and `tracker.workspace` to `run_isolated_step`.
- Skips creating an executor completely when all steps are reusable or in `dry_run=True`.
- Calls `start_step` before submitting workers, atomically checkpoints each step via `record_step` as futures finish, and records hard worker crashes via `record_step_failure`.
- If an exception interrupts the `with` block before `wait()`, unstarted reservations are released without launching workers.

### Low-Level Parallel Primitives (for External Schedulers like Slurm / Dask)

When workers cannot run inside a Python `Executor`:

```python
from trackyou import run_isolated_step

pending = []
for chunk in planned_chunks:
    dec = tracker.check_step(
        f"chunk:{chunk.id}",
        fn=build_chunk,
        params=chunk_params,
        inputs={"sc": FileSpec(sc_path, check="size_mtime")},
        outputs={"ltcube": chunk.path},
        version="1",
        match_override=forward_extend_override,
    )
    if dec.reusable:
        tracker.reuse_step(dec)
    else:
        tracker.start_step(f"chunk:{chunk.id}", clean_before_rerun=True)
        pending.append((chunk, chunk_params, dec.reason))

# Run `run_isolated_step(...)` in external workers, then merge each returned StepRecord
# via `tracker.record_step(rec)` (or `tracker.record_step_failure(step_id, err)` on crash).
```

## Downstream Loading & Verification (`Manifest`)

```python
upstream = Manifest.load(
    stage1_dir / "manifest.json",
    workspace=workdir,
    require_ready=True,   # Raises ManifestNotReadyError if failed/running OR stale_steps non-empty
)
evfile = upstream.resolve_path(upstream.products["evfile"])
issues = upstream.verify_outputs()  # [] means all steps ready, non-stale, and outputs intact on disk
stale = upstream.find_stale_steps()  # {step_id: reason} for any unsynchronized downstream steps
```

## Key Exceptions

- `ManifestError` (`SchemaVersionError`, `ManifestMismatchError`, `ManifestCorruptError`, `ManifestNotReadyError`)
- `LockContentionError`
- `DependencyError`
- `OutputValidationError`
- `InputMutationError`
- `CommandExecutionError` (carries `.record`)
