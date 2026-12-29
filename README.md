# Trackyou

**Lightweight manifest provenance and in-place incremental reuse for scientific Python workflows.**

- **Zero runtime dependencies** (pure Python `>=3.10` standard library)
- **Clean `manifest.json`** storing only the latest authoritative state
- **Portable relative POSIX paths** across directory moves and Docker mounts
- **Crash-safe state machine**: writes `status="running"` before touching outputs, atomically checkpoints after each step (`fsync` + `os.replace`)
- **Pluggable file verification**: `hybrid` (default), `sha256`, `size_mtime`, and `nonempty` — with per-file `FileSpec` overrides
- **Four clear Python entry points**: `with tracker.step(...)`, `tracker.run_command(...)`, `tracker.run(...)`, and `@track(...)` / `@tracker.task(...)` decorators with automatic parameter capture
- **Explicit dependency propagation**: intra-manifest `depends_on` (with `dry_run` cascading and JSON `result` change propagation) and cross-manifest `Manifest.load(..., require_ready=True)`
- **Parallel fan-out ready**: `with tracker.parallel(max_workers=4) as pool:` (backed by `check_step` + `run_isolated_step` + `record_step`)

## Quick Example

```python
from pathlib import Path
from trackyou import FileSpec, Tracker

workdir = Path("analysis_run").resolve()
workdir.mkdir(parents=True, exist_ok=True)
raw_file = workdir / "raw_events.dat"
raw_file.write_text("10\n25\n40\n", encoding="utf-8")

with Tracker(
    workdir / "manifest.json",
    name="spectrum_fit",
    workspace=workdir,
    metadata={"target": "J1234"},
    clean_before_rerun=True,
    lock=True,
) as tracker:
    # 1. External command (reused when params + inputs + outputs match)
    extract = tracker.run_command(
        "extract",
        argv=["python3", "-c", "import pathlib; pathlib.Path('clean.dat').write_text('42\\n')"],
        params={"emin": 100.0, "emax": 300000.0},
        inputs={"raw": FileSpec(raw_file, check="size_mtime")},
        outputs={"clean": workdir / "clean.dat"},
        cwd=workdir,
        log_file=workdir / "logs" / "extract.log",
    )

    # 2. Core Python function depending on the previous step
    fit = tracker.run(
        "fit_model",
        fit_spectrum,
        call_kwargs={"data_path": extract.outputs["clean"].path, "model": "LogParabola"},
        params={"model": "LogParabola"},
        inputs={"clean": extract.outputs["clean"].path},
        depends_on=["extract"],
        version="1",
    )

    tracker.finish(
        products={"clean_data": extract.outputs["clean"].path},
        summary=fit.result,
    )
```

## Decorator Usage (`@track`)

For Python-heavy pipelines, `@track(...)` automatically binds function arguments (including defaults) into step `params`, extracts `inputs`/`outputs` from parameter names or path templates, and unwraps `FileSpec` values before calling the function:

```python
from pathlib import Path
from trackyou import FileSpec, Tracker, track

@track(inputs="raw", outputs="clean_path", ignore="n_jobs")
def extract(raw: Path, clean_path: Path, emin: float = 100.0, n_jobs: int = 1):
    clean_path.write_text(f"emin={emin}\n", encoding="utf-8")
    return {"emin": emin}

@track(
    inputs="clean_path",
    outputs={"plot": "{out_dir}/fit.png", "csv": "{out_dir}/fit.csv"},
    ignore="out_dir",
    depends_on="extract",
)
def fit_spectrum(clean_path: Path, out_dir: Path, model: str = "LogParabola"):
    ...
    return {"model": model, "ts": 42.5}

with Tracker(workdir / "manifest.json", name="spectrum_fit", workspace=workdir) as tracker:
    extract(FileSpec(raw_file, check="size_mtime"), workdir / "clean.dat", emin=200.0, n_jobs=8)
    summary = fit_spectrum(workdir / "clean.dat", workdir / "out", model="LogParabola")
    tracker.finish(summary=summary)
```

When called outside any `with Tracker(...)` block, `@track`-decorated functions run directly as normal Python functions (unless `require_tracker=True`). You can also bind a decorator to a specific tracker instance via `@tracker.task(...)`.

## Installation

```bash
pip install zzp-trackyou
```

For local development (editable install):

```bash
pip install -e .
```

To install Trackyou in editable mode across all local conda environments
(without touching any pinned scientific packages):

```bash
python3 scripts/install_conda_envs.py --dry-run
python3 scripts/install_conda_envs.py
```

With test or documentation extras:

```bash
pip install -e ".[dev,docs]"
```

## Documentation

Build the Sphinx documentation locally:

```bash
make -C docs html
```

The design specification lives in [docs/SPEC.md](https://github.com/zhipzhang/trackyou/blob/main/docs/SPEC.md).
