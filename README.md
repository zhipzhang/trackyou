# Trackyou

**Lightweight manifest provenance and in-place incremental reuse for scientific Python workflows.**

- **Zero runtime dependencies** (pure Python `>=3.10` standard library)
- **Clean `manifest.json`** storing only the latest authoritative state
- **Portable relative POSIX paths** across directory moves and Docker mounts
- **Crash-safe state machine**: writes `status="running"` before touching outputs, atomically checkpoints after each step (`fsync` + `os.replace`)
- **Pluggable file verification**: `hybrid` (default), `sha256`, `size_mtime`, and `nonempty` — with per-file `FileSpec` overrides
- **Three clear Python entry points**: `with tracker.step(...)`, `tracker.run_command(...)`, and `tracker.run(...)`
- **Explicit dependency propagation**: intra-manifest `depends_on` (with `dry_run` cascading and JSON `result` change propagation) and cross-manifest `Manifest.load(..., require_ready=True)`
- **Parallel fan-out ready**: `check_step` + `run_isolated_step` + `record_step` for `ProcessPoolExecutor`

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
