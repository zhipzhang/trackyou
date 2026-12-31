Quickstart
==========

Installation
------------

Install Trackyou in editable mode from your local checkout:

.. code-block:: bash

   pip install -e .

Trackyou has **no runtime dependencies** and supports Python ``>= 3.10``.

Your First Tracked Pipeline
---------------------------

The example below tracks two dependent steps inside one ``manifest.json``: an
external command step followed by a core Python computation step.

.. code-block:: python

   from pathlib import Path
   from trackyou import FileSpec, Manifest, Tracker


   def compute_stats(clean_path: Path, threshold: float) -> dict[str, float]:
       values = [float(line) for line in clean_path.read_text().splitlines() if line]
       kept = [v for v in values if v >= threshold]
       return {"n_total": len(values), "n_kept": len(kept), "mean": sum(kept) / len(kept)}


   workdir = Path("analysis_run").resolve()
   workdir.mkdir(parents=True, exist_ok=True)
   raw_file = workdir / "raw_events.txt"
   raw_file.write_text("10\n25\n40\n", encoding="utf-8")
   clean_file = workdir / "clean_events.txt"

   with Tracker(
       workdir / "manifest.json",
       name="spectral_prep",
       workspace=workdir,
       metadata={"target": "J1234", "instrument": "LAT"},
       clean_before_rerun=True,
       lock=True,
   ) as tracker:
       # Step 1: Run an external command (reused when params + inputs + outputs match)
       extract = tracker.run_command(
           "filter_raw",
           argv=["python3", "-c", "import pathlib; pathlib.Path('clean_events.txt').write_text('10\\n25\\n40\\n')"],
           params={"emin": 10.0},
           inputs={"raw": FileSpec(raw_file, check="size_mtime")},
           outputs={"clean": clean_file},
           cwd=workdir,
           log_file=workdir / "logs" / "filter_raw.log",
           version="1",
       )

       # Step 2: Run a core Python function depending on Step 1
       stats = tracker.run(
           "compute_stats",
           compute_stats,
           call_kwargs={"clean_path": extract.outputs["clean"].path, "threshold": 20.0},
           params={"threshold": 20.0},
           inputs={"clean": extract.outputs["clean"].path},
           depends_on=["filter_raw"],
           version="1",
       )

       manifest = tracker.finish(
           products={"clean_events": extract.outputs["clean"].path},
           summary=stats.result,
       )

   print(manifest.status)          # "completed" on first run, "reused" on second run
   print(stats.result)             # {"mean": 32.5, "n_kept": 2, "n_total": 3}

Decorator Style (``@track``)
----------------------------

If your workflow consists mainly of Python functions and you prefer not to
repeat ``params`` and ``inputs``/``outputs`` at every call site, decorate the
functions once with :func:`~trackyou.track`:

.. code-block:: python

   from pathlib import Path
   from trackyou import FileSpec, Tracker, track

   @track(inputs="clean_path", ignore="verbose")
   def compute_stats(clean_path: Path, threshold: float = 20.0, verbose: bool = False) -> dict[str, float]:
       values = [float(line) for line in clean_path.read_text().splitlines() if line]
       kept = [v for v in values if v >= threshold]
       return {"n_total": len(values), "n_kept": len(kept), "mean": sum(kept) / len(kept)}

   with Tracker(workdir / "manifest.json", name="spectral_prep", workspace=workdir) as tracker:
       # Active tracker is picked up automatically; threshold is captured in params
       summary = compute_stats(FileSpec(clean_file, check="hybrid"), threshold=20.0, verbose=True)
       tracker.finish(summary=summary)

Outside a ``with Tracker(...)`` block, ``@track``-decorated functions execute
directly as plain Python functions (pass ``require_tracker=True`` to forbid
untracked calls). See :doc:`recipes` for output path templates, loop
``step_id`` formatting, and ``@tracker.task(...)``.

Inspecting the Resulting ``manifest.json``
------------------------------------------

Each run writes a clean, human-readable ``manifest.json`` containing only the
latest state:

.. code-block:: json

   {
     "schema_version": 1,
     "name": "spectral_prep",
     "status": "reused",
     "updated_at": "2026-12-09T08:00:00Z",
     "metadata": {
       "instrument": "LAT",
       "target": "J1234"
     },
     "last_run_steps": ["filter_raw", "compute_stats"],
     "steps": {
       "filter_raw": {
         "step_id": "filter_raw",
         "kind": "command",
         "status": "reused",
         "program": "python3",
         "version": "1",
         "params": { "emin": 10.0 },
         "outputs": {
           "clean": {
             "path": "clean_events.txt",
             "check": "hybrid",
             "size_bytes": 9,
             "mtime_ns": 1733700000000000000,
             "sha256": "..."
           }
         },
         "elapsed_seconds": 0.0412,
         "reason": "reused: matched identity, params, inputs, and outputs"
       }
     },
     "products": {
       "clean_events": "clean_events.txt"
     },
     "summary": {
       "mean": 32.5,
       "n_kept": 2,
       "n_total": 3
     }
   }

Consuming Results in a Downstream Stage
---------------------------------------

Another stage can load the upstream manifest with ``require_ready=True`` so it
fails fast if the upstream stage crashed or is still running:

.. code-block:: python

   upstream = Manifest.load(workdir / "manifest.json", workspace=workdir, require_ready=True)
   clean_path = upstream.resolve_path(upstream.products["clean_events"])
   issues = upstream.verify_outputs()
   assert not issues

How to Organize Trackers & Steps in Real Projects
-------------------------------------------------

A :class:`~trackyou.Tracker` simply binds to **one ``manifest.json`` file**—you
do **not** have to squeeze all of your pipeline code into a single indented
``with`` block. Four natural patterns work out of the box:

1. **Pass ``tracker`` into helper functions or other modules** (recommended for
   multi-step stages):

   .. code-block:: python

      def run_extract(cfg, tracker: Tracker) -> Path:
          rec = tracker.run_command("extract", ...)
          return rec.outputs["clean"].path

      def run_fit(cfg, tracker: Tracker, clean_path: Path) -> dict:
          rec = tracker.run("fit", fit_model, depends_on=["extract"], ...)
          return rec.result

      with Tracker(stage_dir / "manifest.json", name="stage1", lock=True) as tracker:
          clean = run_extract(cfg, tracker)
          summary = run_fit(cfg, tracker, clean)
          tracker.finish(products={"clean": clean}, summary=summary)

2. **Skip ``with Tracker(...)`` in simple single-process scripts** (when
   ``lock=False``):

   .. code-block:: python

      tracker = Tracker(stage_dir / "manifest.json", name="quick_script")
      tracker.run_command("step_a", ...)
      tracker.run("step_b", ...)
      tracker.finish()

3. **Append steps to the same ``manifest.json`` across separate script runs**:
   Because ``prune_unseen_steps=False`` by default, Script 1 can open
   ``manifest.json`` and run ``step_a``, and later Script 2 can open the **same**
   ``manifest.json`` and run ``step_b`` (even with ``depends_on=["step_a"]``).
   Trackyou automatically preserves ``step_a`` and existing ``metadata`` (when
   omitted), merges ``step_b`` into the same manifest, records
   ``last_run_steps``, and tracks any unsynchronized downstream steps in
   ``stale_steps`` whenever an upstream step changes.

4. **One ``manifest.json`` per stage or target**:
   For larger pipelines (e.g. ``flare/manifest.json`` → ``cheese/manifest.json``
   → ``spectrum/manifest.json``), give each stage its own ``Tracker`` and link
   them via :meth:`~trackyou.Manifest.load` with ``require_ready=True``.
