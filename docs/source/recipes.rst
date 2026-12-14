Scientific Workflow Recipes
===========================

These recipes illustrate common scientific patterns modeled on real X-ray and
gamma-ray data analysis pipelines.

Recipe 1: Wrapping a Custom External Runner (Docker / SAS / PFILES)
-------------------------------------------------------------------

When your project already has a domain runner (for example, wrapping Docker
mounts or isolated ``PFILES`` environments), use ``with tracker.step(...)`` so
Trackyou handles provenance and reuse while your runner handles execution.

.. code-block:: python

   from trackyou import FileSpec, Tracker

   with Tracker(
       flare_dir / "manifest.json",
       name="flare",
       workspace=workdir,
       metadata={"obs_id": obs_id},
       clean_before_rerun=True,
   ) as tracker:
       with tracker.step(
           "espfilt:mos1",
           program="espfilt",
           params={"elow": 2500, "ehigh": 12000, "method": "histogram"},
           inputs={
               "raw_event": raw_evt,
               "ccf": FileSpec(ccf_path, check="size_mtime"),
           },
           outputs={"allevc": allevc_path, "gti": gti_path},
           version="1",
       ) as esp:
           if esp.should_run:
               try:
                   res = sas_runner.run(cmd)
                   esp.record_command(
                       program="espfilt",
                       argv=cmd.argv(),
                       shell=res.shell,
                       cwd=cmd.cwd_path,
                       returncode=res.returncode,
                       log_file=res.log_path,
                       elapsed_seconds=res.elapsed_seconds,
                   )
               except SASCommandError as exc:
                   if exc.result is not None:
                       esp.record_command(
                           program="espfilt",
                           returncode=exc.result.returncode,
                           log_file=exc.result.log_path,
                       )
                   raise

       with tracker.step(
           "flag_filter:mos1",
           program="evselect",
           depends_on=["espfilt:mos1"],
           params={"expression": "(FLAG == 0)"},
           inputs={"unflagged": esp.outputs["allevc"].path},
           outputs={"clean": clean_evt_path},
       ) as flg:
           if flg.should_run:
               tmp_out = flg.temp_path(clean_evt_path)
               # Tool writes to tmp_out; Trackyou atomically replaces clean_evt_path on exit.
               run_evselect(esp.outputs["allevc"].path, tmp_out)

       tracker.finish(
           products={"clean_events": {"mos1": clean_evt_path}},
           summary={"flag_filtered": True},
           prune_unseen_steps=True,
       )

Recipe 2: Parallel Chunk Fan-Out with ``ProcessPoolExecutor``
-------------------------------------------------------------

For workflows that build many independent chunks in parallel (such as
semi-annual Fermi-LAT livetime cubes) and merge them into one manifest:

.. code-block:: python

   from concurrent.futures import ProcessPoolExecutor, as_completed
   from trackyou import FileSpec, StepRecord, StepSpec, Tracker, run_isolated_step


   def build_chunk(tstart: float, tend: float, out_path) -> dict[str, float]:
       # Worker runs gtselect + gtltcube and writes out_path
       ...
       return {"tstart_met": tstart, "tend_met": tend}


   def forward_extend_override(prev: StepRecord, cur: StepSpec) -> tuple[bool, str] | None:
       # When the mission time window extends forward, completed full-window chunks
       # remain valid even though the global spacecraft file grew.
       if prev.params == cur.params and prev.params.get("is_full_window"):
           return True, "forward_extend full-window chunk"
       return None


   with Tracker(
       ltcube_dir / "manifest.json",
       name="init.ltcube",
       workspace=output_dir,
       float_tol={"tstart_met": 1e-6, "tend_met": 1e-6},
       lock=True,
   ) as tracker:
       pending = []
       for chunk in planned_chunks:
           params = {
               "tstart_met": chunk.tstart_met,
               "tend_met": chunk.tend_met,
               "is_full_window": chunk.is_full_window,
               "zmax_deg": 90.0,
           }
           decision = tracker.check_step(
               f"chunk:{chunk.chunk_id}",
               fn=build_chunk,
               params=params,
               inputs={"spacecraft": FileSpec(sc_path, check="size_mtime")},
               outputs={"ltcube": chunk.path},
               version="1",
               match_override=forward_extend_override,
           )
           if decision.reusable:
               tracker.reuse_step(decision)
           else:
               # Persist a crash-safe 'running' checkpoint and safely clean owned
               # stale outputs in the coordinator BEFORE submitting the worker.
               tracker.start_step(f"chunk:{chunk.chunk_id}", clean_before_rerun=True)
               pending.append((chunk, params, decision.reason))

       with ProcessPoolExecutor(max_workers=4) as pool:
           futures = {
               pool.submit(
                   run_isolated_step,
                   f"chunk:{chunk.chunk_id}",
                   build_chunk,
                   call_args=(chunk.tstart_met, chunk.tend_met, chunk.path),
                   params=params,
                   inputs={"spacecraft": FileSpec(sc_path, check="size_mtime")},
                   outputs={"ltcube": chunk.path},
                   base_dir=tracker.base_dir,
                   workspace=tracker.workspace,
                   version="1",
                   reason=reason,
               ): chunk.chunk_id
               for chunk, params, reason in pending
           }
           for fut in as_completed(futures):
               tracker.record_step(fut.result())

       tracker.finish(products={"full_ltcube": merged_ltcube_path})

Recipe 3: Pure-Python Scientific Fitting (Files + JSON Result)
--------------------------------------------------------------

When a step calls a Python library (such as ``fermipy`` or ``sherpa``) that
produces both disk products and a structured scientific fit summary:

.. code-block:: python

   with Tracker(
       step_dir / "manifest.json",
       name="01_baseline",
       workspace=output_dir,
       metadata={"target_id": target.id},
       lock=True,
   ) as tracker:
       rec = tracker.run(
           "baseline_fit",
           run_fermipy_baseline,
           call_kwargs={"workspace_dir": roi_dir, "evfile": evfile, "emin": 100.0},
           params={"emin_mev": 100.0, "emax_mev": 300000.0, "free_radius_deg": 5.0},
           inputs={
               "evfile": evfile,
               "ltcube": FileSpec(ltcube, check="size_mtime"),
           },
           outputs={"roi_xml": roi_dir / "roi_baseline_00.xml"},
           version="1",
           code_check="record",
       )
       fit_summary = rec.result  # Directly restored from manifest.json on reuse!
       tracker.finish(
           products={"roi_xml": roi_dir / "roi_baseline_00.xml"},
           summary=fit_summary,
       )

Recipe 4: Automatic Parameter Tracking with ``@track`` and ``@tracker.task``
----------------------------------------------------------------------------

For Python-heavy analysis modules, :func:`~trackyou.track` binds to the active
``with Tracker(...)`` context (via :func:`~trackyou.current_tracker`) and
automatically collects all non-file, non-ignored function arguments—including
defaults—into step ``params``. Three output styles are supported:

.. code-block:: python

   from pathlib import Path
   from trackyou import FileSpec, Tracker, track

   # Pattern A: Output file path passed as a function parameter
   @track(inputs="raw", outputs="clean_path", ignore=("n_jobs", "verbose"))
   def extract(raw: Path, clean_path: Path, emin: float = 100.0, n_jobs: int = 1, verbose: bool = False):
       # FileSpec values passed by callers are automatically unwrapped to Path inside fn
       clean_path.write_text(f"emin={emin}\n", encoding="utf-8")
       return {"emin": emin}

   # Pattern B: Output directory parameter + path templates (or FileSpec / callable)
   @track(
       step_id="fit_{band}",
       inputs="clean_path",
       outputs={
           "plot": "{out_dir}/fit_{band}.png",
           "table": FileSpec("{out_dir}/fit_{band}.csv", check="sha256"),
       },
       ignore="out_dir",
       depends_on="extract",
   )
   def fit_band(band: str, clean_path: Path, out_dir: Path, model: str = "LogParabola"):
       out_dir.mkdir(parents=True, exist_ok=True)
       (out_dir / f"fit_{band}.png").write_text("png", encoding="utf-8")
       (out_dir / f"fit_{band}.csv").write_text("x,y\n1,2\n", encoding="utf-8")
       return {"band": band, "model": model}

   # Pattern C: Pure JSON return value (no disk outputs; bare @track works too)
   @track(depends_on=("fit_low", "fit_high"))
   def combine_bands(scale: float = 1.0) -> dict[str, float]:
       return {"combined_scale": scale}

   with Tracker(workdir / "manifest.json", name="multi_band", workspace=workdir, lock=True) as tracker:
       extract(FileSpec(raw_file, check="size_mtime"), workdir / "clean.dat", emin=200.0, n_jobs=8)
       for band in ("low", "high"):
           fit_band(band=band, clean_path=workdir / "clean.dat", out_dir=workdir / "out")
       summary = combine_bands(scale=1.5)
       tracker.finish(summary=summary)

To inspect the :class:`~trackyou.StepRecord` produced by the most recent call,
read ``fn.last_record`` or pass ``return_record=True``. Inside a single script
you can also bind directly to a specific tracker instance via
``@tracker.task(...)``.

For dynamic multi-file inputs (such as a list of observation files), ``inputs``
and ``outputs`` also accept either a **callable returning a mapping** or a
**sequence/mapping parameter name** directly:

.. code-block:: python

   # Option 1: Callable resolver for custom logical keys (e.g. file stems)
   @track(
       inputs=lambda dl3_files: {Path(p).stem: FileSpec(p, check="size_mtime") for p in dl3_files},
       outputs=lambda out_path: {"bkg2d": out_path},
       ignore=("dl3_files", "out_path"),
   )
   def build_bkg2d(dl3_files: list[Path], out_path: Path, emin: float = 0.1):
       ...

   # Option 2: Pass a list[Path] or dict[str, Path] parameter name directly
   @track(inputs="dl3_files", outputs={"bkg2d": "{out_path}"}, ignore="out_path")
   def build_bkg2d_simple(dl3_files: list[Path], out_path: Path, emin: float = 0.1):
       ...
