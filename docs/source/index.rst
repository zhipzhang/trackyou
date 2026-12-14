Trackyou Documentation
======================

**Trackyou** is a lightweight, zero-dependency Python library for scientific
workflow provenance and **crash-safe in-place incremental reuse**.

Scientific pipelines frequently re-implement the same fragile boilerplate:
writing a ``manifest.json``, hashing input and output files, keeping relative
paths valid across machines or Docker containers, deciding when a step can be
safely skipped, and recovering cleanly after a mid-run crash. Trackyou extracts
all of that into a small, readable library without forcing you into a rigid
pipeline DSL.

Key Properties
--------------

- **Pure Python standard library** (Python ``>= 3.10``, zero runtime dependencies).
- **Clean latest-state ``manifest.json``**: records only the latest authoritative
  state, omits empty noise fields, and explains *why* every step reused or reran.
- **Crash-safe state machine**: persists ``status="running"`` before touching
  outputs, optionally cleans stale outputs (``clean_before_rerun``), supports
  atomic temp-file promotion (``step.temp_path``), and checkpoints after each step.
- **Four explicit Python entry points**:

  1. ``with tracker.step(...) as step:`` — wrap custom code or external runners
     (SAS, Docker, Fermitools, etc.)
  2. ``tracker.run_command(...)`` — launch subprocesses with log capture and reuse
  3. ``tracker.run(...)`` — track core Python functions with AST code hashes and
     JSON ``result`` caching
  4. ``@track(...)`` / ``@tracker.task(...)`` — decorate Python functions to
     automatically capture parameters, inputs, and outputs from call signatures

- **First-class dependency propagation**: intra-manifest ``depends_on`` (with
  ``dry_run`` cascading and non-file ``result`` invalidation) plus cross-manifest
  loading via :meth:`~trackyou.Manifest.load`.
- **Parallel fan-out support**: :meth:`~trackyou.Tracker.check_step`,
  :func:`~trackyou.run_isolated_step`, and :meth:`~trackyou.Tracker.record_step`
  for :class:`concurrent.futures.ProcessPoolExecutor`.

.. toctree::
   :maxdepth: 2
   :caption: User Guide

   quickstart
   concepts
   recipes

.. toctree::
   :maxdepth: 2
   :caption: Reference

   api
