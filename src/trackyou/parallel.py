"""High-level parallel fan-out pool built on top of ``Tracker`` coordinator primitives."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import (
    Executor,
    ProcessPoolExecutor,
    ThreadPoolExecutor,
    as_completed,
)
from contextlib import ExitStack
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from trackyou.codehash import CodeCheck, validate_code_check
from trackyou.errors import TrackyouError
from trackyou.fingerprint import FileCheck, FileSpec, validate_file_check
from trackyou.matching import MatchOverrideFn, ReuseVetoFn
from trackyou.models import ReuseDecision, StepRecord
from trackyou.runner import run_isolated_step
from trackyou.sanitize import FloatTolerance

if TYPE_CHECKING:
    from trackyou.tracker import Tracker

ExecutorKind = Literal["process", "thread"]
OnCompleteFn = Callable[[StepRecord], None]


@dataclass(frozen=True)
class _QueuedFunctionStep:
    step_id: str
    fn: Callable[..., Any]
    call_args: tuple[Any, ...]
    call_kwargs: dict[str, Any]
    params: Mapping[str, Any] | None
    inputs: Mapping[str, Path | str | FileSpec] | None
    outputs: Mapping[str, Path | str | FileSpec] | None
    version: str | None
    file_check: FileCheck
    code_check: CodeCheck
    clean_before_rerun: bool | None
    require_outputs: bool
    reason: str


class ParallelPool:
    """Coordinator-managed parallel fan-out pool for a single :class:`~trackyou.Tracker`.

    Created via :meth:`Tracker.parallel` and used as a context manager::

        with tracker.parallel(max_workers=4) as pool:
            for chunk in chunks:
                pool.submit(
                    f"chunk:{chunk.id}",
                    build_chunk,
                    call_args=(chunk.id, chunk.out_path),
                    params={"id": chunk.id},
                    outputs={"cube": chunk.out_path},
                )

    During the ``with`` block, :meth:`submit` evaluates reuse and reserves each
    step in the coordinator process. Reusable steps are recorded immediately
    without spawning workers. On exiting the ``with`` block (or calling
    :meth:`wait`), any remaining steps are checkpointed as ``running``, executed
    in parallel via :func:`~trackyou.run_isolated_step`, and atomically recorded
    into ``manifest.json`` as each future completes.
    """

    def __init__(
        self,
        tracker: Tracker,
        *,
        max_workers: int | None = None,
        kind: ExecutorKind = "process",
        executor: Executor | None = None,
        on_complete: OnCompleteFn | None = None,
        raise_on_error: bool = False,
        mp_context: Any | None = None,
    ) -> None:
        if kind not in ("process", "thread"):
            raise ValueError(
                f"Invalid parallel kind {kind!r}; expected 'process' or 'thread'."
            )
        if executor is not None:
            if max_workers is not None or mp_context is not None:
                raise ValueError(
                    "Cannot pass 'max_workers' or 'mp_context' when providing a custom 'executor'."
                )
        else:
            if max_workers is not None and max_workers < 1:
                raise ValueError(f"max_workers must be >= 1; got {max_workers!r}.")
            if kind == "thread" and mp_context is not None:
                raise ValueError("'mp_context' is only supported when kind='process'.")

        self._tracker = tracker
        self._max_workers = max_workers
        self._kind: ExecutorKind = kind
        self._executor = executor
        self._on_complete = on_complete
        self._raise_on_error = bool(raise_on_error)
        self._mp_context = mp_context

        self._entered = False
        self._closed = False
        self._order: list[str] = []
        self._pending: list[_QueuedFunctionStep] = []
        self._records: dict[str, StepRecord] = {}

    def __enter__(self) -> ParallelPool:
        if self._entered:
            raise TrackyouError("ParallelPool cannot be entered more than once.")
        self._tracker._ensure_open()
        self._entered = True
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any,
    ) -> None:
        if exc_val is not None:
            self._cancel_unstarted()
            self._closed = True
            return None
        if not self._closed:
            self.wait()
        return None

    def _cancel_unstarted(self) -> None:
        for task in self._pending:
            self._tracker._cancel_pending_step(task.step_id)
        self._pending.clear()

    def _ensure_submittable(self) -> None:
        if not self._entered:
            raise TrackyouError(
                "ParallelPool must be used as a context manager: "
                "'with tracker.parallel(...) as pool:'."
            )
        if self._closed:
            raise TrackyouError(
                "ParallelPool has already finished waiting; cannot submit more steps."
            )
        self._tracker._ensure_open()

    @property
    def records(self) -> dict[str, StepRecord]:
        """All finalized :class:`~trackyou.StepRecord` entries in submission order."""
        return {
            sid: self._records[sid] for sid in self._order if sid in self._records
        }

    @property
    def results(self) -> dict[str, Any]:
        """Mapping of ``step_id -> record.result`` for all finalized steps."""
        return {
            sid: self._records[sid].result
            for sid in self._order
            if sid in self._records
        }

    @property
    def failed(self) -> dict[str, StepRecord]:
        """Subset of :attr:`records` whose status is ``'failed'``."""
        return {
            sid: self._records[sid]
            for sid in self._order
            if sid in self._records and self._records[sid].status == "failed"
        }

    def submit(
        self,
        step_id: str,
        fn: Callable[..., Any],
        *,
        call_args: Sequence[Any] = (),
        call_kwargs: Mapping[str, Any] | None = None,
        params: Mapping[str, Any] | None = None,
        inputs: Mapping[str, Path | str | FileSpec] | None = None,
        outputs: Mapping[str, Path | str | FileSpec] | None = None,
        depends_on: Sequence[str] | None = None,
        version: str | None = None,
        code_check: CodeCheck | None = None,
        file_check: FileCheck | None = None,
        float_tol: FloatTolerance = None,
        clean_before_rerun: bool | None = None,
        require_outputs: bool = True,
        force: bool = False,
        reuse_if: ReuseVetoFn | None = None,
        match_override: MatchOverrideFn | None = None,
    ) -> ReuseDecision:
        """Check reuse for ``step_id`` and queue ``fn`` for parallel execution if needed.

        Returns the :class:`~trackyou.ReuseDecision` from :meth:`Tracker.check_step`.
        Reusable steps are recorded immediately via :meth:`Tracker.reuse_step`;
        non-reusable steps are executed when :meth:`wait` runs (or on ``with`` exit).
        """
        self._ensure_submittable()
        eff_file_check = (
            validate_file_check(file_check)
            if file_check is not None
            else self._tracker.file_check
        )
        eff_code_check = (
            validate_code_check(code_check)
            if code_check is not None
            else self._tracker.code_check
        )

        decision = self._tracker.check_step(
            step_id,
            fn=fn,
            params=params,
            inputs=inputs,
            outputs=outputs,
            depends_on=depends_on,
            version=version,
            code_check=eff_code_check,
            file_check=eff_file_check,
            float_tol=float_tol,
            require_outputs=require_outputs,
            force=force,
            reuse_if=reuse_if,
            match_override=match_override,
            reserve=True,
        )
        self._order.append(step_id)

        if decision.reusable:
            rec = self._tracker.reuse_step(decision)
            self._records[step_id] = rec
            if self._on_complete is not None:
                self._on_complete(rec)
            return decision

        if self._tracker.dry_run:
            rec = self._tracker.start_step(
                step_id, clean_before_rerun=clean_before_rerun
            )
            self._records[step_id] = rec
            if self._on_complete is not None:
                self._on_complete(rec)
            return decision

        self._pending.append(
            _QueuedFunctionStep(
                step_id=step_id,
                fn=fn,
                call_args=tuple(call_args),
                call_kwargs=dict(call_kwargs or {}),
                params=params,
                inputs=inputs,
                outputs=outputs,
                version=version,
                file_check=eff_file_check,
                code_check=eff_code_check,
                clean_before_rerun=clean_before_rerun,
                require_outputs=require_outputs,
                reason=decision.reason,
            )
        )
        return decision

    def wait(self) -> dict[str, StepRecord]:
        """Run all queued steps in parallel, record outcomes, and return :attr:`records`."""
        if self._closed:
            return self.records
        if not self._entered:
            raise TrackyouError(
                "ParallelPool must be used as a context manager: "
                "'with tracker.parallel(...) as pool:'."
            )
        self._closed = True

        tasks = list(self._pending)
        self._pending.clear()
        if not tasks:
            return self.records

        for task in tasks:
            self._tracker.start_step(
                task.step_id, clean_before_rerun=task.clean_before_rerun
            )

        with ExitStack() as stack:
            if self._executor is not None:
                exec_obj = self._executor
            elif self._kind == "thread":
                exec_obj = stack.enter_context(
                    ThreadPoolExecutor(max_workers=self._max_workers)
                )
            else:
                exec_obj = stack.enter_context(
                    ProcessPoolExecutor(
                        max_workers=self._max_workers,
                        mp_context=self._mp_context,
                    )
                )

            futures = {
                exec_obj.submit(
                    run_isolated_step,
                    task.step_id,
                    task.fn,
                    call_args=task.call_args,
                    call_kwargs=task.call_kwargs,
                    params=task.params,
                    inputs=task.inputs,
                    outputs=task.outputs,
                    base_dir=self._tracker.base_dir,
                    workspace=self._tracker.workspace,
                    version=task.version,
                    file_check=task.file_check,
                    code_check=task.code_check,
                    require_outputs=task.require_outputs,
                    reason=task.reason,
                ): task.step_id
                for task in tasks
            }

            for fut in as_completed(futures):
                step_id = futures[fut]
                try:
                    worker_rec = fut.result()
                except Exception as exc:
                    rec = self._tracker.record_step_failure(
                        step_id, f"{type(exc).__name__}: {exc}"
                    )
                else:
                    rec = self._tracker.record_step(worker_rec)
                self._records[step_id] = rec
                if self._on_complete is not None:
                    self._on_complete(rec)

        if self._raise_on_error and self.failed:
            summary = "; ".join(
                f"{sid}: {rec.error or 'failed'}" for sid, rec in self.failed.items()
            )
            raise TrackyouError(
                f"{len(self.failed)} parallel step(s) failed: {summary}"
            )

        return self.records
