"""Tests for ``Tracker.parallel()`` and ``ParallelPool`` fan-out execution."""

from __future__ import annotations

from concurrent.futures import Executor, Future, ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

import trackyou.parallel as parallel_mod
from trackyou import (
    FileSpec,
    ParallelPool,
    StepRecord,
    StepSpec,
    Tracker,
    TrackyouError,
)


def _chunk_worker(chunk_id: str, value: int, out_path: Path) -> dict[str, Any]:
    out_path.write_text(f"{chunk_id}:{value}\n", encoding="utf-8")
    return {"chunk_id": chunk_id, "value": value}


def _chunk_with_input(chunk_id: str, in_path: Path, out_path: Path) -> dict[str, Any]:
    text = in_path.read_text(encoding="utf-8").strip()
    out_path.write_text(f"{chunk_id}:{text}\n", encoding="utf-8")
    return {"chunk_id": chunk_id, "input_len": len(text)}


def _failing_chunk_worker(chunk_id: str, out_path: Path) -> dict[str, Any]:
    raise RuntimeError(f"boom on {chunk_id}")


class _CrashingExecutor(Executor):
    """Fake executor whose futures raise directly to simulate a crashed worker."""

    def submit(self, fn: Any, /, *args: Any, **kwargs: Any) -> Future[Any]:
        fut: Future[Any] = Future()
        fut.set_exception(RuntimeError("simulated BrokenProcessPool crash"))
        return fut


def test_parallel_process_pool_run_reuse_and_partial_rerun(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    manifest_path = tmp_path / "manifest.json"
    chunks = [("c000", 10), ("c001", 20), ("c002", 30)]

    # 1. First run executes all 3 chunks in parallel via ProcessPoolExecutor.
    seen_order: list[str] = []
    with Tracker(manifest_path, name="parallel_test", lock=True) as tracker:
        with tracker.parallel(
            max_workers=2,
            on_complete=lambda rec: seen_order.append(rec.step_id),
        ) as pool:
            assert isinstance(pool, ParallelPool)
            for cid, val in chunks:
                out_p = tmp_path / f"{cid}.dat"
                dec = pool.submit(
                    f"chunk:{cid}",
                    _chunk_worker,
                    call_args=(cid, val, out_p),
                    params={"cid": cid, "val": val},
                    outputs={"cube": out_p},
                    version="1",
                )
                assert not dec.reusable

        # pool.records and pool.results preserve submission order regardless of completion order.
        assert list(pool.records) == ["chunk:c000", "chunk:c001", "chunk:c002"]
        assert pool.results == {
            "chunk:c000": {"chunk_id": "c000", "value": 10},
            "chunk:c001": {"chunk_id": "c001", "value": 20},
            "chunk:c002": {"chunk_id": "c002", "value": 30},
        }
        assert pool.failed == {}
        assert sorted(seen_order) == ["chunk:c000", "chunk:c001", "chunk:c002"]
        m1 = tracker.finish()
        assert m1.status == "completed"

    # 2. Second run: 100% cache hit must NOT spawn ProcessPoolExecutor at all.
    def _forbid_process_pool(*args: Any, **kwargs: Any) -> Any:
        raise AssertionError("ProcessPoolExecutor should not be created when all steps reuse")

    monkeypatch.setattr(parallel_mod, "ProcessPoolExecutor", _forbid_process_pool)

    reused_callbacks: list[str] = []
    with Tracker(manifest_path, name="parallel_test", lock=True) as tracker:
        with tracker.parallel(
            max_workers=2,
            on_complete=lambda rec: reused_callbacks.append(rec.step_id),
        ) as pool:
            for cid, val in chunks:
                out_p = tmp_path / f"{cid}.dat"
                dec = pool.submit(
                    f"chunk:{cid}",
                    _chunk_worker,
                    call_args=(cid, val, out_p),
                    params={"cid": cid, "val": val},
                    outputs={"cube": out_p},
                    version="1",
                )
                assert dec.reusable

        assert all(rec.status == "reused" for rec in pool.records.values())
        assert reused_callbacks == ["chunk:c000", "chunk:c001", "chunk:c002"]
        m2 = tracker.finish()
        assert m2.status == "reused"

    # 3. Third run: change only c001; only c001 reruns.
    monkeypatch.undo()
    updated_chunks = [("c000", 10), ("c001", 99), ("c002", 30)]
    with Tracker(manifest_path, name="parallel_test", lock=True) as tracker:
        with tracker.parallel(max_workers=2) as pool:
            for cid, val in updated_chunks:
                out_p = tmp_path / f"{cid}.dat"
                pool.submit(
                    f"chunk:{cid}",
                    _chunk_worker,
                    call_args=(cid, val, out_p),
                    params={"cid": cid, "val": val},
                    outputs={"cube": out_p},
                    version="1",
                    clean_before_rerun=True,
                )

        assert pool.records["chunk:c000"].status == "reused"
        assert pool.records["chunk:c001"].status == "completed"
        assert pool.records["chunk:c002"].status == "reused"
        assert pool.results["chunk:c001"] == {"chunk_id": "c001", "value": 99}
        assert (tmp_path / "c001.dat").read_text(encoding="utf-8") == "c001:99\n"
        assert tracker.finish().status == "completed"


def test_parallel_thread_kind_custom_executor_and_tracker_defaults(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    shared_in = tmp_path / "shared.txt"
    shared_in.write_text("hello", encoding="utf-8")

    # Tracker uses non-default code_check="off" and file_check="sha256":
    # ParallelPool must forward both to run_isolated_step so record_step matches.
    with Tracker(
        manifest_path,
        name="thread_test",
        code_check="off",
        file_check="sha256",
        lock=True,
    ) as tracker:
        with tracker.parallel(max_workers=2, kind="thread") as pool:
            for cid in ("a", "b"):
                out_p = tmp_path / f"{cid}.out"
                pool.submit(
                    f"step:{cid}",
                    _chunk_with_input,
                    call_args=(cid, shared_in, out_p),
                    params={"cid": cid},
                    inputs={"shared": shared_in},
                    outputs={"out": out_p},
                )
        assert all(rec.status == "completed" for rec in pool.records.values())
        assert all(rec.code_hash is None for rec in pool.records.values())
        assert all(
            rec.inputs["shared"].check == "sha256" for rec in pool.records.values()
        )
        assert tracker.finish().status == "completed"

    # Custom executor is NOT shut down by ParallelPool.
    with ThreadPoolExecutor(max_workers=2) as custom_exec:
        with Tracker(manifest_path, name="thread_test", code_check="off", file_check="sha256") as t:
            with t.parallel(executor=custom_exec) as pool:
                out_c = tmp_path / "c.out"
                pool.submit(
                    "step:c",
                    _chunk_with_input,
                    call_args=("c", shared_in, out_c),
                    params={"cid": "c"},
                    inputs={"shared": shared_in},
                    outputs={"out": out_c},
                )
            assert pool.records["step:c"].status == "completed"
        # Executor is still usable after exiting tracker.parallel(...)
        assert custom_exec.submit(lambda: 42).result() == 42


def test_parallel_depends_on_match_override_and_dry_run(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    sc = tmp_path / "sc.fits"
    sc.write_bytes(b"year-1")
    out0 = tmp_path / "c0.dat"
    out1 = tmp_path / "c1.dat"

    def forward_extend(prev: StepRecord, cur: StepSpec) -> tuple[bool, str] | None:
        if prev.params == cur.params and prev.params.get("is_full_window"):
            return True, "forward_extend full-window chunk"
        return None

    with Tracker(manifest_path, name="override_test") as tracker:
        prep = tracker.run(
            "prep",
            lambda: {"ready": True},
            params={"v": 1},
        )
        assert prep.status == "completed"
        with tracker.parallel(max_workers=2, kind="thread") as pool:
            pool.submit(
                "chunk:0",
                _chunk_worker,
                call_args=("0", 1, out0),
                params={"is_full_window": True},
                inputs={"sc": FileSpec(sc, check="size_mtime")},
                outputs={"cube": out0},
                depends_on=["prep"],
                version="1",
            )
            pool.submit(
                "chunk:1",
                _chunk_worker,
                call_args=("1", 2, out1),
                params={"is_full_window": False},
                inputs={"sc": FileSpec(sc, check="size_mtime")},
                outputs={"cube": out1},
                depends_on=["prep"],
                version="1",
            )
        assert pool.records["chunk:0"].depends_on == ["prep"]
        assert tracker.finish().status == "completed"

    # Spacecraft grows: chunk:0 reuses via match_override, chunk:1 would rerun in dry_run.
    sc.write_bytes(b"year-1-and-year-2")
    with Tracker(manifest_path, name="override_test", dry_run=True) as tracker:
        tracker.run("prep", lambda: {"ready": True}, params={"v": 1})
        with tracker.parallel(max_workers=2) as pool:
            d0 = pool.submit(
                "chunk:0",
                _chunk_worker,
                call_args=("0", 1, out0),
                params={"is_full_window": True},
                inputs={"sc": FileSpec(sc, check="size_mtime")},
                outputs={"cube": out0},
                depends_on=["prep"],
                version="1",
                match_override=forward_extend,
            )
            d1 = pool.submit(
                "chunk:1",
                _chunk_worker,
                call_args=("1", 2, out1),
                params={"is_full_window": False},
                inputs={"sc": FileSpec(sc, check="size_mtime")},
                outputs={"cube": out1},
                depends_on=["prep"],
                version="1",
                match_override=forward_extend,
            )
        assert d0.reusable
        assert not d1.reusable
        assert pool.records["chunk:0"].status == "reused"
        assert pool.records["chunk:1"].status == "dry_run"
        assert tracker.finish().status == "dry_run"


def test_parallel_worker_failures_raise_on_error_and_executor_crash(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    ok_out = tmp_path / "ok.dat"
    bad_out = tmp_path / "bad.dat"

    # 1. raise_on_error=False records both good and failed steps cleanly.
    with Tracker(manifest_path, name="fail_test") as tracker:
        with tracker.parallel(max_workers=2, kind="thread", raise_on_error=False) as pool:
            pool.submit(
                "chunk:ok",
                _chunk_worker,
                call_args=("ok", 7, ok_out),
                params={"cid": "ok"},
                outputs={"cube": ok_out},
            )
            pool.submit(
                "chunk:bad",
                _failing_chunk_worker,
                call_args=("bad", bad_out),
                params={"cid": "bad"},
                outputs={"cube": bad_out},
            )
        assert pool.records["chunk:ok"].status == "completed"
        assert pool.records["chunk:bad"].status == "failed"
        assert list(pool.failed) == ["chunk:bad"]
        assert tracker.finish().status == "failed"

    # 2. raise_on_error=True still records all outcomes, then raises TrackyouError.
    with pytest.raises(TrackyouError, match="1 parallel step\\(s\\) failed"):
        with Tracker(manifest_path, name="fail_test") as tracker:
            with tracker.parallel(max_workers=2, kind="thread", raise_on_error=True) as pool:
                pool.submit(
                    "chunk:ok",
                    _chunk_worker,
                    call_args=("ok", 7, ok_out),
                    params={"cid": "ok"},
                    outputs={"cube": ok_out},
                )
                pool.submit(
                    "chunk:bad",
                    _failing_chunk_worker,
                    call_args=("bad", bad_out),
                    params={"cid": "bad"},
                    outputs={"cube": bad_out},
                )

    # 3. Hard executor exception falls back to tracker.record_step_failure.
    crash_manifest = tmp_path / "crash_manifest.json"
    with Tracker(crash_manifest, name="crash_test") as tracker:
        with tracker.parallel(executor=_CrashingExecutor()) as pool:
            pool.submit(
                "chunk:crash",
                _chunk_worker,
                call_args=("crash", 1, tmp_path / "crash.dat"),
                params={"cid": "crash"},
                outputs={"cube": tmp_path / "crash.dat"},
            )
        assert pool.records["chunk:crash"].status == "failed"
        assert "BrokenProcessPool" in (pool.records["chunk:crash"].error or "")
        assert tracker.finish().status == "failed"


def test_parallel_exception_during_submit_cancels_unstarted_reservations(
    tmp_path: Path,
) -> None:
    manifest_path = tmp_path / "manifest.json"
    out_a = tmp_path / "a.dat"

    with Tracker(manifest_path, name="cancel_test") as tracker:
        with pytest.raises(RuntimeError, match="abort before wait"):
            with tracker.parallel(max_workers=2, kind="thread") as pool:
                pool.submit(
                    "chunk:a",
                    _chunk_worker,
                    call_args=("a", 1, out_a),
                    params={"cid": "a"},
                    outputs={"cube": out_a},
                )
                raise RuntimeError("abort before wait")

        # Worker never ran, and reservation was cleanly released so step_id + output can be reused!
        assert not out_a.exists()
        rec = tracker.run(
            "chunk:a",
            _chunk_worker,
            call_args=("a", 1, out_a),
            params={"cid": "a"},
            outputs={"cube": out_a},
        )
        assert rec.status == "completed"
        assert tracker.finish().status == "completed"


def test_parallel_validation_errors(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    with Tracker(manifest_path, name="val_test") as tracker:
        with pytest.raises(ValueError, match="Invalid parallel kind"):
            tracker.parallel(kind="invalid")  # type: ignore[arg-type]
        with pytest.raises(ValueError, match="max_workers must be >= 1"):
            tracker.parallel(max_workers=0)
        with pytest.raises(ValueError, match="mp_context"):
            tracker.parallel(kind="thread", mp_context="spawn")
        with ThreadPoolExecutor(max_workers=1) as ex:
            with pytest.raises(ValueError, match="custom 'executor'"):
                tracker.parallel(max_workers=2, executor=ex)

        # Submitting outside 'with' or after wait() raises TrackyouError.
        raw_pool = tracker.parallel(max_workers=1, kind="thread")
        with pytest.raises(TrackyouError, match="context manager"):
            raw_pool.submit("s1", lambda: {"x": 1}, params={"x": 1})

        with raw_pool as p:
            p.wait()
            with pytest.raises(TrackyouError, match="already finished waiting"):
                p.submit("s1", lambda: {"x": 1}, params={"x": 1})

        with pytest.raises(TrackyouError, match="more than once"):
            with raw_pool:
                pass
