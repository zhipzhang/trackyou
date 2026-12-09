"""Regression tests covering all P0, P1, and P2 code review findings."""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest

from trackyou import (
    CommandExecutionError,
    FileCheck,
    FileRecord,
    InputMutationError,
    Manifest,
    ManifestCorruptError,
    ManifestNotReadyError,
    Tracker,
    TrackyouError,
    atomic_write_json,
    read_json,
    run_isolated_step,
    sanitize_params,
)


def _worker_ok(out: Path) -> dict[str, int]:
    out.write_text("ok\n", encoding="utf-8")
    return {"ok": 1}


def _worker_alt(out: Path) -> dict[str, int]:
    out.write_text("alt\n", encoding="utf-8")
    return {"ok": 2}


# --- P0-1: clean_before_rerun ownership protection ---


def test_clean_before_rerun_protects_other_step_inputs_and_first_run_files(
    tmp_path: Path,
) -> None:
    shared_in = tmp_path / "shared_in.dat"
    shared_in.write_text("do-not-delete", encoding="utf-8")
    preexisting = tmp_path / "preexisting.dat"
    preexisting.write_text("user-owned", encoding="utf-8")
    b_out = tmp_path / "b_out.dat"
    manifest_path = tmp_path / "manifest.json"

    # First run: step_b uses shared_in as input; step_a has NEVER run before so
    # clean_before_rerun must NOT delete preexisting user files on initial run.
    with Tracker(manifest_path, name="own", clean_before_rerun=True) as t:
        with t.step("step_b", inputs={"x": shared_in}, outputs={"o": b_out}):
            b_out.write_text("b", encoding="utf-8")
        with t.step("step_a", params={"v": 1}, outputs={"o": preexisting}) as sa:
            assert sa.should_run
            assert preexisting.exists()
            preexisting.write_text("a-v1", encoding="utf-8")

    # Rerun step_a declaring shared_in (which is step_b's INPUT) as an output:
    # clean_before_rerun must NEVER delete step_b's input!
    with Tracker(manifest_path, name="own", clean_before_rerun=True) as t:
        with t.step("step_a", params={"v": 2}, outputs={"o": shared_in}) as sa:
            assert sa.should_run
            assert shared_in.exists()
            assert shared_in.read_text(encoding="utf-8") == "do-not-delete"
            # step_a's own previous output (preexisting) WAS safely cleaned.
            assert not preexisting.exists()


# --- P0-2: Same-size mid-execution input mutation across all 4 policies ---


@pytest.mark.parametrize("policy", ["hybrid", "sha256", "size_mtime", "nonempty"])
def test_same_size_input_mutation_caught_for_all_policies(
    tmp_path: Path, policy: FileCheck
) -> None:
    inp = tmp_path / "in.dat"
    inp.write_bytes(b"AAAA")
    out = tmp_path / "out.dat"
    manifest_path = tmp_path / "manifest.json"

    with pytest.raises(InputMutationError):
        with Tracker(manifest_path, name="mut_all", file_check=policy) as t:
            with t.step("s1", inputs={"in": inp}, outputs={"out": out}):
                out.write_bytes(b"done")
                st = inp.stat()
                inp.write_bytes(b"BBBB")  # exact same byte length!
                # Bump mtime explicitly to avoid filesystem coarse-tick ties.
                os.utime(inp, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))


def test_sha256_input_mutation_caught_even_if_mtime_restored(tmp_path: Path) -> None:
    inp = tmp_path / "in.dat"
    inp.write_bytes(b"AAAA")
    out = tmp_path / "out.dat"
    manifest_path = tmp_path / "manifest.json"

    with pytest.raises(InputMutationError, match="sha256 changed"):
        with Tracker(manifest_path, name="mut_sha", file_check="sha256") as t:
            with t.step("s1", inputs={"in": inp}, outputs={"out": out}):
                out.write_bytes(b"done")
                st = inp.stat()
                inp.write_bytes(b"BBBB")
                # Restore exact original mtime_ns!
                os.utime(inp, ns=(st.st_atime_ns, st.st_mtime_ns))


# --- P0-3: Parallel fan-out start_step writes running checkpoint before worker ---


@pytest.mark.parametrize("policy", ["hybrid", "sha256", "size_mtime", "nonempty"])
def test_parallel_start_step_crash_never_reuses_partial_output(
    tmp_path: Path, policy: FileCheck
) -> None:
    manifest_path = tmp_path / "manifest.json"
    out = tmp_path / "chunk.dat"

    # Initial completed run.
    with Tracker(manifest_path, name="par", file_check=policy) as t:
        dec = t.check_step("c0", fn=_worker_ok, params={"k": 1}, outputs={"o": out})
        assert not dec.reusable
        t.start_step("c0")
        rec = run_isolated_step(
            "c0",
            _worker_ok,
            call_args=(out,),
            params={"k": 1},
            outputs={"o": out},
            base_dir=t.base_dir,
            file_check=policy,
        )
        t.record_step(rec)

    # Second run forced: start_step writes 'running' BEFORE worker touches disk.
    with pytest.raises(RuntimeError, match="coordinator crashed"):
        with Tracker(manifest_path, name="par", file_check=policy, force=True) as t:
            dec = t.check_step("c0", fn=_worker_ok, params={"k": 1}, outputs={"o": out})
            assert not dec.reusable
            t.start_step("c0")
            # Disk manifest immediately shows 'running'!
            assert read_json(manifest_path)["steps"]["c0"]["status"] == "running"
            # Worker writes half-baked non-empty output, then coordinator dies.
            out.write_bytes(b"partial-junk")
            raise RuntimeError("coordinator crashed")

    # Next run MUST NOT reuse c0 even under nonempty policy!
    with Tracker(manifest_path, name="par", file_check=policy) as t:
        dec2 = t.check_step(
            "c0", fn=_worker_ok, params={"k": 1}, outputs={"o": out}, reserve=False
        )
        assert not dec2.reusable


# --- P0-4: Retained failed/running steps cannot be masked as completed ---


def test_retained_failed_step_prevents_completed_manifest(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    out_b = tmp_path / "b.dat"

    # Step A fails and is persisted.
    with pytest.raises(RuntimeError):
        with Tracker(manifest_path, name="retain") as t:
            with t.step("step_a", params={"a": 1}):
                raise RuntimeError("a broke")

    # Next run executes only step_b (leaving step_a failed & unpruned) -> manifest MUST be failed!
    with Tracker(manifest_path, name="retain") as t:
        with t.step("step_b", params={"b": 1}, outputs={"o": out_b}):
            out_b.write_text("ok", encoding="utf-8")
        m = t.finish(prune_unseen_steps=False)
        assert m.status == "failed"
        assert not m.is_ready

    with pytest.raises(ManifestNotReadyError):
        Manifest.load(manifest_path, require_ready=True)

    # Zero-step run also cannot mask retained failed step_a as completed!
    with Tracker(manifest_path, name="retain") as t:
        m_zero = t.finish(prune_unseen_steps=False)
        assert m_zero.status == "failed"

    # Only when pruning unseen failed step_a (or rerunning it cleanly) can it become completed.
    with Tracker(manifest_path, name="retain") as t:
        with t.step("step_b", params={"b": 1}, outputs={"o": out_b}) as sb:
            assert sb.reused
        m_pruned = t.finish(prune_unseen_steps=True)
        assert m_pruned.status == "reused"
        assert m_pruned.is_ready


# --- P1-1: Early conflict reservation for duplicate step_ids and output paths ---


def test_early_conflict_reservation_in_check_step_and_dynamic_outputs(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    o1 = tmp_path / "o1.dat"
    o2 = tmp_path / "o2.dat"

    with Tracker(manifest_path, name="conflicts") as t:
        t.check_step("c0", fn=_worker_ok, outputs={"o": o1})
        # Duplicate pending step_id rejected immediately.
        with pytest.raises(ValueError, match="pending check_step"):
            t.check_step("c0", fn=_worker_ok, outputs={"o": o2})
        # Conflicting output path across two pending steps rejected immediately.
        with pytest.raises(ValueError, match="declared by both step"):
            t.check_step("c1", fn=_worker_ok, outputs={"o": o1})

    # Dynamic set_outputs / temp_path conflict rejected BEFORE promoting temp file!
    manifest_path2 = tmp_path / "manifest2.json"
    o1.write_text("from-s1", encoding="utf-8")
    with Tracker(manifest_path2, name="conflicts2") as t:
        with t.step("s1", outputs={"o": o1}):
            o1.write_text("from-s1", encoding="utf-8")
        with pytest.raises(ValueError, match="declared by both step"):
            with t.step("s2") as s2:
                s2.set_outputs({"o": o1})
        with pytest.raises(ValueError, match="declared by both step"):
            with t.step("s3") as s3:
                s3.temp_path(o1)
    assert o1.read_text(encoding="utf-8") == "from-s1"


# --- P1-2: Uncaught exception after finish() and post-finish mutation guard ---


def test_exception_after_finish_marks_failed_and_blocks_post_finish_steps(
    tmp_path: Path,
) -> None:
    manifest_path = tmp_path / "manifest.json"
    out = tmp_path / "out.dat"

    with pytest.raises(RuntimeError, match="post-finish crash"):
        with Tracker(manifest_path, name="post_finish") as t:
            with t.step("s1", outputs={"o": out}):
                out.write_text("ok", encoding="utf-8")
            m = t.finish()
            assert m.status == "completed"
            # Adding a step after finish() must raise TrackyouError.
            with pytest.raises(TrackyouError, match="already finalized"):
                t.step("s2")
            raise RuntimeError("post-finish crash")

    loaded = Manifest.load(manifest_path)
    assert loaded.status == "failed"
    assert "post-finish crash" in (loaded.error or "")


# --- P1-3: size_mtime -> hybrid upgrade fails closed ---


def test_size_mtime_to_hybrid_upgrade_fails_closed(tmp_path: Path) -> None:
    f = tmp_path / "big.fits"
    f.write_bytes(b"payload")
    rec = FileRecord.capture(f, check="size_mtime")
    assert rec.sha256 is None

    ok, why = rec.matches_disk(check="hybrid")
    assert not ok
    assert "lacks sha256" in why


# --- P1-4: temp_path forbidden in dry_run and reused steps ---


def test_temp_path_forbidden_in_dry_run_and_reused(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    out = tmp_path / "sub" / "out.dat"

    with Tracker(manifest_path, name="tp", dry_run=True) as t:
        with t.step("s1", outputs={"o": out}) as s:
            with pytest.raises(TrackyouError, match="should_run is False"):
                s.temp_path(out)
    assert not out.parent.exists()

    with Tracker(manifest_path, name="tp") as t:
        with t.step("s1", outputs={"o": out}):
            out.parent.mkdir(parents=True, exist_ok=True)
            out.write_text("ok", encoding="utf-8")

    with Tracker(manifest_path, name="tp") as t:
        with t.step("s1", outputs={"o": out}) as s:
            assert s.reused
            with pytest.raises(TrackyouError, match="should_run is False"):
                s.temp_path(out)


# --- P1-5: record_step strict validation keeps pending spec on error ---


def test_record_step_validates_callable_and_keeps_pending_on_error(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    out = tmp_path / "w.dat"

    with Tracker(manifest_path, name="strict_worker") as t:
        dec = t.check_step("w0", fn=_worker_ok, params={"k": 1}, outputs={"o": out})
        assert not dec.reusable
        t.start_step("w0")

        wrong = run_isolated_step(
            "w0",
            _worker_alt,
            call_args=(out,),
            params={"k": 1},
            outputs={"o": out},
            base_dir=t.base_dir,
        )
        with pytest.raises(ValueError, match="callable mismatch"):
            t.record_step(wrong)

        # Pending reservation was NOT lost; correct worker record succeeds!
        right = run_isolated_step(
            "w0",
            _worker_ok,
            call_args=(out,),
            params={"k": 1},
            outputs={"o": out},
            base_dir=t.base_dir,
        )
        t.record_step(right)
        assert t.finish().status == "completed"


# --- P1-6: SkyCoord preserves coordinate frame ---


def test_skycoord_preserves_frame(tmp_path: Path) -> None:
    class Frame:
        def __init__(self, name: str) -> None:
            self.name = name

    class Angle:
        def __init__(self, deg: float) -> None:
            self.deg = deg

    class Coord:
        def __init__(self, ra: float, dec: float, frame: str) -> None:
            self.ra = Angle(ra)
            self.dec = Angle(dec)
            self.frame = Frame(frame)

    p_icrs = sanitize_params({"pos": Coord(180.0, 10.0, "icrs")}, tmp_path)
    p_fk5 = sanitize_params({"pos": Coord(180.0, 10.0, "fk5")}, tmp_path)
    assert p_icrs["pos"]["frame"] == "icrs"
    assert p_fk5["pos"]["frame"] == "fk5"
    assert p_icrs != p_fk5


# --- P2-3, P2-4, P2-5: Subprocess timeout/OSError, key collisions, corrupt manifest ---


def test_run_command_timeout_and_missing_binary(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    with pytest.raises(CommandExecutionError, match="timed out"):
        with Tracker(manifest_path, name="subproc") as t:
            t.run_command(
                "slow",
                argv=[sys.executable, "-c", "import time; time.sleep(5)"],
                timeout=0.1,
                log_file=tmp_path / "slow.log",
                require_outputs=False,
            )

    with pytest.raises(CommandExecutionError, match="Failed to execute"):
        with Tracker(manifest_path, name="subproc", force=True) as t:
            t.run_command(
                "missing",
                argv=["definitely_nonexistent_binary_xyz_12345"],
                log_file=tmp_path / "missing.log",
                require_outputs=False,
            )


def test_file_spec_key_collision_and_corrupt_manifest_validation(tmp_path: Path) -> None:
    f1 = tmp_path / "a.dat"
    f2 = tmp_path / "b.dat"
    f1.write_text("1", encoding="utf-8")
    f2.write_text("2", encoding="utf-8")
    manifest_path = tmp_path / "manifest.json"

    with Tracker(manifest_path, name="keys") as t:
        with pytest.raises(ValueError, match="File key collision"):
            t.step("s1", inputs={1: f1, "1": f2})  # type: ignore[dict-item]

    # Step dict key != inner step_id -> ManifestCorruptError
    atomic_write_json(
        manifest_path,
        {
            "schema_version": 1,
            "name": "keys",
            "status": "completed",
            "steps": {
                "wrong_key": {"step_id": "real_id", "kind": "custom", "status": "completed"}
            },
        },
    )
    with pytest.raises(ManifestCorruptError, match="does not match record step_id"):
        Manifest.load(manifest_path)

    # Non-object metadata -> ManifestCorruptError
    atomic_write_json(
        manifest_path,
        {
            "schema_version": 1,
            "name": "keys",
            "status": "completed",
            "metadata": ["not", "an", "object"],
            "steps": {},
        },
    )
    with pytest.raises(ManifestCorruptError, match="must be JSON objects"):
        Manifest.load(manifest_path)
