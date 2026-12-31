"""Tests for Tracker.step, Tracker.run_command, crash safety, clean_before_rerun, and locks."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from trackyou import (
    CommandExecutionError,
    FileSpec,
    InputMutationError,
    Manifest,
    ManifestCorruptError,
    ManifestMismatchError,
    SchemaVersionError,
    Tracker,
    TrackyouError,
    atomic_write_json,
    read_json,
)


def test_step_lifecycle_reuse_and_preserves_elapsed(tmp_path: Path) -> None:
    raw = tmp_path / "raw.dat"
    raw.write_text("input-v1\n", encoding="utf-8")
    out = tmp_path / "out.dat"
    manifest_path = tmp_path / "manifest.json"

    with Tracker(manifest_path, name="stage1", metadata={"target": "J1234"}) as tracker:
        with tracker.step(
            "compute",
            params={"elow": 2500, "ehigh": 12000},
            inputs={"raw": raw},
            outputs={"out": out},
            version="1",
        ) as step:
            assert step.should_run
            # Verify crash-safe 'running' checkpoint was persisted BEFORE execution completed.
            live = read_json(manifest_path)
            assert live["status"] == "running"
            assert live["steps"]["compute"]["status"] == "running"

            out.write_text("result-v1\n", encoding="utf-8")
            step.set_result({"n_events": 42})

        assert step.record is not None
        first_elapsed = step.record.elapsed_seconds
        assert first_elapsed is not None
        m1 = tracker.finish(products={"main": out}, summary={"ok": True})
        assert m1.status == "completed"

    # Second run with identical spec -> reused, preserving original elapsed_seconds.
    with Tracker(manifest_path, name="stage1", metadata={"target": "J1234"}) as tracker:
        with tracker.step(
            "compute",
            params={"elow": 2500, "ehigh": 12000},
            inputs={"raw": raw},
            outputs={"out": out},
            version="1",
        ) as step:
            assert step.reused
            assert not step.should_run
            assert step.outputs["out"].path == out
            assert step.result == {"n_events": 42}
            assert step.record is not None
            assert step.record.elapsed_seconds == first_elapsed

        m2 = tracker.finish(products={"main": out}, summary={"ok": True})
        assert m2.status == "reused"

    # Third run with param change -> reruns with explainable reason.
    with Tracker(manifest_path, name="stage1") as tracker:
        with tracker.step(
            "compute",
            params={"elow": 3000, "ehigh": 12000},
            inputs={"raw": raw},
            outputs={"out": out},
            version="1",
        ) as step:
            assert step.should_run
            assert "elow" in step.reason
            out.write_text("result-v2\n", encoding="utf-8")
            step.set_result({"n_events": 55})
        m3 = tracker.finish()
        assert m3.status == "completed"


def test_crashed_running_checkpoint_is_never_reused(tmp_path: Path) -> None:
    out = tmp_path / "out.dat"
    out.write_text("truncated-half-file", encoding="utf-8")
    manifest_path = tmp_path / "manifest.json"
    atomic_write_json(
        manifest_path,
        {
            "schema_version": 1,
            "name": "sim",
            "status": "running",
            "updated_at": "2026-01-01T00:00:00Z",
            "steps": {
                "s1": {
                    "step_id": "s1",
                    "kind": "custom",
                    "status": "running",
                    "params": {"k": 1},
                }
            },
        },
    )

    with Tracker(manifest_path, name="sim") as tracker:
        with tracker.step("s1", params={"k": 1}, outputs={"out": out}) as step:
            assert step.should_run
            assert "running" in step.reason
            out.write_text("clean-full-file", encoding="utf-8")


def test_clean_before_rerun_only_removes_owned_step_outputs(tmp_path: Path) -> None:
    inp = tmp_path / "input.dat"
    inp.write_text("keep-me\n", encoding="utf-8")
    other_out = tmp_path / "other.dat"
    other_out.write_text("other-step\n", encoding="utf-8")
    stale_a = tmp_path / "a.dat"
    stale_b = tmp_path / "b.dat"
    untracked = tmp_path / "notes.txt"
    untracked.write_text("user-notes\n", encoding="utf-8")
    manifest_path = tmp_path / "manifest.json"

    with Tracker(manifest_path, name="clean_test") as tracker:
        with tracker.step("other", outputs={"o": other_out}) as s:
            assert s.should_run
        with tracker.step(
            "main", params={"v": 1}, inputs={"inp": inp}, outputs={"a": stale_a, "b": stale_b}
        ) as s:
            stale_a.write_text("old-a", encoding="utf-8")
            stale_b.write_text("old-b", encoding="utf-8")

    # Rerun 'main' with new param and clean_before_rerun=True; now only outputs 'a'.
    with Tracker(manifest_path, name="clean_test", clean_before_rerun=True) as tracker:
        with tracker.step("other", outputs={"o": other_out}) as s:
            assert s.reused
        with tracker.step(
            "main", params={"v": 2}, inputs={"inp": inp}, outputs={"a": stale_a}
        ) as s:
            assert s.should_run
            # Old outputs a & b cleaned; input, other_out, and untracked stay untouched.
            assert not stale_a.exists()
            assert not stale_b.exists()
            assert inp.exists()
            assert other_out.exists()
            assert untracked.exists()
            stale_a.write_text("new-a", encoding="utf-8")


def test_step_temp_path_atomic_promote_and_failure_cleanup(tmp_path: Path) -> None:
    out = tmp_path / "final.fits"
    out.write_text("old-good-data", encoding="utf-8")
    manifest_path = tmp_path / "manifest.json"

    # Failed run leaves original file intact and deletes staged temp file.
    with pytest.raises(RuntimeError, match="boom"):
        with Tracker(manifest_path, name="atomic_test") as tracker:
            with tracker.step("s1", params={"v": 1}, outputs={"out": out}) as step:
                tmp = step.temp_path(out)
                assert not tmp.exists()
                tmp.write_text("partial-bad-data", encoding="utf-8")
                raise RuntimeError("boom")
    assert out.read_text(encoding="utf-8") == "old-good-data"
    assert not list(tmp_path.glob(".*.tmp"))

    # Successful run atomically promotes staged temp file.
    with Tracker(manifest_path, name="atomic_test") as tracker:
        with tracker.step("s1", params={"v": 1}, outputs={"out": out}) as step:
            tmp = step.temp_path(out)
            tmp.write_text("new-good-data", encoding="utf-8")
    assert out.read_text(encoding="utf-8") == "new-good-data"
    assert not list(tmp_path.glob(".*.tmp"))


def test_input_mutation_during_step_fails(tmp_path: Path) -> None:
    inp = tmp_path / "in.dat"
    inp.write_text("initial", encoding="utf-8")
    out = tmp_path / "out.dat"
    manifest_path = tmp_path / "manifest.json"

    with pytest.raises(InputMutationError):
        with Tracker(manifest_path, name="mut") as tracker:
            with tracker.step("s1", inputs={"inp": inp}, outputs={"out": out}):
                out.write_text("done", encoding="utf-8")
                # Mutate input mid-step!
                inp.write_text("tampered-mid-run", encoding="utf-8")

    loaded = Manifest.load(manifest_path)
    assert loaded.status == "failed"
    assert loaded.steps["s1"].status == "failed"


def test_input_output_overlap_and_duplicate_step_rejected(tmp_path: Path) -> None:
    f = tmp_path / "same.dat"
    f.write_text("abc", encoding="utf-8")
    manifest_path = tmp_path / "manifest.json"

    with Tracker(manifest_path, name="checks") as tracker:
        with pytest.raises(ValueError, match="same path as both input"):
            tracker.step("bad", inputs={"a": f}, outputs={"b": f})

        out1 = tmp_path / "o1.dat"
        with tracker.step("s1", outputs={"o": out1}):
            out1.write_text("1", encoding="utf-8")

        with pytest.raises(ValueError, match="already recorded"):
            tracker.step("s1", outputs={"o": out1})

        with pytest.raises(ValueError, match="declared by both step"):
            tracker.step("s2", outputs={"o": out1})


def test_run_command_success_reuse_program_identity_and_failure(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    inp = tmp_path / "in.txt"
    inp.write_text("hello", encoding="utf-8")
    out = tmp_path / "out.txt"
    log = tmp_path / "logs" / "copy.log"

    code = (
        "import pathlib, sys; "
        "pathlib.Path(sys.argv[2]).write_text(pathlib.Path(sys.argv[1]).read_text().upper()); "
        "print('copied ok')"
    )
    argv = [sys.executable, "-c", code, str(inp), str(out)]

    with Tracker(manifest_path, name="cmd_test") as tracker:
        r1 = tracker.run_command(
            "upper",
            argv=argv,
            params={"mode": "upper"},
            inputs={"src": inp},
            outputs={"dst": out},
            cwd=tmp_path,
            log_file=log,
        )
        assert r1.status == "completed"
        assert r1.program == sys.executable
        assert r1.commands and r1.commands[0].returncode == 0
        assert "copied ok" in log.read_text(encoding="utf-8")
        assert out.read_text(encoding="utf-8") == "HELLO"

    # Reused on identical call.
    with Tracker(manifest_path, name="cmd_test") as tracker:
        r2 = tracker.run_command(
            "upper",
            argv=argv,
            params={"mode": "upper"},
            inputs={"src": inp},
            outputs={"dst": out},
            cwd=tmp_path,
            log_file=log,
        )
        assert r2.status == "reused"

    # Changing program identity with identical params must NOT reuse!
    with Tracker(manifest_path, name="cmd_test") as tracker:
        dec = tracker.check_step(
            "upper",
            kind="command",
            program="other_binary",
            params={"mode": "upper"},
            inputs={"src": inp},
            outputs={"dst": out},
        )
        assert not dec.reusable
        assert "program changed" in dec.reason

    # Non-zero exit raises CommandExecutionError with .record populated and manifest marked failed.
    with pytest.raises(CommandExecutionError) as exc_info:
        with Tracker(manifest_path, name="cmd_test") as tracker:
            tracker.run_command(
                "fail_cmd",
                argv=[sys.executable, "-c", "import sys; print('err detail'); sys.exit(3)"],
                cwd=tmp_path,
                log_file=tmp_path / "logs" / "fail.log",
                require_outputs=False,
            )
    assert exc_info.value.record is not None
    assert exc_info.value.record.status == "failed"
    assert exc_info.value.record.commands[0].returncode == 3
    assert Manifest.load(manifest_path).status == "failed"


def test_dry_run_zero_side_effects_and_should_run_always_false(tmp_path: Path) -> None:
    manifest_path = tmp_path / "nested" / "manifest.json"
    missing_input = tmp_path / "not_created_yet.fits"
    out = tmp_path / "nested" / "out.fits"
    executed = False

    with Tracker(manifest_path, name="dry", lock=True, dry_run=True) as tracker:
        with tracker.step(
            "s1",
            params={"a": 1},
            inputs={"upstream": FileSpec(missing_input)},
            outputs={"out": out},
        ) as step:
            assert not step.should_run
            assert step.would_run
            assert step.dry_run
            if step.should_run:
                executed = True
        m = tracker.finish()
        assert m.status == "dry_run"

    assert not executed
    assert not manifest_path.exists()
    assert not manifest_path.parent.exists()


def test_lock_requires_context_manager_and_manifest_error_modes(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    t = Tracker(manifest_path, name="locked", lock=True)
    with pytest.raises(TrackyouError, match="context manager"):
        t.step("s1")

    # Wrong schema_version -> SchemaVersionError
    atomic_write_json(manifest_path, {"schema_version": 99, "name": "locked", "steps": {}})
    with pytest.raises(SchemaVersionError):
        Tracker(manifest_path, name="locked")

    # Wrong stage name -> ManifestMismatchError
    atomic_write_json(
        manifest_path,
        {"schema_version": 1, "name": "other_stage", "status": "completed", "steps": {}},
    )
    with pytest.raises(ManifestMismatchError):
        Tracker(manifest_path, name="locked")

    # Corrupt JSON -> ManifestCorruptError unless force=True
    manifest_path.write_text("{corrupt json", encoding="utf-8")
    with pytest.raises(ManifestCorruptError):
        Tracker(manifest_path, name="locked")
    t_force = Tracker(manifest_path, name="locked", force=True)
    assert t_force.previous is None


def test_finish_empty_steps_and_prune_unseen_steps_does_not_delete_files(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    f1 = tmp_path / "f1.dat"
    f2 = tmp_path / "f2.dat"

    # Zero steps executed -> status is 'completed', never 'reused'.
    with Tracker(manifest_path, name="empty_run") as tracker:
        m = tracker.finish()
        assert m.status == "completed"

    with Tracker(manifest_path, name="empty_run") as tracker:
        with tracker.step("s1", outputs={"f": f1}) as s:
            f1.write_text("1", encoding="utf-8")
        with tracker.step("s2", outputs={"f": f2}) as s:
            f2.write_text("2", encoding="utf-8")
        tracker.finish()

    with Tracker(manifest_path, name="empty_run") as tracker:
        with tracker.step("s1", outputs={"f": f1}) as s:
            assert s.reused
        m = tracker.finish(prune_unseen_steps=True)
        assert list(m.steps.keys()) == ["s1"]
        # Disk file from pruned step is NOT deleted!
        assert f2.exists()
        raw_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        assert raw_manifest["last_run_steps"] == ["s1"]
        assert "active_steps" not in raw_manifest
