"""Tests for function tracking, depends_on, overrides, parallel fan-out, and real workflows."""

from __future__ import annotations

import json
import logging
import shutil
from concurrent.futures import ProcessPoolExecutor, as_completed
from pathlib import Path

import pytest

from trackyou import (
    DependencyError,
    FileSpec,
    Manifest,
    ManifestCorruptError,
    ManifestNotReadyError,
    StepRecord,
    StepSpec,
    Tracker,
    run_isolated_step,
)


def _sample_fit(scale: float, out_path: Path | None = None) -> dict[str, float]:
    val = round(scale * 2.0, 4)
    if out_path is not None:
        out_path.write_text(f"fit={val}\n", encoding="utf-8")
    return {"ts": 42.5, "scaled": val}


def _other_fit(scale: float, out_path: Path | None = None) -> dict[str, float]:
    return {"ts": 99.0, "scaled": scale * 3.0}


def _parallel_chunk_worker(chunk_id: str, value: int, out_path: Path) -> dict[str, int]:
    out_path.write_text(f"{chunk_id}:{value}\n", encoding="utf-8")
    return {"chunk_val": value}


def _failing_worker(chunk_id: str) -> None:
    raise RuntimeError(f"worker failed on {chunk_id}")


def test_run_function_tracks_callable_codehash_and_result(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    manifest_path = tmp_path / "manifest.json"
    out = tmp_path / "sed.fits"

    with Tracker(manifest_path, name="sed") as tracker:
        rec = tracker.run(
            "fit",
            _sample_fit,
            call_kwargs={"scale": 1.5, "out_path": out},
            params={"scale": 1.5},
            outputs={"sed": out},
            version="1",
        )
        assert rec.status == "completed"
        assert rec.kind == "function"
        assert rec.callable is not None and rec.callable.endswith(":_sample_fit")
        assert rec.code_hash is not None
        assert rec.result == {"scaled": 3.0, "ts": 42.5}

    # Identical call reuses without calling function.
    with Tracker(manifest_path, name="sed") as tracker:
        rec2 = tracker.run(
            "fit",
            _sample_fit,
            call_kwargs={"scale": 1.5, "out_path": out},
            params={"scale": 1.5},
            outputs={"sed": out},
            version="1",
        )
        assert rec2.status == "reused"
        assert rec2.result == {"scaled": 3.0, "ts": 42.5}

    # Switching to a different function with identical params must NOT reuse under 'record'.
    with Tracker(manifest_path, name="sed") as tracker:
        dec = tracker.check_step(
            "fit",
            fn=_other_fit,
            params={"scale": 1.5},
            outputs={"sed": out},
            version="1",
            code_check="record",
        )
        assert not dec.reusable
        assert "callable changed" in dec.reason

    # Simulate function body edit by tweaking recorded code_hash on disk:
    raw_text = manifest_path.read_text(encoding="utf-8")
    edited = raw_text.replace(rec.code_hash, "0" * 64)
    manifest_path.write_text(edited, encoding="utf-8")

    # Under code_check='record': warns and still reuses.
    with caplog.at_level(logging.WARNING, logger="trackyou"):
        with Tracker(manifest_path, name="sed", code_check="record") as tracker:
            rec_warn = tracker.run(
                "fit",
                _sample_fit,
                call_kwargs={"scale": 1.5, "out_path": out},
                params={"scale": 1.5},
                outputs={"sed": out},
                version="1",
            )
            assert rec_warn.status == "reused"
            assert "warning: function code changed" in (rec_warn.reason or "")
    assert any("function code changed" in r.message for r in caplog.records)

    # Restore altered hash and check code_check='invalidate' -> forces rerun!
    manifest_path.write_text(edited, encoding="utf-8")
    with Tracker(manifest_path, name="sed", code_check="invalidate") as tracker:
        rec_inv = tracker.run(
            "fit",
            _sample_fit,
            call_kwargs={"scale": 1.5, "out_path": out},
            params={"scale": 1.5},
            outputs={"sed": out},
            version="1",
        )
        assert rec_inv.status == "completed"
        assert "function code changed" in (rec_inv.reason or "")


def test_code_check_invalidate_fails_closed_when_source_unavailable(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    with Tracker(manifest_path, name="builtin", code_check="invalidate") as tracker:
        r1 = tracker.run("count", len, call_args=([1, 2, 3],), params={"n": 3})
        assert r1.status == "completed"
        assert r1.code_hash is None
        assert r1.result == 3

    # Second run MUST rerun (never treat None == None as unchanged under invalidate).
    with Tracker(manifest_path, name="builtin", code_check="invalidate") as tracker:
        r2 = tracker.run("count", len, call_args=([1, 2, 3],), params={"n": 3})
        assert r2.status == "completed"
        assert "code_hash unavailable" in (r2.reason or "")


def test_depends_on_result_propagation_dry_run_cascade_and_error(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"

    # Missing dependency raises DependencyError.
    with pytest.raises(DependencyError, match="has not been recorded"):
        with Tracker(manifest_path, name="chain") as tracker:
            tracker.step("step_b", depends_on=["step_a"])

    # Run step_a (pure JSON result, no files) -> step_b depends on step_a.
    with Tracker(manifest_path, name="chain") as tracker:
        with tracker.step("step_a", params={"alpha": 1}) as sa:
            sa.set_result({"ra": 188.5, "dec": 12.3})
        with tracker.step("step_b", params={"beta": 2}, depends_on=["step_a"]) as sb:
            sb.set_result({"ts": 50.0})

    # Re-run unchanged -> both reused.
    with Tracker(manifest_path, name="chain") as tracker:
        with tracker.step("step_a", params={"alpha": 1}) as sa:
            assert sa.reused
        with tracker.step("step_b", params={"beta": 2}, depends_on=["step_a"]) as sb:
            assert sb.reused

    # dry_run when step_a param changes -> step_b automatically cascades dry_run!
    with Tracker(manifest_path, name="chain", dry_run=True) as tracker:
        with tracker.step("step_a", params={"alpha": 9}) as sa:
            assert sa.would_run
            assert not sa.should_run
        with tracker.step("step_b", params={"beta": 2}, depends_on=["step_a"]) as sb:
            assert sb.would_run
            assert not sb.should_run
            assert "upstream step 'step_a' would rerun" in sb.reason

    # Real run when step_a produces a DIFFERENT JSON result -> step_b automatically invalidates!
    with Tracker(manifest_path, name="chain") as tracker:
        with tracker.step("step_a", params={"alpha": 9}) as sa:
            sa.set_result({"ra": 188.6, "dec": 12.4})
        with tracker.step("step_b", params={"beta": 2}, depends_on=["step_a"]) as sb:
            assert sb.should_run
            assert "upstream step 'step_a' changed" in sb.reason
            sb.set_result({"ts": 55.0})


def test_reuse_if_veto_and_match_override_forward_extend(tmp_path: Path) -> None:
    manifest_path = tmp_path / "ltcube_manifest.json"
    sc = tmp_path / "sc.fits"
    sc.write_bytes(b"mission-year-1")
    chunk_out = tmp_path / "ltcube_c000.fits"

    with Tracker(manifest_path, name="init.ltcube") as tracker:
        with tracker.step(
            "chunk:c000",
            params={"tstart_met": 100.0, "tend_met": 200.0, "is_full_window": True},
            inputs={"sc": FileSpec(sc, check="size_mtime")},
            outputs={"ltcube": chunk_out},
            version="1",
        ) as s:
            chunk_out.write_bytes(b"cube-c000")

    # reuse_if can veto an otherwise reusable step.
    with Tracker(manifest_path, name="init.ltcube") as tracker:
        dec = tracker.check_step(
            "chunk:c000",
            params={"tstart_met": 100.0, "tend_met": 200.0, "is_full_window": True},
            inputs={"sc": FileSpec(sc, check="size_mtime")},
            outputs={"ltcube": chunk_out},
            version="1",
            reuse_if=lambda prev: (False, "manual scientific veto"),
        )
        assert not dec.reusable
        assert "manual scientific veto" in dec.reason

    # Simulate forward_extend: spacecraft file grew with new future data,
    # match_override allows reusing completed full-window chunk c000,
    # while STILL enforcing version and output integrity!
    sc.write_bytes(b"mission-year-1-and-year-2")

    def forward_extend(prev: StepRecord, cur: StepSpec) -> tuple[bool, str] | None:
        if prev.params == cur.params and prev.params.get("is_full_window"):
            return True, "forward_extend full-window chunk"
        return None

    with Tracker(manifest_path, name="init.ltcube") as tracker:
        with tracker.step(
            "chunk:c000",
            params={"tstart_met": 100.0, "tend_met": 200.0, "is_full_window": True},
            inputs={"sc": FileSpec(sc, check="size_mtime")},
            outputs={"ltcube": chunk_out},
            version="1",
            match_override=forward_extend,
        ) as s:
            assert s.reused
            assert "forward_extend" in s.reason

        # Even with match_override returning True, bumping version STILL invalidates!
        dec_ver = tracker.check_step(
            "chunk:c000",
            params={"tstart_met": 100.0, "tend_met": 200.0, "is_full_window": True},
            inputs={"sc": FileSpec(sc, check="size_mtime")},
            outputs={"ltcube": chunk_out},
            version="2",
            match_override=forward_extend,
            reserve=False,
        )
        assert not dec_ver.reusable
        assert "version changed" in dec_ver.reason

        # Deleting output file STILL invalidates even with match_override returning True!
        chunk_out.unlink()
        dec_out = tracker.check_step(
            "chunk:c000",
            params={"tstart_met": 100.0, "tend_met": 200.0, "is_full_window": True},
            inputs={"sc": FileSpec(sc, check="size_mtime")},
            outputs={"ltcube": chunk_out},
            version="1",
            match_override=forward_extend,
            reserve=False,
        )
        assert not dec_out.reusable
        assert "missing on disk" in dec_out.reason


def test_parallel_fanout_with_process_pool_and_worker_failure(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    chunks = [("c000", 10), ("c001", 20), ("c002", 30)]

    with Tracker(manifest_path, name="parallel_chunks", lock=True) as tracker:
        pending = []
        for cid, val in chunks:
            out_p = tmp_path / f"{cid}.dat"
            dec = tracker.check_step(
                f"chunk:{cid}",
                fn=_parallel_chunk_worker,
                params={"cid": cid, "val": val},
                outputs={"cube": out_p},
            )
            if dec.reusable:
                tracker.reuse_step(dec)
            else:
                tracker.start_step(f"chunk:{cid}")
                pending.append((cid, val, out_p, dec.reason))

        with ProcessPoolExecutor(max_workers=2) as pool:
            futs = [
                pool.submit(
                    run_isolated_step,
                    f"chunk:{cid}",
                    _parallel_chunk_worker,
                    call_args=(cid, val, out_p),
                    params={"cid": cid, "val": val},
                    outputs={"cube": out_p},
                    base_dir=tracker.base_dir,
                    workspace=tracker.workspace,
                    reason=reason,
                )
                for cid, val, out_p, reason in pending
            ]
            for fut in as_completed(futs):
                tracker.record_step(fut.result())

        m1 = tracker.finish()
        assert m1.status == "completed"
        assert len(m1.steps) == 3

    # Second run: all 3 chunks reused via check_step + reuse_step!
    with Tracker(manifest_path, name="parallel_chunks", lock=True) as tracker:
        for cid, val in chunks:
            out_p = tmp_path / f"{cid}.dat"
            dec = tracker.check_step(
                f"chunk:{cid}",
                fn=_parallel_chunk_worker,
                params={"cid": cid, "val": val},
                outputs={"cube": out_p},
            )
            assert dec.reusable
            tracker.reuse_step(dec)
        m2 = tracker.finish()
        assert m2.status == "reused"

    # Worker failure returns failed StepRecord cleanly and finish() marks manifest failed.
    with Tracker(manifest_path, name="parallel_chunks", lock=True) as tracker:
        fail_rec = run_isolated_step(
            "chunk:bad",
            _failing_worker,
            call_args=("bad",),
            params={"cid": "bad"},
            base_dir=tracker.base_dir,
        )
        assert fail_rec.status == "failed"
        tracker.record_step(fail_rec)
        m3 = tracker.finish()
        assert m3.status == "failed"


def test_cross_manifest_dependency_and_workspace_relocation(tmp_path: Path) -> None:
    ws1 = tmp_path / "machine_a" / "obs01"
    flare_dir = ws1 / "flare"
    cheese_dir = ws1 / "cheese"
    raw = ws1 / "raw" / "mos1.fits"
    raw.parent.mkdir(parents=True)
    raw.write_bytes(b"raw-xray-events")

    # Stage 1: flare
    clean_evt = flare_dir / "mos1-allevc.fits"
    with Tracker(flare_dir / "manifest.json", name="flare", workspace=ws1) as t:
        with t.step(
            "espfilt:mos1",
            params={"elow": 2500},
            inputs={"raw": raw},
            outputs={"allevc": clean_evt},
        ):
            clean_evt.parent.mkdir(parents=True, exist_ok=True)
            clean_evt.write_bytes(b"clean-xray-events")
        t.finish(products={"clean_events": {"mos1": clean_evt}})

    # Stage 2: cheese consumes flare manifest
    flare_manifest = Manifest.load(flare_dir / "manifest.json", workspace=ws1, require_ready=True)
    mos1_from_flare = flare_manifest.resolve_path(flare_manifest.products["clean_events"]["mos1"])
    mask_file = cheese_dir / "mos1-cheeset.fits"
    with Tracker(cheese_dir / "manifest.json", name="cheese", workspace=ws1) as t:
        with t.step(
            "cheese",
            params={"scale": 0.5},
            inputs={"mos1": mos1_from_flare},
            outputs={"mask": mask_file},
        ):
            mask_file.parent.mkdir(parents=True, exist_ok=True)
            mask_file.write_bytes(b"cheese-mask")
        t.finish(products={"masks": {"mos1": mask_file}})

    # Relocate the entire workspace to a different directory (simulating Docker mount or HPC copy)!
    ws2 = tmp_path / "docker_mount" / "obs01"
    shutil.copytree(ws1, ws2)

    moved_flare = Manifest.load(ws2 / "flare" / "manifest.json", workspace=ws2, require_ready=True)
    assert moved_flare.verify_outputs() == []
    moved_cheese = Manifest.load(
        ws2 / "cheese" / "manifest.json", workspace=ws2, require_ready=True
    )
    assert moved_cheese.verify_outputs() == []

    # Re-running cheese in the relocated directory still reuses!
    moved_mos1 = moved_flare.resolve_path(moved_flare.products["clean_events"]["mos1"])
    moved_mask = ws2 / "cheese" / "mos1-cheeset.fits"
    with Tracker(ws2 / "cheese" / "manifest.json", name="cheese", workspace=ws2) as t:
        with t.step(
            "cheese",
            params={"scale": 0.5},
            inputs={"mos1": moved_mos1},
            outputs={"mask": moved_mask},
        ) as s:
            assert s.reused
        assert t.finish().status == "reused"

    # Corrupted outputs are detected by verify_outputs(); failed manifests fail require_ready.
    moved_mask.write_bytes(b"corrupted")
    assert len(moved_cheese.verify_outputs()) == 1

    failed_path = ws2 / "broken" / "manifest.json"
    with Tracker(failed_path, name="broken") as t:
        t.fail("upstream exploded")
    with pytest.raises(ManifestNotReadyError):
        Manifest.load(failed_path, require_ready=True)


def test_multi_script_stale_steps_last_run_steps_and_skip_guard(tmp_path: Path) -> None:
    manifest_path = tmp_path / "stage" / "manifest.json"
    f1 = tmp_path / "stage" / "step1.dat"
    f2 = tmp_path / "stage" / "step2.dat"
    fig = tmp_path / "figures" / "fig.png"

    def run_s1(val: int, out: Path) -> dict[str, int]:
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(f"s1={val}\n", encoding="utf-8")
        return {"val": val}

    def run_s2(inp: Path, out: Path) -> dict[str, str]:
        out.write_text(f"s2({inp.read_text(encoding='utf-8').strip()})\n", encoding="utf-8")
        return {"summary": out.read_text(encoding="utf-8").strip()}

    def run_s3(inp: Path, out: Path) -> dict[str, str]:
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(f"plot({inp.read_text(encoding='utf-8').strip()})\n", encoding="utf-8")
        return {"fig": str(out)}

    # Script 1 -> Script 2 -> Script 3 sharing the same manifest.json
    with Tracker(
        manifest_path,
        name="multi_script",
        workspace=tmp_path,
        metadata={"dataset": "PSF0123", "stage": "01"},
        lock=True,
    ) as t:
        t.run("step1", run_s1, call_args=(1, f1), params={"val": 1}, outputs={"f1": f1})

    with Tracker(manifest_path, name="multi_script", workspace=tmp_path, lock=True) as t:
        # Omitting metadata in Script 2 preserves Script 1's metadata!
        assert t.metadata == {"dataset": "PSF0123", "stage": "01"}
        t.run(
            "step2",
            run_s2,
            call_args=(f1, f2),
            inputs={"f1": f1},
            outputs={"f2": f2},
            depends_on=["step1"],
        )

    with Tracker(manifest_path, name="multi_script", workspace=tmp_path) as t:
        assert t.metadata == {"dataset": "PSF0123", "stage": "01"}
        t.run(
            "step3",
            run_s3,
            call_args=(f2, fig),
            inputs={"f2": f2},
            outputs={"fig": fig},
            depends_on=["step2"],
        )

    raw_clean = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert raw_clean["last_run_steps"] == ["step3"]
    assert "active_steps" not in raw_clean
    assert "stale_steps" not in raw_clean
    assert raw_clean["metadata"] == {"dataset": "PSF0123", "stage": "01"}
    # Loading without workspace must not falsely report staleness even with ../figures/fig.png
    loaded_no_ws = Manifest.load(manifest_path, require_ready=True)
    assert loaded_no_ws.is_ready
    assert loaded_no_ws.verify_outputs() == []

    # Re-run ONLY Script 1 with a new parameter -> step2 and step3 become stale!
    with Tracker(manifest_path, name="multi_script", workspace=tmp_path) as t:
        rec1 = t.run("step1", run_s1, call_args=(2, f1), params={"val": 2}, outputs={"f1": f1})
        assert rec1.status == "completed"
        m1 = t.finish()
        assert m1.status == "completed"
        assert m1.last_run_steps == ["step1"]
        assert m1.stale_steps == ["step2", "step3"]
        assert not m1.is_ready

    # Manifest.load(require_ready=True) and verify_outputs() catch stale downstream steps!
    with pytest.raises(ManifestNotReadyError, match="stale downstream steps"):
        Manifest.load(manifest_path, workspace=tmp_path, require_ready=True)
    stale_manifest = Manifest.load(manifest_path, workspace=tmp_path)
    assert stale_manifest.stale_steps == ["step2", "step3"]
    issues = stale_manifest.verify_outputs()
    assert any("step 'step2': stale" in msg for msg in issues)
    assert any("step 'step3': stale" in msg for msg in issues)
    stale_reasons = stale_manifest.find_stale_steps()
    assert "step1" in stale_reasons["step2"]
    assert "step2" in stale_reasons["step3"]

    # Skipping Script 2 and running Script 3 directly must be blocked by DependencyError!
    with pytest.raises(DependencyError, match="which is stale"):
        with Tracker(manifest_path, name="multi_script", workspace=tmp_path) as t:
            t.run(
                "step3",
                run_s3,
                call_args=(f2, fig),
                inputs={"f2": f2},
                outputs={"fig": fig},
                depends_on=["step2"],
            )

    # Re-running Script 2 updates step2 -> only step3 remains stale.
    with Tracker(manifest_path, name="multi_script", workspace=tmp_path) as t:
        rec2 = t.run(
            "step2",
            run_s2,
            call_args=(f1, f2),
            inputs={"f1": f1},
            outputs={"f2": f2},
            depends_on=["step1"],
        )
        assert rec2.status == "completed"
        assert "upstream step 'step1' changed" in (rec2.reason or "")
        m2 = t.finish()
        assert m2.last_run_steps == ["step2"]
        assert m2.stale_steps == ["step3"]
        assert not m2.is_ready

    # Re-running Script 3 synchronizes the entire manifest!
    with Tracker(manifest_path, name="multi_script", workspace=tmp_path) as t:
        rec3 = t.run(
            "step3",
            run_s3,
            call_args=(f2, fig),
            inputs={"f2": f2},
            outputs={"fig": fig},
            depends_on=["step2"],
        )
        assert rec3.status == "completed"
        assert "upstream step 'step2' changed" in (rec3.reason or "")
        m3 = t.finish()
        assert m3.last_run_steps == ["step3"]
        assert m3.stale_steps == []
        assert m3.is_ready

    synced = Manifest.load(manifest_path, workspace=tmp_path, require_ready=True)
    assert synced.verify_outputs() == []
    assert "stale_steps" not in json.loads(manifest_path.read_text(encoding="utf-8"))

    # Reverting step1 back to a matching digest clears stale_steps without needing to rerun step2/3.
    with Tracker(manifest_path, name="multi_script", workspace=tmp_path) as t:
        t.run("step1", run_s1, call_args=(99, f1), params={"val": 99}, outputs={"f1": f1})
    assert Manifest.load(manifest_path, workspace=tmp_path).stale_steps == ["step2", "step3"]
    with Tracker(manifest_path, name="multi_script", workspace=tmp_path) as t:
        t.run("step1", run_s1, call_args=(2, f1), params={"val": 2}, outputs={"f1": f1})
    reverted = Manifest.load(manifest_path, workspace=tmp_path, require_ready=True)
    assert reverted.stale_steps == []


def test_legacy_active_steps_compat_metadata_clear_and_cycle_guard(tmp_path: Path) -> None:
    manifest_path = tmp_path / "manifest.json"
    out = tmp_path / "a.dat"
    out.write_text("ok", encoding="utf-8")

    # Legacy manifest with 'active_steps' (no 'last_run_steps') loads cleanly.
    with Tracker(manifest_path, name="legacy", metadata={"a": 1}) as t:
        with t.step("s1", outputs={"o": out}):
            out.write_text("ok", encoding="utf-8")
    raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    raw["active_steps"] = raw.pop("last_run_steps")
    manifest_path.write_text(json.dumps(raw), encoding="utf-8")

    loaded = Manifest.load(manifest_path, require_ready=True)
    assert loaded.last_run_steps == ["s1"]
    assert loaded.verify_outputs(active_only=True) == []
    assert loaded.verify_outputs(last_run_only=True) == []

    # Explicit metadata={} clears previous metadata; explicit dict replaces it.
    with Tracker(manifest_path, name="legacy", metadata={"b": 2}) as t:
        assert t.metadata == {"b": 2}
    assert Manifest.load(manifest_path).metadata == {"b": 2}

    with Tracker(manifest_path, name="legacy", metadata={}) as t:
        assert t.metadata == {}
    assert Manifest.load(manifest_path).metadata == {}

    # Cyclic dependency in hand-edited manifest is handled safely without recursion error.
    cyclic_raw = {
        "schema_version": 1,
        "name": "cyc",
        "status": "completed",
        "steps": {
            "a": {
                "step_id": "a",
                "kind": "custom",
                "status": "completed",
                "depends_on": ["b"],
                "dep_digests": {"b": "dummy"},
                "result": {"v": 1},
            },
            "b": {
                "step_id": "b",
                "kind": "custom",
                "status": "completed",
                "depends_on": ["a"],
                "dep_digests": {"a": "dummy"},
                "result": {"v": 2},
            },
        },
    }
    cyc_path = tmp_path / "cyc.json"
    cyc_path.write_text(json.dumps(cyclic_raw), encoding="utf-8")
    cyc = Manifest.load(cyc_path)
    stale_cyc = cyc.find_stale_steps()
    assert set(stale_cyc.keys()) == {"a", "b"}

    # Non-list stale_steps raises ManifestCorruptError.
    bad_raw = dict(raw)
    bad_raw["stale_steps"] = "not-a-list"
    bad_path = tmp_path / "bad_stale.json"
    bad_path.write_text(json.dumps(bad_raw), encoding="utf-8")
    with pytest.raises(ManifestCorruptError, match="stale_steps"):
        Manifest.load(bad_path)
