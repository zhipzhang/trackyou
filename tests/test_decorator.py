"""Tests for ``@track`` and ``@tracker.task`` decorators."""

from __future__ import annotations

from pathlib import Path

import pytest

from trackyou import FileSpec, StepRecord, Tracker, TrackyouError, current_tracker, track


def test_pattern_a_param_names_auto_params_ignore_and_filespec_unwrap(tmp_path: Path) -> None:
    raw = tmp_path / "raw.txt"
    out = tmp_path / "clean.txt"
    raw.write_text("10\n20\n30\n", encoding="utf-8")

    calls: list[dict[str, object]] = []

    @track(inputs="raw", outputs=("out_path",), ignore=("n_jobs", "verbose"))
    def extract(
        raw: Path,
        out_path: Path,
        emin: float = 100.0,
        emax: float = 300000.0,
        n_jobs: int = 1,
        verbose: bool = False,
    ) -> dict[str, object]:
        # FileSpec passed by caller must be unwrapped to a real Path inside fn
        assert isinstance(raw, Path)
        assert isinstance(out_path, Path)
        calls.append({"raw": raw, "emin": emin, "emax": emax, "n_jobs": n_jobs})
        out_path.write_text(f"filtered:{emin}:{emax}\n", encoding="utf-8")
        return {"n_events": 3, "emin": emin}

    # 1. Fresh run
    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path) as tracker:
        res1 = extract(
            raw=FileSpec(raw, check="size_mtime"),
            out_path=out,
            emin=200.0,
            n_jobs=4,
            verbose=True,
        )
        assert res1 == {"n_events": 3, "emin": 200.0}
        rec1 = extract.last_record
        assert rec1 is not None
        assert rec1.status == "completed"
        assert rec1.params == {"emin": 200.0, "emax": 300000.0}
        assert "raw" in rec1.inputs and rec1.inputs["raw"].check == "size_mtime"
        assert "out_path" in rec1.outputs
        manifest = tracker.finish()
        assert manifest.steps["extract"].status == "completed"
    assert len(calls) == 1

    # 2. Idempotent rerun with changed ignored params -> MUST reuse!
    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        res2 = extract(
            raw=FileSpec(raw, check="size_mtime"),
            out_path=out,
            emin=200.0,
            n_jobs=16,
            verbose=False,
        )
        assert res2 == {"n_events": 3, "emin": 200.0}
        assert extract.last_record is not None
        assert extract.last_record.status == "reused"
    assert len(calls) == 1

    # 3. Change tracked param -> MUST rerun!
    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        res3 = extract(
            raw=FileSpec(raw, check="size_mtime"),
            out_path=out,
            emin=500.0,
            n_jobs=16,
        )
        assert res3 == {"n_events": 3, "emin": 500.0}
        assert extract.last_record is not None
        assert extract.last_record.status == "completed"
    assert len(calls) == 2


def test_pattern_b_output_templates_filespec_and_callable(tmp_path: Path) -> None:
    raw = tmp_path / "raw.dat"
    raw.write_text("data\n", encoding="utf-8")
    out_dir = tmp_path / "products"

    runs = 0

    @track(
        inputs=("raw",),
        outputs={
            "clean": "{out_dir}/clean.dat",
            "table": FileSpec("{out_dir}/summary.csv", check="sha256"),
            "meta": lambda out_dir: Path(out_dir) / "meta.txt",
        },
        ignore=("out_dir",),
    )
    def build_products(raw: Path, out_dir: Path, scale: int = 2) -> dict[str, int]:
        nonlocal runs
        runs += 1
        out_dir.mkdir(parents=True, exist_ok=True)
        (out_dir / "clean.dat").write_text(f"s={scale}\n", encoding="utf-8")
        (out_dir / "summary.csv").write_text("a,b\n1,2\n", encoding="utf-8")
        (out_dir / "meta.txt").write_text("ok\n", encoding="utf-8")
        return {"scale": scale}

    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        assert build_products(raw, out_dir, scale=3) == {"scale": 3}
        rec = build_products.last_record
        assert rec is not None
        assert rec.status == "completed"
        assert rec.params == {"scale": 3}
        assert set(rec.outputs.keys()) == {"clean", "table", "meta"}
        assert rec.outputs["table"].check == "sha256"
    assert runs == 1

    # Rerun -> reused
    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        assert build_products(raw, out_dir, scale=3) == {"scale": 3}
        assert build_products.last_record is not None
        assert build_products.last_record.status == "reused"
    assert runs == 1

    # Delete one templated output -> must rerun
    (out_dir / "meta.txt").unlink()
    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        assert build_products(raw, out_dir, scale=3) == {"scale": 3}
        assert build_products.last_record is not None
        assert build_products.last_record.status == "completed"
    assert runs == 2


def test_pattern_c_pure_return_and_bare_decorator(tmp_path: Path) -> None:
    calls = 0

    @track
    def compute_metric(alpha: float, beta: float = 1.0) -> dict[str, float]:
        nonlocal calls
        calls += 1
        return {"score": alpha * 2.0 + beta}

    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        assert compute_metric(3.0) == {"score": 7.0}
        assert compute_metric.last_record is not None
        assert compute_metric.last_record.status == "completed"
    assert calls == 1

    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        assert compute_metric(3.0, beta=1.0) == {"score": 7.0}
        assert compute_metric.last_record is not None
        assert compute_metric.last_record.status == "reused"
    assert calls == 1


def test_step_id_and_depends_on_templates_in_loop(tmp_path: Path) -> None:
    prep_calls: list[str] = []
    fit_calls: list[str] = []

    @track(step_id="prep_{band}")
    def prep(band: str, factor: int = 1) -> dict[str, int]:
        prep_calls.append(band)
        return {"val": len(band) * factor}

    @track(step_id="fit_{band}", depends_on="prep_{band}")
    def fit(band: str, model: str = "PL") -> dict[str, str]:
        fit_calls.append(band)
        return {"band": band, "model": model}

    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path) as tracker:
        for b in ("low", "high"):
            prep(band=b, factor=1)
            fit(band=b)
        manifest1 = tracker.finish()
        assert set(manifest1.steps.keys()) == {"prep_low", "fit_low", "prep_high", "fit_high"}
    assert prep_calls == ["low", "high"]
    assert fit_calls == ["low", "high"]

    # Change factor only for "high" -> prep_high + fit_high rerun; low stays reused!
    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path) as tracker:
        prep(band="low", factor=1)
        fit(band="low")
        prep(band="high", factor=2)
        fit(band="high")
        manifest2 = tracker.finish()
        assert manifest2.steps["prep_low"].status == "reused"
        assert manifest2.steps["fit_low"].status == "reused"
        assert manifest2.steps["prep_high"].status == "completed"
        assert manifest2.steps["fit_high"].status == "completed"
    assert prep_calls == ["low", "high", "high"]
    assert fit_calls == ["low", "high", "high"]


def test_passthrough_outside_tracker_and_require_tracker(tmp_path: Path) -> None:
    f = tmp_path / "in.txt"
    f.write_text("hello", encoding="utf-8")

    @track(inputs=("src",))
    def read_len(src: Path) -> int:
        assert isinstance(src, Path)
        return len(src.read_text(encoding="utf-8"))

    @track(require_tracker=True)
    def strict_fn(x: int) -> int:
        return x + 1

    assert current_tracker() is None
    # FileSpec is still unwrapped even outside Tracker!
    assert read_len(FileSpec(f, check="sha256")) == 5

    with pytest.raises(TrackyouError, match="outside an active"):
        strict_fn(1)


def test_nested_trackers_restore_context_on_normal_and_error_exit(tmp_path: Path) -> None:
    assert current_tracker() is None
    with Tracker(tmp_path / "outer.json", name="outer", workspace=tmp_path) as outer:
        assert current_tracker() is outer
        with Tracker(tmp_path / "inner.json", name="inner", workspace=tmp_path) as inner:
            assert current_tracker() is inner
        assert current_tracker() is outer

        with pytest.raises(RuntimeError, match="boom"):
            with Tracker(tmp_path / "inner_err.json", name="inner_err", workspace=tmp_path) as err:
                assert current_tracker() is err
                raise RuntimeError("boom")
        assert current_tracker() is outer
    assert current_tracker() is None


def test_tracker_task_bound_and_return_record(tmp_path: Path) -> None:
    out = tmp_path / "out.txt"
    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path) as tracker:
        @tracker.task(outputs=("out_path",), return_record=True)
        def write_val(out_path: Path, value: str = "abc") -> dict[str, str]:
            out_path.write_text(value, encoding="utf-8")
            return {"written": value}

        rec = write_val(out_path=out, value="xyz")
        assert isinstance(rec, StepRecord)
        assert rec.status == "completed"
        assert rec.result == {"written": "xyz"}


def test_code_check_hashes_original_function(tmp_path: Path) -> None:
    @track(code_check="invalidate")
    def calc(x: int) -> int:
        return x * 10

    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path) as tracker:
        assert calc(2) == 20
        manifest = tracker.finish()
        rec = manifest.steps["calc"]
        assert rec.code_hash is not None
        assert rec.callable is not None and rec.callable.endswith("calc")


def test_validation_errors_on_unknown_param_and_optional_none_output(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="unknown parameter 'missing'"):
        @track(inputs=("missing",))
        def bad_fn(x: int) -> int:
            return x

    with pytest.raises(ValueError, match="unknown parameter 'nope'"):
        @track(ignore=("nope",))
        def bad_ignore(x: int) -> int:
            return x

    @track(outputs=("out_path",), require_outputs=False)
    def maybe_write(out_path: Path | None = None, x: int = 1) -> int:
        if out_path is not None:
            out_path.write_text(str(x), encoding="utf-8")
        return x + 1

    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        assert maybe_write(out_path=None, x=5) == 6
        assert maybe_write.last_record is not None
        assert maybe_write.last_record.outputs == {}


def test_callable_inputs_and_outputs_resolvers(tmp_path: Path) -> None:
    dl3_a = tmp_path / "obs_001.fits"
    dl3_b = tmp_path / "obs_002.fits"
    dl3_a.write_text("a\n", encoding="utf-8")
    dl3_b.write_text("b\n", encoding="utf-8")
    out_path = tmp_path / "bkg2d.fits"

    runs = 0

    @track(
        inputs=lambda dl3_files: {Path(p).stem: FileSpec(p, check="size_mtime") for p in dl3_files},
        outputs=lambda out_path: {"bkg2d": out_path},
        ignore=("dl3_files", "out_path"),
    )
    def build_bkg2d(dl3_files: list[Path], out_path: Path, emin: float = 0.1) -> dict[str, int]:
        nonlocal runs
        runs += 1
        out_path.write_text(f"n={len(dl3_files)}:emin={emin}\n", encoding="utf-8")
        return {"n_files": len(dl3_files)}

    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        res = build_bkg2d([dl3_a, dl3_b], out_path, emin=0.2)
        assert res == {"n_files": 2}
        rec = build_bkg2d.last_record
        assert rec is not None
        assert rec.status == "completed"
        assert set(rec.inputs.keys()) == {"obs_001", "obs_002"}
        assert rec.inputs["obs_001"].check == "size_mtime"
        assert list(rec.outputs.keys()) == ["bkg2d"]
        assert rec.params == {"emin": 0.2}
    assert runs == 1

    # Rerun -> reused
    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        assert build_bkg2d([dl3_a, dl3_b], out_path, emin=0.2) == {"n_files": 2}
        assert build_bkg2d.last_record is not None
        assert build_bkg2d.last_record.status == "reused"
    assert runs == 1

    # Mutate one input file -> must rerun
    dl3_b.write_text("b-modified\n", encoding="utf-8")
    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        assert build_bkg2d([dl3_a, dl3_b], out_path, emin=0.2) == {"n_files": 2}
        assert build_bkg2d.last_record is not None
        assert build_bkg2d.last_record.status == "completed"
    assert runs == 2


def test_sequence_and_mapping_file_parameters(tmp_path: Path) -> None:
    f1 = tmp_path / "run1.fits"
    f2 = tmp_path / "run2.fits"
    f1.write_text("1", encoding="utf-8")
    f2.write_text("2", encoding="utf-8")
    out1 = tmp_path / "out1.fits"
    out2 = tmp_path / "out2.fits"

    @track(inputs="dl3_files", outputs={"bkg2d": "{out_path}"}, ignore="out_path")
    def from_list(dl3_files: list[Path], out_path: Path, nbins: int = 10) -> int:
        assert all(isinstance(p, Path) for p in dl3_files)
        out_path.write_text(f"{len(dl3_files)}:{nbins}", encoding="utf-8")
        return len(dl3_files)

    @track(inputs="named_files", outputs="out_path")
    def from_dict(named_files: dict[str, Path], out_path: Path, nbins: int = 10) -> int:
        assert all(isinstance(p, Path) for p in named_files.values())
        out_path.write_text(f"{len(named_files)}:{nbins}", encoding="utf-8")
        return len(named_files)

    with Tracker(tmp_path / "manifest.json", name="demo", workspace=tmp_path):
        assert from_list([FileSpec(f1, check="size_mtime"), f2], out1, nbins=20) == 2
        rec_list = from_list.last_record
        assert rec_list is not None
        assert set(rec_list.inputs.keys()) == {"dl3_files[0]", "dl3_files[1]"}
        assert rec_list.inputs["dl3_files[0]"].check == "size_mtime"
        assert rec_list.params == {"nbins": 20}

        assert from_dict({"run1": FileSpec(f1, check="sha256"), "run2": f2}, out2) == 2
        rec_dict = from_dict.last_record
        assert rec_dict is not None
        assert set(rec_dict.inputs.keys()) == {"run1", "run2"}
        assert rec_dict.inputs["run1"].check == "sha256"
        assert rec_dict.params == {"nbins": 10}


def test_sequence_inputs_natural_order_in_manifest_json(tmp_path: Path) -> None:
    import json

    files = []
    for i in range(12):
        p = tmp_path / f"f_{i}.dat"
        p.write_text(f"{i}", encoding="utf-8")
        files.append(p)

    @track(inputs="data_files")
    def count_files(data_files: list[Path]) -> int:
        return len(data_files)

    manifest_path = tmp_path / "manifest.json"
    with Tracker(manifest_path, name="demo", workspace=tmp_path):
        assert count_files(files) == 12

    raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    keys = list(raw["steps"]["count_files"]["inputs"].keys())
    assert keys == [f"data_files[{i}]" for i in range(12)]

