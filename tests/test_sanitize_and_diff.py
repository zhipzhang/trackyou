"""Tests for scientific value sanitization, strict params, and float_tol diffing."""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from pathlib import Path

import pytest

from trackyou import diff_params, sanitize_params, sanitize_value


class ModelKind(Enum):
    POWER_LAW = "PowerLaw"


@dataclass
class DummyConfig:
    emin: float
    kind: ModelKind
    tags: set[str]


class FakeQuantity:
    def __init__(self, value: float, unit: str) -> None:
        self.value = value
        self.unit = unit


class FakeDeg:
    def __init__(self, deg: float) -> None:
        self.deg = deg


class FakeSkyCoord:
    def __init__(self, ra_deg: float, dec_deg: float) -> None:
        self.ra = FakeDeg(ra_deg)
        self.dec = FakeDeg(dec_deg)


class FakeScalar:
    def __init__(self, val: float) -> None:
        self._val = val

    def item(self) -> float:
        return self._val


class FakeArray:
    def __init__(self, vals: list[float]) -> None:
        self._vals = vals

    def tolist(self) -> list[float]:
        return list(self._vals)


def test_sanitize_params_strict_scientific_types(tmp_path: Path) -> None:
    ws = tmp_path / "ws"
    stage = ws / "stage"
    stage.mkdir(parents=True)
    cfg = DummyConfig(emin=100.0, kind=ModelKind.POWER_LAW, tags={"b", "a"})

    out = sanitize_params(
        {
            "cfg": cfg,
            "energy": FakeQuantity(100.0, "MeV"),
            "pos": FakeSkyCoord(188.5, 12.25),
            "scalar": FakeScalar(2.5),
            "arr": FakeArray([1.0, 2.0]),
            "file": stage / "events.fits",
        },
        stage,
        workspace=ws,
    )
    assert out["cfg"] == {"emin": 100.0, "kind": "PowerLaw", "tags": ["a", "b"]}
    assert out["energy"] == {"unit": "MeV", "value": 100.0}
    assert out["pos"] == {"dec_deg": 12.25, "ra_deg": 188.5}
    assert out["scalar"] == 2.5
    assert out["arr"] == [1.0, 2.0]
    assert out["file"] == "events.fits"


@pytest.mark.parametrize("bad_val", [float("nan"), float("inf"), float("-inf")])
def test_sanitize_params_rejects_non_finite_floats(tmp_path: Path, bad_val: float) -> None:
    with pytest.raises(ValueError, match="Non-finite float"):
        sanitize_params({"x": bad_val}, tmp_path)


def test_sanitize_params_rejects_key_collision_and_unknown_object(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="Key collision"):
        sanitize_params({1: "a", "1": "b"}, tmp_path)

    class OpaqueObj:
        pass

    with pytest.raises(TypeError, match="Unsupported non-serializable"):
        sanitize_params({"gta": OpaqueObj()}, tmp_path)


def test_sanitize_value_permissive_for_results(tmp_path: Path) -> None:
    res = sanitize_value({"ts": float("nan"), "flux": 1.2e-9, "inf": float("inf")}, tmp_path)
    assert res == {"flux": 1.2e-9, "inf": None, "ts": None}


def test_diff_params_type_sensitive_and_absolute_float_tol() -> None:
    # Type sensitivity: True != 1 and 1 != 1.0
    assert diff_params({"flag": True}, {"flag": 1})
    assert diff_params({"n": 1}, {"n": 1.0})

    # Large Fermi MET values: float_tol is strictly abs_tol (rel_tol=0), so 0.5s MUST fail!
    assert diff_params(
        {"tstart_met": 700_000_000.0},
        {"tstart_met": 700_000_000.5},
        float_tol=1e-6,
    )
    assert not diff_params(
        {"tstart_met": 700_000_000.0},
        {"tstart_met": 700_000_000.0 + 1e-7},
        float_tol={"tstart_met": 1e-6},
    )
    # Parameter not listed in per-key dict remains exact.
    assert diff_params(
        {"tstart_met": 700_000_000.0, "ra_deg": 180.0},
        {"tstart_met": 700_000_000.0 + 1e-7, "ra_deg": 180.0 + 1e-7},
        float_tol={"tstart_met": 1e-6},
    )
