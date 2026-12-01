"""Native-volume conversion, mass conservation and model-specific mapping."""

import numpy as np
import pytest
import xarray as xr

from access_moppy.derivations import custom_functions, evaluate_expression
from access_moppy.derivations.calc_land import (
    calc_esm16_mrfso,
    calc_esm16_mrsfl,
    calc_esm16_mrsll,
)
from access_moppy.derivations.calc_utils import load_ressource_data
from access_moppy.utilities import load_model_mappings

DIM = "soil_model_level_number"
DZ = np.array([0.022, 0.058, 0.154, 0.409, 1.085, 2.872])


def native_fields():
    # Soil, identical coastal soil, ocean, unfrozen soil, permanent ice.
    p = xr.DataArray(
        [[0.4, 0.4, np.nan, 0.4, 0.0]],
        dims=("lat", "lon"),
        coords={"lat": [-30.0], "lon": np.arange(5) * 1.875},
    )
    f = xr.DataArray(
        np.broadcast_to([0.5, 0.5, np.nan, 0, 0.3], (6, 1, 5)).copy(),
        dims=(DIM, "lat", "lon"),
        coords={DIM: np.arange(1, 7), **p.coords},
    )
    # Construct independently from volumetric liquid/ice amounts.
    ice_volume = np.array([0.2, 0.2, np.nan, 0, 0.3])
    liquid_volume = np.array([0.08, 0.08, np.nan, 0.08, 0.02])
    w = xr.DataArray(
        DZ[:, None, None] * (1000 * liquid_volume + 921 * ice_volume),
        dims=f.dims,
        coords=f.coords,
    )
    return w, f, p


@pytest.mark.parametrize("lazy", [False, True], ids=["eager", "dask"])
def test_native_mass_and_budget(lazy, tmp_path):
    w, f, p = native_fields()
    if lazy:
        w, f = w.chunk({DIM: 2}), f.chunk({DIM: 2})
    column = calc_esm16_mrfso(w, f, p)
    frozen = calc_esm16_mrsfl(w, f, p)
    liquid = calc_esm16_mrsll(w, f, p)
    assert (column.chunks is not None) == lazy
    np.testing.assert_allclose(column, [[847.32, 847.32, np.nan, 0, 1270.98]])
    np.testing.assert_allclose(frozen.sum("depth", skipna=False), column)
    np.testing.assert_allclose((frozen + liquid).values, w.values)
    np.testing.assert_allclose(
        frozen.depth, [0.011, 0.051, 0.157, 0.4385, 1.1855, 3.164]
    )
    assert frozen.depth.attrs["units"] == "m"
    assert column.attrs["units"] == "kg m-2"
    # The ice branch retains liquid stores despite native STHU=0 there.
    np.testing.assert_allclose(liquid.isel(lon=4).sum("depth"), 92)
    path = tmp_path / "mrfso.nc"
    column.rename("mrfso").to_netcdf(path, encoding={"mrfso": {"_FillValue": 1e20}})
    with xr.open_dataset(path) as ds:
        xr.testing.assert_allclose(ds.mrfso, column.rename("mrfso"))


@pytest.mark.parametrize("missing", ["water", "frozen", "porosity"])
def test_missing_required_inputs_propagate(missing):
    w, f, p = native_fields()
    if missing == "porosity":
        p.values[0, 0] = np.nan
    else:
        (w if missing == "water" else f).values[2, 0, 0] = np.nan
    assert np.isnan(calc_esm16_mrfso(w, f, p)[0, 0])
    assert np.isfinite(calc_esm16_mrfso(w, f, p)[0, 1])


def test_all_six_layers_and_exact_grid_required():
    w, f, p = native_fields()
    with pytest.raises(ValueError, match="all six"):
        calc_esm16_mrfso(w.isel({DIM: slice(0, 5)}), f.isel({DIM: slice(0, 5)}), p)
    with pytest.raises(ValueError):
        calc_esm16_mrfso(w, f, p.assign_coords(lon=p.lon + 0.1))
    with pytest.raises(ValueError, match="explicit"):
        calc_esm16_mrfso(w.drop_vars("lon"), f.drop_vars("lon"), p)
    with pytest.raises(ValueError):
        calc_esm16_mrfso(w, f.assign_coords({DIM: np.arange(2, 8)}), p)


def test_layered_mass_requires_soil_layer_dimension():
    w, f, p = native_fields()
    with pytest.raises(ValueError, match="share soil-layer dimensions"):
        calc_esm16_mrsfl(w.isel({DIM: 0}), f.isel({DIM: 0}), p)


def test_frozen_fraction_must_share_water_dimensions():
    w, f, p = native_fields()
    with pytest.raises(ValueError, match="share soil-layer dimensions"):
        calc_esm16_mrfso(w, f.isel(lat=0), p)


@pytest.mark.parametrize("axis", ["lat", "lon"])
def test_porosity_requires_both_horizontal_dimensions(axis):
    w, f, p = native_fields()
    with pytest.raises(ValueError, match="only lat and lon dimensions"):
        calc_esm16_mrfso(w, f, p.isel({axis: 0}))


def test_porosity_rejects_extra_dimensions():
    w, f, p = native_fields()
    with pytest.raises(ValueError, match="only lat and lon dimensions"):
        calc_esm16_mrfso(w, f, p.expand_dims(time=[0]))


def test_roundoff_at_fully_frozen_limit_and_inconsistent_inputs():
    w, f, p = native_fields()
    exact = DZ * 0.4 * 921 * 0.5
    w.values[:, 0, 0] = exact * (1 - 1e-7)
    np.testing.assert_allclose(calc_esm16_mrfso(w, f, p)[0, 0], w[:, 0, 0].sum())
    np.testing.assert_array_equal(calc_esm16_mrsll(w, f, p)[:, 0, 0], 0)
    w.values[0, 0, 1] = 0
    assert np.isnan(calc_esm16_mrfso(w, f, p)[0, 1])
    p.values[0, 0] = -0.1
    assert np.isnan(calc_esm16_mrfso(w, f, p)[0, 0])


@pytest.mark.parametrize("name", ["mrfso", "mrsfl", "mrsll"])
def test_mappings_use_native_porosity_and_preserve_legacy(name, monkeypatch):
    w, f, p = native_fields()
    monkeypatch.setitem(custom_functions, "load_ressource_data", lambda *args: p)
    # CMIP6 compound names resolve to the same calculation used for CMIP7.
    table = "Lmon" if name == "mrfso" else "Eday"
    modern = load_model_mappings(f"{table}.{name}", "ACCESS-ESM1-6")[name]
    legacy = load_model_mappings(f"{table}.{name}", "ACCESS-ESM1-5")[name]
    assert set(modern["model_variables"]) == {"fld_s08i223", "fld_s08i230"}
    assert modern["calculation"]["operation"] == f"calc_esm16_{name}"
    assert legacy["calculation"]["operation"] == (
        "sum" if name == "mrfso" else f"calc_{name}"
    )
    result = evaluate_expression(
        modern["calculation"], {"fld_s08i223": w, "fld_s08i230": f}
    )
    assert result.notnull().sum() > 0


def test_bundled_native_porosity_keeps_ice_and_ocean_distinct():
    p = load_ressource_data("fx.soil_porosity_ACCESS-ESM1-6.nc", "soil_porosity")
    assert p.dims == ("lat", "lon")
    assert p.attrs["um_stash_source"] == "m01s00i043"
    assert p.attrs["units"] == "1"
    assert int(p.notnull().sum()) == 10865
    assert int((p == 0).sum()) == 3434
    np.testing.assert_allclose(p.max(), 0.4814921135862069, rtol=1e-12)
