"""Regression tests for the MOM5 dynamic sea-level corrections (#898)."""

from unittest.mock import Mock

import dask.array as da
import numpy as np
import pytest
import xarray as xr

from access_moppy.derivations import custom_functions
from access_moppy.derivations.calc_ocean import calc_zos, calc_zossq
from access_moppy.driver import ACCESS_ESM_CMORiser
from access_moppy.file_discovery import FileDiscoveryError, discover_files
from tests.unit.test_ocean import _make_grid_info

MODELS = ("ACCESS-ESM1-5", "ACCESS-ESM1-6")


def _archive(calendar="proleptic_gregorian"):
    """Two monthly moments with independently varying daily mean offsets.

    The first month of daily data is outside the monthly archive. The exact
    corrected monthly mean squares are known from the synthetic model steps;
    the subdaily components have zero area mean, so the approximation is exact.
    """
    dec, jan, feb = (30, 30, 30) if calendar == "360_day" else (31, 31, 29)
    bounds = np.arange(-dec, jan + feb + 1)
    days = len(bounds) - 1
    grid = {"yt_ocean": [0.0], "xt_ocean": [0.0, 1.0, 2.0]}
    area = xr.DataArray([[1.0, 3.0, np.nan]], dims=tuple(grid), coords=grid)
    pattern = np.array([[3.0, -1.0, np.nan]])
    amplitude = 0.2 + 0.07 * np.sin(np.arange(days))
    offsets = -3.0 + 0.15 * np.cos(np.arange(days))
    daily = offsets[:, None, None] + amplitude[:, None, None] * pattern
    subdaily = np.array([-0.12, 0.12])
    anomaly = (amplitude[:, None] + subdaily[None, :])[:, :, None, None] * pattern
    steps = anomaly + offsets[:, None, None, None]
    months = [slice(dec, dec + jan), slice(dec + jan, days)]
    monthly_q = np.stack([(steps[slc] ** 2).mean((0, 1)) for slc in months])
    expected_q = np.stack([(anomaly[slc] ** 2).mean((0, 1)) for slc in months])
    monthly_h = np.stack([daily[slc].mean(0) for slc in months])
    month_bounds = np.array([[0, jan], [jan, jan + feb]], dtype=np.float64)
    daily_bounds = np.column_stack((bounds[:-1], bounds[1:])).astype(np.float64)
    attrs = {"units": "days since 2000-01-01", "calendar": calendar}
    ds = xr.Dataset(
        {
            "zossq": (("time", *grid), monthly_q.astype("f4")),
            "sea_level": (("daily_time", *grid), daily.astype("f4")),
            "time_bnds": (("time", "nv"), month_bounds),
            "daily_time_bnds": (("daily_time", "daily_nv"), daily_bounds),
        },
        coords={
            "time": ("time", month_bounds.mean(1), {**attrs, "bounds": "time_bnds"}),
            "daily_time": (
                "daily_time",
                daily_bounds.mean(1),
                {**attrs, "bounds": "daily_time_bnds"},
            ),
            **grid,
        },
    )
    return ds, area, expected_q, monthly_h.astype("f4")


@pytest.mark.parametrize("calendar", ["proleptic_gregorian", "360_day"])
def test_daily_approximation_preserves_archived_subdaily_variance(calendar):
    ds, area, expected, monthly_h = _archive(calendar)
    ds = ds.chunk({"daily_time": 15})
    result = calc_zossq(ds, area)
    assert isinstance(result.zossq.data, da.Array)
    assert result.zossq.dtype == np.float32
    assert result.zossq.dims == ("time", "yt_ocean", "xt_ocean")
    xr.testing.assert_identical(result.time_bnds, ds.time_bnds)
    assert "daily_time" not in result.dims
    assert "daily_nv" not in result.dims
    np.testing.assert_allclose(result.zossq, expected, atol=2e-6)
    monthly = ds.zossq.copy(data=monthly_h)
    centred = calc_zos(monthly, area)
    assert centred.dtype == np.float32
    np.testing.assert_allclose(
        centred.weighted(area.fillna(0)).mean(area.dims), 0, atol=2e-8
    )
    assert np.all((result.zossq - centred**2).values[:, 0, :2] > 0)
    daily_centred = calc_zos(ds.sea_level, area)
    np.testing.assert_allclose(
        daily_centred.weighted(area.fillna(0)).mean(area.dims), 0, atol=2e-8
    )
    assert np.isnan(daily_centred.sel(xt_ocean=2)).all()


@pytest.mark.parametrize(
    "problem",
    ["gap", "duplicate", "partial", "overlap", "earlier_overlap", "missing_bounds"],
)
def test_daily_intervals_must_cover_each_actual_month(problem):
    ds, area, *_ = _archive()
    jan_2 = np.flatnonzero(ds.daily_time.values == 1.5).item()
    if problem == "gap":
        ds = ds.isel(daily_time=np.delete(np.arange(ds.sizes["daily_time"]), jan_2))
    elif problem == "duplicate":
        ds = ds.isel(
            daily_time=np.insert(np.arange(ds.sizes["daily_time"]), jan_2, jan_2)
        )
    elif problem == "partial":
        ds.daily_time_bnds.values[jan_2, 1] -= 0.5
    elif problem == "overlap":
        ds.daily_time_bnds.values[jan_2 - 2, 1] += 0.5
    elif problem == "earlier_overlap":
        # Dec 30 to Jan 3 overlaps January, even though the immediately
        # preceding Dec 31 to Jan 1 interval is complete and valid.
        ds.daily_time_bnds.values[jan_2 - 3, 1] = 2.0
    else:
        ds = ds.drop_vars("daily_time_bnds")
    with pytest.raises(ValueError, match="daily bounds|explicit daily_time bounds"):
        calc_zossq(ds, area)


@pytest.mark.parametrize(
    "problem", ["invalid_month", "duplicate_month", "calendar", "grid"]
)
def test_monthly_intervals_calendars_and_grid_are_checked(problem):
    ds, area, *_ = _archive()
    if problem == "invalid_month":
        ds.time_bnds.values[-1, 1] -= 1
        message = "not a calendar month"
    elif problem == "duplicate_month":
        ds.time_bnds.values[1] = ds.time_bnds.values[0]
        message = "duplicated, unordered or overlapping"
    elif problem == "calendar":
        ds.daily_time.attrs["calendar"] = "360_day"
        message = "calendars differ"
    else:
        area = area.assign_coords(xt_ocean=[0.0, 1.0, 3.0])
        message = "align"
    with pytest.raises(ValueError, match=message):
        calc_zossq(ds, area)


def test_missing_daily_cell_does_not_become_a_partial_temporal_mean():
    ds, area, *_ = _archive()
    ds.sea_level.values[-1, 0, 0] = np.nan
    result = calc_zossq(ds, area)
    assert np.isnan(result.zossq.isel(time=-1, yt_ocean=0, xt_ocean=0))


@pytest.mark.parametrize("problem", ["grid", "no_wet_area"])
def test_zos_requires_valid_wet_cell_area(problem):
    ds, area, *_ = _archive()
    if problem == "grid":
        area = area.rename({"xt_ocean": "unrelated_lon"})
        message = "same horizontal grid"
    else:
        area = xr.zeros_like(area)
        message = "no positive finite ocean cell areas"
    with pytest.raises(ValueError, match=message):
        calc_zos(ds.sea_level, area)


@pytest.mark.parametrize("variable", ["zossq", "sea_level"])
def test_zossq_rejects_different_horizontal_dimensions(variable):
    ds, area, *_ = _archive()
    ds[variable] = ds[variable].rename({"xt_ocean": "unrelated_lon"})
    with pytest.raises(ValueError, match="same horizontal grid"):
        calc_zossq(ds, area)


@pytest.mark.parametrize(
    "problem",
    ["no_coordinate", "bounds_rank", "bounds_size", "no_units", "invalid_value"],
)
def test_zossq_requires_valid_cf_time_metadata(problem):
    ds, area, *_ = _archive()
    if problem == "no_coordinate":
        ds = ds.drop_vars("daily_time")
        message = "requires a daily_time coordinate"
    elif problem == "bounds_rank":
        ds["daily_time_bnds"] = ds.daily_time_bnds.isel(daily_nv=0, drop=True)
        message = "Invalid daily_time_bnds dimensions"
    elif problem == "bounds_size":
        ds = ds.isel(daily_nv=slice(1))
        message = "Invalid or empty daily_time_bnds intervals"
    elif problem == "no_units":
        ds.daily_time.attrs.pop("units")
        message = "Invalid CF time values or units"
    else:
        ds.daily_time_bnds.values[0, 0] = np.nan
        message = "Invalid CF time values or units"
    with pytest.raises(ValueError, match=message):
        calc_zossq(ds, area)


def test_zossq_accepts_unordered_daily_records_and_shared_bounds_dimension():
    ds, area, expected, _ = _archive()
    bounds = ds.daily_time_bnds.rename({"daily_nv": "nv"})
    ds = ds.drop_vars("daily_time_bnds").assign(daily_time_bnds=bounds)
    rng = np.random.default_rng(898)
    ds = ds.isel(daily_time=rng.permutation(ds.sizes["daily_time"]))
    # Also accept the conventional bounds names when CF's optional bounds
    # attribute is absent. Keep the shared monthly `nv` dimension intact.
    ds.time.attrs.pop("bounds")
    ds.daily_time.attrs.pop("bounds")
    result = calc_zossq(ds, area)
    np.testing.assert_allclose(result.zossq, expected, atol=2e-6)
    xr.testing.assert_identical(result.time_bnds, ds.time_bnds)
    assert "daily_time" not in result.dims


@pytest.mark.parametrize("calendar", ["proleptic_gregorian", "360_day"])
def test_monthly_bounds_must_start_and_end_at_midnight(calendar):
    ds, area, *_ = _archive(calendar)
    for time_dim in ("time", "daily_time"):
        ds[f"{time_dim}_bnds"] += 0.5
        ds = ds.assign_coords(
            {time_dim: (time_dim, ds[time_dim].values + 0.5, ds[time_dim].attrs)}
        )
    with pytest.raises(ValueError, match="not a calendar month"):
        calc_zossq(ds, area)


def _write_streams(tmp_path):
    ds, area, expected, monthly_h = _archive()
    ocean = tmp_path / "output000" / "ocean"
    ocean.mkdir(parents=True)
    daily = ds[["sea_level", "daily_time_bnds"]].rename(
        {"daily_time": "time", "daily_time_bnds": "time_bnds", "daily_nv": "nv"}
    )
    # Same valid daily bounds, but a different time origin from the monthly
    # stream. This also covers packed annual files on the legacy MOM5 layout.
    daily["time"] = daily.time + 31
    daily.time.attrs.update(
        {
            "units": "days since 1999-12-01",
            "calendar": "proleptic_gregorian",
            "bounds": "time_bnds",
        }
    )
    daily["time_bnds"] = daily.time_bnds + 31
    daily_path = ocean / "ocean-2d-sea_level-1day-mean-y_2000.nc"
    daily.to_netcdf(daily_path)
    monthly = ds[["zossq", "time_bnds"]].rename({"zossq": "sea_level_sq"})
    monthly["sea_level"] = (("time", "yt_ocean", "xt_ocean"), monthly_h)
    monthly_path = ocean / "ocean-2d-sea_level_sq-1mon-mean-y_2000.nc"
    monthly.to_netcdf(monthly_path)
    # A monthly sea_level file is never a daily input for zossq.
    extra_path = ocean / "ocean-2d-sea_level-1mon-mean-y_2000.nc"
    monthly.drop_vars("sea_level_sq").to_netcdf(extra_path)
    return ds, area, expected, monthly_h, monthly_path, daily_path, extra_path


@pytest.mark.parametrize("model", MODELS)
def test_mixed_frequency_discovery_follows_monthly_coverage(tmp_path, model):
    _, _, _, _, monthly, daily, _ = _write_streams(tmp_path)
    earlier = daily.with_name(daily.name.replace("2000", "1999"))
    earlier.touch()
    assert discover_files(tmp_path, "Omon.zossq", model) == sorted([monthly, daily])
    assert discover_files(tmp_path, "Omon.zos", model) == [
        monthly.with_name("ocean-2d-sea_level-1mon-mean-y_2000.nc")
    ]
    daily.unlink()
    with pytest.raises(FileDiscoveryError, match="requires daily inputs"):
        discover_files(tmp_path, "Omon.zossq", model)


@pytest.mark.parametrize("model", MODELS)
@pytest.mark.parametrize(
    "input_kind",
    ["discovery", "explicit", "xarray", "decoded_xarray", "decoded_cftime"],
)
def test_zossq_mapping_through_ocean_cmoriser(tmp_path, monkeypatch, model, input_kind):
    ds, area, expected, _, monthly, daily, extra = _write_streams(tmp_path)
    monkeypatch.setattr("access_moppy.ocean.Supergrid", Mock())
    monkeypatch.setattr(
        "access_moppy.derivations.calc_ocean.load_ressource_data", lambda *_: area
    )
    if input_kind == "discovery":
        inputs = {"input_folder": tmp_path}
    elif input_kind == "explicit":
        inputs = {"input_data": [daily, extra, monthly]}
    elif input_kind == "xarray":
        inputs = {"input_data": ds.rename({"zossq": "sea_level_sq"})}
    else:
        decoded = ds.rename(
            {
                "zossq": "sea_level_sq",
                "time_bnds": "month_edges",
                "daily_time_bnds": "day_edges",
            }
        )
        decoded.time.attrs["bounds"] = "month_edges"
        decoded.daily_time.attrs["bounds"] = "day_edges"
        decoded = xr.decode_cf(
            decoded, decode_coords="all", use_cftime=input_kind == "decoded_cftime"
        )
        assert decoded.time.encoding["bounds"] == "month_edges"
        assert decoded.daily_time.encoding["bounds"] == "day_edges"
        inputs = {"input_data": decoded}
    with ACCESS_ESM_CMORiser(
        **inputs,
        compound_name="Omon.zossq",
        cmip_version="CMIP6" if model == "ACCESS-ESM1-5" else "CMIP7",
        source_id=model,
        experiment_id="historical",
        variant_label="r1i1p1f1",
        output_path=tmp_path / "out",
        enable_resampling=True,
    ) as cmoriser:
        cmoriser.cmoriser.select_and_process_variables()
        result = cmoriser.cmoriser.ds
        np.testing.assert_allclose(result.zossq, expected, atol=2e-6)
        np.testing.assert_array_equal(result.time_bnds, ds.time_bnds)
        assert result.zossq.dims == ("time", "j", "i")
        assert result.zossq.dtype == np.float32
        assert "daily_time" not in result.dims


@pytest.mark.parametrize("problem", ["empty_time", "mismatched_calendar"])
def test_zossq_xarray_pipeline_rejects_invalid_streams(tmp_path, monkeypatch, problem):
    ds, _, _, _ = _archive()
    ds = ds.rename({"zossq": "sea_level_sq"})
    if problem == "empty_time":
        ds = ds.isel(time=slice(0))
        message = "Empty CF time values"
    else:
        ds.daily_time.attrs["calendar"] = "360_day"
        message = "must use the same calendar"
    monkeypatch.setattr("access_moppy.ocean.Supergrid", Mock())
    with ACCESS_ESM_CMORiser(
        input_data=ds,
        compound_name="Omon.zossq",
        cmip_version="CMIP6",
        source_id="ACCESS-ESM1-5",
        experiment_id="historical",
        variant_label="r1i1p1f1",
        output_path=tmp_path / "out",
    ) as cmoriser:
        with pytest.raises(ValueError, match=message):
            cmoriser.cmoriser.select_and_process_variables()


@pytest.mark.parametrize("problem", ["month_only", "day_only", "invalid_interval"])
def test_zossq_file_pipeline_requires_both_valid_streams(
    tmp_path, monkeypatch, problem
):
    _, _, _, _, monthly, daily, _ = _write_streams(tmp_path)
    if problem == "month_only":
        inputs = [monthly]
        message = "both required for zossq"
    elif problem == "day_only":
        inputs = [daily]
        message = "both required for zossq"
    else:
        with xr.open_dataset(daily, decode_cf=False) as source:
            invalid = source.load()
        invalid.time_bnds.values[0, 1] -= 0.5
        bad_path = daily.with_name("invalid_daily.nc")
        invalid.to_netcdf(bad_path)
        inputs = [monthly, bad_path]
        message = "Invalid sea-level averaging interval"
    monkeypatch.setattr("access_moppy.ocean.Supergrid", Mock())
    with ACCESS_ESM_CMORiser(
        input_data=inputs,
        compound_name="Omon.zossq",
        cmip_version="CMIP6",
        source_id="ACCESS-ESM1-5",
        experiment_id="historical",
        variant_label="r1i1p1f1",
        output_path=tmp_path / "out",
    ) as cmoriser:
        with pytest.raises(ValueError, match=message):
            cmoriser.cmoriser.select_and_process_variables()


def test_zossq_writes_comment_and_combines_only_requested_streams(
    tmp_path, monkeypatch
):
    ds, area, expected, _, monthly, daily, extra = _write_streams(tmp_path)
    # The two monthly files contain both H and Q. A stray daily Q file must
    # not be interpreted as H, and an unrelated file can be safely ignored.
    with xr.open_dataset(monthly, decode_cf=False) as source:
        first = source.isel(time=slice(1)).load()
        second = source.isel(time=slice(1, 2)).load()
    first_file = monthly.with_name("monthly_jan.nc")
    second_file = monthly.with_name("monthly_feb.nc")
    first.to_netcdf(first_file)
    second.to_netcdf(second_file)
    with xr.open_dataset(daily, decode_cf=False) as source:
        daily_q = source.rename({"sea_level": "sea_level_sq"}).load()
    daily_q_file = daily.with_name("daily_q.nc")
    daily_q.to_netcdf(daily_q_file)
    unrelated_file = daily.with_name("unrelated.nc")
    xr.Dataset({"unrelated": ("time", [1.0])}).to_netcdf(unrelated_file)

    supergrid = Mock()
    supergrid.return_value.extract_grid.return_value = _make_grid_info(1, 3)
    monkeypatch.setattr("access_moppy.ocean.Supergrid", supergrid)
    monkeypatch.setattr(
        "access_moppy.derivations.calc_ocean.load_ressource_data", lambda *_: area
    )
    with ACCESS_ESM_CMORiser(
        input_data=[
            second_file,
            daily_q_file,
            daily,
            unrelated_file,
            extra,
            first_file,
        ],
        compound_name="Omon.zossq",
        cmip_version="CMIP6",
        source_id="ACCESS-ESM1-5",
        experiment_id="historical",
        variant_label="r1i1p1f1",
        output_path=tmp_path / "out",
    ) as cmoriser:
        original_comment = cmoriser.cmoriser.vocab.variable.get("comment")
        cmoriser.run(write_output=True)
        files = cmoriser.cmoriser.written_files
    assert len(files) == 1
    with xr.open_dataset(files[0], decode_times=False) as written:
        comment = written.zossq.attrs["comment"]
        assert "approximate" in comment.lower()
        assert "subdaily" in comment.lower()
        if original_comment:
            assert original_comment in comment
        np.testing.assert_allclose(written.zossq, expected, atol=2e-6)
        np.testing.assert_array_equal(written.time_bnds, ds.time_bnds)


@pytest.mark.parametrize(
    "model,frequency",
    [("ACCESS-ESM1-5", "mon"), ("ACCESS-ESM1-6", "mon"), ("ACCESS-ESM1-6", "day")],
)
def test_zos_mapping_through_ocean_cmoriser(tmp_path, monkeypatch, model, frequency):
    _, area, _, _, _, _, _ = _write_streams(tmp_path)
    monkeypatch.setattr("access_moppy.ocean.Supergrid", Mock())
    monkeypatch.setitem(custom_functions, "load_ressource_data", lambda *_: area)
    with ACCESS_ESM_CMORiser(
        input_folder=tmp_path,
        compound_name=f"O{frequency}.zos",
        cmip_version="CMIP6" if model == "ACCESS-ESM1-5" else "CMIP7",
        source_id=model,
        experiment_id="historical",
        variant_label="r1i1p1f1",
        output_path=tmp_path / "out",
    ) as cmoriser:
        cmoriser.cmoriser.select_and_process_variables()
        result = cmoriser.cmoriser.ds.zos
        weights = area.fillna(0).rename({"yt_ocean": "j", "xt_ocean": "i"})
        np.testing.assert_allclose(
            result.weighted(weights).mean(("j", "i")), 0, atol=2e-8
        )
        assert result.dtype == np.float32
