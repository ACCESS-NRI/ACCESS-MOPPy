"""Tests for access_moppy.derivations.calc_land."""

import numpy as np
import pytest
import xarray as xr

from access_moppy.derivations.calc_land import (
    calc_cland_with_wood_products,
    calc_mass_pool_kg_m2,
    calc_monthly_snow_cover,
    calc_nland_with_wood_products,
    calc_product_pool_kg_m2,
    calc_rootd,
    calc_snc,
    calc_vegheight,
    extract_tilefrac,
    weighted_tile_sum,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

NT = 3  # time steps
NTILES = 4  # pseudo-level (tile) dimension
NJ = 4  # lat
NI = 6  # lon


def _make_inputs(tilefrac_data, snow_data, landfrac_data=None):
    """Build (tilefrac, snow_tile, landfrac) DataArrays from numpy arrays."""
    times = xr.date_range("2000-01-01", periods=NT, freq="ME")

    tilefrac = xr.DataArray(
        tilefrac_data,
        dims=["time", "pseudo_level_0", "lat", "lon"],
        coords={"time": times},
        attrs={"units": "1"},
    )
    snow_tile = xr.DataArray(
        snow_data,
        dims=["time", "pseudo_level_0", "lat", "lon"],
        coords={"time": times},
        attrs={"units": "kg m-2"},
    )
    if landfrac_data is None:
        landfrac_data = np.ones((NJ, NI))
    landfrac = xr.DataArray(
        landfrac_data,
        dims=["lat", "lon"],
        attrs={"units": "1"},
    )
    return tilefrac, snow_tile, landfrac


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("calendar", "ndays"),
    [("proleptic_gregorian", 29), ("noleap", 28), ("360_day", 30)],
)
def test_monthly_snow_cover_counts_days_and_preserves_missing(calendar, ndays):
    time = xr.DataArray(
        np.arange(ndays) + 0.5,
        dims="time",
        attrs={"units": "days since 1952-02-01", "calendar": calendar},
    )
    snow = np.zeros((ndays, 7))
    snow[0, :2] = [0.125, 125]
    snow[:, 3] = 2
    snow[0, 4] = 1e20
    snow[:, 5] = np.nan
    snow[0, 6] = np.inf
    snow = xr.DataArray(
        snow,
        dims=["time", "lon"],
        coords={"time": time},
        attrs={"missing_value": 1e20},
    ).chunk({"time": 9})
    tiles = xr.DataArray(
        [[0.6, 0.3, 0.6, 0, 0.6, 0.6, 0.6], [0.4, 0.2, 0.4, 0, 0.4, 0.4, 0.4]],
        dims=["pseudo_level", "lon"],
    )

    monthly = calc_monthly_snow_cover(snow, tiles)

    assert monthly.chunks is not None
    assert monthly.attrs["units"] == "%"
    assert monthly.time.attrs["calendar"] == calendar
    assert (monthly.time.dt.day.item(), monthly.time.dt.hour.item()) == (
        ndays // 2 + 1,
        ndays % 2 * 12,
    )
    np.testing.assert_allclose(
        monthly.compute(),
        [[100 / ndays, 100 / ndays, 0, np.nan, np.nan, np.nan, np.nan]],
    )


@pytest.mark.parametrize(
    "bad_interval", [slice(1, None), slice(None, -1), slice(None, None, 2)]
)
def test_monthly_snow_cover_rejects_incomplete_daily_axis(bad_interval):
    time = xr.date_range("1952-01-01T12:00:00", periods=31)[bad_interval]
    snow = xr.DataArray(np.ones(len(time)), dims="time", coords={"time": time})
    with pytest.raises(ValueError, match="complete months of daily snow amount"):
        calc_monthly_snow_cover(snow, xr.DataArray(1.0))


@pytest.mark.parametrize(
    "coords",
    [{}, {"time": xr.date_range("1952-01-01T12:00:00", periods=2)}],
    ids=["no-time-coordinates", "two-days"],
)
def test_monthly_snow_cover_requires_a_daily_time_axis(coords):
    snow = xr.DataArray([1.0, 0.0], dims="time", coords=coords)
    with pytest.raises(ValueError, match="complete months of daily snow amount"):
        calc_monthly_snow_cover(snow, xr.DataArray(1.0))


class TestCalcSnc:
    """Tests for calc_snc()."""

    def test_all_tiles_snowy_equals_tilefrac_sum(self):
        """When all tiles have snow, snc == 100 * sum(tilefrac) * landfrac."""
        tf = np.full((NT, NTILES, NJ, NI), 0.25)  # each tile = 0.25, sum = 1.0
        sn = np.ones((NT, NTILES, NJ, NI))  # all tiles have snow
        tilefrac, snow_tile, landfrac = _make_inputs(tf, sn)

        result = calc_snc(tilefrac, snow_tile, landfrac)

        assert result.dims == ("time", "lat", "lon")
        np.testing.assert_allclose(result.values, 100.0)

    def test_no_snow_returns_zero(self):
        """When no tile has snow, snc == 0."""
        tf = np.full((NT, NTILES, NJ, NI), 0.25)
        sn = np.zeros((NT, NTILES, NJ, NI))  # no snow anywhere
        tilefrac, snow_tile, landfrac = _make_inputs(tf, sn)

        result = calc_snc(tilefrac, snow_tile, landfrac)

        np.testing.assert_allclose(result.values, 0.0)

    def test_partial_snow_coverage(self):
        """Only tiles with snow > 0 contribute to snc."""
        # 4 tiles of equal fraction 0.25; only tile index 0 has snow
        tf = np.full((NT, NTILES, NJ, NI), 0.25)
        sn = np.zeros((NT, NTILES, NJ, NI))
        sn[:, 0, :, :] = 1.0  # only tile 0 has snow
        tilefrac, snow_tile, landfrac = _make_inputs(tf, sn)

        result = calc_snc(tilefrac, snow_tile, landfrac)

        # Only tile 0 (frac=0.25) contributes; landfrac=1 → 25 %
        np.testing.assert_allclose(result.values, 25.0)

    def test_landfrac_scaling(self):
        """snc is scaled by land fraction."""
        tf = np.full((NT, NTILES, NJ, NI), 0.25)
        sn = np.ones((NT, NTILES, NJ, NI))  # all tiles have snow
        lf = np.full((NJ, NI), 0.5)  # 50 % land
        tilefrac, snow_tile, landfrac = _make_inputs(tf, sn, lf)

        result = calc_snc(tilefrac, snow_tile, landfrac)

        # sum(tilefrac) = 1.0; * 0.5 landfrac * 100 = 50 %
        np.testing.assert_allclose(result.values, 50.0)

    def test_no_nan_in_output(self):
        """fillna(0) ensures output contains no NaN values."""
        tf = np.full((NT, NTILES, NJ, NI), 0.25)
        sn = np.ones((NT, NTILES, NJ, NI))
        lf = np.full((NJ, NI), 1.0)
        lf[0, 0] = np.nan  # inject NaN into land fraction
        tilefrac, snow_tile, landfrac = _make_inputs(tf, sn, lf)

        result = calc_snc(tilefrac, snow_tile, landfrac)

        assert not np.any(np.isnan(result.values))

    def test_output_bounds(self):
        """snc values must lie within [0, 100]."""
        rng = np.random.default_rng(0)
        tf = rng.uniform(0, 1, size=(NT, NTILES, NJ, NI))
        # normalise so tile fractions sum to ≤ 1
        tf /= tf.sum(axis=1, keepdims=True).clip(min=1)
        sn = rng.uniform(0, 10, size=(NT, NTILES, NJ, NI))
        lf = rng.uniform(0, 1, size=(NJ, NI))
        tilefrac, snow_tile, landfrac = _make_inputs(tf, sn, lf)

        result = calc_snc(tilefrac, snow_tile, landfrac)

        assert float(result.min()) >= 0.0
        assert float(result.max()) <= 100.0 + 1e-6

    def test_dask_compatible(self):
        """Result can be computed lazily with dask-backed arrays."""
        pytest.importorskip("dask")  # skip if dask not installed

        tf = np.full((NT, NTILES, NJ, NI), 0.25)
        sn = np.ones((NT, NTILES, NJ, NI))
        tilefrac, snow_tile, landfrac = _make_inputs(tf, sn)

        # chunk along the tile dimension
        tilefrac = tilefrac.chunk({"time": 1})
        snow_tile = snow_tile.chunk({"time": 1})

        result = calc_snc(tilefrac, snow_tile, landfrac)

        # result should still be a dask-backed DataArray (lazy)
        assert result.chunks is not None, "result should be dask-backed"
        # and it should compute to the correct value
        np.testing.assert_allclose(result.compute().values, 100.0)

    def test_mismatched_pseudo_level_name_handled(self):
        """snow_tile with a different pseudo-level dim name is handled correctly."""
        times = xr.date_range("2000-01-01", periods=NT, freq="ME")
        tf = xr.DataArray(
            np.full((NT, NTILES, NJ, NI), 0.25),
            dims=["time", "pseudo_level_0", "lat", "lon"],
            coords={"time": times},
        )
        # snow_tile uses a different internal name for the tile dimension
        sn = xr.DataArray(
            np.ones((NT, NTILES, NJ, NI)),
            dims=["time", "tile", "lat", "lon"],
            coords={"time": times},
        )
        lf = xr.DataArray(np.ones((NJ, NI)), dims=["lat", "lon"])

        result = calc_snc(tf, sn, lf)

        np.testing.assert_allclose(result.values, 100.0)


# ---------------------------------------------------------------------------
# Tests for extract_tilefrac
# ---------------------------------------------------------------------------

N_TILES_FX = 17  # CABLE tile count; tile 17 = Ice (sftgif)


class TestExtractTilefrac:
    """Tests for extract_tilefrac(), focusing on the fx (no-time) regression."""

    def _make_tilefrac_with_time(self):
        """tilefrac with dims (time, pseudo_level_0, lat, lon), coords 1-17."""
        times = xr.date_range("2000-01-01", periods=NT, freq="ME")
        data = np.zeros((NT, N_TILES_FX, NJ, NI))
        data[:, 16, :, :] = 0.5  # tile 17 (index 16) = 0.5
        return xr.DataArray(
            data,
            dims=["time", "pseudo_level_0", "lat", "lon"],
            coords={
                "time": times,
                "pseudo_level_0": np.arange(1, N_TILES_FX + 1),
            },
        )

    def _make_tilefrac_without_time(self):
        """tilefrac with dims (pseudo_level_0, lat, lon) — simulates fx after isel(time=0)."""
        data = np.zeros((N_TILES_FX, NJ, NI))
        data[16, :, :] = 0.5  # tile 17 (index 16)
        return xr.DataArray(
            data,
            dims=["pseudo_level_0", "lat", "lon"],
            coords={"pseudo_level_0": np.arange(1, N_TILES_FX + 1)},
        )

    def _landfrac(self):
        return xr.DataArray(np.ones((NJ, NI)), dims=["lat", "lon"])

    def test_int_tilenum_with_time(self):
        """Baseline: selects correct tile when time dim is present."""
        tf = self._make_tilefrac_with_time()
        result = extract_tilefrac(tf, 17, landfrac=self._landfrac())
        # tile 17 fraction 0.5 * landfrac 1.0 * 100 = 50 %
        np.testing.assert_allclose(result.values, 50.0)

    def test_int_tilenum_without_time(self):
        """Regression: selecting tile 17 must work when time dim is absent (fx case).

        Before the fix, dims[1] returned 'lat' instead of 'pseudo_level_0',
        causing KeyError: 17.0 when trying to select lat == 17.0.
        """
        tf = self._make_tilefrac_without_time()
        result = extract_tilefrac(tf, 17, landfrac=self._landfrac())
        np.testing.assert_allclose(result.values, 50.0)

    def test_list_tilenum_without_time(self):
        """List tilenum is summed correctly when time dim is absent."""
        data = np.zeros((N_TILES_FX, NJ, NI))
        data[15, :, :] = 0.3  # tile 16
        data[16, :, :] = 0.2  # tile 17
        tf = xr.DataArray(
            data,
            dims=["pseudo_level_0", "lat", "lon"],
            coords={"pseudo_level_0": np.arange(1, N_TILES_FX + 1)},
        )
        result = extract_tilefrac(tf, [16, 17], landfrac=self._landfrac())
        # (0.3 + 0.2) * 1.0 * 100 = 50 %
        np.testing.assert_allclose(result.values, 50.0)


# ---------------------------------------------------------------------------
# Helpers for calc_rootd
# ---------------------------------------------------------------------------

NT_R = 2  # time steps
N_TILES = 17  # tiles 1-17 (pseudo_level_1 coordinate values)
NJ_R = 3
NI_R = 4


def _make_tilefrac(data):
    """Build a tilefrac DataArray with pseudo_level_1 coords 1-17."""
    times = xr.date_range("2000-01-01", periods=NT_R, freq="ME")
    return xr.DataArray(
        data,
        dims=["time", "pseudo_level_1", "lat", "lon"],
        coords={
            "time": times,
            "pseudo_level_1": np.arange(1, N_TILES + 1),
        },
        attrs={"units": "1"},
    )


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------


class TestCalcRootd:
    """Tests for calc_rootd() — issue #335."""

    def test_vegetated_returns_4p6(self):
        """Grid cells with any vegetated tile (1-13) get 4.6 m."""
        data = np.zeros((NT_R, N_TILES, NJ_R, NI_R))
        data[:, 0, :, :] = 0.5  # tile 1 (index 0) is vegetated
        tilefrac = _make_tilefrac(data)

        result = calc_rootd(tilefrac)

        assert result.dims == ("lat", "lon")
        np.testing.assert_allclose(result.values, 4.6)

    def test_non_veg_land_returns_zero(self):
        """Land cells with only non-veg tiles (14-17) get 0 m."""
        data = np.zeros((NT_R, N_TILES, NJ_R, NI_R))
        data[:, 13, :, :] = 1.0  # tile 14 (index 13) — ice/urban/barren/lake
        tilefrac = _make_tilefrac(data)

        result = calc_rootd(tilefrac)

        assert result.dims == ("lat", "lon")
        np.testing.assert_allclose(result.values, 0.0)

    def test_ocean_returns_nan(self):
        """Cells with all-zero tile fractions (ocean) get NaN (missing)."""
        data = np.zeros((NT_R, N_TILES, NJ_R, NI_R))
        tilefrac = _make_tilefrac(data)

        result = calc_rootd(tilefrac)

        assert result.dims == ("lat", "lon")
        assert np.all(np.isnan(result.values))

    def test_mixed_grid(self):
        """Spatial mix: veg / non-veg land / ocean all in the same array."""
        data = np.zeros((NT_R, N_TILES, NJ_R, NI_R))
        # lat 0: vegetated
        data[:, 0, 0, :] = 0.8  # tile 1
        # lat 1: non-veg land only (tile 14)
        data[:, 13, 1, :] = 1.0
        # lat 2: ocean — all zeros

        tilefrac = _make_tilefrac(data)
        result = calc_rootd(tilefrac)

        np.testing.assert_allclose(result.values[0, :], 4.6)  # veg
        np.testing.assert_allclose(result.values[1, :], 0.0)  # non-veg land
        assert np.all(np.isnan(result.values[2, :]))  # ocean

    def test_veg_appears_in_only_one_timestep(self):
        """Vegetation present in any timestep is enough to report 4.6 m."""
        data = np.zeros((NT_R, N_TILES, NJ_R, NI_R))
        data[0, 2, :, :] = 0.3  # tile 3, timestep 0 only
        tilefrac = _make_tilefrac(data)

        result = calc_rootd(tilefrac)

        np.testing.assert_allclose(result.values, 4.6)

    def test_no_time_dimension_removed(self):
        """Output has no time dimension regardless of input."""
        data = np.zeros((NT_R, N_TILES, NJ_R, NI_R))
        data[:, 0, :, :] = 0.5
        tilefrac = _make_tilefrac(data)

        result = calc_rootd(tilefrac)

        assert "time" not in result.dims

    def test_dask_compatible(self):
        """Function returns a lazy dask-backed array without calling compute."""
        pytest.importorskip("dask")

        data = np.zeros((NT_R, N_TILES, NJ_R, NI_R))
        data[:, 0, :, :] = 0.5
        tilefrac = _make_tilefrac(data).chunk({"time": 1})

        result = calc_rootd(tilefrac)

        assert result.chunks is not None, "result should be dask-backed (lazy)"
        np.testing.assert_allclose(result.compute().values, 4.6)

    def test_pseudo_level_0_without_coord_is_supported(self):
        """Regression: works when tile dimension is pseudo_level_0 with no coord."""
        times = xr.date_range("2000-01-01", periods=NT_R, freq="ME")
        data = np.zeros((NT_R, N_TILES, NJ_R, NI_R))
        data[:, 0, :, :] = 0.5
        tilefrac = xr.DataArray(
            data,
            dims=["time", "pseudo_level_0", "lat", "lon"],
            coords={"time": times},
        )

        result = calc_rootd(tilefrac)

        assert result.dims == ("lat", "lon")
        np.testing.assert_allclose(result.values, 4.6)

    def test_missing_pseudo_level_dimension_raises(self):
        """Defensive path: raise when tilefrac has no pseudo_level dimension."""
        times = xr.date_range("2000-01-01", periods=NT_R, freq="ME")
        data = np.zeros((NT_R, NJ_R, NI_R))
        tilefrac = xr.DataArray(
            data,
            dims=["time", "lat", "lon"],
            coords={"time": times},
        )

        with pytest.raises(ValueError, match="No pseudo_level dimension found"):
            calc_rootd(tilefrac)


# ---------------------------------------------------------------------------
# Tile-weighted helpers: packed (pseudo_level_0) vs split (pseudo_level) files
# ---------------------------------------------------------------------------


class TestTileHelpersDimensionName:
    """Packed UM files name the tile axis ``pseudo_level_0``; split
    ACCESS-ESM1.6 output names it ``pseudo_level``. Results must not depend
    on which one the inputs carry."""

    @staticmethod
    def _inputs(tile_dim):
        rng = np.random.default_rng(0)
        shape = (NT, NTILES, NJ, NI)
        dims = ["time", tile_dim, "lat", "lon"]
        var = xr.DataArray(rng.random(shape), dims=dims)
        tilefrac = xr.DataArray(rng.random(shape), dims=dims)
        landfrac = xr.DataArray(rng.random((NJ, NI)), dims=["lat", "lon"])
        return var, tilefrac, landfrac

    @pytest.mark.parametrize(
        "func",
        [
            weighted_tile_sum,
            calc_mass_pool_kg_m2,
            lambda var, frac, land: calc_cland_with_wood_products(var, var, frac, land),
            lambda var, frac, land: calc_product_pool_kg_m2(var, land),
        ],
        ids=[
            "weighted_tile_sum",
            "calc_mass_pool_kg_m2",
            "calc_cland_with_wood_products",
            "calc_product_pool_kg_m2",
        ],
    )
    def test_split_layout_matches_packed_layout(self, func):
        packed = func(*self._inputs("pseudo_level_0"))
        split = func(*self._inputs("pseudo_level"))

        assert split.dims == ("time", "lat", "lon")
        np.testing.assert_array_equal(split.values, packed.values)

    def test_weighted_tile_sum_explicit_pseudo_level_is_respected(self):
        var, tilefrac, landfrac = self._inputs("pseudo_level_0")
        var = var.rename(pseudo_level_0="pseudo_level_2")

        out = weighted_tile_sum(var, tilefrac, landfrac, pseudo_level="pseudo_level_2")

        assert "pseudo_level_0" in out.dims
        assert "pseudo_level_2" not in out.dims


# ---------------------------------------------------------------------------
# calc_vegheight — issue #749
# ---------------------------------------------------------------------------


class TestCalcVegheight:
    """vegHeight = sum_k(h_k * f_k) / sum_k(f_k) over vegetated tiles 1-13."""

    # One cell: tiles 1 and 6 vegetated, tile 14 (barren) not vegetated.
    HEIGHT = np.arange(1.0, 14.0)  # h_k = k m for PFTs 1-13
    FRAC = np.zeros(17)
    FRAC[[0, 5, 13]] = [0.2, 0.3, 0.5]
    EXPECTED = (1.0 * 0.2 + 6.0 * 0.3) / (0.2 + 0.3)

    @staticmethod
    def _da(values, tile_dim):
        return xr.DataArray(
            np.asarray(values, dtype=float).reshape(1, -1, 1, 1),
            dims=["time", tile_dim, "lat", "lon"],
            coords={tile_dim: np.arange(1, len(values) + 1)},
        )

    def test_packed_layout_pairs_pft_with_its_tile(self):
        """Height on pseudo_level_2 (13) is paired with tilefrac tile k on
        pseudo_level_0 (17), not broadcast into an outer product."""
        height = self._da(self.HEIGHT, "pseudo_level_2")
        tilefrac = self._da(self.FRAC, "pseudo_level_0")

        result = calc_vegheight(height, tilefrac)

        assert result.dims == ("time", "lat", "lon")
        np.testing.assert_allclose(result.values, self.EXPECTED)

    def test_split_layout_matches_packed_layout(self):
        """Split ESM1.6 files put both on pseudo_level (17), height NaN on 14-17."""
        height = self._da(np.r_[self.HEIGHT, [np.nan] * 4], "pseudo_level")
        tilefrac = self._da(self.FRAC, "pseudo_level")

        result = calc_vegheight(height, tilefrac)

        np.testing.assert_allclose(result.values, self.EXPECTED)

    def test_no_vegetation_is_missing(self):
        """Land without vegetated tiles and ocean (NaN fractions) are NaN."""
        height = self._da(self.HEIGHT, "pseudo_level_2")
        bare = np.zeros(17)
        bare[16] = 1.0  # ice only
        for frac in (bare, np.full(17, np.nan)):
            result = calc_vegheight(height, self._da(frac, "pseudo_level_0"))
            assert np.isnan(result.values).all()


class TestProductPools:
    """Wood-harvest product pools are already per land area."""

    _inputs = staticmethod(TestTileHelpersDimensionName._inputs)

    def test_product_pool_is_summed_over_tiles_without_tile_weighting(self):
        """Harvest pools are already per land area: tile fractions must not
        scale them again (they would shrink by the tile's cover)."""
        var, tilefrac, landfrac = self._inputs("pseudo_level_0")

        out = calc_product_pool_kg_m2(var, landfrac)

        np.testing.assert_allclose(
            out.values, (var.sum("pseudo_level_0") / 1000.0 * landfrac).values
        )
        assert not np.allclose(
            out.values, calc_mass_pool_kg_m2(var, tilefrac, landfrac).values
        )

    def test_nland_with_wood_products_weights_only_the_plant_and_soil_pools(self):
        pools, tilefrac, landfrac = self._inputs("pseudo_level_0")
        products = pools * 2.0

        out = calc_nland_with_wood_products(pools, products, tilefrac, landfrac)

        expected = calc_mass_pool_kg_m2(
            pools, tilefrac, landfrac
        ) + calc_product_pool_kg_m2(products, landfrac)
        np.testing.assert_allclose(out.values, expected.values)
