#!/usr/bin/env python

import numpy as np
import xarray as xr

PLEV19_PA = np.array(
    [
        100000,
        92500,
        85000,
        70000,
        60000,
        50000,
        40000,
        30000,
        25000,
        20000,
        15000,
        10000,
        7000,
        5000,
        3000,
        2000,
        1000,
        500,
        100,
    ],
    dtype=float,
)


def _interpolate_pressure_columns(values, pressures):
    """Linearly interpolate the last (model-level) axis to the CMIP plev19 axis."""
    order = np.argsort(pressures, axis=-1)
    pressures = np.take_along_axis(pressures, order, axis=-1)
    values = np.take_along_axis(values, order, axis=-1)
    result = np.empty(values.shape[:-1] + (len(PLEV19_PA),), dtype=float)

    for i, target in enumerate(PLEV19_PA):
        upper = np.clip(np.sum(pressures < target, axis=-1), 1, pressures.shape[-1] - 1)
        lower = upper - 1
        p0 = np.take_along_axis(pressures, lower[..., None], axis=-1)[..., 0]
        p1 = np.take_along_axis(pressures, upper[..., None], axis=-1)[..., 0]
        v0 = np.take_along_axis(values, lower[..., None], axis=-1)[..., 0]
        v1 = np.take_along_axis(values, upper[..., None], axis=-1)[..., 0]
        weight = np.divide(
            target - p0,
            p1 - p0,
            out=np.full_like(p0, np.nan, dtype=float),
            where=p1 != p0,
        )
        result[..., i] = v0 + weight * (v1 - v0)
    return result


def co2_to_plev19(tracer, model_pressure, heaviside):
    """Interpolate ACCESS CO2 mass fraction to plev19 and mask subsurface air.

    The pressure-level Heaviside field is on the UM's staggered latitude grid.
    APP4 interpolates it to the tracer latitude and thresholds it at 0.5.
    """
    level_dims = [
        dim
        for dim in tracer.dims
        if dim in model_pressure.dims and dim not in {"time", "lat", "lon"}
    ]
    if len(level_dims) != 1 or tracer.sizes[level_dims[0]] < 2:
        raise ValueError("CO2 and model pressure need a shared model-level axis")
    level_dim = level_dims[0]

    interpolated = xr.apply_ufunc(
        _interpolate_pressure_columns,
        tracer,
        model_pressure,
        input_core_dims=[[level_dim], [level_dim]],
        output_core_dims=[["plev"]],
        dask="parallelized",
        dask_gufunc_kwargs={
            "output_sizes": {"plev": len(PLEV19_PA)},
            "allow_rechunk": True,
        },
        output_dtypes=[float],
    ).assign_coords(plev=PLEV19_PA)

    pressure_dims = [
        dim
        for dim in heaviside.dims
        if dim not in {"time", "lat", "lat_v", "lon", "lon_u"}
    ]
    if len(pressure_dims) != 1 or heaviside.sizes[pressure_dims[0]] != len(PLEV19_PA):
        raise ValueError("CO2 Heaviside field must have 19 pressure levels")
    air = heaviside.rename({pressure_dims[0]: "plev"}).assign_coords(plev=PLEV19_PA)
    if "lat_v" in air.dims and "lat" in tracer.dims:
        # Use positional xarray indexing so this stays lazy and does not add a
        # SciPy dependency merely for one-dimensional linear interpolation.
        air = air.sortby("lat_v")
        source_lat = air["lat_v"].values
        target_lat = tracer["lat"].values
        if len(source_lat) < 2:
            raise ValueError("CO2 Heaviside latitude grid needs at least two points")
        lower = np.clip(
            np.searchsorted(source_lat, target_lat) - 1, 0, len(source_lat) - 2
        )
        index = xr.DataArray(lower, dims="lat", coords={"lat": tracer["lat"]})
        lower_air = air.isel(lat_v=index).drop_vars("lat_v", errors="ignore")
        upper_air = air.isel(lat_v=index + 1).drop_vars("lat_v", errors="ignore")
        weight = xr.DataArray(
            (target_lat - source_lat[lower])
            / (source_lat[lower + 1] - source_lat[lower]),
            dims="lat",
            coords={"lat": tracer["lat"]},
        )
        air = lower_air + weight * (upper_air - lower_air)
    if "lon_u" in air.dims and "lon" in tracer.dims:
        if air.sizes["lon_u"] != tracer.sizes["lon"]:
            raise ValueError("CO2 and Heaviside longitude grids have different sizes")
        air = air.rename(lon_u="lon").assign_coords(lon=tracer["lon"])

    # Interpolate in float64, but write the tracer's precision (float32 for UM output).
    co2 = (interpolated * (28.97 / 44.01)).where(air > 0.5)
    return co2.astype(tracer.dtype)


def _validate_near_surface_co2_input(tracer, theta_height):
    level_dim = "model_theta_level_number"
    if set(tracer.dims) != {"time", level_dim, "lat", "lon"}:
        raise ValueError("Near-surface CO2 needs the tracer on the UM theta-level grid")
    if set(theta_height.dims) not in ({level_dim}, {"time", level_dim}):
        raise ValueError(
            "Near-surface CO2 needs theta_level_height on the theta-level axis, "
            "optionally repeated along time"
        )
    if tracer.attrs.get("units") not in {"1", "kg kg-1", "kg/kg"}:
        raise ValueError("Near-surface CO2 needs tracer mass mixing ratio units")
    if (
        theta_height.attrs.get("units") != "m"
        or theta_height.attrs.get("positive", "up") != "up"
    ):
        raise ValueError(
            "Near-surface CO2 needs theta_level_height in metres, positive up"
        )


def prepare_near_surface_co2_inputs(ds):
    """Validate and decode each native input before files are concatenated."""
    names = ["fld_s00i252", "theta_level_height"]
    for name in names:
        if name not in ds:
            raise ValueError(
                f"Required native input '{name}' not found for near-surface CO2"
            )
    _validate_near_surface_co2_input(ds[names[0]], ds[names[1]])

    # The raw loader deliberately disables CF decoding. Once xarray combines
    # files, only one set of attributes survives. Decode these fields now so
    # each file's fill values, missing values and packing are handled correctly.
    decoded = xr.decode_cf(ds[names], decode_times=False, decode_coords=False)
    return ds.assign({name: decoded[name].variable for name in names})


def co2_near_surface(tracer, theta_height):
    """Estimate near-surface CO2 from the lowest ACCESS-ESM1.6 theta level.

    The native tracer is a mass mixing ratio. Convert to mole fraction using
    the ACCESS CO2 convention (28.97 / 44.01), then express it in ppm for the
    CMIP near-surface product.
    """
    level_dim = "model_theta_level_number"
    _validate_near_surface_co2_input(tracer, theta_height)
    if theta_height.dims != (level_dim,) or theta_height.size == 0:
        raise ValueError("Near-surface CO2 needs a one-dimensional theta_level_height")
    if not theta_height.get_index(level_dim).equals(tracer.get_index(level_dim)):
        raise ValueError(
            "Near-surface CO2 needs the tracer and height on the same levels"
        )
    heights = theta_height.values
    if (
        not np.issubdtype(heights.dtype, np.number)
        or not np.isfinite(heights).all()
        or np.unique(heights).size != heights.size
    ):
        raise ValueError("Near-surface CO2 needs finite, unique theta-level heights")
    lowest = int(heights.argmin())
    if not np.isclose(heights[lowest], 20.0, rtol=0, atol=0.01):
        raise ValueError("Near-surface CO2 needs the nominal 20 m lowest theta level")

    result = tracer.isel({level_dim: lowest}, drop=True) * (28.97 / 44.01 * 1e6)
    # The source metadata describes a mass fraction on hybrid model levels.
    result.attrs = {}
    return result


#
# Utilities
# ----------------------------------------------------------------------


def level_to_height(ds):
    """
    Transform model level indices to height coordinates.

    Converts from level dimension to height dimension by using stored height values
    and updating dimension coordinates accordingly.

    Parameters
    ----------
    ds : xarray.Dataset
        Dataset with model level coordinates

    Returns
    -------
    xarray.Dataset
        Dataset with height coordinate dimension
    """
    # Handle level coordinate transformation
    if "theta_level_height" in ds:
        ds = (
            ds.assign_coords({"lev": ds["theta_level_height"]})
            .swap_dims({"model_theta_level_number": "lev"})
            .drop_vars(
                ["theta_level_height", "model_theta_level_number"], errors="ignore"
            )
        )
    elif "rho_level_height" in ds:
        ds = (
            ds.assign_coords({"lev": ds["rho_level_height"]})
            .swap_dims({"model_rho_level_number": "lev"})
            .drop_vars(["rho_level_height", "model_rho_level_number"], errors="ignore")
        )
    return ds


def cli_level_to_height(ds):
    # Handle level coordinate transformation
    if "theta_level_height" in ds:
        ds = (
            ds.assign_coords({"lev": ds["theta_level_height"]})
            .swap_dims({"model_theta_level_number": "lev"})
            .drop_vars(
                ["theta_level_height", "model_theta_level_number"], errors="ignore"
            )
        )
    return ds


def clw_level_to_height(ds):
    return cli_level_to_height(ds)


def cl_level_to_height(ds):
    ds = cli_level_to_height(ds)
    if "cl" in ds:
        ds["cl"] = ds["cl"] * 100
    return ds


def cloud_condensate_level_to_height(ds, cmor_name, convective_field):
    """Add the convective field to the renamed large-scale field on theta levels."""
    large_scale = ds[cmor_name]
    total = (large_scale + ds[convective_field]).assign_attrs(large_scale.attrs)
    return cli_level_to_height(ds.assign({cmor_name: total}))


#: What each stagger point is called in the output file's ``comment``. The keys
#: are the internal grid keys; the values are the names the UM uses for the
#: points, so a reader of the file is not shown our configuration vocabulary
#: (and renaming a key later does not rewrite published metadata).
GRID_KEY_POINT_NAMES = {
    "default": "theta",
    "U": "u",
    "V": "v",
    "other": "uv",
}

#: The atmosphere stagger points, using the same keys as
#: :func:`access_moppy.utilities.resolve_atmosphere_grid_key`.
ATMOS_GRID_KEYS = tuple(GRID_KEY_POINT_NAMES)


def calculate_areacella(grid_key="default", nlat=145, nlon=192, earth_radius=6371000.0):
    """
    Calculate atmospheric grid cell area (areacella) for ACCESS-ESM1.5 and ACCESS-ESM1.6.

    This function computes the area of each grid cell on a regular latitude-longitude
    grid using spherical geometry. The calculation is optimized for xarray and dask.

    Parameters
    ----------
    grid_key : {"default", "U", "V", "other"}, default "default"
        The stagger point to build the grid for, named with the same keys as
        :func:`access_moppy.utilities.resolve_atmosphere_grid_key`:

        - ``"default"`` -- theta (mass) points, ``lat``/``lon``
        - ``"U"``       -- ``lat``/``lon_u``   (staggered in longitude)
        - ``"V"``       -- ``lat_v``/``lon``   (staggered in latitude)
        - ``"other"``   -- ``lat_v``/``lon_u`` (staggered in both)

        ACCESS writes atmosphere fields on all four points and CMIP7 registers
        a separate grid label for each, so a cell measure is only usable by the
        fields written on the same point.
    nlat : int, default 145
        Number of *theta* latitude points (ACCESS-ESM1.5/1.6: 145).  The
        staggered ``lat_v`` rows are derived from these and there is one fewer
        of them, so ``"V"`` and ``"other"`` return ``nlat - 1`` rows.
    nlon : int, default 192
        Number of longitude points (ACCESS-ESM1.5/1.6: 192)
    earth_radius : float, default 6371000.0
        Earth radius in meters

    Returns
    -------
    areacella : xarray.Dataset
        Grid cell areas in m² with dimensions (lat, lon) as a Dataset

    Notes
    -----
    This function is specifically designed for ACCESS-ESM1.5 and ACCESS-ESM1.6
    which use a regular lat-lon grid with nlat=145 and nlon=192.

    The area calculation uses the formula:
    area = 2π * R² * Δ(sin(lat)) / nlon

    where R is Earth's radius and Δ(sin(lat)) is the difference in sine
    of latitude bounds for each grid cell.

    The theta rows run pole to pole, so the first and last are half cells
    centred on the poles; the ``lat_v`` rows sit half a cell north of them, so
    all of them are full cells.  Either way the rows tile the sphere exactly
    and the areas sum to 4πR².
    """

    if grid_key not in ATMOS_GRID_KEYS:
        raise ValueError(
            f"Unknown atmosphere grid_key {grid_key!r}. "
            f"Expected one of {list(ATMOS_GRID_KEYS)}."
        )

    theta_lat = np.linspace(-90, 90, nlat)
    theta_lon = np.linspace(0, 360, nlon, endpoint=False)

    # lat_v sits midway between the theta rows; lon_u half a cell east of the
    # theta columns. The longitude offset leaves the areas untouched but not the
    # coordinates, and downstream tools match a measure to its data on both.
    lat_vals = (
        (theta_lat[:-1] + theta_lat[1:]) * 0.5
        if grid_key in ("V", "other")
        else theta_lat
    )
    lon_vals = (
        theta_lon + (360.0 / nlon) * 0.5 if grid_key in ("U", "other") else theta_lon
    )
    nrows = lat_vals.size

    # Create latitude coordinates from -90 to +90
    lat = xr.DataArray(
        lat_vals,
        dims=["lat"],
        attrs={
            "units": "degrees_north",
            "standard_name": "latitude",
            "long_name": "latitude",
        },
    )

    # Create longitude coordinates from 0 to 360 (excluding 360)
    lon = xr.DataArray(
        lon_vals,
        dims=["lon"],
        attrs={
            "units": "degrees_east",
            "standard_name": "longitude",
            "long_name": "longitude",
        },
    )

    # Calculate latitude bounds for area computation
    # Use dask-compatible operations
    lat_vals = lat.values
    lat_bnds = np.zeros((nrows, 2))

    # Set boundary conditions
    lat_bnds[0, 0] = -90.0  # South pole
    lat_bnds[-1, 1] = 90.0  # North pole

    # Calculate mid-points between latitude centers for interior bounds
    lat_bnds[1:, 0] = (lat_vals[:-1] + lat_vals[1:]) * 0.5
    lat_bnds[:-1, 1] = lat_bnds[1:, 0]

    # Convert to radians for area calculation
    lat_bnds_rad = np.radians(lat_bnds)

    # Calculate area using spherical geometry formula
    # area = 2π * R² * Δ(sin(lat)) / nlon
    delta_sin_lat = np.diff(np.sin(lat_bnds_rad), axis=1).squeeze()
    area_1d = 2 * np.pi * earth_radius**2 * delta_sin_lat / nlon

    # Create xarray DataArray and broadcast to full 2D grid
    areacella = xr.DataArray(
        area_1d,
        coords={"lat": lat},
        dims=["lat"],
        attrs={
            "units": "m2",
            "standard_name": "cell_area",
            "long_name": "Grid-Cell Area for Atmospheric Grid Variables",
        },
    )

    # Broadcast to 2D grid (lat, lon) - this creates a lazy dask array
    areacella_2d = areacella.broadcast_like(
        xr.DataArray(
            np.ones((nrows, nlon)), coords={"lat": lat, "lon": lon}, dims=["lat", "lon"]
        )
    )

    # Ensure proper attributes are maintained
    areacella_2d.attrs.update(
        {
            "units": "m2",
            "standard_name": "cell_area",
            "long_name": "Grid-Cell Area for Atmospheric Grid Variables",
            "comment": f"Calculated for {nrows}x{nlon} regular grid ({GRID_KEY_POINT_NAMES[grid_key]} points) with Earth radius {earth_radius} m",
        }
    )

    # Return as Dataset for use in internal calculations
    return xr.Dataset({"areacella": areacella_2d})
