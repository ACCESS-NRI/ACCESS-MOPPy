#!/usr/bin/env python

import numpy as np
import xarray as xr

from access_moppy.derivations.calc_utils import (
    _mask_missing_values_for_reduction,
    _monthly_midpoint_coord,
)


def mask_land(var, landfrac):
    """Keep a field where native land fraction is positive; mask ocean cells.

    ``landfrac`` can also be surface tile fractions: their sum is positive
    only on land. This supports daily files that carry tiles but no land fraction.

    This only selects the domain: it neither weights nor divides coastal
    values by land fraction. Use it for fields shared across the atmospheric
    grid cell, such as UM downwelling shortwave radiation, not to convert a
    mixed land/ocean surface flux into a land-only flux.
    """
    if any("pseudo_level" in dim for dim in landfrac.dims):
        landfrac = landfrac.sum(_tile_dim(landfrac), min_count=1)
    if not set(landfrac.dims).issubset(var.dims):
        raise ValueError("Land fraction must use the field's grid dimensions.")
    var, landfrac = xr.align(var, landfrac, join="exact", copy=False)
    return var.where(landfrac > 0)


def calc_monthly_snow_cover(snow, tilefrac):
    """Estimate land snow cover as the percentage of days with grid-cell snow."""
    if "time" not in snow.coords or snow["time"].size < 3:
        raise ValueError(
            "Monthly snow cover requires complete months of daily snow amount"
        )

    source_time = snow["time"]
    time = source_time
    if np.issubdtype(time.dtype, np.number):
        time = xr.decode_cf(xr.Dataset(coords={"time": time}))["time"]
    days = time.dt.day.values
    if (
        xr.infer_freq(time) != "D"
        or days[0] != 1
        or days[-1] != time.dt.days_in_month.values[-1]
    ):
        raise ValueError(
            "Monthly snow cover requires complete months of daily snow amount"
        )

    # Waiting until month-end to test for snow makes a brief event look like
    # a whole month of snow. Make the presence test on each day first.
    snow = _mask_missing_values_for_reduction(snow)
    tilefrac = _mask_missing_values_for_reduction(tilefrac)
    snowy_day = (snow > 0).where(np.isfinite(snow))
    daily = mask_land(snowy_day, tilefrac).assign_coords(time=time)
    # A missing day leaves that cell's monthly percentage unknown.
    monthly = 100.0 * daily.resample(time="MS").mean(skipna=False, keep_attrs=False)
    monthly = monthly.assign_coords(time=_monthly_midpoint_coord(monthly["time"]))
    monthly.attrs["units"] = "%"
    monthly["time"].attrs = source_time.attrs.copy()
    monthly["time"].encoding = {
        key: source_time.encoding[key]
        for key in ("units", "calendar")
        if key in source_time.encoding
    }
    return monthly


def land_tile_mean(var, tilefrac, landfrac=None):
    """Average native tile values over land, optionally convert to whole-cell area.

    Tile fractions describe the land portion and are normalised over all tiles.
    Missing values on occupied tiles propagate; unoccupied tiles contribute zero.
    Without ``landfrac``, ocean cells are missing. With it, values are multiplied
    by the land fraction and pure-ocean cells are zero (e.g. grid-cell tran).
    """
    dim = _tile_dim(tilefrac)
    var_dim = _tile_dim(var)
    if var_dim != dim:
        var = var.rename({var_dim: dim})
    if not set(tilefrac.dims).issubset(var.dims):
        raise ValueError("Tile fractions must use the field's grid dimensions.")
    var, tilefrac = xr.align(var, tilefrac, join="exact", copy=False)
    total = tilefrac.sum(dim, skipna=False)
    result = (var * tilefrac).where(tilefrac > 0, 0).sum(dim, skipna=False)
    result = result / total.where(total > 0)
    if landfrac is not None:
        if not set(landfrac.dims).issubset(result.dims):
            raise ValueError("Land fraction must use the field's grid dimensions.")
        result, landfrac = xr.align(result, landfrac, join="exact", copy=False)
        result = (result * landfrac).where(landfrac != 0, 0)
    return result


def calc_land_sbl(sublimation, tilefrac, snow):
    """Land-area sublimation; missing over ocean and snow-free land (LImon.sbl)."""
    result = land_tile_mean(sublimation, tilefrac)
    return result.where(land_tile_mean(snow, tilefrac) > 0)


def calc_snc(tilefrac, snow_tile, landfrac):
    """
    Calculate snow area fraction (snc) as a percentage of grid-cell area.

    Sums the tile fractions for tiles that have any snow present during the
    month, then scales by land fraction to express as a fraction of total
    grid-cell area.  Equivalent to the approach discussed in issue #323:
    ``100 * sum(tilefrac where snow_tile > 0) * landfrac``.

    Parameters
    ----------
    tilefrac : xarray.DataArray
        Tile fraction variable (fractional, 0-1) with a pseudo-level dimension.
        Corresponds to STASH ``fld_s03i317``.
    snow_tile : xarray.DataArray
        Monthly snow amount on tiles (kg m-2) with the same pseudo-level
        dimension.  Corresponds to STASH ``fld_s08i236``.
    landfrac : xarray.DataArray
        Land area fraction (fractional, 0-1).  Corresponds to STASH
        ``fld_s03i395``.

    Returns
    -------
    xarray.DataArray
        Snow area fraction as a percentage (0-100 %).
    """
    # pseudo_level = tilefrac.dims[1]
    # snow_tile = snow_tile.rename({snow_tile.dims[1]: pseudo_level})
    pseudo_level = next(d for d in tilefrac.dims if "pseudo_level" in d)
    snow_tile_pseudo = snow_tile.dims[list(tilefrac.dims).index(pseudo_level)]
    snow_tile = snow_tile.rename({snow_tile_pseudo: pseudo_level})
    # mask tile fractions to tiles with snow present then sum over tiles
    snc = tilefrac.where(snow_tile > 0.0, other=0.0).sum(dim=pseudo_level)
    # scale by land fraction and convert to percentage
    return (snc * landfrac * 100.0).fillna(0)


def extract_tilefrac(tilefrac, tilenum, landfrac=None, lev=None):
    """
    Calculates the land fraction of a specific tile type as a percentage.

    This function extracts the fractional coverage of specific land tile types
    (e.g., crops, grass, forests) and converts the result to percentage values.
    The calculation accounts for the overall land fraction to provide accurate
    tile coverage relative to the total grid cell area.

    Parameters
    ----------
    tilefrac : xarray.DataArray
        Tile fraction variable containing fractional coverage for each tile type.
        Must have a pseudo-level dimension representing different tile types.
    tilenum : int or list of int
        Tile number(s) to extract:
        - int: Extract single tile type
        - list: Extract and sum multiple tile types
    landfrac : xarray.DataArray, optional
        Land fraction variable (fractional, 0-1) representing the proportion
        of each grid cell that is land. Required for proper calculation.
    lev : str, optional
        Name of vegetation type key from mod_mapping dictionary to add as a
        dimension to output array. Used for CMOR character-type variables.
        Examples: "typebare", "typecrop", "typetree", etc.

    Returns
    -------
    xarray.DataArray
        Land fraction of specified tile type(s) as percentage (0-100%).
        - Units: % (percentage)
        - Missing values filled with 0
        - Represents tile coverage relative to total grid cell area
        - If lev is specified, includes additional dimension with vegetation type label

    Raises
    ------
    Exception
        If tilenum is not int or list, or if landfrac is None.

    Examples
    --------
    Extract crop fraction as percentage:

    >>> crop_percent = extract_tilefrac(tilefrac, 9, landfrac)

    Extract combined grass types with vegetation type dimension:

    >>> grass_percent = extract_tilefrac(tilefrac, [6, 7], landfrac, lev="typenatgr")

    Notes
    -----
    - Output is converted to percentage (0-100%) for CMIP compliance
    - Multiple tile types are summed before percentage calculation
    - Result represents actual land coverage accounting for land/ocean fraction
    - Missing values are filled with zeros for consistent output
    - When lev is specified, creates dimension for CMOR character-type output
    """
    # Vegetation type mapping for CMOR character variables
    # mod_mapping = {
    #    "typebare": "bare_ground",
    #    "typeburnt": "burnt_vegetation",
    #    "typec3pft": "c3_plant_functional_types",
    #    "typec3crop": "crops_of_c3_plant_functional_types",
    #    "typec3natg": "natural_grasses_of_c3_plant_functional_types",
    #    "typec3pastures": "pastures_of_c3_plant_functional_types",
    #    "typec4pft": "c4_plant_functional_types",
    #    "typec4crop": "crops_of_c4_plant_functional_types",
    #    "typec4natg": "natural_grasses_of_c4_plant_functional_types",
    #    "typec4pastures": "pastures_of_c4_plant_functional_types",
    #    "typecloud": "cloud",
    #    "typecrop": "crops",
    #    "typefis": "floating_ice_shelf",
    #    "typegis": "grounded_ice_sheet",
    #    "typeland": "land",
    #    "typeli": "land_ice",
    #    "typemp": "sea_ice_melt_pond",
    #    "typenatgr": "natural_grasses",
    #    "typenwd": "herbaceous_vegetation",
    #    "typepasture": "pastures",
    #    "typepdec": "primary_deciduous_trees",
    #    "typepever": "primary_evergreen_trees",
    #    "typeresidual": "residual",
    #    "typesdec": "secondary_deciduous_trees",
    #    "typesea": "sea",
    #    "typesever": "secondary_evergreen_trees",
    #    "typeshrub": "shrubs",
    #    "typesi": "sea_ice",
    #    "typesirdg": "sea_ice_ridges",
    #    "typetree": "trees",
    #    "typeveg": "vegetation",
    #    "typewetla": "wetland",
    # }

    pseudo_level = next(d for d in tilefrac.dims if "pseudo_level" in d)
    tilefrac = tilefrac.rename({pseudo_level: "pseudo_level"})
    if isinstance(tilenum, int):
        vout = tilefrac.sel(pseudo_level=tilenum)
    elif isinstance(tilenum, list):
        vout = tilefrac.sel(pseudo_level=tilenum).sum(dim="pseudo_level")
    else:
        raise Exception("E: tile number must be an integer or list")
    if landfrac is None:
        raise Exception("E: landfrac not defined")

    # Convert to percentage
    vout = vout * landfrac * 100.0

    # TODO: Revisit adding vegetation type dimension
    # Add vegetation type dimension if requested
    #    if lev:
    #        if lev not in mod_mapping:
    #            raise Exception(f"E: vegetation type '{lev}' not found in mod_mapping")
    #
    #        # Create character coordinate for the type dimension
    #        type_string = mod_mapping[lev]
    #        strlen = len(type_string)
    #
    #        # Convert string to character array for NetCDF
    #        char_data = np.array([c.encode("utf-8") for c in type_string], dtype="S1")
    #
    #        # Import xarray locally
    #        import xarray as xr
    #
    #        # Create 2D character array: typebare(typebare=1, strlen=N)
    #        char_2d = char_data.reshape(1, -1)
    #
    #        # Add both the type dimension and strlen dimension to the data variable
    #        vout = vout.expand_dims(dim={lev: 1, "strlen": strlen})
    #
    #        # Create character coordinate as a proper 2D character array
    #        type_coord = xr.DataArray(
    #            char_2d,
    #            dims=[lev, "strlen"],
    #            coords={
    #                lev: [0],  # Single index for the type dimension
    #                "strlen": np.arange(strlen),
    #            },
    #            attrs={"long_name": "surface type", "standard_name": "area_type"},
    #        )
    #
    #        # Assign the character coordinate to the type dimension
    #        vout = vout.assign_coords({lev: type_coord})

    return vout.fillna(0)


# CABLE 2025.11.000, cable_parameters.F90: soil%zse (layer thickness, m).
# https://github.com/CABLE-LSM/CABLE/blob/15f639dd33dfb15819304332d72c2b405b51b85e/src/offline/cable_parameters.F90#L1240
# These are model interfaces, not extrapolations from coordinate centres.
CABLE_SOIL_INTERFACES = (0.0, 0.022, 0.080, 0.234, 0.643, 1.728, 4.600)


def cable_soil_geometry(levels):
    """Return centres and bounds (m) for validated CABLE layer numbers."""
    import numpy as np

    levels = np.asarray(levels)
    if (
        levels.ndim != 1
        or not len(levels)
        or not np.isin(levels, np.arange(1, 7)).all()
        or (levels[1:] <= levels[:-1]).any()
    ):
        raise ValueError("CABLE soil levels must be unique increasing integers in 1..6")
    indices = levels.astype(int) - 1
    edges = np.asarray(CABLE_SOIL_INTERFACES)
    bounds = np.column_stack((edges[indices], edges[indices + 1]))
    return bounds.mean(axis=1), bounds


def _soil_levels(soilvar, dim="soil_model_level_number"):
    """Read explicit layer labels, or the ordered model layers if unlabelled."""
    import numpy as np

    levels = (
        soilvar[dim].values
        if dim in soilvar.coords
        else np.arange(1, soilvar.sizes[dim] + 1)
    )
    cable_soil_geometry(levels)  # reject unknown or ambiguous layers
    return levels


def _with_soil_depth(soilvar, dim="soil_model_level_number"):
    """Replace CABLE layer numbers with physical layer centres."""
    if dim not in soilvar.dims:
        return soilvar
    centres, _ = cable_soil_geometry(_soil_levels(soilvar, dim))
    result = (
        soilvar.assign_coords(depth=(dim, centres))
        .swap_dims({dim: "depth"})
        .drop_vars(dim, errors="ignore")
    )
    result.depth.attrs["units"] = "m"
    return result


def calc_topsoil(soilvar):
    """Integrate layer water mass over 0–10 cm of the CABLE soil column.

    Each input is the mass per unit area of its complete model layer. The
    first two layers span 0–8 cm; take 2/15.4 of layer three, assuming uniform
    water content within that layer. Missing contributing layers propagate;
    layers below 10 cm are irrelevant, including their missing values.
    """
    import numpy as np
    import xarray as xr

    dim = "soil_model_level_number"
    levels = _soil_levels(soilvar)
    if not np.isin([1, 2, 3], levels).all():
        raise ValueError("Top-10cm soil water requires CABLE layers 1, 2 and 3")
    _, bounds = cable_soil_geometry(levels)
    fractions = np.maximum(0, np.minimum(bounds[:, 1], 0.1) - bounds[:, 0])
    fractions /= bounds[:, 1] - bounds[:, 0]
    contributing = np.flatnonzero(fractions > 0)
    selected = soilvar.isel({dim: contributing})
    weights = xr.DataArray(fractions[contributing], dims=dim)
    return (selected * weights).sum(dim, skipna=False, keep_attrs=True)


def calc_landcover(tilefrac, landfrac, model):
    """
    Calculate land cover fraction variable as percentage with vegetation type labels.

    This function computes land cover fractions by combining tile fractions with
    land fractions, converts the result to percentage values, and assigns
    meaningful vegetation type names based on the specified land surface model.

    Parameters
    ----------
    tilefrac : xarray.DataArray
        Tile fraction variable (fractional, 0-1) with a pseudo-level dimension
        representing the different vegetation/land cover types.
    landfrac : xarray.DataArray
        Land fraction variable (fractional, 0-1) representing the proportion
        of each grid cell that is land.
    model : str
        Name of land surface model to retrieve vegetation type definitions:
        - "cable": CABLE land surface model (17 vegetation types)
        - "cmip6": CMIP6 standard land categories (4 categories)

    Returns
    -------
    xarray.DataArray
        Land cover fraction variable as percentage (0-100%).
        - Units: % (percentage)
        - Coordinates: Includes 'type' dimension with descriptive names
        - Missing values filled with 0
        - Represents land cover relative to total grid cell area

    Examples
    --------
    Calculate CABLE vegetation fractions as percentage:

    >>> landcover_pct = calc_landcover(tilefrac, landfrac, model="cable")

    Calculate CMIP6 land categories as percentage:

    >>> landcover_pct = calc_landcover(tilefrac, landfrac, model="cmip6")

    Notes
    -----
    - Output is converted to percentage (0-100%) for CMIP compliance
    - Vegetation type coordinate provides human-readable category names
    - CABLE model includes 17 vegetation types (forests, grasses, crops, etc.)
    - CMIP6 model includes 4 broad categories (primary/secondary land, pastures, crops, urban)
    - Result represents actual land coverage accounting for land/ocean fraction
    - Missing values are filled with zeros for consistent output

    Vegetation Types by Model:
    - CABLE: Evergreen/Deciduous Forests, Shrub, C3/C4 Grass, Crops, Tundra, etc.
    - CMIP6: Primary/Secondary Land, Pastures, Crops, Urban
    """
    land_tiles = {
        "cmip6": ["primary_and_secondary_land", "pastures", "crops", "urban"],
        "cable": [
            "Evergreen_Needleleaf",
            "Evergreen_Broadleaf",
            "Deciduous_Needleleaf",
            "Deciduous_Broadleaf",
            "Shrub",
            "C3_grass",
            "C4_grass",
            "Tundra",
            "C3_crop",
            "C4_crop",
            "Wetland",
            "",
            "",
            "Barren",
            "Urban",
            "Lakes",
            "Ice",
        ],
    }

    vegtype = land_tiles[model]
    pseudo_level = tilefrac.dims[1]
    # convert to percentage
    vout = (tilefrac * landfrac).fillna(0) * 100.0
    # Rename to "type" — the CMIP out_name for the vegtype axis — so the
    # transpose logic in the CMORiser finds the dimension by its expected name.
    vout = vout.rename({pseudo_level: "type"})
    vout["type"] = vegtype
    vout["type"].attrs["units"] = ""
    return vout


def _tile_dim(tilefrac):
    """Name of the tile axis of *tilefrac*.

    Packed UM files number their pseudo-level axes (``pseudo_level_0`` for
    the 17 surface tiles); split ACCESS-ESM1.6 output names it ``pseudo_level``.
    """
    return next(d for d in tilefrac.dims if "pseudo_level" in d)


def weighted_tile_sum(
    var, tilefrac, landfrac=1.0, pseudo_level=None, *, land_only=False
):
    """
    Returns variable weighted by tile fractions and summed over tiles.

    This function performs tile-weighted integration by multiplying each tile
    value by its fractional coverage, summing across all tiles, and scaling
    by land fraction to get the grid-cell integrated value.

    Parameters
    ----------
    var : xarray.DataArray
        Variable to process defined over tiles.
    tilefrac : xarray.DataArray
        Variable defining tiles' fractions.
    landfrac : xarray.DataArray or float, optional
        Land fraction (default is 1.0).
    pseudo_level : str, optional
        Tile dimension to sum over. Defaults to the tile axis of *tilefrac*.
    land_only : bool, optional
        Keep cells with occupied land tiles and require all their values.
        Missing values on zero-weight tiles contribute zero.

    Returns
    -------
    xarray.DataArray
        Tile-weighted and land-fraction scaled variable.
    """
    if pseudo_level is None:
        pseudo_level = _tile_dim(tilefrac)
    vout = var * tilefrac
    if land_only:
        occupied = (tilefrac > 0).any(dim=pseudo_level)
        vout = vout.where(tilefrac != 0, 0).sum(dim=pseudo_level, skipna=False)
        return vout.where(occupied) * landfrac
    return vout.sum(dim=pseudo_level) * landfrac


def calc_vegheight(height, tilefrac):
    """
    Calculate vegetation height averaged over the vegetated fraction of a cell.

    CMIP defines vegHeight as ``area: mean where vegetation (mask=vegFrac)``::

        vegHeight = sum_k(h_k * f_k) / sum_k(f_k),  k = vegetated tiles 1-13

    Canopy height (``fld_s03i319``) and tile fraction (``fld_s03i317``) carry
    different tile axes in packed UM files (``pseudo_level_2`` with 13 PFTs vs
    ``pseudo_level_0`` with 17 tiles), so tiles are paired by position.

    Parameters
    ----------
    height : xarray.DataArray
        Canopy height per PFT (m), STASH ``fld_s03i319``.
    tilefrac : xarray.DataArray
        Tile fractions (0-1), STASH ``fld_s03i317``.

    Returns
    -------
    xarray.DataArray
        Vegetation height (m); NaN where the cell has no vegetation.
    """
    veg_tiles = slice(0, 13)
    tile_dim = _tile_dim(tilefrac)
    height_dim = _tile_dim(height)
    frac = tilefrac.isel({tile_dim: veg_tiles}).drop_vars(tile_dim, errors="ignore")
    height = (
        height.isel({height_dim: veg_tiles})
        .drop_vars(height_dim, errors="ignore")
        .rename({height_dim: tile_dim})
    )
    vegfrac = frac.sum(dim=tile_dim)
    return (height * frac).sum(dim=tile_dim) / vegfrac.where(vegfrac > 0)


def calc_cland_with_wood_products(carbon_pools_sum, wood_pools_sum, tilefrac, landfrac):
    """
    Calculate total land carbon including wood products with correct weighting.

    Parameters:
    - carbon_pools_sum: Sum of variables 851-860 (to be weighted by tilefrac)
    - wood_pools_sum: Sum of variables 898-900 (no tilefrac weighting)
    - tilefrac, landfrac: Weighting variables
    """
    pseudo_level = _tile_dim(tilefrac)

    # Carbon pools: multiply by tilefrac then sum over tiles
    carbon_weighted = carbon_pools_sum * tilefrac
    carbon_sum = carbon_weighted.sum(dim=pseudo_level)

    # Wood products: sum over tiles only (no tilefrac multiplication)
    wood_sum = wood_pools_sum.sum(dim=pseudo_level)

    # Combine and apply land fraction, convert to kg m-2 (divide by 1000)
    total = ((carbon_sum + wood_sum) / 1000.0) * landfrac

    return total


def calc_product_pool_kg_m2(var, landfrac):
    """
    Calculate a wood-harvest product pool in kg m-2 (cProduct, nProduct).

    CABLE's land-use change adds the wood lost by a shrinking tile to the
    tile's harvest pools as ``wood density × (old fraction - new fraction)``,
    so the pools (s03i898-900 for carbon, s03i901-903 for nitrogen) are
    already per unit of land area. They are summed over tiles without the
    tile-fraction weighting the other pools need.

    Parameters
    ----------
    var : xarray.DataArray
        Product pool (in g m-2) on the tile axis.
    landfrac : xarray.DataArray
        Land fraction (fractional, 0-1).

    Returns
    -------
    xarray.DataArray
        Product pool in kg m-2.
    """
    return (var.sum(dim=_tile_dim(var)) / 1000.0) * landfrac


def calc_mass_pool_kg_m2(var, tilefrac, landfrac):
    """
    Calculate mass pool variable (carbon, nitrogen, etc.) with unit conversion to kg m-2.

    This function provides a generalized calculation for any mass pool variable
    that requires tile weighting, spatial integration, and unit conversion.

    Parameters
    ----------
    var : xarray.DataArray
        Mass pool variable (in g m-2) to be weighted by tilefrac and converted.
        Must have a pseudo-level dimension representing tiles.
    tilefrac : xarray.DataArray
        Variable defining tiles' fractions (fractional, 0-1).
    landfrac : xarray.DataArray
        Land fraction (fractional, 0-1).

    Returns
    -------
    xarray.DataArray
        Mass pool variable in kg m-2, weighted by tile fractions and land fraction.
    """
    pseudo_level = _tile_dim(tilefrac)

    # Weight by tilefrac then sum over tiles
    weighted = var * tilefrac
    summed = weighted.sum(dim=pseudo_level)

    # Apply land fraction and convert to kg m-2 (divide by 1000)
    result = (summed / 1000.0) * landfrac
    return result


def calc_carbon_pool_kg_m2(var, tilefrac, landfrac):
    """
    Calculate individual carbon pool variable with unit conversion to kg m-2.

    This function is an alias for calc_mass_pool_kg_m2 to maintain backward
    compatibility with existing carbon pool calculations.

    Parameters
    ----------
    var : xarray.DataArray
        Carbon pool variable (to be weighted by tilefrac and converted).
    tilefrac : xarray.DataArray
        Variable defining tiles' fractions.
    landfrac : xarray.DataArray
        Land fraction variable.

    Returns
    -------
    xarray.DataArray
        Carbon pool variable in kg m-2.
    """
    return calc_mass_pool_kg_m2(var, tilefrac, landfrac)


# Alias for nitrogen pools - same calculation as carbon pools
calc_nitrogen_pool_kg_m2 = calc_mass_pool_kg_m2

# Total land nitrogen including wood products - same calculation as cLand
calc_nland_with_wood_products = calc_cland_with_wood_products


def _esm16_frozen_water_layers(water, frozen_fraction, porosity):
    """Recover native ACCESS-ESM1.6 ice mass without changing its land domain.

    UM7 a1fd578, cable_implicit_driver.F90:548-590, writes STHF as ice
    volume / smvcst, not an ice fraction of total water mass. Where smvcst
    is zero (permanent ice in production), it leaves ice volume unnormalised.
    CABLE 15f639d uses density_ice=921 kg m-3. Both conversions are linear,
    so they also apply to time-averaged STHF with this fixed native ancillary.
    """
    import numpy as np
    import xarray as xr

    dim = "soil_model_level_number"
    if dim not in water.dims or set(water.dims) != set(frozen_fraction.dims):
        raise ValueError(
            "Soil water and frozen fraction must share soil-layer dimensions"
        )
    if set(porosity.dims) != {"lat", "lon"}:
        raise ValueError("Native soil porosity must have only lat and lon dimensions")
    for axis in porosity.dims:
        if axis not in water.coords or axis not in porosity.coords:
            raise ValueError(
                "Native porosity and soil water need explicit lat/lon coordinates"
            )
    water, frozen_fraction, porosity = xr.align(
        water, frozen_fraction, porosity, join="exact", copy=False
    )
    _, bounds = cable_soil_geometry(_soil_levels(water))
    thickness = xr.DataArray(
        bounds[:, 1] - bounds[:, 0],
        dims=dim,
        coords={dim: water[dim]} if dim in water.coords else None,
    )
    valid_porosity = np.isfinite(porosity) & (porosity >= 0) & (porosity <= 1)
    scale = xr.where(porosity > 0, porosity, 1.0).where(valid_porosity)
    frozen = frozen_fraction * thickness * scale * 921.0
    valid = (
        np.isfinite(water)
        & (water >= 0)
        & np.isfinite(frozen_fraction)
        & (frozen_fraction >= 0)
        # Independent float32 diagnostics can differ by a few rounding units.
        & (frozen <= water + abs(water) * 1e-6 + 1e-6)
    )
    frozen = frozen.where(valid).clip(max=water)
    frozen.attrs = {"units": "kg m-2"}
    return frozen.transpose(*water.dims)


def calc_esm16_mrfso(water, frozen_fraction, porosity):
    """Sum native frozen mass over all six CABLE layers; require every layer."""
    import numpy as np

    if not np.array_equal(_soil_levels(water), np.arange(1, 7)):
        raise ValueError("Total frozen soil water requires all six CABLE layers")
    return _esm16_frozen_water_layers(water, frozen_fraction, porosity).sum(
        "soil_model_level_number", skipna=False, keep_attrs=True
    )


def calc_esm16_mrsfl(water, frozen_fraction, porosity):
    """Native frozen mass by layer, including UM's permanent-ice convention."""
    return _with_soil_depth(
        _esm16_frozen_water_layers(water, frozen_fraction, porosity)
    )


def calc_esm16_mrsll(water, frozen_fraction, porosity):
    """Liquid layer mass as total minus ice, including permanent-ice stores.

    STHU is forced to zero on native zero-porosity cells even when they retain
    liquid water. Use the mass residual to preserve the native water budget.
    """
    frozen = _esm16_frozen_water_layers(water, frozen_fraction, porosity)
    liquid = water - frozen
    liquid.attrs = {"units": "kg m-2"}
    return _with_soil_depth(liquid)


def calc_mrsfl(var1, var2):
    """Frozen water mass by CABLE soil layer, with physical depth centres."""
    return _with_soil_depth(var1 * var2)


def calc_mrsll(var1, var2):
    """Liquid water mass by CABLE soil layer, with physical depth centres."""
    return _with_soil_depth(var1 * var2)


def calc_mrsol(var1):
    """Total water mass by CABLE soil layer, with physical depth centres."""
    return _with_soil_depth(var1)


def calc_slthick(soilvar):
    """Convert bundled CABLE layer indices and mask its all-zero ocean columns."""
    dim = "sdepth"
    if (
        dim not in soilvar.coords
        or soilvar.sizes.get(dim) != len(CABLE_SOIL_INTERFACES) - 1
    ):
        raise ValueError("CABLE soil thickness requires all six labelled sdepth layers")
    thickness = _with_soil_depth(soilvar, dim)
    return thickness.where(~(thickness == 0).all("depth"))


def calc_rootd(tilefrac):
    """
    Calculate maximum root depth (rootd) as a fixed (fx) field.

    Since all plant functional types (PFTs, tiles 1-13) in ACCESS-ESM1.6 can
    access the lowest (6th) soil layer, rootd equals the total soil column
    depth of 4.6 m wherever any vegetated tile exists at any timestep.  Grid
    cells with land but no vegetation (tiles 14-17 only) get 0 m, and
    ocean/no-land cells get the missing value (NaN).

    Agreed calculation from issue #335 (pseudocode by har917)::

        rootd = 4.6  if any(tilefrac[t, i, lat, lon] > 0,  i=1..13)
        rootd = 0    if all(tilefrac[t, i, lat, lon] == 0, i=1..13)
                       and any(tilefrac[t, :, lat, lon] > 0)
        rootd = NaN  if all(tilefrac[t, :, lat, lon] == 0)

    Parameters
    ----------
    tilefrac : xarray.DataArray
        Tile fraction variable (fractional, 0-1) with a pseudo-level
        dimension as the second axis.  Corresponds to STASH ``fld_s03i317``.

    Returns
    -------
    xarray.DataArray
        Maximum root depth in metres (m) without a time dimension.
    """
    TOTAL_SOIL_DEPTH = 4.6  # metres — full depth of the 6-layer soil column

    # Find the pseudo-level dimension dynamically (could be "pseudo_level_0" or "pseudo_level_1")
    pseudo_level_dims = [d for d in tilefrac.dims if "pseudo_level" in d]
    if not pseudo_level_dims:
        raise ValueError(
            f"No pseudo_level dimension found in tilefrac dims: {tilefrac.dims}"
        )
    pseudo_level = pseudo_level_dims[0]

    # Vegetation occupies the first 13 slices of the tile axis. Use positional
    # indexing so this works whether tile coordinates are 0-based, 1-based, or
    # absent.
    veg_tiles = tilefrac.isel({pseudo_level: slice(0, 13)})

    # Lazy boolean reduction over tiles (and any remaining non-spatial dims)
    has_veg = (veg_tiles > 0.0).any(dim=pseudo_level)
    has_land = (tilefrac > 0.0).any(dim=pseudo_level)

    # Reduce over all remaining non-spatial dimensions (e.g. time)
    spatial_dims = {"lat", "lon", "latitude", "longitude"}
    for dim in list(has_veg.dims):
        if dim not in spatial_dims:
            has_veg = has_veg.any(dim=dim)
            has_land = has_land.any(dim=dim)

    # Build rootd: 4.6 m where vegetated, 0 m where land-only, NaN where ocean
    rootd = has_veg.astype(float) * TOTAL_SOIL_DEPTH
    rootd = rootd.where(has_land)

    return rootd


def calc_tsl(var1):
    """Return soil temperature on the CABLE layer centres in metres."""
    return _with_soil_depth(var1)
