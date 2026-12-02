"""Extract the native ACCESS-ESM1.6 porosity resource on Gadi.

Run with conda/analysis3-26.11:
    python reports/issue_882_soil_water/generate_resource.py /path/to/new-resource.nc

This resource belongs to the standard production soil configuration. A different
soil ancillary, even on the same grid, requires its own porosity resource.
"""

import argparse
import warnings
from pathlib import Path

import iris
import netCDF4 as nc
import numpy as np

RUN = Path(
    "/g/data/p73/archive/CMIP7/ACCESS-ESM1-6/production/Ndep2-PI-CNP-concentrations"
)
RESTART = RUN / "restart000/atmosphere/restart_dump.astart"
GRID = RUN / "output000/atmosphere/netCDF/aiihca.pa-010101_mon.nc"


def generate(output):
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="The stash code .* is on a grid .*")
        field = iris.load_cube(
            str(RESTART), iris.AttributeConstraint(STASH="m01s00i043")
        )
    if str(field.units) != "1":
        raise ValueError("Native porosity must be dimensionless")
    porosity = np.ma.masked_invalid(field.data)
    with nc.Dataset(GRID) as grid:
        for name, axis in (("lat", "latitude"), ("lon", "longitude")):
            np.testing.assert_array_equal(field.coord(axis).points, grid[name][:])
        with nc.Dataset(output, "w", clobber=False) as resource:
            for name in ("lat", "lon"):
                resource.createDimension(name, len(grid.dimensions[name]))
                v = resource.createVariable(name, "f8", (name,))
                v[:] = grid[name][:]
                v.setncatts(
                    {
                        k: grid[name].getncattr(k)
                        for k in grid[name].ncattrs()
                        if k not in ("_FillValue", "bounds")
                    }
                )
            v = resource.createVariable(
                "soil_porosity", "f8", ("lat", "lon"), fill_value=1e20, zlib=True
            )
            v[:] = porosity
            v.units = "1"
            v.standard_name = "soil_porosity"
            v.um_stash_source = "m01s00i043"
            v.comment = "Native smvcst. Zero on permanent ice selects UM's unnormalised STHF convention; ocean remains missing."
            resource.source = str(RESTART)
            resource.um_commit = "a1fd578b49602919903a9f68ab06d71e68524369"
            resource.cable_commit = "15f639dd33dfb15819304332d72c2b405b51b85e"
            resource.history = (
                "Extracted native STASH m01s00i043 without changing values or masks."
            )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    generate(parser.parse_args().output)
