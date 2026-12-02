"""Write one CICE month per field and compare with native data and raw MOM geometry."""

import argparse
import json
from pathlib import Path

import dask
import netCDF4 as nc
import numpy as np
import xarray as xr

from access_moppy import ACCESS_ESM_CMORiser

SOURCE = Path(
    "/g/data/p73/archive/CMIP7/ACCESS-ESM1-6/production/"
    "Ndep2-PI-CNP-concentrations/output000/ice/iceh-1monthly-mean_0101-01.nc"
)
SOURCE_ESM15 = Path(
    "/g/data/p73/archive/CMIP6/ACCESS-ESM1-5/HI-05/history/ice/iceh.1850-01.nc"
)
MOM = Path("/g/data/xp65/public/apps/access_moppy_data/grids/mom1deg.nc")
PUBLICATION = Path(
    "/g/data/im55/publications/MIP-DRS7/CMIP7/CMIP/ACCESS-Consortium/"
    "ACCESS-ESM1-6/piControl/r1i1p1f1/glb/mon"
)
PUBLICATION_ESM15 = Path(
    "/g/data/fs38/publications/CMIP6/CMIP/CSIRO/ACCESS-ESM1-5/"
    "historical/r1i1p1f1/SImon/siu/gn/files/d20200817/"
    "siu_SImon_ACCESS-ESM1-5_historical_r1i1p1f1_gn_185001-201412.nc"
)
PRODUCTS = {
    "siu": ("si", "g116", "v20261001"),
    "siv": ("si", "g116", "v20261001"),
    "sistrxdtop": ("si", "g116", "v20261117"),
    "sistrydtop": ("si", "g116", "v20261117"),
    "siconc": ("u", "g118", "v20261001"),
}
PARENT_KEYS = (
    "parent_experiment_id",
    "parent_activity_id",
    "parent_mip_era",
    "parent_source_id",
    "parent_variant_label",
    "parent_time_units",
    "branch_time_in_child",
    "branch_time_in_parent",
    "branch_method",
)


def publication(name):
    area, grid, version = PRODUCTS[name]
    directory = PUBLICATION / name / f"tavg-u-hxy-{area}" / grid / version
    return sorted(directory.glob("*_010101-*.nc"))[0]


def parent_metadata(path):
    with nc.Dataset(path) as src:
        return {key: src.getncattr(key) for key in PARENT_KEYS}


def write_esm16_samples(scratch, run):
    for name, (area, _, _) in PRODUCTS.items():
        with ACCESS_ESM_CMORiser(
            input_data=SOURCE,
            compound_name=f"seaIce.{name}.tavg-u-hxy-{area}.mon.glb",
            source_id="ACCESS-ESM1-6",
            experiment_id="piControl",
            variant_label="r1i1p1f1",
            cmip_version="CMIP7",
            output_path=scratch / run / name,
            publication_profile="access-consortium",
            parent_info=parent_metadata(publication(name)),
            split_years=1,
            write_prefetch=1,
        ) as writer:
            writer.run(write_output=True)
            assert len(writer.cmoriser.written_files) == 1


def write_esm15_sample(scratch, run):
    # The archived CMIP6-era CICE file has uvel rather than the siu alias
    # expected by the current ESM1.5 MOPPy mapping. Rename in scratch only.
    renamed = scratch / "esm15-siu-alias.nc"
    if not renamed.exists():
        with xr.open_dataset(SOURCE_ESM15, engine="netcdf4", decode_cf=False) as src:
            src[["uvel", "ULAT", "ULON", "time_bounds"]].rename(
                {"uvel": "siu"}
            ).to_netcdf(renamed)
    with ACCESS_ESM_CMORiser(
        input_data=renamed,
        compound_name="SImon.siu",
        source_id="ACCESS-ESM1-5",
        experiment_id="historical",
        variant_label="r1i1p1f1",
        cmip_version="CMIP6",
        output_path=scratch / run / "esm15-siu",
        parent_info=parent_metadata(PUBLICATION_ESM15),
        split_years=1,
        write_prefetch=1,
    ) as writer:
        writer.run(write_output=True)
        assert len(writer.cmoriser.written_files) == 1


def raw_geometry(g, corner):
    """Index raw points directly, wrapping columns and reflecting over the fold."""
    y_size, x_size = g.shape
    rows, cols = np.ogrid[: (y_size - 1) // 2, : (x_size - 1) // 2]
    offset = 2 if corner else 1
    j, i = 2 * rows + offset, 2 * cols + offset
    vertices = []
    for dj, di in [(-1, -1), (-1, 1), (1, 1), (1, -1)]:
        vertex_j, vertex_i = j + dj, i + di
        if corner:
            north_of_fold = vertex_j == y_size
            vertex_i = vertex_i % (x_size - 1)
            vertex_i = np.where(north_of_fold, x_size - 1 - vertex_i, vertex_i)
            vertex_j = np.where(north_of_fold, y_size - 2, vertex_j)
        vertices.append(g[vertex_j, vertex_i])
    return g[j, i], np.stack(vertices, axis=-1)


def coordinate_delta(actual, expected, longitude):
    difference = np.asarray(actual, dtype=np.float64) - np.asarray(
        expected, dtype=np.float64
    )
    if longitude:
        difference -= 360 * np.rint(difference / 360)
    return np.abs(difference)


def assert_field(actual, expected):
    mask = np.ma.getmaskarray(expected)
    np.testing.assert_array_equal(np.ma.getmaskarray(actual), mask)
    np.testing.assert_array_equal(
        np.asarray(actual)[~mask], np.asarray(expected)[~mask]
    )


def assert_time(written, reference, bounds_name):
    # Check numerical time values and bounds and canonical time metadata.
    for actual_name, reference_name in (("time", "time"), ("time_bnds", bounds_name)):
        actual, original = written[actual_name][:], reference[reference_name][:1]
        np.testing.assert_array_equal(actual, original)
    assert written["time"].bounds == "time_bnds"
    assert written["time"].calendar == reference["time"].calendar
    assert written["time"].units == reference["time"].units


def read_comparison(scratch, g, name, original, native_name, pub, grid_label):
    (new_path,) = (scratch / "candidate" / name).rglob("*.nc")
    (old_path,) = (scratch / "baseline" / name).rglob("*.nc")
    with (
        nc.Dataset(original) as native,
        nc.Dataset(pub) as published,
        nc.Dataset(new_path) as new,
        nc.Dataset(old_path) as old,
    ):
        field_name = "siu" if name == "esm15-siu" else name
        corner = field_name != "siconc"
        source_grid = "U" if corner else "T"
        assert {f"{source_grid}LAT", f"{source_grid}LON"}.issubset(
            native[native_name].coordinates.split()
        )
        expected = native[native_name][:1]
        actual = new[field_name][:]
        assert_field(actual, expected)
        assert_field(actual, old[field_name][:])
        # Historical CMIP6 publication can use a different processing chain.
        published_values_match_native = np.ma.allequal(
            actual, published[field_name][:1]
        )
        published_masks_match_native = np.array_equal(
            np.ma.getmaskarray(actual), np.ma.getmaskarray(published[field_name][:1])
        )
        if name != "esm15-siu":
            assert_field(actual, published[field_name][:1])
            np.testing.assert_array_equal(new["time"][:], published["time"][:1])

        assert_time(new, native, native["time"].bounds)
        assert_time(new, old, old["time"].bounds)
        assert new.grid_label == old.grid_label == grid_label
        assert new[field_name].coordinates == old[field_name].coordinates
        for attr in ("cell_measures", "units", "_FillValue", "missing_value"):
            assert getattr(new[field_name], attr, None) == getattr(
                old[field_name], attr, None
            )
        assert getattr(new, "external_variables", None) == getattr(
            old, "external_variables", None
        )
        actual_fill = new[field_name]._FillValue
        raw_variable = new[field_name]
        raw_variable.set_auto_maskandscale(False)
        np.testing.assert_array_equal(
            raw_variable[:][np.ma.getmaskarray(actual)], actual_fill
        )

        out = {
            "variable": field_name,
            "native_variable": native_name,
            "source_id": new.source_id,
            "native": str(original),
            "native_dimensions": list(native[native_name].dimensions),
            "native_coordinates_attribute": native[native_name].coordinates,
            "published": str(pub.resolve()),
            "published_tracking_id": published.tracking_id,
            "candidate": str(new_path),
            "baseline": str(old_path),
            "grid_label": grid_label,
            "cell_measures": getattr(new[field_name], "cell_measures", None),
            "external_variables": getattr(new, "external_variables", None),
            "valid_cells": int(actual.count()),
            "masked_cells": int(np.ma.getmaskarray(actual).sum()),
            "data_and_masks_exact_vs_native_and_baseline": True,
            "published_values_match_native": bool(published_values_match_native),
            "published_masks_match_native": bool(published_masks_match_native),
            "time_centres_and_bounds_exact_vs_native_and_baseline": True,
        }
        if name != "esm15-siu":
            pub_bounds_name = getattr(published["time"], "bounds", None)
            if pub_bounds_name in published.variables:
                np.testing.assert_array_equal(
                    new["time_bnds"][:], published[pub_bounds_name][:1]
                )
            out["published_time_centres_exact"] = True
            out["published_time_bounds_exact"] = pub_bounds_name in published.variables
        for axis, raw in g.items():
            longitude = axis == "longitude"
            reference_coord = f"{source_grid}{'LON' if longitude else 'LAT'}"
            bnds = f"vertices_{axis}"
            centre, vertices = raw_geometry(raw, corner)
            assert new[axis].bounds == bnds
            centre_error = coordinate_delta(new[axis][:], centre, longitude)
            vertex_error = coordinate_delta(new[bnds][:], vertices, longitude)
            native_coord = native[reference_coord][:]
            native_error = coordinate_delta(new[axis][:], native_coord, longitude)
            # Native coordinates are stored in single precision. Compare the
            # double-precision output separately to the raw supergrid.
            assert not np.ma.getmaskarray(native_coord).any()
            np.testing.assert_allclose(centre_error, 0, atol=1e-12)
            np.testing.assert_allclose(vertex_error, 0, atol=1e-12)
            np.testing.assert_allclose(native_error, 0, atol=2e-5)
            if longitude or not corner:
                np.testing.assert_array_equal(new[axis][:], old[axis][:])
                np.testing.assert_array_equal(new[bnds][:], old[bnds][:])
            else:
                baseline_error = coordinate_delta(old[axis][:], centre, False)
                baseline_bounds_error = coordinate_delta(old[bnds][:], vertices, False)
                assert float(baseline_error.max()) > 0.01
                assert float(baseline_bounds_error.max()) > 0.01

            valid = ~np.ma.getmaskarray(actual[0])
            published_error = coordinate_delta(published[axis][:], centre, longitude)
            out[axis] = {
                "max_native_centre_rounding_deg": float(native_error.max()),
                "max_supergrid_centre_error_deg": float(centre_error.max()),
                "max_supergrid_vertex_error_deg": float(vertex_error.max()),
                "max_cyclic_boundary_vertex_error_deg": float(
                    vertex_error[:, [0, -1], :].max()
                ),
                "max_tripolar_fold_vertex_error_deg": float(
                    vertex_error[-1, :, :].max()
                ),
                "max_fold_seam_intersection_vertex_error_deg": float(
                    vertex_error[-1, -1, :].max()
                ),
                "max_baseline_valid_centre_error_deg": float(
                    coordinate_delta(old[axis][:], centre, longitude)[valid].max()
                ),
                "max_baseline_vertex_error_deg": float(
                    coordinate_delta(old[bnds][:], vertices, longitude).max()
                ),
                "max_published_valid_centre_error_deg": float(
                    published_error[valid].max()
                ),
                "valid_published_centre_errors_gt_0p01_deg": int(
                    np.count_nonzero((published_error > 0.01) & valid)
                ),
            }
            if bnds in published.variables:
                out[axis]["max_published_vertex_error_deg"] = float(
                    coordinate_delta(published[bnds][:], vertices, longitude).max()
                )
        return out


def check_samples(scratch, model):
    with nc.Dataset(MOM) as supergrid:
        grid = {
            "latitude": np.asarray(supergrid["y"][:]),
            "longitude": np.asarray(supergrid["x"][:]),
        }

    if model == "esm16":
        for name, (_, label, _) in PRODUCTS.items():
            result = read_comparison(
                scratch, grid, name, SOURCE, name, publication(name), label
            )
            print(json.dumps(result), flush=True)
    else:
        result = read_comparison(
            scratch, grid, "esm15-siu", SOURCE_ESM15, "uvel", PUBLICATION_ESM15, "gn"
        )
        print(json.dumps(result), flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("scratch", type=Path)
    parser.add_argument("mode", choices=["baseline", "candidate", "compare"])
    parser.add_argument("model", choices=["esm16", "esm15"])
    args = parser.parse_args()
    dask.config.set(scheduler="synchronous")
    if args.mode == "compare":
        check_samples(args.scratch, args.model)
    elif args.model == "esm15":
        write_esm15_sample(args.scratch, args.mode)
    else:
        write_esm16_samples(args.scratch, args.mode)
