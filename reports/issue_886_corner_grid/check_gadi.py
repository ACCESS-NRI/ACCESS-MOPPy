"""Write one CICE month per field and compare with native data and raw MOM geometry."""

import argparse
import json
from contextlib import nullcontext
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
    "siu": ("tavg-u-hxy-si", "corner", "v20261001"),
    "siv": ("tavg-u-hxy-si", "corner", "v20261001"),
    "sistrxdtop": ("tavg-u-hxy-si", "corner", "v20261117"),
    "sistrydtop": ("tavg-u-hxy-si", "corner", "v20261117"),
    "sistrxubot": ("tavg-u-hxy-si", "corner", "v20261117"),
    "sistryubot": ("tavg-u-hxy-si", "corner", "v20261117"),
    "sispeed": ("tavg-u-hxy-si", "corner", None),
    "sidivvel": ("tpt-u-hxy-si", "centre", None),
    "sidmasstranx": ("tavg-u-hxy-u", "east_face", None),
    "sidmasstrany": ("tavg-u-hxy-u", "north_face", None),
    "siconc": ("tavg-u-hxy-u", "centre", "v20261001"),
}
OFFSETS = {
    "centre": (1, 1),
    "corner": (2, 2),
    "east_face": (1, 2),
    "north_face": (2, 1),
}
GRID_LABELS = {
    "centre": "g118",
    "corner": "g116",
    "east_face": "g999",
    "north_face": "g999",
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
    branding, position, version = PRODUCTS[name]
    if version is None:
        return None
    label = GRID_LABELS[position]
    filename = f"{name}_{branding}_mon_glb_{label}_ACCESS-ESM1-6_piControl_r1i1p1f1_010101-010912.nc"
    return PUBLICATION / name / branding / label / version / filename


def parent_metadata(path):
    with nc.Dataset(path) as src:
        return {key: src.getncattr(key) for key in PARENT_KEYS}


def write_esm16_samples(scratch, run):
    parent_info = parent_metadata(publication("siu"))
    for name, (branding, _, _) in PRODUCTS.items():
        with ACCESS_ESM_CMORiser(
            input_data=SOURCE,
            compound_name=f"seaIce.{name}.{branding}.mon.glb",
            source_id="ACCESS-ESM1-6",
            experiment_id="piControl",
            variant_label="r1i1p1f1",
            cmip_version="CMIP7",
            output_path=scratch / run / name,
            publication_profile="access-consortium",
            parent_info=parent_info,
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


def raw_geometry(g, position):
    """Index raw points directly, wrapping columns and reflecting over the fold."""
    y_size, x_size = g.shape
    rows, cols = np.ogrid[: (y_size - 1) // 2, : (x_size - 1) // 2]
    j_offset, i_offset = OFFSETS[position]
    j, i = 2 * rows + j_offset, 2 * cols + i_offset
    vertices = []
    for dj, di in [(-1, -1), (-1, 1), (1, 1), (1, -1)]:
        vertex_j, vertex_i = j + dj, i + di
        north_of_fold = vertex_j == y_size
        vertex_i = np.where(vertex_i == x_size, 1, vertex_i)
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


def read_comparison(scratch, g, name, original, native_name, pub, position):
    (new_path,) = (scratch / "candidate" / name).rglob("*.nc")
    (old_path,) = (scratch / "baseline" / name).rglob("*.nc")
    with (
        nc.Dataset(original) as native,
        nc.Dataset(pub) if pub is not None else nullcontext() as published,
        nc.Dataset(new_path) as new,
        nc.Dataset(old_path) as old,
    ):
        esm15 = name == "esm15-siu"
        field_name = "siu" if esm15 else name
        grid_label = "gn" if esm15 else GRID_LABELS[position]
        label_in_base = "g118" if name == "siconc" else "g116"
        declared_grid = "T" if name == "siconc" else "U"
        assert {f"{declared_grid}LAT", f"{declared_grid}LON"} <= set(
            native[native_name].coordinates.split()
        )
        expected = native[native_name][:1]
        actual = new[field_name][:]
        assert_field(actual, expected)
        assert_field(actual, old[field_name][:])
        if published is not None and not esm15:
            assert_field(actual, published[field_name][:1])
            np.testing.assert_array_equal(new["time"][:], published["time"][:1])

        assert_time(new, native, native["time"].bounds)
        assert_time(new, old, old["time"].bounds)
        assert new.grid_label == grid_label
        assert old.grid_label == ("gn" if esm15 else label_in_base)
        assert new[field_name].coordinates == old[field_name].coordinates
        for attr in ("cell_measures", "units", "_FillValue", "missing_value"):
            assert getattr(new[field_name], attr, None) == getattr(
                old[field_name], attr, None
            )
        assert getattr(new, "external_variables", None) == getattr(
            old, "external_variables", None
        )
        if position.endswith("_face"):
            assert position.replace("_", " ") in new.grid
            assert "cell_measures" not in new[field_name].ncattrs()
            assert not getattr(new, "external_variables", None)
        if position == "centre":
            assert new[field_name].cell_measures == "area: areacello"
            assert "areacello" in new.external_variables.split()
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
            "physical_location": position,
            "candidate": str(new_path),
            "baseline": str(old_path),
            "grid_label": grid_label,
            "baseline_grid_label": old.grid_label,
            "grid": getattr(new, "grid", None),
            "cell_measures": getattr(new[field_name], "cell_measures", None),
            "external_variables": getattr(new, "external_variables", None),
            "valid_cells": int(actual.count()),
            "masked_cells": int(np.ma.getmaskarray(actual).sum()),
            "data_and_masks_exact_vs_native_and_baseline": True,
            "time_centres_and_bounds_exact_vs_native_and_baseline": True,
        }
        if published is not None:
            out["published"] = str(pub.resolve())
            out["published_tracking_id"] = published.tracking_id
            out["published_values_match_native"] = bool(
                np.ma.allequal(actual, published[field_name][:1])
            )
            out["published_masks_match_native"] = np.array_equal(
                np.ma.getmaskarray(actual),
                np.ma.getmaskarray(published[field_name][:1]),
            )
        if published is not None and not esm15:
            pub_bounds_name = getattr(published["time"], "bounds", None)
            if pub_bounds_name in published.variables:
                np.testing.assert_array_equal(
                    new["time_bnds"][:], published[pub_bounds_name][:1]
                )
            out["published_time_centres_exact"] = True
            out["published_time_bounds_exact"] = pub_bounds_name in published.variables
        for axis, raw in g.items():
            longitude = axis == "longitude"
            bnds = f"vertices_{axis}"
            centre, vertices = raw_geometry(raw, position)
            assert new[axis].bounds == bnds
            centre_error = coordinate_delta(new[axis][:], centre, longitude)
            vertex_error = coordinate_delta(new[bnds][:], vertices, longitude)
            np.testing.assert_allclose(centre_error, 0, atol=1e-12)
            np.testing.assert_allclose(vertex_error, 0, atol=1e-12)
            baseline_error = coordinate_delta(old[axis][:], centre, longitude)
            baseline_bounds_error = coordinate_delta(old[bnds][:], vertices, longitude)
            unchanged = (
                name == "siconc"
                or (position == "corner" and longitude)
                or (name == "sidivvel" and not longitude)
            )
            if unchanged:
                np.testing.assert_array_equal(new[axis][:], old[axis][:])
                np.testing.assert_array_equal(new[bnds][:], old[bnds][:])
            else:
                assert float(baseline_error.max()) > 0.01
                assert float(baseline_bounds_error.max()) > 0.01

            valid = ~np.ma.getmaskarray(actual[0])
            out[axis] = {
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
                    baseline_error[valid].max()
                ),
                "max_baseline_vertex_error_deg": float(baseline_bounds_error.max()),
            }
            if position in ("centre", "corner"):
                source_grid = "T" if position == "centre" else "U"
                native_axis = f"{source_grid}{'LON' if longitude else 'LAT'}"
                native_coord = native[native_axis][:]
                assert not np.ma.getmaskarray(native_coord).any()
                native_error = coordinate_delta(new[axis][:], native_coord, longitude)
                np.testing.assert_allclose(native_error, 0, atol=2e-5)
                out[axis]["max_native_centre_rounding_deg"] = float(native_error.max())
            if published is not None:
                published_error = coordinate_delta(
                    published[axis][:], centre, longitude
                )
                out[axis]["max_published_valid_centre_error_deg"] = float(
                    published_error[valid].max()
                )
                out[axis]["valid_published_centre_errors_gt_0p01_deg"] = int(
                    np.count_nonzero((published_error > 0.01) & valid)
                )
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
        for name, (_, position, _) in PRODUCTS.items():
            result = read_comparison(
                scratch, grid, name, SOURCE, name, publication(name), position
            )
            print(json.dumps(result), flush=True)
    else:
        result = read_comparison(
            scratch,
            grid,
            "esm15-siu",
            SOURCE_ESM15,
            "uvel",
            PUBLICATION_ESM15,
            "corner",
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
