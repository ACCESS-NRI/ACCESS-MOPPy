"""Check the CMIP7 snow-cover fix against January 1952 ACCESS-ESM1.6 output."""

import argparse
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import xarray as xr
from matplotlib import pyplot as plt
from matplotlib.colors import ListedColormap, Normalize, SymLogNorm
from matplotlib.patches import Patch

from access_moppy.driver import ACCESS_ESM_CMORiser

plt.switch_backend("Agg")


REGION = (-16, 64, 9, 44)
POINTS = {"Sahara": (23.75, 9.375), "Arabia": (22.5, 45.0)}
OCEAN = "#dce9f0"
MISSING = "#7e7e7e"


def input_record(path, dataset):
    with path.open("rb") as stream:
        sha256 = hashlib.file_digest(stream, "sha256").hexdigest()
    return {
        "filename": path.name,
        "sha256": sha256,
        "source": dataset.attrs.get("source"),
        "um_version": dataset.attrs.get("um_version"),
        "calendar": dataset.time.encoding["calendar"],
    }


def write_cmor_output(daily_file, output_dir):
    # Branch times are placeholders for this local validation file.
    parent_info = {
        "parent_experiment_id": "esm-piControl",
        "branch_time_in_child": 0.0,
        "branch_time_in_parent": 0.0,
    }
    with ACCESS_ESM_CMORiser(
        input_data=[daily_file],
        compound_name="landIce.snc.tavg-u-hxy-lnd.mon.glb",
        cmip_version="CMIP7",
        source_id="ACCESS-ESM1-6",
        experiment_id="esm-hist",
        variant_label="r1i1p1f1",
        parent_info=parent_info,
        output_path=output_dir,
        split_years=1,
    ) as cmoriser:
        cmoriser.run()
        cmoriser.write()
    (output,) = output_dir.rglob("*.nc")
    with xr.open_dataset(output) as ds:
        return output.name, ds[["snc", "time_bnds"]].load()


def wrap_longitude(field):
    return field.assign_coords(lon=(field.lon + 180) % 360 - 180).sortby("lon")


def draw_map(ax, field, land, extent, norm, cmap, *, points=False):
    ax.set_facecolor(OCEAN)
    missing = xr.where(land & ~np.isfinite(field), 1, np.nan)
    ax.pcolormesh(
        field.lon, field.lat, missing, shading="nearest", cmap=ListedColormap([MISSING])
    )
    layer = ax.pcolormesh(
        field.lon, field.lat, field, shading="nearest", norm=norm, cmap=cmap
    )
    ax.contour(land.lon, land.lat, land, [0.5], linewidths=0.35, colors="#5a6b75")
    ax.set(xlim=extent[:2], ylim=extent[2:])
    ax.tick_params(labelsize=8, length=3)
    for spine in ax.spines.values():
        spine.set_color("#8d9ca5")
    if points:
        for label, (lat, lon) in POINTS.items():
            ax.scatter(lon, lat, s=26, marker="+", color="#af3b25", linewidths=1.25)
            ax.annotate(
                label,
                (lon, lat),
                xytext=(3, -10),
                textcoords="offset points",
                fontsize=8,
            )
    return layer


def plot_comparison(path, previous, actual, land, *, regional=False):
    if regional:
        fig, axes = plt.subplots(1, 3, figsize=(12, 3.9), layout="constrained")
        extent = REGION
    else:
        fig, axes = plt.subplots(2, 1, figsize=(10, 8.0), layout="constrained")
        extent = (-180, 180, -90, 90)
    layer = None
    for ax, field, title in zip(
        axes[:2],
        (previous, actual),
        ("Previous monthly tile method", "Daily snow presence"),
        strict=True,
    ):
        ax.set_title(title)
        layer = draw_map(
            ax, field, land, extent, Normalize(0, 100), "YlGnBu", points=regional
        )
    fig.colorbar(
        layer,
        ax=list(axes[:2]),
        orientation="horizontal",
        shrink=0.73,
        label="Snow cover (%)",
    )
    if regional:
        axes[2].set_title("Daily minus previous")
        layer = draw_map(
            axes[2],
            actual - previous,
            land,
            extent,
            Normalize(-100, 100),
            "RdBu",
            points=True,
        )
        fig.colorbar(
            layer,
            ax=axes[2],
            orientation="horizontal",
            shrink=0.85,
            label="Change (percentage points)",
        )
    for ax in axes if regional else axes[1:]:
        ax.set_xlabel("Longitude (°E)")
    fig.supylabel("Latitude (°N)")
    area = "Sahara and Arabian Peninsula" if regional else "Global snow cover"
    fig.suptitle(f"{area} · ACCESS-ESM1.6 · January 1952", weight="bold")
    fig.legend(
        handles=[
            Patch(color=OCEAN, label="Ocean"),
            Patch(color=MISSING, label="Missing land data"),
        ],
        loc="outside lower center",
        ncols=2,
        frameon=False,
    )
    fig.savefig(path, dpi=140)
    plt.close(fig)


def plot_daily(path, snow, land):
    # Keep the scale fixed across all 31 days and give light snowfall some room.
    region = snow.sel(lon=slice(*REGION[:2]), lat=slice(*REGION[2:]))
    norm = SymLogNorm(1e-6, linscale=0.35, vmin=0, vmax=float(region.max()))
    fig, axes = plt.subplots(
        5, 7, figsize=(14.2, 8.7), sharex=True, sharey=True, layout="constrained"
    )
    visible_axes = list(axes.flat)[: snow.sizes["time"]]
    for i, ax in enumerate(visible_axes):
        frame = snow.isel(time=i)
        layer = draw_map(ax, frame, land, REGION, norm, "YlGnBu")
        for lat, lon in POINTS.values():
            if float(frame.sel(lat=lat, lon=lon)) > 0:
                ax.scatter(lon, lat, s=20, marker="+", color="#af3b25", linewidths=1)
        ax.set_title(f"{int(frame.time.dt.day):02d} Jan", fontsize=9)
        ax.set_xticks([0, 30, 60])
        ax.set_yticks([10, 25, 40])
        ax.tick_params(labelbottom=i + axes.shape[1] >= len(visible_axes))
    for ax in list(axes.flat)[len(visible_axes) :]:
        ax.set_axis_off()
    bar = fig.colorbar(
        layer,
        ax=visible_axes,
        orientation="horizontal",
        shrink=0.48,
        label="Daily snow amount (kg m⁻²) · logarithmic above 10⁻⁶ kg m⁻²",
    )
    bar.set_ticks(
        [0, 1e-5, 1e-3, 1e-1, 10, 80],
        labels=["0", "10⁻⁵", "10⁻³", "10⁻¹", "10", "80"],
    )
    fig.supxlabel("Longitude (°E)")
    fig.supylabel("Latitude (°N)")
    fig.suptitle(
        "Daily snow amount over the Sahara and Arabian Peninsula · January 1952",
        weight="bold",
    )
    fig.savefig(path, dpi=130)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("daily_file", type=Path)
    parser.add_argument("monthly_file", type=Path)
    parser.add_argument("--output-dir", type=Path, default=Path(__file__).parent)
    args = parser.parse_args()

    start = np.datetime64("1952-01-01")
    end = np.datetime64("1952-02-01")
    days = np.arange(start, end)
    with (
        xr.open_dataset(args.daily_file) as daily,
        xr.open_dataset(args.monthly_file) as monthly,
        TemporaryDirectory(prefix="moppy-snc-") as temp_dir,
    ):
        output_name, output = write_cmor_output(args.daily_file, Path(temp_dir))
        np.testing.assert_array_equal(daily.time.values.astype("datetime64[D]"), days)
        np.testing.assert_array_equal(
            daily.time_bnds.values,
            np.column_stack([days, days + np.timedelta64(1, "D")]),
        )
        np.testing.assert_array_equal(output.time_bnds.values, [[start, end]])
        np.testing.assert_array_equal(output.time, monthly.time)
        np.testing.assert_array_equal(output.time_bnds, monthly.time_bnds)
        assert output.snc.attrs["units"] == "%"
        assert "percentage of days" in output.snc.attrs["comment"]

        fraction = monthly.fld_s03i395.isel(time=0, drop=True).load()
        land = fraction > 0
        snow = daily.fld_s00i023.load()
        actual = output.snc.isel(time=0, drop=True)
        for coord in ("lat", "lon"):
            np.testing.assert_array_equal(actual[coord], snow[coord])
            np.testing.assert_array_equal(actual[coord], land[coord])

        old_snow = monthly.fld_s08i236.isel(time=0, drop=True).values
        old_tiles = monthly.fld_s03i317.isel(time=0, drop=True).values.astype(
            np.float64
        )
        previous = xr.where(
            land, 100 * np.nansum(np.where(old_snow > 0, old_tiles, 0), axis=0), np.nan
        )
        # Check with a separate NumPy count and the land mask from the monthly file.
        counts = np.count_nonzero(snow.values > 0, axis=0)
        reference = np.where(
            land & np.isfinite(snow).all("time"), 100 * counts / len(days), np.nan
        )
        np.testing.assert_allclose(actual, reference, rtol=1e-7, atol=1e-6)
        max_error = float(np.nanmax(np.abs(actual.values - reference)))
        coast = (fraction > 0) & (fraction < 1)

        points = {}
        for label, (lat, lon) in POINTS.items():
            point_snow = snow.sel(lat=lat, lon=lon)
            snowy_days = point_snow.where(point_snow > 0, drop=True)
            points[label] = {
                "latitude": lat,
                "longitude": lon,
                "previous_percent": float(previous.sel(lat=lat, lon=lon)),
                "output_percent": float(actual.sel(lat=lat, lon=lon)),
                "reference_percent": 100 * snowy_days.size / len(days),
                "positive_snow_amount_kg_m-2_by_day": dict(
                    zip(
                        np.datetime_as_string(
                            snowy_days.time.values, unit="D"
                        ).tolist(),
                        snowy_days.values.tolist(),
                        strict=True,
                    )
                ),
            }
        assert len(points["Sahara"]["positive_snow_amount_kg_m-2_by_day"]) == 1
        assert len(points["Arabia"]["positive_snow_amount_kg_m-2_by_day"]) == 2

        provenance = {
            "archive": "ACCESS-ESM1.6 esm-historical, January 1952, output102",
            "daily_input": input_record(args.daily_file, daily),
            "monthly_input": input_record(args.monthly_file, monthly),
            "output_filename": output_name,
            "output_comment": output.snc.attrs["comment"],
            "monthly_bounds": [str(start), str(end)],
            "days_in_month": len(days),
            "land_cells": int(land.sum()),
            "ocean_cells": int((~land).sum()),
            "coastal_cells": int(coast.sum()),
            "land_cells_missing": int((land & actual.isnull()).sum()),
            "max_reference_error_percentage_points": max_error,
            "max_coastal_reference_error_percentage_points": float(
                np.nanmax(np.abs(actual.values[coast] - reference[coast]))
            ),
            "points": points,
        }

    args.output_dir.mkdir(parents=True, exist_ok=True)
    land, previous, actual = map(wrap_longitude, (land, previous, actual))
    plot_comparison(args.output_dir / "global_comparison.png", previous, actual, land)
    plot_comparison(
        args.output_dir / "regional_comparison.png",
        previous,
        actual,
        land,
        regional=True,
    )
    plot_daily(
        args.output_dir / "daily_snow_amount.png",
        wrap_longitude(snow).where(land),
        land,
    )
    (args.output_dir / "validation.json").write_text(
        json.dumps(provenance, indent=2) + "\n", encoding="utf-8"
    )


if __name__ == "__main__":
    main()
