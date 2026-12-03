"""Read-only check of physical face locations against published coordinates.

Run on Gadi with analysis3; reads three first files from the audited inventory.
No MOPPy code is imported. Array indices below are zero based.
"""

import hashlib
import json

import netCDF4 as nc
import numpy as np

MOM = "/g/data/xp65/public/apps/access_moppy_data/grids/mom1deg.nc"
BASE = "/g/data/im55/publications/MIP-DRS7/CMIP7/C4MIP/ACCESS-Consortium/ACCESS-ESM1-6/1pctCO2-bgc/r1i1p1f1/glb/mon"


def geometry(raw, joff, ioff):
    ny, nx = raw.shape
    rows, cols = np.ogrid[: (ny - 1) // 2, : (nx - 1) // 2]
    j, i = 2 * rows + joff, 2 * cols + ioff
    vertices = []
    for dj, di in [(-1, -1), (-1, 1), (1, 1), (1, -1)]:
        vj, vi = j + dj, i + di
        north = vj == ny
        vi = vi % (nx - 1)
        vi = np.where(north, nx - 1 - vi, vi)
        vj = np.where(north, ny - 2, vj)
        vertices.append(raw[vj, vi])
    return raw[j, i], np.stack(vertices, axis=-1)


def delta(a, b, longitude=False):
    d = np.asarray(a, dtype=np.float64) - b
    if longitude:
        d -= 360 * np.rint(d / 360)
    return np.abs(d)


with open(MOM, "rb") as stream:
    checksum = hashlib.file_digest(stream, "sha256").hexdigest()
with nc.Dataset(MOM) as ds:
    x, y = ds["x"][:], ds["y"][:]

grids = {}
for name, offsets in {
    "T": (1, 1),
    "corner": (2, 2),
    "east": (1, 2),
    "north": (2, 1),
}.items():
    lon, lonb = geometry(x, *offsets)
    lat, latb = geometry(y, *offsets)
    grids[name] = dict(
        longitude=lon, latitude=lat, vertices_longitude=lonb, vertices_latitude=latb
    )

report = {
    "reference": MOM,
    "reference_sha256": checksum,
    "method": "Both geographic coordinates sampled at the same supergrid location: T=(odd,odd), corner=(even,even), east=(odd,even), north=(even,odd).",
    "files": [],
}
for variable, target, branding in [
    ("sidivvel", "T", "tpt-u-hxy-si"),
    ("sidmasstranx", "east", "tavg-u-hxy-u"),
    ("sidmasstrany", "north", "tavg-u-hxy-u"),
]:
    filename = f"{variable}_{branding}_mon_glb_g116_ACCESS-ESM1-6_1pctCO2-bgc_r1i1p1f1_020101-020912.nc"
    path = f"{BASE}/{variable}/{branding}/g116/v20261119/{filename}"
    with nc.Dataset(path) as ds:
        published = {k: ds[k][:] for k in grids[target]}
        field = ds[variable][0]
        valid = ~np.ma.getmaskarray(field) & np.isfinite(np.asarray(field))
        nonzero = valid & (np.abs(np.asarray(field)) > 0)
        errors = {
            k: float(delta(a, grids[target][k], "longitude" in k).max())
            for k, a in published.items()
        }
        proposed = dict(grids["T"] if target == "T" else grids["corner"])
        if target == "east":
            for k in ["latitude", "vertices_latitude"]:
                proposed[k] = grids["T"][k]
        if target == "north":
            for k in ["longitude", "vertices_longitude"]:
                proposed[k] = grids["T"][k]
        proposed_errors = {
            k: float(delta(a, grids[target][k], "longitude" in k).max())
            for k, a in proposed.items()
        }
        j, i = 280, 280
        point = {
            "j": j,
            "i": i,
            "valid": bool(valid[j, i]),
            "value": float(field[j, i]) if valid[j, i] else None,
            "units": ds[variable].units,
            "published_lon_lat": [
                float(published[k][j, i]) for k in ["longitude", "latitude"]
            ],
            "physical_lon_lat": [
                float(
                    grids[target][k][j, i] % 360
                    if k == "longitude"
                    else grids[target][k][j, i]
                )
                for k in ["longitude", "latitude"]
            ],
            "suggested_in_comment_lon_lat": [
                float(
                    proposed[k][j, i] % 360 if k == "longitude" else proposed[k][j, i]
                )
                for k in ["longitude", "latitude"]
            ],
        }
        bad = (
            delta(proposed["longitude"], grids[target]["longitude"], True) > 2e-5
        ) | (delta(proposed["latitude"], grids[target]["latitude"]) > 2e-5)
        report["files"].append(
            {
                "variable": variable,
                "target": target,
                "path": path,
                "tracking_id": ds.tracking_id,
                "point": point,
                "max_published_errors_degrees": errors,
                "max_comment_suggested_errors_degrees": proposed_errors,
                "first_slice_nonzero_cells": int(nonzero.sum()),
                "first_slice_nonzero_cells_mislocated_by_comment_suggestion": int(
                    (bad & nonzero).sum()
                ),
            }
        )
print(json.dumps(report, indent=2))
