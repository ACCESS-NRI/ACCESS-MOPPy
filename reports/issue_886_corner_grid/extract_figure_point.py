"""Read one valid siu cell away from the tripolar fold for a plain-language figure."""

import json
from pathlib import Path

import numpy as np
from netCDF4 import Dataset

raw = Path(
    "/g/data/p73/archive/CMIP7/ACCESS-ESM1-6/production/Ndep2-PI-CNP-concentrations/output000/ice/iceh-1monthly-mean_0101-01.nc"
)
pubroot = Path(
    "/g/data/im55/publications/MIP-DRS7/CMIP7/CMIP/ACCESS-Consortium/ACCESS-ESM1-6/piControl/r1i1p1f1/glb/mon/siu/tavg-u-hxy-si/g116/v20261001"
)
pub = sorted(pubroot.glob("*.nc"))[0]
with Dataset(raw) as n, Dataset(pub) as d:
    a = d["siu"][0]
    ulat = n["ULAT"][:]
    ulon = n["ULON"][:] % 360
    valid = ~np.ma.getmaskarray(a)
    score = (ulat + 65) ** 2 + (
        ((ulon - 30 + 180) % 360 - 180) * np.cos(np.deg2rad(65))
    ) ** 2
    score = np.where(valid, score, np.inf)
    j, i = np.unravel_index(score.argmin(), score.shape)
    out = dict(
        native_path=str(raw),
        published_path=str(pub),
        published_tracking_id=d.tracking_id,
        variable="siu",
        time="0101-01",
        indices=dict(j=int(j), i=int(i)),
        value=float(a[j, i]),
        native_value=float(n["siu"][0, j, i]),
        units=d["siu"].units,
        native_ulon=float(ulon[j, i]),
        native_ulat=float(ulat[j, i]),
        native_tlon=float(n["TLON"][j, i] % 360),
        native_tlat=float(n["TLAT"][j, i]),
        published_lon=float(d["longitude"][j, i]),
        published_lat=float(d["latitude"][j, i]),
        published_lon_vertices=d["vertices_longitude"][j, i].tolist(),
        published_lat_vertices=d["vertices_latitude"][j, i].tolist(),
    )
with Dataset("/g/data/xp65/public/apps/access_moppy_data/grids/mom1deg.nc") as g:
    x = g["x"][:]
    y = g["y"][:]
    j2, i2 = 2 * (j + 1), 2 * (i + 1)
    out["supergrid_corner_lon"] = float(x[j2, i2] % 360)
    out["supergrid_corner_lat"] = float(y[j2, i2])
    out["expected_lon_vertices"] = [
        float(x[j2 + dj, i2 + di] % 360)
        for dj, di in [(-1, -1), (-1, 1), (1, 1), (1, -1)]
    ]
    out["expected_lat_vertices"] = [
        float(y[j2 + dj, i2 + di]) for dj, di in [(-1, -1), (-1, 1), (1, 1), (1, -1)]
    ]
print(json.dumps(out, indent=2))
