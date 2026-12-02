# January 1952 snow cover

This check uses the ACCESS-ESM1.6 esm-historical test archive, output102. Ian's Hive example uses a 1pctCO2 run. [Issue #323](https://github.com/ACCESS-NRI/ACCESS-MOPPy/issues/323) · [Hive discussion](https://forum.access-hive.org.au/t/cmip7-project-leadership-team-meetings/1000/100)

The old CMIP7 calculation counted the area of tiles with positive **monthly** snow amount. A tile with snow for one day could count as snow-covered for the entire month. The new ACCESS-ESM1.6 recipe counts days when the **daily** grid-cell snow amount is greater than zero, then divides by the number of days in that month. Tile fractions identify land and leave the percentages at coastal cells unscaled. The daily grid-cell field gives a proxy that treats the land in a cell as covered whenever snow is present. Daily tile-level snow would be needed to resolve partial cover. The recipe change applies to the ACCESS-ESM1.6 CMIP7 monthly product.

At 23.75°N, 9.375°E, the Sahara cell had snow on 6 January. The old result was 100% and the daily calculation gives **3.23%** (1/31). At 22.5°N, 45°E on the Arabian Peninsula, two snowy days give **6.45%** (2/31), down from 100%.

| Global comparison | Sahara and Arabian Peninsula |
| --- | --- |
| [Global maps](global_comparison.png) | [Regional maps and difference](regional_comparison.png) |

The [daily snow amount maps](daily_snow_amount.png) use a shared scale that is logarithmic above 10⁻⁶ kg m⁻² so small amounts remain visible. A red cross marks a day with snow at one of the two example cells.

The script writes and reopens a CMIP7 NetCDF file and checks its full grid against a separate NumPy count and the native monthly land mask. It also checks the monthly time coordinate and bounds against the native monthly file. The largest error was 1.42 × 10⁻¹⁴ percentage points across 10,865 land cells, including 2,434 coastal cells. All 16,975 ocean cells were missing. The [validation record](validation.json) contains the input checksums, output metadata and exact cell values.

## Regenerate the figures

Use an ACCESS-MOPPy environment with Matplotlib and cmip7repack on the PATH. Run from the repository root and point to the directory containing the two packed native files.

```bash
native=/path/to/esm-historical/output102/atmosphere/netCDF
PYTHONPATH=src python reports/issue_323_snow_cover/validate_native.py \
    "$native/aiihca.pe-195201_dai.nc" "$native/aiihca.pa-195201_mon.nc"
```

The script uses temporary NetCDF output and placeholder branch times for this local check. Pass `--output-dir` to write the figures and record somewhere else.
