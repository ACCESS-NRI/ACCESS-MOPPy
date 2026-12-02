# Sea-ice velocity and stress latitude correction

MOPPy gave some sea-ice values the latitude of a cell centre even though CICE put them at a cell corner. In the January 0101 `siu` example below, the value is −0.03518 m/s at 30°E. The published file places it at 65.604°S. The native model places it at 65.319°S. The correction moves the recorded point 0.285° north and adjusts its latitude bounds. These coordinates determine where the value appears on a map and how it contributes to a regridded cell. [Issue #886](https://github.com/ACCESS-NRI/ACCESS-MOPPy/issues/886)

![The same siu value with the published and corrected coordinate geometry](seaice-corner-explanation.png)

CICE calls the corner position its U grid and marks those fields with `ULON ULAT`. MOPPy now selects the supergrid position with both corner coordinates for those fields on the Arakawa B grid. The CICE U key still selects the model's grid label and any configured cell-measure override.

## Validation

A synthetic NetCDF test runs the public writer with real model mappings, CMIP7 tables and a small MOM supergrid. On the base revision the four velocity and stress cases failed the latitude assertion and the `siconc` tracer control passed. With the change, all five passed. The adjacent sea-ice, ocean and supergrid suite reported 299 passed. The full smoke and unit suite accounted for 3,406 passes and 22 skips, including seven tests that passed on retry with the required network and local socket access.

On Gadi, the normal writer produced January 0101 files from the same native ACCESS-ESM1-6 `piControl` input with base and corrected MOPPy. Each of the four corner fields retained exactly 16,207 valid values and 91,793 masked cells. Values, masks, time coordinates and time bounds matched the native input, the base writer and the published sample. The corrected files kept grid label `g116` and the base writer's cell-measure metadata. The `siconc` control kept its tracer coordinates, bounds and `g118` label.

| Latitude check | Base and published corner fields | Corrected corner fields |
| --- | ---: | ---: |
| Valid cells off by more than 0.01° | 15,980 per field | 0 |
| Maximum centre error on valid cells | 0.43993° | 0° |
| Maximum vertex error on the full grid | 0.50000° | 0° |

The reference was computed directly from the MOM supergrid's raw points, including the cyclic seam, tripolar fold and their intersection. Fresh longitude centres and vertices agreed within 2.85e−14° modulo 360. Direct comparisons with the native float32 CICE corner arrays differed by at most 3.82e−6° in latitude and 1.53e−5° in longitude. The independent double-precision supergrid comparison separates that native rounding from the writer's geometry.

[Gadi comparison script](check_gadi.py) · [Results and sample paths](gadi-results.json)

### ACCESS-ESM1.5 applicability

Native ESM1.5 CICE velocity and atmospheric stress fields use the same corner convention. The archived file calls eastward velocity `uvel`, so the check renamed it to `siu` in a private input copy for the current MOPPy mapping. On that January 1850 sample, the base CMIP6 writer missed the corner latitude by up to 0.5°. The corrected writer matched MOM latitude centres and vertices exactly and preserved values, masks, time and grid label `gn`.

The inspected CMIP6 historical `siu` file, version `v20200817`, already uses corner latitude. Its latitude centres and bounds agreed with MOM within 4.47e−6° and 7.34e−6°, respectively. That publication has different field values, masks and longitude bounds from the fresh sample. Its latitude geometry is evidence about that file only. The CMIP7 erratum draft below covers the confirmed ACCESS-ESM1-6 issue.

### Reproducing the writer check

Use Gadi's `conda/analysis3-26.11`, the base revision `7c2c40fad029dd76b243a3e923646f7305a3db65` and the corrected revision, each with their pinned vocabulary tables. Run the script with each checkout's `src` on `PYTHONPATH`. Use the same private scratch directory for all three steps.

```bash
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
PYTHONPATH="$base_checkout/src" python check_gadi.py "$scratch" baseline esm16
PYTHONPATH="$fixed_checkout/src" python check_gadi.py "$scratch" candidate esm16
PYTHONPATH="$fixed_checkout/src" python check_gadi.py "$scratch" compare esm16
```

Use `esm15` in place of `esm16` for the ACCESS-ESM1.5 applicability check. Both runs use the synchronous Dask scheduler and one month per input field.

## Draft publication erratum

**Unsubmitted.** ACCESS-ESM1-6 CMIP7 sea-ice corner-grid latitude and bounds are incorrect in the sampled published `siu`, `siv`, `sistrxdtop` and `sistrydtop` products. MOPPy wrote the model's corner longitude with tracer-cell latitude and tracer-cell latitude bounds. This can misplace data in maps, spatial comparisons and regridding. The correction changes the coordinates and bounds. The physical velocity and stress values are preserved.

The confirmed samples are from January 0101 of `piControl` member `r1i1p1f1`, grid `g116`. The versions are `v20261001` for `siu` and `siv`, and `v20261117` for `sistrxdtop` and `sistrydtop`. The sampled `siconc` tracer-grid geometry was correct. This evidence covers one month and experiment. Other fields to check include `sidivvel`, `sidmasstranx`, `sidmasstrany`, `sispeed`, `sistrxubot` and `sistryubot`, which use corner coordinates in the sampled native input and have MOPPy mappings.

Inventory the affected dataset IDs and versions before submitting the erratum. Regenerate the affected products with the corrected writer, validate the replacements and publish them under new versions. Attach the inventory and replacement status to the erratum. The Gadi runs write to private scratch. [CMIP7 versioning and errata guidance](https://wcrp-cmip.github.io/cmip7-guidance/latest/CMIP7/Guidance_for_ESGF/#4-versioning-and-errata)

## Reproducing the figure

Run `python plot_grid_explanation.py` with Matplotlib to render the figure from [figure-point.json](figure-point.json). On Gadi, `python extract_figure_point.py` reads the native file, published sample and MOM grid used to compute that JSON.
