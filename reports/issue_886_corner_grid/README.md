# Sea-ice coordinates at centres, corners and faces

MOPPy wrote several CICE diagnostics using corner longitude and cell-centre latitude, with similarly mixed bounds. The correct location depends on where CICE computes each diagnostic. Incorrect native coordinate attributes hide that distinction for divergence and mass transport. [Issue #886](https://github.com/ACCESS-NRI/ACCESS-MOPPy/issues/886) · [CICE metadata issue #117](https://github.com/ACCESS-NRI/cice5/issues/117)

| Variables | Physical location | Correction to the published geometry |
| --- | --- | --- |
| `siu`, `siv`, `sistrxdtop`, `sistrydtop`, `sistrxubot`, `sistryubot` | Corner | Replace tracer latitude and latitude bounds with corner latitude and bounds |
| `sidivvel` | Cell centre | Replace corner longitude and longitude bounds with tracer longitude and bounds |
| `sidmasstranx` | East face | Take both coordinates and bounds from the east-face supergrid position |
| `sidmasstrany` | North face | Take both coordinates and bounds from the north-face supergrid position |

CICE's [history calculations](https://github.com/ACCESS-NRI/cice5/blob/39f40d179e4cb8bef6e1c4a759fb6b0b0a5fcd68/source/ice_history.F90#L2323-L2350) average adjacent tracer volumes and corner velocities across the east or north face. Its [divergence calculation](https://github.com/ACCESS-NRI/cice5/blob/39f40d179e4cb8bef6e1c4a759fb6b0b0a5fcd68/source/ice_dyn_evp.F90#L618-L673) combines the four corner contributions for a tracer cell. These calculations establish physical location independently of the incorrect `ULON ULAT` history labels.

The revised ACCESS-ESM1.5/1.6 mappings explicitly select the centre or appropriate face for these derived diagnostics. Genuine CICE U fields still use corner geometry. Shared ocean grid extraction is unchanged. The mappings also work when upstream native coordinate labels are corrected. CICE's compressive strength `sicompstren` is another mislabelled centre diagnostic, but it has no existing model mapping or publication in this inventory; this change does not add a new output product.

## Simple velocity example

In this January 0101 `siu` example, the value is −0.03518 m/s at 30°E. The published file places it at 65.604°S; its correct corner latitude is 65.319°S. Correcting the coordinate moves the recorded point 0.285° north and adjusts its bounds. The velocity value is unchanged.

![The same siu value with the published and corrected coordinate geometry](seaice-corner-explanation.png)

The original valid-cell maximum of 0.44° refers to four January 0101 velocity/stress samples. Full-grid latitude and latitude-bound differences for the six corner fields reach 0.5°. Those figures must not be applied uniformly to divergence and transports, which need different references.

## Why transport needs paired face coordinates

On a regular latitude/longitude grid, combining corner longitude with centre latitude can coincide with an east face. This does not hold in the curved Arctic grid. Both geographic coordinates must be taken at the same supergrid point.

For example, in the published `1pctCO2-bgc`, `r1i1p1f1`, `v20261119` `sidmasstranx` file, zero-based cell `(j=280, i=280)` has a valid, nonzero transport of −1,591,041.75 kg/s:

| Geometry | Longitude | Latitude |
| --- | ---: | ---: |
| Published corner-longitude/centre-latitude pair | 7.754277°E | 80.898881°N |
| Actual east-face supergrid point | 7.413729°E | 80.870287°N |

The analogous tracer-longitude/corner-latitude pair also differs from the actual north face. [Independent published-file check](check_anton_feedback.py) · [Results, exact filenames and tracking IDs](anton-feedback-grid-results.json). This check reads three published files and the raw reference grid; it does not import MOPPy.

## Grid labels and cell measures

The [registered ACCESS-ESM1.6 sea-ice grid h109](https://github.com/WCRP-CMIP/Essential-Model-Documentation/blob/src-data/horizontal_computational_grid/h109.json) currently lists `g118_mass` and `g116_velocity`.

| Corrected output | CMIP7 label | Area metadata |
| --- | --- | --- |
| Genuine corners | `g116` | Existing CMIP7 table metadata retained |
| `sidivvel` and tracer control | `g118` | `area: areacello` |
| East/north transports | Face-specific configured label, otherwise unresolved `g999` | No inherited corner/tracer area fallback |

Face outputs describe their actual location in the global `grid` attribute. A private `g999` output demonstrates geometry but is not ready for ESGF publication. Matching face grids must be registered and configured before transport republication. CMIP7 treats a valid registered grid label as a publication requirement. [CMIP7 FAQ](https://wcrp-cmip.github.io/cmip7-guidance/latest/CMIP7/FAQ/#during-or-before-publication-how-will-data-centres-verify-that-grids-have-been-registered)

The CMIP7 table supplies `area: areacello` for the basal stresses and `sispeed`; sampled velocities and upper stresses have no configured area reference. Those existing metadata strings are retained. Known contradictions between caller-supplied CMIP7 labels and the model-mapped physical position raise before a NetCDF file is written. Six regression cases cover legacy corner/tracer labels applied to corrected centre or face output, and a tracer label applied to corner output. This verification checks coordinate geometry and consistency of those strings with the baseline; it does not assess the referenced area grids.

## Validation

The normal-writer regressions use a curvilinear synthetic supergrid, real model mappings and CMIP tables. References independently index raw points for centre, corner, east-face and north-face coordinates and vertices, including the cyclic seam and tripolar fold. The cases cover all six published corner fields, divergence, both transports, `sispeed` and an unchanged `siconc` control; misleading and corrected native labels are tested.

The bounded Gadi check writes one native January 0101 month with both the baseline and revised writer for those 11 ACCESS-ESM1.6 fields. It compares geometry against independently indexed MOM points and checks physical values, masks, time and associated metadata. Seven pinned piControl publications provide additional comparisons for the six published corner fields and the tracer control. The published divergence/transport witness above is a separate C4MIP sample.

The revised smoke/unit suite passed **3,430 tests**, with 22 skips; the expanded adjacent suite passed 427. Against the previous PR revision, nine new regression cases reproduced incorrect routing or metadata inference. All repository pre-commit hooks passed.

The real Gadi check passed for all 11 ESM1.6 fields and the ESM1.5 velocity alias: physical values, masks, time coordinates and time bounds were exact against native input and the baseline writer. Corrected latitude centres/vertices matched the raw supergrid exactly; longitude centres/vertices matched modulo 360 within 2.85e−14°, including seam/fold checks. ESM1.6 corners retained `g116`, divergence/control used `g118`, faces used private unresolved `g999`, and the CMIP6 sample retained `gn`.

[Gadi writer script](check_gadi.py) · [Writer results and exact sample paths](gadi-results.json)

### ACCESS-ESM1.5 applicability

The archived ESM1.5 CICE input calls eastward velocity `uvel`; the check renames it to `siu` in a private input copy for the existing mapping. The paired January 1850 writer check uses CMIP6 label `gn`. The inspected historical publication, version `v20200817`, already uses corner latitude and has different field values, masks and longitude bounds from this fresh sample. It does not extend the CMIP7 erratum to CMIP6 publications. No real ESM1.5 divergence or transport input is claimed as validated by that alias check.

### Reproduction

Use Gadi's `conda/analysis3-26.11`, baseline `3aae3b649e27b54bde0f213e074f82fc4368d0a8` and this PR revision, each with the vocabulary revisions recorded in `gadi-results.json`. Set each checkout's `src` on `PYTHONPATH` and use the same private scratch directory for the three steps. The runner uses one month per field and the synchronous Dask scheduler.

```bash
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 MKL_NUM_THREADS=1
PYTHONPATH="$base_checkout/src" python check_gadi.py "$scratch" baseline esm16
PYTHONPATH="$fixed_checkout/src" python check_gadi.py "$scratch" candidate esm16
PYTHONPATH="$fixed_checkout/src" python check_gadi.py "$scratch" compare esm16
```

Use `esm15` for the separate CMIP6 velocity alias check. Run `python check_anton_feedback.py` on Gadi for the read-only published divergence/transport check. `python plot_grid_explanation.py` renders the velocity figure from [figure-point.json](figure-point.json); `extract_figure_point.py` regenerates those values from the native file, published sample and MOM grid.

## Publication scope and erratum

The 3 December 2026 inventory contains **nine variables, 306 dataset versions and 6,244 files**. Six corner fields account for 288 dataset versions and 5,806 files; divergence accounts for 6 and 146; transports account for 12 and 292. `sispeed` and `sicompstren` are absent from the publication inventory.

Full coordinate arrays were checked in one file from every dataset version; all 306 share the same mixed geometry. Coordinate probes cover the other 5,938 files and every tracking ID matches its catalogue entry. The regular-grid probe confirms the sampled coordinate pattern, but cannot independently diagnose the Arctic east-face error. These are not full-array scans of all files or scans of every physical data value/time step.

The [unsubmitted erratum draft and complete dataset/version list](https://github.com/ACCESS-NRI/ACCESS-MOPPy/issues/886#draft-publication-erratum) distinguish the required corrections. Correcting the writer does not repair previously published or downloaded data. Register the erratum, resolve face-grid labels, regenerate affected products, validate replacements and publish new versions. No publication data have been changed by these private checks.
