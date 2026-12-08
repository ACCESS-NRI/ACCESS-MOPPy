Changelog
=========

This CHANGELOG documents only key changes between versions. For a full description
of all changes see https://github.com/ACCESS-NRI/ACCESS-MOPPy/releases

Unreleased
----------

* Support Python 3.14 and 3.15, with separate CI test environments for every
  supported Python version from 3.11 through 3.15.
* Remove the unused Parsl dependency and its unreferenced ``SmartPBSProvider``
  implementation. Batch submission continues to use the existing direct PBS
  submission and Dask worker paths.

moppy-v1.9.4 (2026-12-04)
-------------------------

**Cloud Liquid and Ice Corrections**

* Add the missing convective cloud fields to ``clw`` and ``cli`` for
  ACCESS-ESM1.5 and ACCESS-ESM1.6. The mappings listed both inputs but only
  used the large-scale field, making the cloud profiles too small. Use
  ``s02i308 + s02i310`` for liquid and ``s02i309 + s02i311`` for ice
  (#892, #893)
* Preserve missing values, lazy arrays and the existing height coordinates
  and bounds. Add regression tests for both variables and both models
* Regenerate affected ``clw`` and ``cli`` output made with earlier releases.
  The code fix does not update existing files or complete published-data
  errata and replacement validation
* Thanks to Peter Dobrohotoff for spotting the mismatch between the cloud
  profiles and the column water paths

moppy-v1.9.3 (2026-12-04)
-------------------------

**Soil Water, Snow Cover & Sea-Ice Grid Corrections**

* **Frozen and liquid soil water**:

  * Correct ACCESS-ESM1.6 ``mrfso``, ``mrsfl`` and ``mrsll`` using the native
    frozen-volume diagnostic, bundled soil porosity, CABLE layer thicknesses
    and ice density. The earlier formulas incorrectly treated saturation
    diagnostics as fractions of total water mass. Derive liquid water as
    total water minus ice to preserve the native water budget (#882, #883)
  * Preserve native ocean masks, zero frozen water and the permanent-ice
    diagnostic convention. Attach physical depth bounds to both layered
    products and validate input grids, layers and physically valid masses.
    ``mrsll`` now requires STASH s08i230 instead of s08i229 (#883)

* **Monthly snow cover**:

  * Estimate ACCESS-ESM1.6 CMIP7 monthly ``snc`` from the percentage of days
    with positive daily grid-cell snow amount, rather than testing monthly
    tile snow amounts. Brief snow events no longer imply snow cover for the
    whole month. Preserve the land mask and coastal percentages (#323, #884)
  * Discover the daily snow inputs for this CMIP7 recipe and require complete
    daily months. Propagate missing days, retain the calendar and write
    monthly midpoint times and bounds. Record the method in the output
    comment: grid-cell snow presence is a proxy and cannot resolve partial
    cover within the land portion of a cell (#884)

* **Sea-ice coordinates and grid metadata**:

  * Correct CICE B-grid corner coordinates and bounds for ACCESS-ESM1.5/1.6
    velocity and stress fields, replacing the mixed corner-longitude and
    tracer-latitude geometry. Resolve ``sidivvel`` at tracer centres and
    ``sidmasstranx``/``sidmasstrany`` at east/north faces using paired
    coordinates and bounds from the same supergrid position. The corrections
    change geometry without changing the physical field values (#886, #888)
  * Use recipe-defined grid positions when native CICE coordinate labels
    are misleading. Keep CMIP7 corner and tracer grid labels distinct,
    reject explicit labels known to describe a different position, and
    avoid inheriting corner/tracer labels or default area measures for face
    output. Unconfigured face grids retain ``g999`` for local output and
    require appropriate registered labels before publication (#888)

* **Previously generated output**:

  * Regenerate affected ACCESS-ESM1.6 ``mrfso``, ``mrsfl``, ``mrsll`` and
    CMIP7 monthly ``snc`` output. Regenerate sea-ice output affected by the
    mixed coordinates, including ``siu``, ``siv``, ``sistrxdtop``,
    ``sistrydtop``, ``sistrxubot``, ``sistryubot``, ``sidivvel``,
    ``sidmasstranx`` and ``sidmasstrany``. Register and configure the face
    grids before republishing transports
  * These code corrections do not complete the separate published-data
    errata, replacement validation and production reprocessing work

* **Vocabularies and compliance checking**:

  * Update bundled CMIP7 CMOR tables to ``c42acccd`` (#881)
  * Update the Pixi environment's WCRP compliance checker to ``2.4.0`` (#889)

moppy-v1.9.2 (2026-11-30)
-------------------------

**Scientific Output Corrections & Studio Batch Builder**

* **Soil, land and precipitation corrections**:

  * Use CABLE's physical soil-layer centres and interfaces for ``tsl`` and
    ``slthick`` in ACCESS-ESM1.5/1.6 output. Correct the deepest-layer
    temperature coordinate, replace thickness layer indices with depths in
    metres, mask all-zero ocean thickness columns and reject invalid layer
    ordering, including unsigned indices (#851, #869)
  * Preserve missing soil columns when summing ``mrso`` for ACCESS-ESM1.5/1.6
    and ``mrfso`` for ACCESS-ESM1.6. Keep ocean cells masked in ACCESS-ESM1.6
    ``tran`` and propagate missing values on occupied land tiles while
    allowing zero-weight tiles to contribute zero (#854, #865)
  * Replace the ACCESS-ESM1.6 ``mrsofc`` resource with soil water capacity
    derived from the model's native field-capacity fraction, the 4.6 m soil
    column and water density. The earlier resource represented water depth
    at the wilting point with mass-per-area units. Preserve ocean missing
    values and zero capacity over fully glaciated cells; include resource
    provenance and a regeneration script (#862, #871)
  * Clip negative ``prc`` and ``prsn`` to zero for ACCESS-ESM1.5/1.6, and
    negative total ``pr`` for ACCESS-ESM1.6, preserving non-negative values
    and missing data (#855, #877)

* **Ocean chemistry and atmospheric coordinates**:

  * Correct ``po4`` derived from nitrate using model-specific units: convert
    ACCESS-ESM1.5 nitrate from mmol/m3 to mol/m3, and ACCESS-ESM1.6 nitrate
    from mol/kg to mol/m3 using 1035 kg/m3, before applying the 16:1
    nitrogen-to-phosphorus ratio (#868)
  * Preserve paired hybrid-height interface bounds. Keep the source vertex
    order of the height and terrain-following coefficients together so
    reconstructed interfaces use matching ``a`` and ``b`` values (#867)

* **Previously generated output**:

  * Regenerate affected ``tsl``, ``slthick``, ``mrso``, ``mrfso``, ``tran``,
    ``mrsofc`` and ``po4`` output for the models listed above. Regenerate
    precipitation output containing negative values and atmospheric output
    whose hybrid-height bounds were affected by independently sorting the
    terrain-following coefficients
  * These code corrections do not complete the separate published-data
    errata and production reprocessing work

* **MOPPy Studio beta**:

  * Expand the separately packaged Studio beta to ``0.1.0b4`` with an
    Overview page, a selectable batch-variable checklist, per-variable
    resource settings and explicit CMIP6, CMIP6Plus and CMIP7 targets
    (#878, #879)
  * Add CMIP7 experiment Data Request lookup with pinned releases, priority
    filtering and explicit selection before adding variables to a batch.
    Add read-only native-input assessment, cached offline request lookup
    and downloadable assessment reports. Sampled input checks do not
    establish complete time coverage or scientific validity; requested time
    subsets are displayed but not applied to the batch year range (#878, #879)
  * Studio remains independently versioned and is not installed by the core
    ACCESS-MOPPy package

* **Vocabularies**:

  * Update bundled CMIP7 CMOR tables to ``3b7171dc`` (#847, #848)

moppy-v1.9.1 (2026-11-12)
-------------------------

**Ocean Processing Fixes & MOPPy Studio Beta**

* **Ocean processing fixes**:

  * Allow formula inputs explicitly marked optional to be absent when loading
    a dataset. Restore ``hfds`` processing when only one of ``frazil_2d`` or
    ``frazil_3d_int_z`` is available, while continuing to report missing
    required diagnostics (#838)
  * Choose the ACCESS-ESM1.6 ``tos``, ``bigthetao``, ``tosga``, ``bigthetaoga``
    and ``ocontempmint`` temperature conversions from the input units. Convert
    legacy Kelvin inputs to Celsius and preserve values already in Celsius;
    reject missing or unrecognized units and retain lazy evaluation
    (#841, #843)
  * Handle both squared-Kelvin and squared-Celsius input for ``tossq``.
    Preserve native squared-Celsius values and apply the Kelvin conversion
    only when the mean temperature is also in Kelvin (#843)
  * Use top-cell mass weights for surface ocean global means such as ``tosga``
    and ``sosga``, keeping only the time dimension instead of introducing a
    spurious depth axis. Correct CMIP6/CMIP7 name translation for
    ``bigthetaoga``, ``soga`` and ``thetaoga`` to match the CMIP7 global-mean
    branding (#845)
  * Regenerate earlier ``tos``, ``bigthetao``, ``tosga``, ``bigthetaoga``,
    ``ocontempmint`` and ``tossq`` output affected by converting native Celsius
    inputs as if they were Kelvin, and any ``tosga`` or ``sosga`` output
    affected by the surface global-mean weighting error

* **MOPPy Studio beta**:

  * Add the separately packaged ``moppy-studio`` beta (``0.1.0b1``) for ARE,
    with batch configuration editing, preflight review, native PBS monitor
    submission and per-variable progress tracking. Add user and developer
    guides and dedicated package tests. Studio is versioned independently and
    is not installed by the core ACCESS-MOPPy package (#842)

* **Vocabularies and maintenance**:

  * Update bundled CMIP7 CMOR tables to ``a68a585f`` (#832, #834)
  * Pin the Pixi environment's WCRP compliance checker to ``2.3.5`` and add a
    daily workflow that proposes newer stable versions for review and CI
    validation (#833)
  * Update the Pixi setup action used by CI and release workflows (#840)

moppy-v1.9.0 (2026-11-03)
-------------------------

**Expanded CMIP7 Mappings & Scientific Output Corrections**

* **New mappings and batch configurations**:

  * Add verified ACCESS-ESM1.6 monthly ``od550dust``, ``prra`` and ``ztp``
    mappings, their QC ranges, and the requested fields in the additional
    CMIP7 batch templates (#804)
  * Add monthly ocean ``rsntds`` from ``swflx`` to all 17 coupled additional
    templates, with ocean file discovery and CMIP6/CMIP7 name translation.
    Add monthly three-dimensional ``phyc`` from ``phy`` to the eight
    ISIMIP4b experiment templates, with a QC range. These are local additions
    outside the template request counts; hold ``expc`` and ``intpp`` pending
    scientifically valid recipes (#805, #806)
  * Resolve exact ``table.variable`` recipes before shared short-name entries,
    consistently across processing, file discovery and ESMValTool. Reject
    unsupported products before opening inputs, and support CMIP-specific
    calculation overrides (#807, #810)
  * Separate land-only and whole-cell products: add land-masked ``Emon.rsds``
    and ``Eday.clt``, tile-based ``Eday.evspsbl`` and ``LImon.sbl``, and
    land-fraction-weighted ``3hr.tran``. Re-enable ``Emon.rsds`` and
    ``LImon.sbl`` in the additional templates; the latter uses CABLE's native
    grid resolution while retaining its ``landIce`` output realm. Add
    ``Eday`` and three-hourly land discovery, but keep ``Eday.evspsbl`` and
    ``3hr.tran`` out of the templates because the sample archive lacks their
    inputs at those frequencies. Hold ``Emon.rsus`` and ambiguous
    ``Eday.sbl`` pending validation (#803, #807)

* **Land and soil corrections**:

  * Correct coastal normalization of ACCESS-ESM1-5/1-6 ``cSoil``, ``cVeg``,
    ``lai``, ``fBNF`` and CMIP7 ``snc`` land means. Retain tile weighting and
    unit conversions, remove the extra land-fraction factor, and mask pure
    ocean. Preserve the CMIP6 ``LImon.snc`` whole-cell definition with a
    separate CMIP7 calculation override (#808, #810)
  * Apply the same land-area correction to 19 carbon and nitrogen recipes:
    ``cLand``, ``cLeaf``, ``cLitter``, ``cProduct``, ``cRoot``, ``nLand``,
    ``nLitter``, ``nMineral``, ``nProduct``, ``nSoil``, ``nVeg``, ``fNdep``,
    ``fNgas``, ``fNleach``, ``fNloss``, ``fNnetmin``, ``fNup``,
    ``fDeforestToProduct`` and ``fProductDecomp``. Retain tile-density
    weighting, already weighted product sums and existing conversions. Use
    root diagnostic ``fld_s03i854`` for ``cRoot`` instead of the leaf
    diagnostic (#811)
  * Fix the ``fDeforestToProduct`` crash and annual-unit conversion and tile
    weighting of ``fProductDecomp``. Sum the already area-weighted product
    contributions, convert grams to kilograms, and divide by a 365.2422-day
    year (#802, #809)
  * Use CABLE's physical soil-layer interfaces for depth coordinates and
    bounds, including the corrected deepest-layer centre. Integrate top-10cm
    soil water using complete layers one and two plus the appropriate
    fraction of layer three; propagate missing contributing layers and
    reject invalid layer labels (#819)
  * Align verified ACCESS-ESM1.6 CASA monthly nitrogen time axes before
    combining split inputs. Represent the documented daily-sampled monthly
    means with calendar-month bounds and midpoints, preserve values and
    masks, and reject unrecognized sampling metadata (#816, #820)

* **Sea-ice and metadata corrections**:

  * Replace placeholder sea-ice strait transports with velocity-weighted
    line integrals over four ACCESS-ESM1 straits using bundled grid geometry.
    Reconstruct ACCESS-ESM1.6 ice-mass transport from daily concentration,
    thickness and velocity before averaging to monthly output; validate the
    input grid and write the line dimension and labels (#772, #814)
  * Prevent extreme ``sisnthick`` (CMIP7 sea-ice ``snd``) values by treating
    concentrations below 0.01% as ice-free and preserving missing inputs.
    Use the ACCESS-ESM1.6 CICE5 snow density of 330 rather than 317 kg/m3;
    valid thicknesses decrease by about 3.94% (#732, #812, #813)
  * Preserve hybrid-height formula metadata, including half-level
    coefficients, and supply the missing ``area: areacello`` measure for
    monthly ocean ``rsntds`` (#818)
  * Use one sufficiently wide ``strlen`` dimension for character coordinates
    and associate character labels with data variables even when their names
    match dimension names (#824, #829)

* **Previously generated output**:

  * Regenerate output affected by the land-area, root-carbon, annual product
    flux, soil-water/depth, sea-ice transport and snow-thickness corrections.
    Regenerate earlier ``Emon.rsds`` output to remove unmasked ocean values.
    Withhold previously generated ``Emon.rsus`` from publication and
    regenerate it after its recipe is validated; metadata compliance alone
    does not establish a correct averaging domain
  * The published-data erratum in #808 remains open: affected-release
    inventory, paired native/published piControl validation, formal erratum
    registration and production reprocessing remain outstanding. This
    release supplies code corrections, not completion of that follow-up

moppy-v1.8.5 (2026-11-02)
-------------------------

**CMIP7 Output Corrections & Long-Running Batch Improvements**

* **Output and mapping fixes**:

  * Correct hemispheric sea-ice totals using the CICE cell areas and latitudes,
    the proper hemisphere split, and the expected output units. Correct the
    ``tossq`` ocean heat-flux calculation and the ``co2`` conversion in
    atmosphere output
  * Stop tile-weighting the CABLE ``cProduct``, ``nProduct`` and ``nLand``
    wood-harvest pools; fix ``vegheight`` tile weighting and the ``rluscs``
    mapping. Output written for these variables by earlier releases may need
    to be regenerated
  * Put monthly CASA-CNP ``time_0`` fields on the time axis, and include time
    bounds for ``sftgif`` in ``LImon`` output
  * Route ocean variables in mixed-realm CMOR tables to the ocean CMORiser,
    map hybrid-height fields to the correct axes, and correct the ACCESS-ESM1.6
    ``spco2`` surface-field mapping
  * Add basin dimensions to ocean overturning streamfunctions, support zonal
    ocean output, and fix hemispheric ``sisnmass`` output branding
  * Add the ACCESS-ESM CO2 pressure-level mapping and released ACCESS-ESM1.6
    CMIP7 batch configurations; resolve QC mappings and range rules using the
    CMIP6 variable name

* **Batch performance and data**:

  * Recreate Dask clusters between source partitions by default and set a
    3 GB worker-memory floor for partitioned jobs; improve long-running worker
    management and keep the repack queue active across partitions
  * Run ``cmip7repack`` concurrently, with automatic CPU sharing between Dask
    and repack workers
  * Update bundled CMIP7 CMOR tables and vocabularies (#759, #779)

moppy-v1.8.4 (2026-10-22)
-------------------------

**Batch Reliability, Sub-Daily Resume & Ocean Diagnostics**

* **Bug fixes**:

  * Resume point-sampled sub-daily output correctly when its final timestamp
    falls at midnight on 1 January: that sample closes the preceding year,
    rather than starting a new year
  * Reprocess ``zostoga`` from the beginning when resuming a batch, because
    its reference state depends on the full input record; persist reference
    fields once so split outputs do not repeatedly read and average them
    (#746)
  * Keep a small netCDF file open on each Dask worker to avoid intermittent
    ``NetCDF: Not a valid ID`` errors during concurrent file opens and closes
    (#747)

* **Performance and data**:

  * Allow source-year partitioning for hourly, three-hourly and six-hourly
    variables, including the ACCESS-ESM1.6 ``huss`` mapping
  * Update the bundled CMIP7 CMOR tables, including the corrected minimum
    longitude for grid variables (#753)

moppy-v1.8.3 (2026-10-14)
-------------------------

**ACCESS-ESM1.6 File Discovery & CMIP7 Resume Fixes**

* **Bug fixes**:

  * Resume CMIP7 batch runs from matching output files by variable, branding,
    frequency and region, so another variant of the same variable cannot be
    mistaken for a completed checkpoint. Use the CMIP7 frequency when choosing
    the automatic year split

* **Model support and data**:

  * Discover split ACCESS-ESM1.6 atmosphere, land, ocean and sea-ice output
    alongside legacy packed files, including the new component filenames and
    date stamps (#584)
  * Handle split-output fixed fields, MOM5 bounds coordinates and land tile
    dimensions when processing ACCESS-ESM1.6 input (#584)
  * Update the bundled CMIP7 CMOR tables and vocabularies (#744, #750)

moppy-v1.8.2 (2026-10-06)
-------------------------

**File Discovery, Formula Processing & Metadata Fixes**

* **Bug fixes**:

  * Discover ocean and ocean biogeochemistry files using both the older
    ``1mon``/``1yr`` and newer ``1monthly``/``1yearly`` filename conventions,
    and accept output directories with a suffix after their three-digit number
  * Treat dimension names in ocean biogeochemistry formulas as literal values,
    rather than looking them up as model variables; add the missing ``log10``
    formula operation and report a clearer error for missing model variables
  * Remove inherited native ``cell_measures`` attributes when a CMOR table's
    ``--MODEL`` placeholder has no configured replacement. Files written by
    1.8.1 could otherwise contain a dangling measure reference and fail CF
    compliance checks

* **Performance and operations**:

  * Allow formulas explicitly marked ``partitionable`` to use source-year
    partitioning when their calculation is local in time; keep time-reducing
    formulas unpartitioned (#741)
  * Generate batch configs with the official ``access-consortium`` publication
    profile by default, with an option to select the personal profile
  * Update the bundled CMIP7 CMOR tables and vocabularies (#730, #738)

moppy-v1.8.1 (2026-09-22)
-------------------------

**CMIP7 Publication Metadata, Ocean Diagnostics & Operational Fixes**

* **New features**:

  * Add an opt-in ``access-consortium`` publication profile that removes
    personal creator metadata, sets the official ACCESS Consortium contact,
    and avoids requiring a local user profile for official batch runs (#726)
  * Add the CMIP7 ``license`` description and per-file ``history`` provenance
    attributes to published output (#724, #725)
  * Add ``Ofx.basin`` from the bundled ACCESS-ESM basin mask, including
    CF-compliant integer flag metadata (#717)

* **Bug fixes**:

  * Require explicit CMIP7 parent and child branch times instead of silently
    using numeric defaults, while continuing to accept an explicit zero (#727)
  * Aggregate QC observed ranges across every split output file and retain the
    evidence from the file furthest outside its limits (#722)
  * Correct ``zostoga`` to report a steric-height anomaly, handle legacy MOM5
    temperature units, use improved thermal-expansion coefficients, and avoid
    leaking the barotropic free-surface signal into the integral (#720)
  * Fix Celsius conversion for ``tob``, ``thetao`` and ``thetaoga``, and allow
    land-masked weights in all five global-average ocean diagnostics (#721)
  * Fix sub-daily UM fields that use ``time_0``: avoid axis-name conflicts,
    preserve the correct bounds, align point timestamps and filenames, and stop
    producing an extra one-step output file (#700)
  * Preserve per-file tracking IDs, remove raw attributes that should not reach
    CMIP7 output, and restore the intended ``cmip7repack`` compression

* **Performance and operations**:

  * Make the monitor the sole database writer and isolate task failures so one
    failed update cannot stop monitoring the rest of a batch (#679, #680, #683)
  * Size Dask workers from the number of files in each source partition, add a
    lightweight tier for self-contained mappings, and record calibrated memory
    usage at the same scale (#698, #713)
  * Pin the xarray NetCDF backend to avoid repeated engine detection, and stop
    write-slice subdivision once chunks reach the practical minimum (#693, #695)
  * Allow an explicit grid when calculating ``areacella`` and make output-name
    lookup deterministic (#676, #686)
  * Update the bundled CMIP7 CMOR tables and other vocabulary submodules (#684)

moppy-v1.8.0 (2026-08-28)
-------------------------

**First Stable Release**

The first non-beta release of ACCESS-MOPPy. Every release from ``moppy-v1.0.0a``
to ``moppy-v1.7.20b`` was a PEP 440 pre-release, so ``pip install access_moppy``
without ``--pre`` resolved to nothing and dependency solvers skipped the package
by default. From this release the package installs normally, and the
compatibility promise described in the Versioning and compatibility reference
page applies: the ``moppy-*`` commands and their documented options, the batch
configuration schema, and the documented Python API will not change
incompatibly within the 1.x series. See ``moppy-v1.8.0rc1`` below for the
release-numbering and pipeline changes this release builds on.

* **Bug fixes**:

  * Fix the ``update_analysis3`` CD job, which had failed on every release since
    it was added and left the ``analysis3`` environment to be updated by hand.
    It staged ``environments/analysis3/solved.json``, a file that does not exist
    in ``ACCESS-Analysis-Conda`` — ``pixi run rebuild-env`` re-solves
    ``pixi.lock`` against the edited ``pixi.toml`` and exports
    ``environment.yml``, and those three files are the whole change — so ``git
    add`` aborted the job with ``pathspec did not match any files``. Behind that,
    the ``git diff --cached`` block was missing its closing ``fi``, a syntax
    error the earlier failure had been masking

moppy-v1.8.0rc1 (2026-08-28)
----------------------------

**Release Candidate for the First Stable Release**

* **Release numbering**:

  * ACCESS-MOPPy leaves the beta series. Every release from ``moppy-v1.0.0a``
    to ``moppy-v1.7.20b`` was a PEP 440 pre-release — ``1.7.20b`` normalises to
    ``1.7.20b0`` — so ``pip install access_moppy`` without ``--pre`` resolved to
    nothing and dependency solvers skipped the package by default, while
    ``pyproject.toml`` had already declared ``Development Status :: 5 -
    Production/Stable``. The first final release is ``1.8.0``; this candidate
    carries the same code so the release pipeline can be exercised on a
    non-beta version string before it reaches users
  * Add a Versioning and compatibility reference page stating the scheme and
    what the compatibility promise covers from 1.8.0 onwards: the ``moppy-*``
    commands and their documented options, the batch configuration schema, and
    the documented Python API. Module internals, the generated CMOR scripts and
    the bundled controlled vocabularies, which track their upstream releases,
    are explicitly outside it

* **Release pipeline**:

  * Keep pre-releases away from users automatically. The ``update_analysis3``
    CD job now runs only for final versions, and the conda job uploads
    pre-releases to the ``rc`` label instead of ``main``, so a candidate can be
    published to PyPI and Anaconda and tested on Gadi without entering the
    ``analysis3`` environment. A version string carrying anything other than
    digits and dots — an ``a``/``b``/``rc`` suffix, or the ``+`` local version
    versioneer adds to an untagged build — counts as a pre-release

* **Documentation**:

  * Link the ten minute quick start walkthrough from the documentation landing
    page and the README (#675)
  * Document the release candidate step and the pre-release gating in the
    maintainer release guide
  * Correct the command-line reference, which said ACCESS-MOPPy installs nine
    commands when it installs eleven

moppy-v1.7.20b (2026-08-27)
----------------------------

**Parallel Read Fix & Release Documentation**

* **Bug fixes**:

  * Fix ``TypeError: cannot pickle 'sqlite3.Connection' object`` when ``xr.open_mfdataset`` is opened with ``parallel=True``. The ``preprocess`` callable was a closure over ``self``, so sending it to a Dask worker dragged the whole ``CMORiser`` along, including the SQLite-backed trackers it holds; it is now a module-level function bound with ``functools.partial`` and captures nothing but the requested variable names. The generated CMOR script also guards its ``ds.close()`` teardown, which raised ``AttributeError`` and masked the real error when the dataset never opened (#674)

* **Documentation**:

  * Add a maintainer guide covering how releases are versioned and tagged, what the three CD jobs do, how to check the published artifacts, and how to redo the ``analysis3`` environment update in ``ACCESS-Analysis-Conda`` by hand if the automatic job does not complete (#673)

moppy-v1.7.19b (2026-08-27)
----------------------------

**CF Compliance Backlog & Published Documentation**

* **New features**:

  * Record the release gates a run already checks: ``validate_cmip7_output`` returns the range-check outcome instead of discarding it, a successful ``cmip7repack`` is stamped, and ``enforce_compliance`` reports the compliance verdict through a new ``on_record`` callback. All three ride in the existing ``output_summary``/``compliance`` columns of ``moppy_batch_report.json``, so a report shows evidence rather than inference, and the batch monitor keeps ``skip_qc=True`` (#664)
  * Add ``moppy-qc --show-ranges`` to print the 293 CMIP7 QC range rules as a table or as JSON without touching any data (#663)

* **Bug fixes**:

  * Write the CF-1.11 ``units_metadata`` attribute, which CMOR has written since 3.9 and MOPPy wrote for neither case: whether a temperature in ``K``/``degC`` is a scale point or a difference (CF §3.1), and whether a real-world calendar counts leap seconds (CF §4.4). Gated on the file declaring CF-1.11 or later, so the CF-1.7 CMIP6 tables are unaffected (#669)
  * Stop the source's ``valid_range`` leaking into the output files. MOM's transport diagnostics carry ``valid_range = (-1e20, 1e20)`` — the model's own missing value reused as a sentinel — which reached ``umo``/``vmo``/``wmo`` with the CMIP fill value on the range boundary instead of outside it. ``valid_min``/``valid_max`` are dropped only when the table entry is silent (#668)
  * Stop bounds variables repeating their parent coordinate's attributes, which CF §7.1 forbids: ``lat_bnds``, ``lon_bnds`` and ``time_bnds`` first, then the two CMIP6-era CMOR exceptions that remained — ``units`` on ``vertices_latitude``/``vertices_longitude`` and ``standard_name``/``units`` on ``lev_bnds``, which now keeps only its own ``formula_terms`` (#651, #662)
  * Give parametric vertical coordinates a ``computed_standard_name`` (CF §4.3.3), naming what their ``formula_terms`` evaluate to for the hybrid-height variables ``cl``, ``cli`` and ``clw``. Neither ``CMIP7_coordinate.json`` nor ``CMIP6_coordinate.json`` carries the field, so the value comes from CF Appendix D, with a table entry winning if one is ever added (#670)
  * Stop writing the ``--MODEL``, ``--OPT`` and ``--UGRID`` ``cell_measures`` placeholders into the files; they are instructions to the modelling centre, not attribute values, and ``siu``/``siv`` shipped with ``cell_measures = "--MODEL"``. A new ``model_info.cell_measures`` block lets a model name a real measure for a staggered point where the table declines to (#666)
  * Pick the CMIP7 atmosphere grid label from the field's stagger point rather than always reading the ``default`` grid, which gave the section-30 pressure-level diagnostics the wrong label; the hand-written ``ua``/``uas``/``va``/``vas`` overrides are now reproduced by the same rule (#656)
  * Add the CF §2.6.2 ``title`` global attribute to CMIP6 and CMIP7 output

* **Documentation**:

  * Publish the four tutorial notebooks under Tutorials and surface the Python API in the docs, and rework ``tutorials/getting_started.rst`` into the notebooks' companion reference (#652)
  * Render the ``moppy-tui`` and ``moppy-cmorise`` screenshots from the code itself at documentation build time, so they cannot drift from the TUI the package ships (#653)
  * Explain the publication QC pipeline as one four-stage sequence across the landing page and README, and render all 293 range rules from ``cmip7_ranges.yml`` as a generated reference page (#663)

moppy-v1.7.18b (2026-08-25)
----------------------------

**CMIP7 ILAMB Support & CF Compliance Fixes**

* **New features**:

  * Make the ILAMB link mechanism CMIP7-aware: resolve CMIP7 branded filenames back to their CMIP6 ``(table_id, variable_id)`` via the bundled compound-name mapping, add a ``cmip7`` DRS format with auto-detection, restrict a link tree to one frequency (with ``frequency_overrides`` and an explicit ``variables`` selection) so ILAMB cannot read monthly and daily copies of a variable as chunks of one series, and give time-chunked variables their own subdirectory. The batch hook now passes ``ilamb_frequency``/``ilamb_variables`` through and warns when zero links are created (#646)

* **Bug fixes**:

  * Give ``lev_bnds`` its own ``formula_terms`` from the coordinate table's ``z_bounds_factors`` so hybrid-height variables (``cl``, ``cli``, ``clw``) satisfy CF §4.3.3; it is skipped when the terms are empty or a referenced variable is absent, so no dangling reference is written (#641)
  * Create coordinate bounds on the internal-calculation path, which returned early and left ``areacella`` with no ``lat_bnds``/``lon_bnds`` and no ``bounds`` attribute, failing two mandatory WCRP ``ATTR001`` checks (#647)
  * Fix monthly ``tasmax``/``tasmin`` (CMIP7 ``tas_tmaxavg``/``tas_tminavg``) being written bit-identical to ``tas``: they now read the model's within-day extrema fields and reduce them to a monthly mean, matching the CF ``cell_methods``. The daily variants, which renamed the daily *mean* field, are fixed by the same change (#644)

* **Documentation**:

  * Add a Quick start section for first-time users on NCI Gadi, with a minimal runnable batch config primer for each supported project (CMIP7 FastTrack, CMIP6Plus, TIPMIP) (#650)

moppy-v1.7.17b (2026-08-24)
----------------------------

**Compliance Backfill Tool & Grid/Coordinate Bug Fixes**

* **New features**:

  * Add ``moppy-compliance-backfill``, a utility to run the ``compliance_check`` CF/WCRP suites against the earliest published file per variable for runs made before ``compliance_check`` existed (#629)

* **Bug fixes**:

  * Cast ocean grid i/j index coordinates to ``int32``; the platform-default ``int64`` broke THREDDS OPeNDAP/NCSS access to published ocean files (#638)
  * Fix ``lon_bnds`` wraparound for the 0°-crossing cell on global grids, which produced a non-monotonic bounds pair for self-contained fx variables (``mrsofc``, ``slthick``) (#635)
  * Fix `nominal_resolution = "none"` for realms with no dedicated model component (#633)
  * Warn instead of silently falling back when ``institution_id`` is missing from the CMIP7 CV (#636)
  * Resolve a seaice ``vertices`` coordinate/attribute mismatch flagged by the compliance checker (#630)
  * Add ``fgco2`` and ``volcello`` to the ESM1.6 CMIP7 baseline batch config and config generator; both had working mappings but were never requested by any run (#640)
  * Exclude unsupported AERmon ``ua``/``va`` from the integration test whitelist; ACCESS only implements the pressure-level variant, not the model-level one AERmon requires (#639)

moppy-v1.7.16b (2026-08-20)
----------------------------

**Ocean `lev` Coordinate Metadata & Compliance Gate Timing**

* **Features**:

  * Track output file count and combined volume per CMORising task and surface the summary in batch reports (#613)

* **Bug fixes**:

  * Resolve the `olevel` generic level name to the CMOR `depth_coord` entry so 3-D ocean variables' `lev` coordinate carries proper CMOR metadata instead of the model's raw MOM attributes, and generate `lev_bnds` from the model's own cell edges (#619)
  * Rename the `sw_ocean` original coordinate to `lev` so `wo`/`wmo` reach the renamed vertical axis (#618)
  * Run the `compliance_check` gate on each output file as it is written instead of only after the full partition finishes, so every split of a partition is validated instead of just the first (#622)

moppy-v1.7.15b (2026-08-13)
----------------------------

**Batch Compliance Gate**

* **New features**:

  * Add the ``compliance_check`` batch option, which runs the ``cf:1.11`` and matching WCRP compliance-checker suites on the first file a variable writes and stops that variable when it fails, so a broken CMORisation is caught after the first ``source_partition_years`` partition instead of after the full time series. The JSON report is kept in the per-variable script directory, and a failing file is renamed with a ``.compliance_failed`` suffix. Failure severity is controlled by ``compliance_check_min_weight`` (default ``3``, mandatory checks only) and the suites by ``compliance_check_suite`` (default derived from ``cmip_version``, so a CMIP6 batch is never validated against the CMIP7 vocabulary). The report records which suites, enforced weight and esgvoc vocabulary version produced it, and WCRP checks that fail only because the esgvoc vocabulary database is unavailable are reported but not enforced

moppy-v1.7.14b (2026-08-13)
----------------------------

**CMIP7 Parent Metadata & Compound Metadata Fixes**

* **Bug fixes**:

  * Correct CMIP7 `piControl`/`esm-piControl` parent metadata handling so parent requirements follow the CV's `parent_experiment_id` instead of being hardcoded as root experiments, and default parent metadata now points to the correct spin-up experiments (#609)
  * Include the optional CMIP7 `experiment` vocabulary value in global attributes, omitting it when the selected experiment vocabulary does not provide it (#611)
  * Apply CMIP7 compound-name `cell_measures` and `long_name` overrides from the bundled compound-name mappings (#612)

moppy-v1.7.13b (2026-08-11)
----------------------------

**Batch Report Identifiers & CMIP7 Experiment ID Fix**

* **Features**:

  * Include `source_id` and `variant_label` in batch reports alongside `experiment_id` for downstream tooling (#605)

* **Bug fixes**:

  * Remove the case-fuzzy CMIP7 `experiment_id` alias table so lowercase spellings like `esm-picontrol` no longer silently resolve to the distinct `piControl` experiment's metadata (#608)

* **Documentation**:

  * Clarify Gadi/submodule install docs and raise an actionable error when vocabulary submodules are missing (#607)

* **Infrastructure**:

  * Bump `prefix-dev/setup-pixi` from 0.10.0 to 0.10.1 (#606)

moppy-v1.7.12b (2026-08-10)
----------------------------

**Chunking Fix, Recursion Guard & Source Partitioning Scope**

* **Bug fixes**:

  * Guard `CMORiser.__getattr__` against dunder probes and mid-unpickling attribute access that could previously trigger infinite recursion (#601)
  * Batch multiple time steps in `DatasetChunker` under the max chunk-size bound instead of always falling back to one step per task when a single step already meets the minimum target (#603)
  * Skip `source_partition_years` instead of failing for self-contained mappings and for frequencies other than monthly/daily (#604)

* **Performance**:

  * Enable `parallel=True` for `open_mfdataset` reads when a safe single-threaded, multi-process Dask client is active (#601)

moppy-v1.7.11b (2026-08-07)
----------------------------

**Atmosphere/Land Batch Performance**

* **Performance**:

  * Compute `time_bnds` directly from the sliced time coordinate instead of carrying it through from the raw multi-file merge, fixing atmos/land monthly variables timing out on multi-century batch runs (#599)

moppy-v1.7.10b (2026-08-07)
----------------------------

**Source Partitioning & Ocean Scalar Coordinates**

* **Bug fixes**:

  * Skip source file partitioning instead of failing when a variable's calculation type does not support it (#598)
  * Synthesize the `deltasigt` scalar coordinate for `mlotst` so it is no longer missing from ocean output (#597)

moppy-v1.7.9b (2026-08-06)
----------------------------

**Source File Partitioning**

* **Performance**:

  * Add opt-in year-based source file partitioning to build independent Dask graphs for long direct-mapping runs (#596)

moppy-v1.7.8b (2026-08-06)
----------------------------

**Resumable Batches & Active Monitor Updates**

* **Features**:

  * Resume partially completed CMORisation batches from the first unfinished time period (#593)
  * Append variables to an active batch monitor without submitting a second monitor (#594)

* **Bug fixes**:

  * Clear stale timing, error, memory, and PBS metadata when rerunning failed tasks (#595)

* **Infrastructure**:

  * Update the CMIP7 CMOR table submodule pointer (#592)

moppy-v1.7.7b (2026-08-05)
----------------------------

**Large-Batch Scheduling & Publication Throttling**

* **Features**:

  * Add a rolling limit for in-flight variable jobs in large batches (#591)

* **Performance**:

  * Run generated experiments sequentially and throttle publication to shared storage (#590)
  * Batch PBS worker-state queries to reduce scheduler load (#590)

moppy-v1.7.6b (2026-08-05)
----------------------------

**JobFS Finishing, Sea-Ice Grid Labels & Documentation**

* **Bug fixes**:

  * Apply the correct final CMIP7 grid labels to sea-ice output (#589)

* **Performance**:

  * Finish CMIP7 split files on JobFS before publishing them to shared storage (#588)
  * Generate one initial map and one full-period timeseries instead of per-split QC plots (#588)

* **Documentation**:

  * Update the project status and document current ocean and sea-ice CMORisation support (#585)

moppy-v1.7.5b (2026-08-04)
----------------------------

**Bug Fixes**

* **Bug fixes**:

  * Fix CMIP7 sea-ice grid labels (#580)
  * Allow loading files with duplicate non-time coordinate indexes (#581)
  * Fix parent metadata for root experiments (#582)

moppy-v1.7.4b (2026-08-03)
----------------------------

**Adaptive Dask Sizing, QC Staging & Dashboard Fixes**

* **Features**:

  * Add cross-experiment Dask worker-memory calibration and a worker-scaling recommendation tool (#576)
  * Add a reusable batch configuration generator for ACCESS-ESM1-6 ensembles (#578)

* **Bug fixes**:

  * Sort file-pattern glob results to ensure deterministic Dask worker sizing (#576)
  * Show dashboard timestamps in the user's timezone (#579)

* **Performance**:

  * Generate per-file QC plots from jobfs staging to reduce shared filesystem load (#578)

* **Infrastructure**:

  * Update the CMIP7 CMOR tables submodule pointer (#577)

moppy-v1.7.3b (2026-07-29)
----------------------------

**Bug Fixes**

* **Bug fixes**:

  * Fix time_bnds dtype drifting from time coordinate's declared type (#575)

moppy-v1.7.2b (2026-07-29)
----------------------------

**Dashboard Fix, QC Plot Fix & Documentation**

* **Bug fixes**:

  * Fix moppy-tui failures panel scroll keys appearing dead (#574)
  * Fix missing attributes for qc_plots (#573)

* **Documentation**:

  * Major documentation overhaul (#572)

moppy-v1.7.1b (2026-07-29)
----------------------------

**Dask Memory Reporting & Bug Fixes**

* **Features**:

  * Add reporting of Dask worker peak memory usage (#571)

* **Bug fixes**:

  * Fix CMIP7 variables written as double instead of float, causing fill value precision drift (#570)

* **Infrastructure**:

  * Update submodule pointers to latest branch HEADs (#568)

moppy-v1.7.0b (2026-07-28)
----------------------------

**Jobfs Staging, Dashboard Improvements & Reliability Fixes**

* **Features**:

  * Add opt-in jobfs write-staging for batch CMORisation (#567)
  * Add ACCESS experiment metadata to NetCDF outputs (#564)
  * Add fail panel navigation to the CLI dashboard (#566)
  * Add support for hourly frequency ``E1hr`` in CMIP6 table parsing

* **Bug fixes**:

  * Fix driver memory growth during chunked Dask writes (#565)
  * Update monitor loop to handle PBS ``E`` state and improve output logging
  * Disable graph optimization in the CMORiser ``compute`` method
  * Fix timezone handling in the CLI dashboard

moppy-v1.6.12b (2026-07-27)
----------------------------

**Bug Fixes & Testing**

* **Bug fixes**:

  * Treat CMIP7 range QC violations as warnings instead of failures (#561)
  * Preserve daily time resolution for daily ``tasmin`` and ``tasmax`` outputs (#562, #563)

* **Testing**:

  * Make the CMOR integration-test output directory configurable and clean up generated output

moppy-v1.6.11b (2026-07-27)
----------------------------

**Features, Bug Fixes & Performance**

* **Features**:

  * Add input-file completeness checks before CMORisation (#554)
  * Add QC plot support for split output files (#553)

* **Bug fixes**:

  * Fix CMIP7 filename time ranges to use frequency-appropriate precision (#557)
  * Propagate chunk settings to atmosphere, ocean, and sea-ice CMORisers (#559)
  * Fix the ``moppy-tui`` dashboard footer
  * Remove unused ocean variables and update resource settings in the ACCESS-ESM1-6 baseline configuration

* **Performance**:

  * Make CMIP7 QC reductions lazy (#560)
  * Bound Dask spatial chunks and defer CMIP7 compression to ``cmip7repack`` (#555)
  * Prefetch Dask slices during NetCDF writes (#556)
  * Align Dask worker sizing with chunked-write memory requirements (#558)

* **Infrastructure**:

  * Update pixi dependency requirements and PyPI exclusion settings

moppy-v1.6.10b (2026-07-24)
----------------------------

**Features, Bug Fixes & Performance**

* **Features**:

  * CLI: only select specific variables when ``--variable`` is passed (#552)

* **Bug fixes**:

  * Fix handling of missing ``grid_label`` in job scripts and Python driver (#548 follow-up)
  * Change QC range violations to emit warnings instead of raising errors (#550)
  * Improve time-gap error messages with diagnostic detail (#551)

* **Performance**:

  * Parallelise ``cmip7repack`` calls across split output files (#549)

* **Infrastructure**:

  * Update batch configuration: extend walltime to 6 hours and add 1 hr file mapping
  * Update batch configuration: adjust scheduler options and walltime for variable resources

moppy-v1.6.9b (2026-07-22)
---------------------------

**Features**

* **Features**:

  * Resolve CMIP7 grid labels on a per-variable basis and remove ``grid_label`` from CMIP7 metadata configuration (#548)

moppy-v1.6.8b (2026-07-22)
---------------------------

**Features, Bug Fixes & Infrastructure**

* **Features**:

  * Add ``moppy-qc-plots`` CLI for regenerating QC diagnostic plots (#537)
  * Add ``--rerun-variable`` and ``--force`` flags to ``moppy-cmorise`` (#538)
  * Add batch rerun CLI support (#539)
  * Add carbon and soil variables to ACCESS-ESM1-6 baseline batch config example

* **Bug fixes**:

  * Fix QC plots to mask fill values and render them as gray (#543)
  * Fix ``_iter_time_chunks`` to decode numeric CF time and enable ``split_years`` (#544)
  * Fix PBS job configuration and optimise resource allocation for ocean and atmosphere variables

* **Infrastructure**:

  * Remove CMIP7 shims for ACCESS consortium (#547)
  * Update submodule pointers to latest branch HEADs (#536, #540, #546)
  * Bump ``actions/checkout`` from 7.0.0 to 7.0.1 (#541)
  * Bump ``actions/setup-python`` from 6 to 7 (#542)

moppy-v1.6.7b (2026-07-17)
---------------------------

**Bug Fixes & Infrastructure**

* **Bug fixes**:

  * Fix QC plots to process only files written by the current variable (#533)

* **Documentation**:

  * Update README (#532)

* **Infrastructure**:

  * Update submodule pointers to latest branch HEADs (#534)
  * Update GitHub CD workflow

moppy-v1.6.6b (2026-07-16)
---------------------------

**Bug Fixes**

* **Bug fixes**:

  * Fix bug in Jinja CMORisation template

moppy-v1.6.5b (2026-07-16)
---------------------------

**QC Plots & DOI Provenance**

* **Features**:

  * Implement QC plots for per-variable diagnostics (#530)
  * Implement ACCESS-ESM1.5 overlay on QC plots for CMIP6 comparison (#531)
  * Add DOI attribute for ACCESS-MOPPy provenance in CMIP6 and CMIP7 vocabularies

* **Documentation**:

  * Add DOI badge to README

moppy-v1.6.4b (2026-07-16)
---------------------------

**Features & Bug Fixes**

* **Features**:

  * Add functionality to split output files (#529)

* **Bug fixes**:

  * Fix circular import and restore version retrieval
  * Replace deprecated ``input_paths`` with ``input_data`` in template and README (#527)

* **Infrastructure**:

  * Add ``cmip7-repack`` dependency to ``access-moppy-esmval`` package

moppy-v1.6.3b (2026-07-15)
---------------------------

**Bug Fixes & Features**

* **Features**:

  * Add ``--help``/``-h`` flag to ``moppy-cmorise`` CLI (#525)

* **Bug fixes**:

  * Use ``Path(__file__)`` for ``cmor-cvs.json`` to avoid hyphen in package name (#526)

moppy-v1.6.2b (2026-07-15)
---------------------------

**Bug Fixes**

* **Bug fixes**:

  * Add templates ``__init__.py`` and ``*.j2`` glob to package-data (#524)

moppy-v1.6.1b (2026-07-15)
---------------------------

**Bug Fixes, Performance & Batch Workflow Improvements**

* **Features**:

  * Group per-variable log dirs under ``logs/`` and enable DRS by default (#519)
  * Make fixed (fx) fields discoverable: skip discovery for self-contained variables, add fx patterns for atmosphere/land (#515)
  * Speed up batch CMORisation: multi-process Dask, per-variable worker sizing, and skip redundant daily-file validation (#499)
  * Optimise memory allocation in batch processing (#501)

* **Bug fixes**:

  * Fix integer-overflow in ``sftof`` standardisation and log full traceback (#523)
  * Fix missing entries in ``TABLE_TO_FREQ``
  * Clip ``huss`` to zero to remove numerical noise (#521)
  * Fix unit issues for ``thetao`` and other variables
  * Fix monitor task killed due to OOM (#518)
  * Fix three defects in the batch PBS worker template (#509)
  * Fix ``nbp`` mapping formula for ACCESS-ESM1-6 (#502)
  * Add ``cmip7-repack`` to conda package run dependencies (#514)

* **Infrastructure**:

  * Update conda module version to latest in batch configuration files
  * Update submodule pointers to latest branch HEADs (#516, #500)

moppy-v1.6.0b (2026-07-10)
---------------------------

**CMIP7 QC Hardening, Ocean/Time-Axis Reliability & Batch Workflow Enhancements**

* **Features**:

  * Add CMIP7 QC per-variable rules for all 293 ACCESS-ESM1-6 variables with batch report integration (#456)
  * Add ``ilamb_input_format`` option to batch processing (#484)
  * Add static target handling in resampling validation (#494)

* **Bug fixes**:

  * Enforce strict CMOR time-axis integrity checks for sorting, duplicates, and interval continuity (#470)
  * Fix Oyr ocean resampling pipeline (resampling path, yearly time/bounds/filename, calendar) (#463)
  * Align ocean CMOR output with published reference (vertices, bounds, level axis) (#465)
  * Fix chunked indexer failure in ``ocean_floor`` for CMIP7 ``tob`` processing (#486)
  * Restore ``tob`` Kelvin conversion and load bundled ``areacello`` for ACCESS-ESM1-6 ocean/sea-ice mappings (#488, #489)
  * Fix CMIP7 QC output variable selection for vertices auxiliaries and closed-range boundary checks (#485, #495)
  * Fix duplicate timestamps for multi-variable ocean inputs and normalize hybrid ``b_bnds`` ordering (#482, #480)
  * Fix 6hr/3hr frequency handling and missing-value sentinel behavior (#497, #498, #496)

* **Testing / Infrastructure**:

  * Add CMIP7 baseline integration pytest suite and dedicated full-CMORisation test entry points by CMIP generation (#474, #472)
  * Optimize batch report generation and include timestamps in ``batch_report.json`` filenames (#475, #483)
  * Bump ``prefix-dev/setup-pixi`` from 0.9.6 to 0.10.0 (#467)
  * Update submodule pointers to latest branch HEADs (#493, #487, #476, #471, #466, #460, #458)

moppy-v1.5.1b (2026-06-23)
---------------------------

**CMIP7 Data Output & Infrastructure Updates**

* **Features**:

  * Enable DRS output for WCRP full CMOR integration tests (#450)
  * Repack CMIP7 NetCDF outputs (#449)

* **Bug fixes**:

  * Fix casing for ACCESS institution ID in CMIP7 shims

* **Infrastructure**:

  * Remove CMIP7_CVs submodule
  * Bump ``peter-evans/create-pull-request`` from 7 to 8 (#448)
  * Bump ``actions/checkout`` from 6.0.3 to 7.0.0 (#447)

moppy-v1.5.0b (2026-06-23)
---------------------------

**CMIP7 Compliance Updates, Test Data Improvements & Mapping Fixes**

* **Features**:

  * Add variable-level test granularity and CMIP7 support (#443)
  * Update CMIP7 compliance checker fixes (#446)

* **Bug fixes**:

  * Fix ``calculate_differ`` in ACCESS-ESM1-5 mapping
  * Fix ``Oyr.osalttend`` to use yearly ``salt_tendency_expl`` (#440)
  * Fix time units handling for ``tasmax`` and ``tasmin`` when source units contain ``?`` (#439)

* **Testing / Infrastructure**:

  * Use external test data root for integration and end-to-end tests (#442)
  * Update submodule pointers to latest branch HEADs (#445)

moppy-v1.4.1b (2026-06-17)
---------------------------

**Bug Fixes, CI Improvements & Documentation**

* **Features**:

  * Support ``ACCESS-ESM1-6`` as ``source_id`` in CMIP6/CMIP6Plus vocabularies (#436)

* **Bug fixes**:

  * Fix strip leading slash from pattern before ``os.path.join`` in CMOR template (#435)
  * Improve ``_diagnose_no_files`` message when ``start_year``/``end_year`` are unset (#434)

* **Documentation**:

  * Document CMIP7 FastTrack baseline workflow (#431)
  * Derive docs version from package metadata (#430)
  * Merge duplicate batch processing docs (#429)

* **CI / Infrastructure**:

  * Add daily submodule auto-update workflow (#437)
  * Fix submodule auto-update workflow POSIX compatibility and ref issues

moppy-v1.4.0b (2026-06-16)
---------------------------

**CMIP7 Support, Automatic File Discovery & Batch Report Enhancements**

* **CMIP7 / CMIP6Plus support**:

  * Add ``mip-cmor-tables`` backend for CMIP6Plus (CMIP7-ready) (#424)
  * Add temporary CMIP7 ACCESS source shim (#426)
  * Add ACCESS-ESM1-6 CMIP7 Baseline batch config example (#427)
  * Fix MIP table name routing to correct CMORiser (follow-up to #424) (#425)

* **Automatic file discovery**:

  * Add automatic file discovery for CMORisation (#423)

* **Batch reports**:

  * Add durable batch JSON report (#419)
  * Capture structured PBS metadata in batch reports (#421)

* **Bug fixes**:

  * Fix atmosphere and ocean variables workflow geophysical variable fails (#402)
  * Fix ``cl`` and related CMORisation issue (#403)
  * Fix WCRP Geophysical Variable Detection + time bounds for sea-ice (SImon/SIday) (#404)
  * Fix: normalize CF time units to canonical HH:MM:SS for WCRP ATTR004 (#394)
  * Delete redundant ``height_0`` in variable coordinate attributes (#410)
  * Add missing time coordinate attributes (#396)
  * Refactor modeling realm handling to support list and string formats

* **Code quality**:

  * Improve core batch tracking docstrings and types (#417)
  * Improve public docstrings and type annotations (#416)

* **CI / Infrastructure**:

  * Add environment configuration to prevent system Python module conflicts
  * Update pixi version to 0.49.0 in CI workflows (#398)
  * Bump ``codecov/codecov-action`` from 6 to 7 (#422)
  * Bump ``actions/checkout`` from 6.0.2 to 6.0.3 (#415)

moppy-v1.3.0b (2026-05-20)
---------------------------

**Batch Processing Dashboard, ESMValTool Maturation & Mapping Stabilization**

* **Batch processing and CLI dashboard**:

  * Add CLI dashboard for batch processing workflows (#379)
  * Add batch-processing monitor to avoid database status mistracking (#384)
  * Improve SQLite handling and reliability, including Lustre journal mode fix (#367)
  * Improve batch-processing documentation and related module documentation

* **ESMValTool integration**:

  * Add and refine ESMValTool integration support with dedicated tests (#382, #386)
  * Add ``access-moppy-esmval`` package support (#354)

* **Variables, derivations and mappings**:

  * Add ``slthick`` mapping support
  * Fix mapping issues across realms and coordinate attribute handling (#389, #385)
  * Fix redundant ocean coordinates and tile fraction extraction (#358, #366)
  * Fix land derivation logic and improve ``snc`` / nominal resolution calculations (#368, #359)
  * Add helper function to address ``zostoga`` CMORisation issue (#357)

* **Documentation and compliance**:

  * Add compliance testing documentation section (#362)

moppy-v1.2.0b (2026-04-30)
---------------------------

**ESMValTool Integration, New Variables & Bug Fixes**

* **ESMValTool integration**: First prototype of ESMValTool integration via
  ``access_moppy.esmval`` module (#345)
* **New variables**: ``snc`` (LImon, via tile-based snow fraction derivation),
  ``sitimefrac``, ``sisnconc``, ``sisnthick``, ``CFday``, ``SIday`` table support
* **Bug fixes**:

  * Fix nominal resolution calculation logic (#342, #344)
  * Fix ``calc_zostoga``: reference thickness, temperature-dependent alpha,
    optional ``temp_ref`` (#288)
  * Fix ``nep`` and ``npp`` land fraction scaling (#333)
  * Fix ``sftlf`` mapping issue (#336)
  * Fix ``mrsos`` mapping issue (#302)
  * Fix ``mrfso`` mapping issue (#301)
  * Fix units, CF standard names, and calculations in ACCESS-ESM1.6 mappings (#330)
  * Fix inconsistencies in ACCESS-ESM1-6 mappings (#319)
  * Fix time-probe detection issue (#337)
  * Solve data loading issue (#329)

* **Improvements**:

  * Divide ``ra``, ``rh``, ``nbp`` by land fraction for CMIP land-mean compliance (#333)
  * Update ACCESS-ESM1.6 mappings to use degC and improve ``ocean_floor`` calculation (#300)
  * Enhanced logging throughout the codebase for better traceability (#318)
  * Multiple performance and correctness fixes (#317)
  * Warn for non-existent CMIP variable or missing model mapping (#316)
  * Check for newer version on PyPI at import time (#315)

* **Testing & Documentation**:

  * Add integration tests for Ofx variables (#339)
  * Add developer documentation for variable mapping system (#313)
  * Bump ``conda-incubator/setup-miniconda`` from 3 to 4 (#327)

moppy-v1.1.0b (2026-04-24)
---------------------------

**Bug Fixes & Extended Variable Support**

* Numerous bug fixes across atmosphere, ocean, sea-ice, and land components
* Extended variable support: ``tran``, ``hfgeou``, ``msftbarot``, ``sftof``, ``zfull``,
  ``landCoverFrac``, ``tsl``, ``gpp``, ``cl``, ``siconc``, ``hfds``, ``zg``, ``so``,
  ``sos``, ``tasmax``, ``tasmin``, and more
* Add support for CMIP6, CMIP6Plus, and CMIP7 controlled vocabularies simultaneously
* ILAMB workflow: batch processing and softlink generator for evaluation of historical
  runs (see documentation and ``Tutorial_CMORise_ILAMB_Variables.ipynb``)
* Re-enable Python 3.13 support
* Improved unit test coverage for derivation modules
* Documentation improvements

moppy-v1.0.0 (2025-10-27)
--------------------------

**Major Rebranding Release**

* **BREAKING CHANGE**: Rebranded from ACCESS-MOPPeR to access_moppy
* **Package name**: Changed from ``access_mopper`` to ``access_moppy``
* **New versioning**: Reset to v1.0.0 with new tag prefix ``moppy-v``
* **Import changes**: All imports now use ``from access_moppy import ...``
* **Installation**: Now install via ``pip install access_moppy``

This release marks the official rebranding of the package while maintaining
all existing functionality. Please update your imports and installation
commands accordingly.
