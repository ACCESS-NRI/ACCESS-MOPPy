"""
Automatic file discovery for ACCESS model raw output.

Given a CMIP compound name (e.g. ``"Omon.tos"``), this module finds the
corresponding raw NetCDF files under a payu archive root without the user
having to specify glob patterns manually.

Discovery resolution order
--------------------------
1. Per-variable ``file_pattern`` in the mapping entry — explicit override,
   useful for edge-cases or legacy folder layouts.
2. Component-level ``frequency_patterns`` from the ``model_info.file_discovery``
    block in the model mapping JSON, with ``{model_var}`` substituted by every
    entry in ``model_variables`` for one-variable-per-file patterns.  Alternative
    legacy packed-file patterns can be listed alongside them.
3. :class:`FileDiscoveryError` is raised when neither source provides a pattern.

Year-based filtering
--------------------
Pass ``start_year`` and/or ``end_year`` to restrict the returned file list to
a particular time range.  Filtering is performed by parsing the year directly
from the filename (no file I/O), so it is cheap even for large archives.
"""

from __future__ import annotations

import glob as _glob
import json
import logging
import re
from functools import cache
from importlib.resources import files
from pathlib import Path
from typing import Optional, Union

from access_moppy.utilities import (
    _get_cmip7_to_cmip6_mapping,
    _mapping_for_cmip_version,
)
from access_moppy.utilities import _resolve_variable_entry as _find_variable_entry

logger = logging.getLogger(__name__)

__all__ = [
    "discover_files",
    "discover_year_range",
    "partition_files_by_year",
    "check_file_completeness",
    "FileDiscoveryError",
    "MissingInputFilesError",
]


# ---------------------------------------------------------------------------
# CMIP table → frequency key used inside file_discovery patterns
# ---------------------------------------------------------------------------

_TABLE_TO_FREQ: dict[str, str] = {
    # Monthly
    "Amon": "mon",
    "Lmon": "mon",
    "Omon": "mon",
    "OPmon": "mon",
    "SImon": "mon",
    "CFmon": "mon",
    "AERmon": "mon",
    "Emon": "mon",
    "LImon": "mon",
    "OImon": "mon",
    # Daily
    "day": "day",
    "Eday": "day",
    "CFday": "day",
    "Oday": "day",
    "SIday": "day",
    "Aday": "day",
    # 3-hourly
    "3hr": "3hr",
    "3hrPt": "3hr",
    "E3hr": "3hr",
    "CF3hr": "3hr",
    # 6-hourly
    "6hrLev": "6hr",
    "6hrPlev": "6hr",
    "6hrPlevPt": "6hr",
    "E6hrZ": "6hr",
    # Hourly
    "E1hr": "1hr",
    # Sub-hourly
    "1hr": "subhr",
    "Esubhr": "subhr",
    # Yearly
    "Oyr": "yr",
    "yr": "yr",
    "Eyr": "yr",
    # Fixed / time-invariant
    "fx": "fx",
    "Ofx": "fx",
}

# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class FileDiscoveryError(Exception):
    """Raised when no file pattern can be determined for a variable."""


class MissingInputFilesError(FileDiscoveryError):
    """Raised when expected monthly (or yearly) input files are absent."""

    def __init__(
        self, missing: list[tuple[int, int | None]], total_expected: int
    ) -> None:
        self.missing = missing
        self.total_expected = total_expected
        lines = [f"{len(missing)} of {total_expected} expected file(s) are missing:"]
        for yr, mo in missing[:20]:
            lines.append(f"  {yr:04d}-{mo:02d}" if mo is not None else f"  {yr:04d}")
        if len(missing) > 20:
            lines.append(f"  ... and {len(missing) - 20} more.")
        super().__init__("\n".join(lines))


# ---------------------------------------------------------------------------
# Internal helpers
# ---------------------------------------------------------------------------


@cache
def _load_full_mappings(model_id: str) -> dict:
    """Load and return the complete mapping JSON for *model_id*."""
    mapping_dir = files("access_moppy").joinpath("mappings")
    model_file = f"{model_id}_mappings.json"
    entry = mapping_dir / model_file
    if not entry.is_file():
        raise FileDiscoveryError(
            f"No mapping file found for model '{model_id}'. "
            "Check that the model_id is correct and a mapping JSON is bundled."
        )
    return json.loads(entry.read_text(encoding="utf-8"))


def _extract_year_from_path(path: Path) -> int | None:
    """Parse the start year from a model output filename.

    Handles all known ACCESS filename conventions:

    Legacy patterns
    ~~~~~~~~~~~~~~~
    * ``ocean-2d-tos-1mon-mean-y_1850.nc``   → ``1850``  (ocean, annual file)
    * ``iceh-1monthly-mean_1850-01.nc``       → ``1850``  (ice, YYYY-MM suffix)
    * ``aiihca.pa-185001_mon.nc``             → ``1850``  (atmosphere, embedded YYYYMM)

    Proposed unified pattern (``YYYYMM-YYYYMM`` range)
    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
    * ``tos_mean_ocean_1mon_185001-185012.nc`` → ``1850``  (start of range)
    * ``wt_mean_ocean_1yr_234501-234512.nc``   → ``2345``

    Spinup / alternative legacy pattern
    ~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~
    * ``ocean-2d-surface_temp-1monthly-mean-ym_0001_01.nc`` → ``1``  (spinup, ``_YYYY_MM``)
    """
    name = path.stem  # strip .nc extension
    # ACCESS component convention: hyphen-delimited YYYY or YYYY-MM datestamp.
    m = re.search(r"\.(\d{4})(?:-\d{2})?$", name)
    if m:
        return int(m.group(1))
    # Unified pattern: _YYYYMM-YYYYMM at end of stem (start of time range)
    m = re.search(r"_(\d{6})-\d{6}$", name)
    if m:
        return int(m.group(1)[:4])
    # Newer ACCESS convention: trailing _YYYY_MM (e.g. "...-mean-ym_0001_01")
    m = re.search(r"_(\d{4})_\d{2}$", name)
    if m:
        return int(m.group(1))
    # Legacy: _YYYY or _YYYY-MM at end of stem (ocean annual, ice monthly)
    m = re.search(r"_(\d{4})(?:-\d{2})?$", name)
    if m:
        return int(m.group(1))
    # Legacy: embedded YYYYMM inside stem (atmosphere: pa-185001_mon)
    m = re.search(r"-(\d{4})\d{2}(?:_|$)", name)
    if m:
        return int(m.group(1))
    # Fallback: last 4-digit sequence that looks like a plausible year.
    # Upper bound guards against matching unrelated integers; no lower bound
    # so that spinup years below 1000 are not silently dropped.
    candidates = [int(y) for y in re.findall(r"\d{4}", name) if int(y) <= 2999]
    return candidates[-1] if candidates else None


def partition_files_by_year(
    paths: list[str], partition_years: int
) -> list[tuple[int, list[str]]]:
    """Group input paths into calendar-aligned year partitions."""
    if isinstance(partition_years, bool) or partition_years <= 0:
        raise ValueError("partition_years must be a positive integer")

    partitions: dict[int, list[str]] = {}
    for path in paths:
        year = _extract_year_from_path(Path(path))
        if year is None:
            raise ValueError(f"Could not extract a year from input path: {path}")
        partition_start = (year // partition_years) * partition_years
        partitions.setdefault(partition_start, []).append(path)

    return [
        (partition_start, sorted(partitions[partition_start]))
        for partition_start in sorted(partitions)
    ]


def _extract_year_month_from_path(
    path: Path,
) -> tuple[int, int] | tuple[int, None] | None:
    """Parse ``(year, month)`` or ``(year, None)`` from a model output filename.

    Returns ``None`` when no year can be determined.  Returns ``(year, None)``
    for filenames that encode only a year (e.g. annual ocean files).
    """
    name = path.stem
    # ACCESS component convention: hyphen-delimited YYYY-MM or YYYY datestamp.
    m = re.search(r"\.(\d{4})(?:-(\d{2}))?$", name)
    if m:
        month = int(m.group(2)) if m.group(2) is not None else None
        return int(m.group(1)), month
    # Unified range pattern _YYYYMM-YYYYMM → start
    m = re.search(r"_(\d{6})-\d{6}$", name)
    if m:
        raw = m.group(1)
        return int(raw[:4]), int(raw[4:6])
    # Newer ACCESS convention: trailing _YYYY_MM
    m = re.search(r"_(\d{4})_(\d{2})$", name)
    if m:
        return int(m.group(1)), int(m.group(2))
    # Trailing _YYYY-MM  (ice: iceh-1monthly-mean_1850-01)
    m = re.search(r"_(\d{4})-(\d{2})$", name)
    if m:
        return int(m.group(1)), int(m.group(2))
    # Trailing _YYYY only (ocean annual: _1850)
    m = re.search(r"_(\d{4})$", name)
    if m:
        return int(m.group(1)), None
    # Embedded YYYYMM in stem (atmosphere: pa-185001_mon)
    m = re.search(r"-(\d{4})(\d{2})(?:_|$)", name)
    if m:
        return int(m.group(1)), int(m.group(2))
    candidates = [int(y) for y in re.findall(r"\d{4}", name) if int(y) <= 2999]
    return (candidates[-1], None) if candidates else None


def _build_patterns(
    var_entry: dict,
    component: str,
    freq: str,
    file_discovery_cfg: dict,
) -> list[str]:
    """Return a list of relative glob patterns (relative to ``input_root``).

    Patterns are built from the per-variable ``file_pattern`` override if
    present, otherwise from the component-level ``frequency_patterns`` in
    ``file_discovery_cfg``. A mapping's ``input_frequency`` selects its source
    stream when that differs from the requested output frequency.

    Each pattern is relative to the run root so that the caller can prepend
    ``input_root`` before globbing.
    """
    # --- Per-variable explicit override ---
    explicit = var_entry.get("file_pattern")
    if explicit:
        # Explicit patterns are already relative to input_root
        return [explicit] if isinstance(explicit, str) else list(explicit)

    # --- Component-level config ---
    comp_cfg = file_discovery_cfg.get("components", {}).get(component)
    if comp_cfg is None:
        raise FileDiscoveryError(
            f"No file_discovery config for component '{component}'. "
            f"Add a 'file_discovery.components.{component}' block to model_info "
            "or a per-variable 'file_pattern' to the mapping entry."
        )

    freq_patterns = comp_cfg.get("frequency_patterns", {})
    # Some monthly products must be derived from daily samples before averaging.
    freq = var_entry.get("input_frequency", freq)
    file_glob = freq_patterns.get(freq)
    if file_glob is None:
        raise FileDiscoveryError(
            f"No pattern for frequency '{freq}' under component '{component}'. "
            f"Available frequencies: {list(freq_patterns)}."
        )

    # A frequency may map to a single glob (string) or several alternative
    # globs (list).  The list form lets one mapping cover multiple raw-output
    # naming conventions that appear in different experiments — e.g. the legacy
    # "1mon-mean-y_*" and the newer "1monthly-mean-ym_*" ocean layouts.
    globs = [file_glob] if isinstance(file_glob, str) else list(file_glob)

    configured_subdirs = comp_cfg.get("subdir", "")
    subdirs = (
        [configured_subdirs]
        if isinstance(configured_subdirs, str)
        else list(configured_subdirs)
    )
    output_dir_pattern = file_discovery_cfg.get(
        "output_dir_pattern", "output[0-9][0-9][0-9]*"
    )

    unsubstitutable_globs: list[str] = []
    patterns: list[str] = []
    for subdir in subdirs:
        for file_glob in globs:
            if "{model_var}" in file_glob:
                # Per-variable files: one pattern per model variable.  Some
                # mixed legacy + per-variable configs also include packed-file
                # fallbacks that do not need model variables; keep those usable
                # for mapping entries that intentionally omit model_variables.
                daily_vars = set(var_entry.get("daily_model_variables", ()))
                model_variables = [
                    mv
                    for mv in (var_entry.get("model_variables") or [])
                    if mv not in daily_vars
                ]
                if not model_variables:
                    unsubstitutable_globs.append(file_glob)
                    continue
                patterns.extend(
                    f"{output_dir_pattern}/{subdir}/{file_glob.replace('{model_var}', mv)}"
                    for mv in model_variables
                )
            else:
                # Legacy single-file streams pack all variables by frequency.
                patterns.append(f"{output_dir_pattern}/{subdir}/{file_glob}")
    if not patterns and unsubstitutable_globs:
        raise FileDiscoveryError(
            "All patterns for frequency "
            f"'{freq}' under component '{component}' require {{model_var}} "
            "substitution but the mapping entry has no 'model_variables'. "
            f"Patterns: {unsubstitutable_globs}"
        )
    return patterns


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------


def _diagnose_no_files(
    input_root: Path,
    compound_name: str,
    model_id: str,
    start_year: Optional[int],
    end_year: Optional[int],
    *,
    cmip_version: str | None = None,
) -> str:
    """Return a human-readable explanation of why ``discover_files`` found nothing.

    Called only when the main discovery returns an empty list.  Performs a
    second, cheaper pass to distinguish three failure modes:

    1. Year-filter excluded all matches — reports the years actually present.
    2. Glob matched nothing — reports the output directories searched and the
       patterns used.
    3. No output directories exist at all — suggests checking the archive root.
    """
    table, cmor_name = compound_name.split(".", 1)
    all_mappings = _load_full_mappings(model_id)
    model_info = all_mappings.get("model_info", {})
    file_discovery_cfg = model_info.get("file_discovery", {})

    found = _find_variable_entry(all_mappings, compound_name)
    if found is None:
        return ""  # already handled by FileDiscoveryError before we reach this

    component, var_entry = found
    var_entry = _mapping_for_cmip_version(var_entry, cmip_version)
    freq = _TABLE_TO_FREQ.get(table)
    if freq is None:
        return ""

    try:
        patterns = _build_patterns(var_entry, component, freq, file_discovery_cfg)
    except FileDiscoveryError:
        return ""
    freq = var_entry.get("input_frequency", freq)

    # Glob without any year filter
    pre_filter: list[Path] = []
    for pattern in patterns:
        pre_filter.extend(Path(m) for m in _glob.glob(str(input_root / pattern)))

    if pre_filter:
        # Files exist — year filter was the culprit
        years = sorted(
            y for p in pre_filter if (y := _extract_year_from_path(p)) is not None
        )
        year_range = f"{years[0]}–{years[-1]}" if years else "unknown"
        if start_year is not None and end_year is not None:
            requested = f"{start_year}\u2013{end_year}"
        elif start_year is not None:
            requested = f"{start_year} onwards"
        elif end_year is not None:
            requested = f"up to {end_year}"
        else:
            requested = "unspecified"
        return (
            f"{len(pre_filter)} file(s) matched the '{freq}' pattern for '{cmor_name}' "
            f"(available years: {year_range}), but none fell within the requested "
            f"range ({requested})."
        )

    # No glob matches — check whether output directories exist at all
    output_dir_pattern = file_discovery_cfg.get(
        "output_dir_pattern", "output[0-9][0-9][0-9]*"
    )
    output_dirs = sorted(input_root.glob(output_dir_pattern))
    if not output_dirs:
        return (
            f"No directories matching '{output_dir_pattern}' found under "
            f"'{input_root}'. Check that 'input_folder' points to the payu "
            "archive root (the directory that contains output000/, output001/, …)."
        )

    dir_summary = (
        f"{output_dirs[0].name}…{output_dirs[-1].name}"
        if len(output_dirs) > 1
        else output_dirs[0].name
    )
    return (
        f"No '{freq}' files for '{cmor_name}' found in {len(output_dirs)} output "
        f"director(y/ies) ({dir_summary}). "
        f"Patterns searched: {patterns}."
    )


def _parse_year_arg(value: Union[int, str, None], param: str) -> Optional[int]:
    """Normalise a *start_year* / *end_year* argument to a plain ``int``.

    Accepts integers directly and zero-padded strings such as ``"0001"``
    (common in pi-control experiments whose calendar begins at year 1).
    """
    if value is None or isinstance(value, int):
        return value
    try:
        return int(value)
    except (TypeError, ValueError):
        raise ValueError(
            f"'{param}' must be an integer or a zero-padded year string "
            f"(e.g. 1 or '0001'), got {value!r}."
        ) from None


def check_file_completeness(
    paths: list[Path],
    freq: str = "mon",
) -> list[tuple[int, int | None]]:
    """Return a list of missing ``(year, month)`` or ``(year, None)`` slots.

    Inspects *paths* using filename parsing only (no file I/O).  The expected
    sequence is inferred from the minimum and maximum slots found in the
    filenames.

    Parameters
    ----------
    paths:
        Files returned by :func:`discover_files`.
    freq:
        Output frequency key (e.g. ``"mon"``, ``"6hr"``, ``"day"``).
        Only ``"yr"`` triggers annual-only checking; all other frequencies
        expect one file per month.

    Returns
    -------
    list
        Empty when no slots are missing; otherwise the missing
        ``(year, month)`` tuples (or ``(year, None)`` for annual files)
        sorted in chronological order.

    Raises
    ------
    MissingInputFilesError
        Never raised by this function itself — callers that want to abort on
        missing files should inspect the return value and raise explicitly, or
        use the *check_completeness* parameter of :func:`discover_files`.
    """
    if not paths:
        return []

    slots: list[tuple[int, int | None]] = []
    for p in paths:
        ym = _extract_year_month_from_path(p)
        if ym is not None:
            slots.append(ym)

    if not slots:
        return []

    has_months = any(mo is not None for _, mo in slots)

    if freq == "yr" or not has_months:
        # Annual completeness check
        years = sorted({yr for yr, _ in slots})
        expected_yrs = list(range(years[0], years[-1] + 1))
        present_yrs = set(years)
        return [(yr, None) for yr in expected_yrs if yr not in present_yrs]

    # Monthly completeness check
    present: set[tuple[int, int]] = set()
    for yr, mo in slots:
        if mo is not None:
            present.add((yr, mo))

    if not present:
        return []

    min_yr = min(yr for yr, _ in present)
    min_mo = min(mo for yr, mo in present if yr == min_yr)
    max_yr = max(yr for yr, _ in present)
    max_mo = max(mo for yr, mo in present if yr == max_yr)

    expected: list[tuple[int, int]] = []
    yr, mo = min_yr, min_mo
    while (yr, mo) <= (max_yr, max_mo):
        expected.append((yr, mo))
        mo += 1
        if mo > 12:
            mo, yr = 1, yr + 1

    return [(yr, mo) for yr, mo in expected if (yr, mo) not in present]


def discover_files(
    input_root: str | Path,
    compound_name: str,
    model_id: str,
    start_year: Union[int, str, None] = None,
    end_year: Union[int, str, None] = None,
    check_completeness: bool = False,
    *,
    cmip_version: str | None = None,
) -> list[Path]:
    """Discover raw model output files for a CMIP variable.

    Parameters
    ----------
    input_root:
        Root directory of the payu archive (contains ``output000/``,
        ``output001/``, …).
    compound_name:
        CMIP compound name such as ``"Omon.tos"`` or a CMIP7 branded name.
    model_id:
        ACCESS model identifier that selects the mapping JSON.
    start_year:
        When given, files whose year (parsed from the filename) is strictly
        before *start_year* are excluded.  No file I/O is performed.
        Accepts an ``int`` or a zero-padded string (e.g. ``"0001"``), which
        is useful for pi-control experiments whose calendar starts at year 1.
    end_year:
        When given, files whose year is strictly after *end_year* are excluded.
        Accepts the same formats as *start_year*.
    check_completeness:
        When ``True``, raise :class:`MissingInputFilesError` if any expected
        monthly (or yearly) files are absent according to filename parsing.
        Has no effect for fixed fields (``fx`` frequency).  Defaults to
        ``False`` to preserve existing behaviour.
    cmip_version:
        Output vocabulary version used to select version-specific inputs.
        Inferred as CMIP7 for branded names.

    Returns
    -------
    list[Path]
        Sorted, deduplicated list of matching :class:`~pathlib.Path` objects.

    Raises
    ------
    FileDiscoveryError
        If the variable has no mapping, the component has no
        ``file_discovery`` config, or the frequency is not recognised.
    MissingInputFilesError
        If *check_completeness* is ``True`` and one or more expected monthly
        (or yearly) files are absent.
    ValueError
        If *compound_name* is not in ``"table.variable"`` format.

    Examples
    --------
    Discover all monthly ocean surface-temperature files::

        files = discover_files("/g/data/.../archive", "Omon.tos")

    Restrict to a decade::

        files = discover_files(
            "/g/data/.../archive", "Amon.tas",
            start_year=1990, end_year=1999,
        )
    """
    start_year = _parse_year_arg(start_year, "start_year")
    end_year = _parse_year_arg(end_year, "end_year")

    if compound_name.count(".") > 1:
        equivalent = _get_cmip7_to_cmip6_mapping(compound_name)
        if equivalent is None:
            raise FileDiscoveryError(f"Unknown CMIP7 compound name '{compound_name}'.")
        compound_name = equivalent
        cmip_version = cmip_version or "CMIP7"

    if "." not in compound_name:
        raise ValueError(
            f"Invalid compound_name '{compound_name}'. "
            "Expected 'table.variable' format, e.g. 'Omon.tos'."
        )

    input_root = Path(input_root)
    table, cmor_name = compound_name.split(".", 1)

    all_mappings = _load_full_mappings(model_id)
    model_info = all_mappings.get("model_info", {})
    file_discovery_cfg = model_info.get("file_discovery", {})

    # Locate the variable in the mapping
    found = _find_variable_entry(all_mappings, compound_name)
    if found is None:
        raise FileDiscoveryError(
            f"No supported mapping for '{compound_name}' in model '{model_id}'. "
            "Add a validated mapping for this table.variable product."
        )
    component, var_entry = found
    var_entry = _mapping_for_cmip_version(var_entry, cmip_version)

    # Determine output frequency from the CMIP table name
    freq = _TABLE_TO_FREQ.get(table)
    if freq is None:
        raise FileDiscoveryError(
            f"Unknown CMIP table '{table}' — cannot determine output frequency. "
            "Add it to file_discovery._TABLE_TO_FREQ or use a per-variable "
            "'file_pattern' in the mapping entry."
        )

    # Build glob patterns (relative to input_root)
    patterns = _build_patterns(var_entry, component, freq, file_discovery_cfg)

    # Glob
    found_paths: set[Path] = set()
    first_per_pattern: set[Path] = set()
    for pattern in patterns:
        full_pattern = str(input_root / pattern)
        matches = sorted(Path(match) for match in _glob.glob(full_pattern))
        found_paths.update(matches)
        if matches:
            first_per_pattern.add(matches[0])

    # Year-based filtering — filename-only, no file I/O. Fixed fields are
    # exempt: they are time-invariant, so any file provides them, and their
    # patterns may legitimately point at files (e.g. output000's monthly
    # stream) whose filename year lies outside the requested window.
    if freq != "fx" and (start_year is not None or end_year is not None):
        filtered: set[Path] = set()
        for p in found_paths:
            year = _extract_year_from_path(p)
            if year is None:
                # Cannot parse year — keep the file to be safe
                filtered.add(p)
                continue
            if start_year is not None and year < start_year:
                continue
            if end_year is not None and year > end_year:
                continue
            filtered.add(p)
        found_paths = filtered

    result = sorted(found_paths)

    # Fixed fields need one file per input stream. The component patterns match
    # one file per output segment (fx fields are either duplicated per segment,
    # like the ocean's *-fx.nc, or ride along in the monthly stream), so keep
    # the first match of each pattern. Packed legacy streams match a single
    # pattern; split ESM1.6 output has one pattern per model variable.
    if freq == "fx" and len(result) > len(first_per_pattern):
        logger.info(
            "discover_files: '%s' is a fixed field — keeping %d of %d matching "
            "file(s) (%s)",
            compound_name,
            len(first_per_pattern),
            len(result),
            sorted(first_per_pattern),
        )
        result = sorted(first_per_pattern)

    if result:
        years = [y for p in result if (y := _extract_year_from_path(p)) is not None]
        if years:
            logger.info(
                "discover_files: %d file(s) found for '%s' — year range %d–%d",
                len(result),
                compound_name,
                min(years),
                max(years),
            )
        else:
            logger.info(
                "discover_files: %d file(s) found for '%s' (year range unknown)",
                len(result),
                compound_name,
            )
    else:
        logger.info("discover_files: no files found for '%s'", compound_name)

    if check_completeness and freq != "fx" and result:
        missing = check_file_completeness(result, freq=freq)
        if missing:
            total_expected = len(result) + len(missing)
            raise MissingInputFilesError(missing, total_expected)

    # Some ocean products require a separate daily diagnostic as well as the
    # archived monthly field. Discover the latter first so extra daily history
    # cannot extend the requested output period (including for batch jobs).
    daily_vars = var_entry.get("daily_model_variables")
    if daily_vars and result:
        daily_patterns = _build_patterns(
            {"model_variables": daily_vars}, component, "day", file_discovery_cfg
        )
        years = [y for p in result if (y := _extract_year_from_path(p)) is not None]
        lo = min(years) if years else start_year
        hi = max(years) if years else end_year
        daily_paths = set()
        for pattern in daily_patterns:
            for match in _glob.glob(str(input_root / pattern)):
                path = Path(match)
                year = _extract_year_from_path(path)
                if year is None or (
                    (lo is None or lo <= year) and (hi is None or year <= hi)
                ):
                    daily_paths.add(path)
        if not daily_paths:
            raise FileDiscoveryError(
                f"'{compound_name}' requires daily inputs {daily_vars} in its monthly coverage"
            )
        result = sorted(set(result) | daily_paths)

    return result


def discover_year_range(
    input_root: str | Path,
    compound_name: str,
    model_id: str,
    *,
    cmip_version: str | None = None,
) -> tuple[int, int] | None:
    """Return the ``(first_year, last_year)`` span of available raw output files.

    The range is derived purely from filenames — no file I/O is performed —
    so it is cheap even for large archives.

    Parameters
    ----------
    input_root:
        Root directory of the payu archive (contains ``output000/``,
        ``output001/``, …).
    compound_name:
        CMIP compound name such as ``"Omon.tos"`` or a CMIP7 branded name.
    model_id:
        ACCESS model identifier that selects the mapping JSON.
    cmip_version:
        Output vocabulary version used to select version-specific inputs.
        Inferred as CMIP7 for branded names.

    Returns
    -------
    tuple[int, int] | None
        ``(first_year, last_year)`` if any files are found, ``None`` otherwise.

    Raises
    ------
    FileDiscoveryError
        Same conditions as :func:`discover_files`.
    """
    # discover_files with no year filter — still filename-only, no file I/O
    paths = discover_files(
        input_root, compound_name, model_id=model_id, cmip_version=cmip_version
    )
    if not paths:
        return None
    years = [y for p in paths if (y := _extract_year_from_path(p)) is not None]
    if not years:
        return None
    return min(years), max(years)
