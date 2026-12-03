from __future__ import annotations

import importlib.metadata as importlib_metadata
import json
import logging
import re
import warnings
from collections.abc import ItemsView, Iterator, KeysView, Mapping, ValuesView
from datetime import timedelta
from importlib.resources import files
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple, Union

import cftime
import numpy as np
import pandas as pd
import requests
import xarray as xr
from cftime import date2num, num2date

# Optional import for CMIP7 data request functionality
try:
    from data_request_api.content import dump_transformation as dt
    from data_request_api.query import data_request as dr

    DATA_REQUEST_API_AVAILABLE = True
except ImportError:
    dt = None
    dr = None
    DATA_REQUEST_API_AVAILABLE = False

_SUBMONTHLY_INPUT_VARIABLES = {"tasmax", "tasmin"}
_MONTHLY_TABLE_IDS = {
    # Legacy CMIP6 table names
    "Amon",
    "AERmon",
    "AERmonZ",
    "Lmon",
    "Omon",
    "Emon",
    "SImon",
    "CFmon",
    "mon",
    # New MIP CMOR table names (mip-cmor-tables)
    "APmon",
    "APmonLev",
    "APmonZ",
    "APmonClim",
    "APmonClimLev",
    "AEmon",
    "AEmonLev",
    "AEmonZ",
    "ACmon",
    "ACmonZ",
    "OPmon",
    "OPmonLev",
    "OPmonZ",
    "OPmonClim",
    "OPmonClimLev",
    "OBmon",
    "OBmonLev",
    "LPmon",
    "LImon",
    "GIAmon",
    "GIGmon",
}

logger = logging.getLogger(__name__)


def get_bundled_resource_path(filename: str):
    """Return the importlib Traversable for a file inside access_moppy/resources/.

    Use with ``importlib.resources.as_file`` to obtain a concrete filesystem path:

        with as_file(get_bundled_resource_path("fx.areacello.nc")) as resolved:
            ds = xr.open_dataset(str(resolved))
    """
    return files("access_moppy").joinpath("resources").joinpath(filename)


_PYPI_URL = "https://pypi.org/pypi/access_moppy/json"


type_mapping = {
    "real": np.float32,
    "double": np.float64,
    "float": np.float32,
    "int": np.int32,
    "short": np.int16,
    "byte": np.int8,
}


def _get_cmip7_to_cmip6_mapping(cmip7_compound_name: str) -> Optional[str]:
    """
    Get CMIP6 equivalent for a CMIP7 compound name, supporting exact matches and regex patterns.

    Args:
        cmip7_compound_name: CMIP7 compound name or regex pattern

    Returns:
        CMIP6 equivalent compound name, or None if no mapping exists
    """
    import json
    import re

    # Load the CMIP7 to CMIP6 mapping file
    try:
        mapping_dir = files("access_moppy.mappings")
        mapping_file = "cmip7_to_cmip6_compound_name_mapping.json"

        cmip7_to_cmip6_mapping = {}
        entry = mapping_dir / mapping_file
        if entry.is_file():
            cmip7_to_cmip6_mapping = json.loads(entry.read_text(encoding="utf-8"))

        if not cmip7_to_cmip6_mapping:
            logger.warning("CMIP7 to CMIP6 mapping file '%s' not found", mapping_file)
            return None

    except Exception as e:
        logger.warning("Error loading CMIP7 to CMIP6 mapping: %s", e)
        return None

    # Check for exact match first (case insensitive)
    for key in cmip7_to_cmip6_mapping.keys():
        if key.lower() == cmip7_compound_name.lower():
            return cmip7_to_cmip6_mapping[key]

    # Check if it's a regex pattern (contains special characters)
    regex_chars = set("*+?[]{}()^$|\\")
    if any(char in cmip7_compound_name for char in regex_chars):
        # Handle as regex pattern
        try:
            pattern = re.compile(cmip7_compound_name, re.IGNORECASE)
            matches = [
                key for key in cmip7_to_cmip6_mapping.keys() if pattern.search(key)
            ]

            if len(matches) == 0:
                logger.warning(
                    "No CMIP7 variables found matching pattern '%s'",
                    cmip7_compound_name,
                )
                return None
            elif len(matches) == 1:
                return cmip7_to_cmip6_mapping[matches[0]]
            else:
                logger.warning(
                    "Pattern '%s' matches multiple variables: %s. Please specify one exactly.",
                    cmip7_compound_name,
                    sorted(matches),
                )
                return None

        except re.error as e:
            logger.warning("Invalid regex pattern '%s': %s", cmip7_compound_name, e)
            return None

    # Not found
    return None


def load_model_info(model_id: str) -> Dict:
    """Return the ``model_info`` section from the consolidated mapping file.

    Args:
        model_id: Model identifier (e.g., ``"ACCESS-ESM1-6"``).

    Returns:
        The ``model_info`` dict, or an empty dict when no mapping file exists.
    """
    mapping_dir = files("access_moppy.mappings")
    model_file = f"{model_id}_mappings.json"
    entry = mapping_dir / model_file
    if entry.is_file():
        return json.loads(entry.read_text(encoding="utf-8")).get("model_info", {})
    return {}


def _mapping_for_cmip_version(entry: dict, cmip_version: str | None) -> dict:
    """Apply version-specific recipe fields without changing the source entry."""
    calculation = entry.get("calculation_overrides", {}).get(cmip_version)
    if calculation is not None:
        entry = {**entry, "calculation": calculation}
    overrides = entry.get("mapping_overrides", {}).get(cmip_version)
    return {**entry, **overrides} if overrides is not None else entry


def load_model_mappings(
    compound_name: str, model_id: str, *, cmip_version: str | None = None
) -> Dict:
    """
    Load Mappings for ACCESS models for CMIP6.

    Args:
        compound_name: CMIP6 compound name or CMIP7 branded name.
        model_id: Model identifier (e.g., 'ACCESS-ESM1-6').
        cmip_version: Output vocabulary version. Inferred as CMIP7 for branded
            names. Selects version-specific mapping fields, including native inputs.

    Returns:
        Dictionary containing variable mappings for the requested compound name.
    """
    if compound_name.count(".") > 1:
        cmip_version = cmip_version or "CMIP7"
        compound_name = _get_cmip7_to_cmip6_mapping(compound_name)
        if compound_name is None:
            return {}
    _, cmor_name = compound_name.split(".")
    entry = load_variable_entry(compound_name, model_id)
    if entry is not None:
        entry = _mapping_for_cmip_version(entry, cmip_version)

    # If model file not found or variable not found, return empty dict
    return {cmor_name: entry} if entry is not None else {}


def load_variable_entry(cmor_name: str, model_id: str) -> Optional[Dict[str, Any]]:
    """Return a mapping by CMOR name or ``table.variable``, or ``None``.

    Also accepts a bare CMOR name for callers that need to inspect a
    *different* variable than the one being CMORised (e.g. resolving which grid
    an ``areacella`` should be built on from the variable it must match).

    Bare names with multiple recipes are ambiguous and raise ``ValueError``;
    pass a compound name to select one. A fresh dict is returned on every call.
    """
    return _find_variable_entry(cmor_name, model_id)[1]


def load_variable_component(cmor_name: str, model_id: str) -> Optional[str]:
    """Return the mapping component (e.g. ``"ocean"``) a variable sits under.

    This is the component of the entry :func:`load_variable_entry` returns, or
    ``None`` if the variable is not mapped (or sits in the flat ``variables``
    fallback, which carries no component).
    """
    return _find_variable_entry(cmor_name, model_id)[0]


_MAPPING_COMPONENTS = (
    "aerosol",
    "atmosphere",
    "land",
    "landIce",
    "ocean",
    "oceanBgchem",
    "time_invariant",
    "sea_ice",
    "variables",
)


def _resolve_variable_entry(
    all_mappings: dict, name: str
) -> tuple[Optional[str], Dict[str, Any]] | None:
    """Select one complete recipe, shared by processing and file discovery.

    Exact ``table.variable`` keys take precedence across *all* components.
    Shared short-name entries respect ``supported_compound_names``. Entries
    without that field retain their legacy behavior. Never merge recipes or
    choose between ambiguous matches by component order.
    """
    entries = [
        (None if component == "variables" else component, key, entry)
        for component in _MAPPING_COMPONENTS
        for key, entry in all_mappings.get(component, {}).items()
    ]
    if "." in name:
        _, short_name = name.split(".")
        candidates = [(c, e) for c, k, e in entries if k == name]
        if not candidates:
            candidates = [(c, e) for c, k, e in entries if k == short_name]
        candidates = [
            (c, e)
            for c, e in candidates
            if name in e.get("supported_compound_names", [name])
        ]
    else:
        candidates = [(c, e) for c, k, e in entries if k.split(".")[-1] == name]
    if len(candidates) > 1:
        raise ValueError(
            f"Ambiguous mapping for '{name}'. Use a table.variable name and "
            "ensure only one recipe supports that product."
        )
    return candidates[0] if candidates else None


def _find_variable_entry(
    cmor_name: str, model_id: str
) -> tuple[Optional[str], Optional[Dict[str, Any]]]:
    mapping_dir = files("access_moppy.mappings")

    # Load model-specific consolidated mapping
    model_file = f"{model_id}_mappings.json"

    entry = mapping_dir / model_file
    if entry.is_file():
        all_mappings = json.loads(entry.read_text(encoding="utf-8"))

        return _resolve_variable_entry(all_mappings, cmor_name) or (None, None)

    return None, None


def resolve_atmosphere_grid_key(dimensions: Mapping[str, Any] | None) -> str:
    """Return the ``cmip7_grid_labels["atmosphere"]`` key for a mapping entry.

    ACCESS atmosphere output sits on four horizontal grids that share the same
    nominal resolution but not the same points, and CMIP7 registers a separate
    grid label for each.  The mapping entry's dimension names identify which
    one a field was written on:

    - ``lat``/``lon``     -> theta (mass) points          -> ``"default"``
    - ``lat``/``lon_u``   -> U points                     -> ``"U"``
    - ``lat_v``/``lon``   -> V points                     -> ``"V"``
    - ``lat_v``/``lon_u`` -> staggered "uv" points, used by the section-30
      pressure-level diagnostics (ta, ua, zg, ...)        -> ``"other"``

    Args:
        dimensions: The ``dimensions`` dict of a mapping entry.

    Returns:
        The key to look up in the component's grid-label config.  Callers fall
        back to ``"default"`` when the returned key is not configured.
    """
    dims = set(dimensions or {})
    lat_v = "lat_v" in dims
    lon_u = "lon_u" in dims
    if lat_v and lon_u:
        return "other"
    if lon_u:
        return "U"
    if lat_v:
        return "V"
    return "default"


def invert_atmosphere_grid_labels(
    grid_labels: Mapping[str, Any] | None,
) -> Dict[str, str]:
    """Map each atmosphere CMIP7 grid label back to the stagger key it belongs to.

    The inverse of the ``cmip7_grid_labels["atmosphere"]`` lookup, for callers
    that are handed a label and need the point it stands for (e.g. an
    ``areacella`` requested as ``grid_label="g110"``).

    A label configured for more than one key cannot identify a point, so it is
    left out rather than resolved arbitrarily; callers fall back to their
    normal source for the key.

    Args:
        grid_labels: The ``model_info["cmip7_grid_labels"]`` block, or ``None``.

    Returns:
        Mapping of grid label to stagger key, e.g. ``{"g110": "other"}``.
    """
    atmosphere = (grid_labels or {}).get("atmosphere") or {}
    keys_by_label: Dict[str, list] = {}
    for key, label in atmosphere.items():
        keys_by_label.setdefault(label, []).append(key)
    return {label: keys[0] for label, keys in keys_by_label.items() if len(keys) == 1}


def mapping_entry_is_self_contained(entry: Mapping[str, Any]) -> bool:
    """Whether a mapping entry declares that it needs no primary input files.

    Two forms qualify:

    - ``calculation.type == "internal"``: the field is computed (e.g. areacella
      from the grid) rather than read.
    - ``model_variables == []``: every field the formula needs is pulled from a
      bundled resource by a nested ``load_ressource_data`` call, so nothing is
      taken from the main input dataset.

    The empty ``model_variables`` is a declaration, not an omission.
    """
    calc = entry.get("calculation") or {}
    model_vars = entry.get("model_variables")
    return calc.get("type") == "internal" or (
        isinstance(model_vars, list) and len(model_vars) == 0
    )


def is_self_contained_variable(compound_name: str, model_id: str) -> bool:
    """Whether ``compound_name`` can be CMORised without any input files.

    Accepts a CMIP6 ``table.variable`` name or a CMIP7 branded name. Returns
    False whenever the answer cannot be established (unknown variable, no
    mapping, untranslatable CMIP7 name), so callers fall back to the normal
    path that requires input files.

    File discovery should be skipped for variables this returns True for:
    there is nothing to discover, and any files found would never be read.
    """
    cmip6_name = compound_name
    if compound_name.count(".") > 1:  # CMIP7 branded name
        translated = _get_cmip7_to_cmip6_mapping(compound_name)
        if translated is None:
            return False
        cmip6_name = translated

    if cmip6_name.count(".") != 1:
        return False
    _, cmor_name = cmip6_name.split(".")

    entry = load_model_mappings(cmip6_name, model_id).get(cmor_name)
    if not entry:
        return False
    return mapping_entry_is_self_contained(entry)


def _model_mapping_file_exists(model_id: str) -> bool:
    """
    Check whether a mapping file exists for the given model_id.

    Args:
        model_id: Model identifier (e.g., 'ACCESS-ESM1-6').

    Returns:
        True if a mapping file for the model is bundled, False otherwise.
    """
    model_file = f"{model_id}_mappings.json"
    mapping_dir = files("access_moppy.mappings")
    return (mapping_dir / model_file).is_file()


def get_monthly_ocean_files(
    compound_name: str,
    model_id: str,
    root_folder: str = "/g/data/p73/archive/CMIP7/ACCESS-ESM1-6/spinup/Dec25-PI-control/",
    target_folders: str = "output40[0-9]/ocean/",
) -> List[str]:
    """
    Find ocean data files for a given CMOR variable.

    This utility function searches for ocean model output files that correspond to a
    specific CMIP variable by using the variable mapping to identify the required
    model variables and then searching for files with the ocean-specific naming pattern.

    Args:
        compound_name: CMOR compound name (e.g., 'Omon.so', 'Ofx.areacello')
        root_folder: Root directory to search for files (default: ACCESS-ESM1.6 Dec spin-up path)
        target_folders: Target folder pattern relative to root_folder (default: output40[0-9]/ocean/)
        model_id: Model identifier for loading mappings (default: ACCESS-ESM1.6)

    Returns:
        List of absolute paths to matching ocean files

    Raises:
        ValueError: If compound_name format is invalid
        FileNotFoundError: If root directory doesn't exist

    Examples:
        >>> # Find ocean salinity files
        >>> files = get_monthly_ocean_files("Omon.so")
        >>> print(f"Found {len(files)} salinity files")

        >>> # Find ocean cell area files (different location)
        >>> area_files = get_monthly_ocean_files(
        ...     "Ofx.areacello",
        ...     target_folders="output401/ocean/"
        ... )
    """
    import glob

    # Validate inputs
    if not compound_name or "." not in compound_name:
        raise ValueError(
            f"Invalid compound_name format: {compound_name}. Expected 'table.variable' format."
        )

    # Extract variable name from compound name
    try:
        table_name, variable_name = compound_name.split(".", 1)
    except ValueError:
        raise ValueError(
            f"Invalid compound_name format: {compound_name}. Expected 'table.variable' format."
        )

    # Check if root folder exists
    root_path = Path(root_folder)
    if not root_path.exists():
        raise FileNotFoundError(f"Root folder does not exist: {root_folder}")

    # Load variable mappings
    try:
        mapping = load_model_mappings(compound_name, model_id)
    except Exception as e:
        warnings.warn(f"Could not load mapping for {compound_name}: {e}")
        return []

    if not mapping:
        warnings.warn(f"No mapping found for {compound_name}")
        return []

    # Get model variables from mapping
    model_variables = mapping[variable_name].get("model_variables", [])
    if not model_variables:
        warnings.warn(f"No model variables found in mapping for {compound_name}")
        return []

    # Search for files
    files_found = []
    search_pattern_base = str(root_path / target_folders)

    for model_variable in model_variables:
        # Ocean files typically have pattern: *-{model_variable}-1monthly-mean*.nc
        # For fixed fields, pattern might be different (e.g., ocean-2d-area_t.nc)
        if table_name == "Ofx":
            # Fixed fields have different naming patterns
            filename_patterns = [
                f"*{model_variable}*.nc",  # General pattern for fixed fields
                f"ocean-*-{model_variable}.nc",  # More specific ocean pattern
            ]
        else:
            # Monthly mean files can be encoded with either 1monthly-mean or 1mon-mean.
            filename_patterns = [
                f"*-{model_variable}-1monthly-mean*.nc",
                f"*-{model_variable}-1mon-mean*.nc",
            ]

        for filename_pattern in filename_patterns:
            search_pattern = search_pattern_base + "/" + filename_pattern

            try:
                matching_files = glob.glob(search_pattern)
                files_found.extend(matching_files)

                if not matching_files and len(filename_patterns) == 1:
                    # Only warn if no alternatives were tried
                    warnings.warn(
                        f"No files found for model variable '{model_variable}' with pattern: {search_pattern}",
                        UserWarning,
                    )

            except Exception as e:
                warnings.warn(
                    f"Error searching for files with pattern '{search_pattern}': {e}"
                )

    # Remove duplicates and sort
    files_found = sorted(list(set(files_found)))

    if not files_found:
        warnings.warn(
            f"No ocean files found for {compound_name} in {search_pattern_base}"
        )

    return files_found


class VariableMapping:
    """Dictionary-like wrapper for a CMOR variable mapping.

    ``VariableMapping`` preserves normal mapping access while adding concise
    text and rich HTML representations for notebooks. It is returned by the
    public ``ACCESS_ESM_CMORiser.variable_mapping`` helper so users can inspect
    how a CMIP variable maps to ACCESS model output fields.

    Args:
        mapping_dict: Raw mapping dictionary keyed by CMOR variable name.
        compound_name: CMIP compound name, usually ``"<table>.<variable>"``.
        model_id: ACCESS model identifier.
    """

    def __init__(
        self,
        mapping_dict: Mapping[str, Any],
        compound_name: str,
        model_id: str,
    ) -> None:
        self._mapping = mapping_dict
        self.compound_name = compound_name
        self.model_id = model_id
        self.variable_name = (
            compound_name.split(".")[1] if "." in compound_name else compound_name
        )

    def __getitem__(self, key: str) -> Any:
        """Return a raw mapping entry by key."""
        return self._mapping[key]

    def __contains__(self, key: object) -> bool:
        """Return whether the raw mapping contains ``key``."""
        return key in self._mapping

    def __iter__(self) -> Iterator[str]:
        """Iterate over raw mapping keys."""
        return iter(self._mapping)

    def keys(self) -> KeysView[str]:
        """Return a view of raw mapping keys."""
        return self._mapping.keys()

    def values(self) -> ValuesView[Any]:
        """Return a view of raw mapping values."""
        return self._mapping.values()

    def items(self) -> ItemsView[str, Any]:
        """Return a view of raw mapping items."""
        return self._mapping.items()

    def get(self, key: str, default: Any = None) -> Any:
        """Return a raw mapping entry, or ``default`` if the key is absent."""
        return self._mapping.get(key, default)

    @property
    def mapping(self) -> Mapping[str, Any]:
        """Access the raw mapping dictionary."""
        return self._mapping

    def __repr__(self) -> str:
        if not self._mapping:
            return f"VariableMapping(empty - no mapping found for {self.compound_name})"
        return f"VariableMapping({self.compound_name}, model={self.model_id})"

    def _repr_html_(self) -> str:
        """Rich HTML display for Jupyter notebooks (xarray-inspired theme)."""
        if not self._mapping:
            return f"""
            <div style="border: 1px solid #ddd; margin: 10px 0; font-family: 'Helvetica Neue', Helvetica, Arial, sans-serif; max-width: 800px; display: inline-block;">
                <div style="background: #f7f7f7; border-bottom: 1px solid #ddd; padding: 8px 12px;">
                    <div style="font-weight: bold; color: #666;">❌ Variable Mapping</div>
                    <div style="font-size: 0.9em; color: #999;">No mapping found</div>
                </div>
                <div style="padding: 12px;">
                    <table style="width: 100%; font-size: 0.9em; border-collapse: collapse;">
                        <tr><td style="padding: 3px 0; color: #666; font-weight: 500;">Compound Name:</td><td style="padding: 3px 0; font-family: monospace;">{self.compound_name}</td></tr>
                        <tr><td style="padding: 3px 0; color: #666; font-weight: 500;">Model:</td><td style="padding: 3px 0; font-family: monospace;">{self.model_id}</td></tr>
                    </table>
                    <div style="margin-top: 8px; font-size: 0.85em; color: #888; font-style: italic;">
                        Variable may not be available for this model or compound name may be incorrect.
                    </div>
                </div>
            </div>
            """

        variable_info = list(self._mapping.values())[
            0
        ]  # Get the first (and typically only) variable

        # Build HTML representation in xarray style
        html = f"""
        <div style="border: 1px solid #ddd; margin: 10px 0; font-family: 'Helvetica Neue', Helvetica, Arial, sans-serif; max-width: 800px; display: inline-block;">
            <div style="background: #f7f7f7; border-bottom: 1px solid #ddd; padding: 8px 12px;">
                <div style="font-weight: bold; color: #333;">ACCESS-MOPPy Variable Mapping</div>
                <div style="font-size: 0.9em; color: #666; font-family: monospace;">{self.compound_name}</div>
            </div>
            <div style="padding: 12px;">
                <table style="width: 100%; font-size: 0.9em; border-collapse: collapse;">
        """

        # Model info
        html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500; width: 25%;">Model:</td>
                        <td style="padding: 6px 0; font-family: monospace; color: #0066cc;">{self.model_id}</td>
                    </tr>
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500;">Variable:</td>
                        <td style="padding: 6px 0; font-family: monospace; color: #0066cc;">{self.variable_name}</td>
                    </tr>
        """

        # CF Standard Name
        if "CF standard Name" in variable_info:
            html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500;">CF Standard Name:</td>
                        <td style="padding: 6px 0; font-family: monospace; font-size: 0.85em;">{variable_info["CF standard Name"]}</td>
                    </tr>
            """

        # Units
        if "units" in variable_info:
            html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500;">Units:</td>
                        <td style="padding: 6px 0; font-family: monospace; color: #d73027;">{variable_info["units"]}</td>
                    </tr>
            """

        # Dimensions
        if "dimensions" in variable_info:
            dims = variable_info["dimensions"]
            dim_entries = [
                f"<span style='color: #0066cc;'>{k}</span>: <span style='color: #666;'>{v}</span>"
                for k, v in dims.items()
            ]
            dim_str = ", ".join(dim_entries)
            html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500;">Dimensions:</td>
                        <td style="padding: 6px 0; font-family: monospace; font-size: 0.85em;">{dim_str}</td>
                    </tr>
            """

        # Model Variables
        if "model_variables" in variable_info:
            model_vars = variable_info["model_variables"]
            if len(model_vars) == 1:
                html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500;">Model Variable:</td>
                        <td style="padding: 6px 0; font-family: monospace; color: #0066cc;">{model_vars[0]}</td>
                    </tr>
                """
            else:
                vars_list = "</li><li style='margin: 2px 0;'>".join(model_vars)
                html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500; vertical-align: top;">Model Variables:</td>
                        <td style="padding: 6px 0;">
                            <div style="font-family: monospace; font-size: 0.85em; color: #666;">({len(model_vars)} variables)</div>
                            <div style="max-height: 120px; overflow-y: auto; margin-top: 4px; padding: 6px; background: #f9f9f9; border: 1px solid #eee; border-radius: 3px;">
                                <ul style="margin: 0; padding-left: 15px; font-family: monospace; font-size: 0.8em; color: #0066cc;">
                                    <li style="margin: 2px 0;">{vars_list}</li>
                                </ul>
                            </div>
                        </td>
                    </tr>
                """

        # Calculation/Processing
        if "calculation" in variable_info:
            calc = variable_info["calculation"]
            calc_type = calc.get("type", "unknown")

            # Color code by calculation type (xarray-like)
            type_colors = {
                "direct": "#4caf50",
                "formula": "#ff9800",
                "dataset_function": "#2196f3",
                "internal": "#9c27b0",
            }
            color = type_colors.get(calc_type, "#666")

            html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500;">Processing:</td>
                        <td style="padding: 6px 0;">
                            <span style="background: {color}; color: white; padding: 2px 6px; border-radius: 3px; font-size: 0.8em; font-weight: 500;">{calc_type.upper()}</span>
                        </td>
                    </tr>
            """

            # Add formula or operation details
            if calc_type == "direct" and "formula" in calc:
                html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500; padding-left: 20px;">Formula:</td>
                        <td style="padding: 6px 0; font-family: monospace; color: #333; font-size: 0.85em;">{calc["formula"]}</td>
                    </tr>
                """
            elif calc_type == "formula" and "operation" in calc:
                html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500; padding-left: 20px;">Operation:</td>
                        <td style="padding: 6px 0; font-family: monospace; color: #333; font-size: 0.85em;">{calc["operation"]}</td>
                    </tr>
                """
            elif calc_type == "dataset_function" and "function" in calc:
                html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500; padding-left: 20px;">Function:</td>
                        <td style="padding: 6px 0; font-family: monospace; color: #333; font-size: 0.85em;">{calc["function"]}</td>
                    </tr>
                """

        # Z-axis information (for 3D variables)
        if "zaxis" in variable_info:
            zaxis = variable_info["zaxis"]
            html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500;">Vertical Coord:</td>
                        <td style="padding: 6px 0; font-family: monospace; color: #0066cc;">{zaxis.get("type", "Unknown")}</td>
                    </tr>
            """

        # Positive direction
        if "positive" in variable_info and variable_info["positive"]:
            html += f"""
                    <tr style="border-bottom: 1px solid #eee;">
                        <td style="padding: 6px 0; color: #666; font-weight: 500;">Positive:</td>
                        <td style="padding: 6px 0; font-family: monospace; color: #333;">{variable_info["positive"]}</td>
                    </tr>
            """

        html += """
                </table>
            </div>
        </div>
        """
        return html

    def summary(self):
        """Return a brief summary of the mapping."""
        if not self._mapping:
            return f"No mapping found for {self.compound_name} in model {self.model_id}"

        variable_info = list(self._mapping.values())[0]
        model_vars = variable_info.get("model_variables", [])
        calc_type = variable_info.get("calculation", {}).get("type", "unknown")

        return f"{self.compound_name}: {len(model_vars)} model variable(s), {calc_type} processing"

    def to_dict(self):
        """Return the underlying mapping dictionary."""
        return self._mapping


class FrequencyMismatchError(ValueError):
    """Raised when input files have inconsistent temporal frequencies."""

    pass


class IncompatibleFrequencyError(ValueError):
    """Raised when input frequency cannot be resampled to target CMIP6 frequency."""

    pass


class ResamplingRequiredWarning(UserWarning):
    """Warning when input frequency requires temporal resampling/averaging."""

    pass


class MappingNotFoundWarning(UserWarning):
    """Warning raised when no model mapping is found for a requested CMIP variable."""

    pass


def parse_cmip6_table_frequency(compound_name: str) -> pd.Timedelta:
    """
    Parse table frequency from a compound name.

    Supports both legacy CMIP6 table names (e.g. ``Amon.tas``, ``3hr.pr``)
    and the new MIP CMOR table names used by ``mip-cmor-tables``
    (e.g. ``APmon.tas``, ``OPday.thetao``).  For the new scheme, prefer
    calling :func:`access_moppy.vocabulary_processors.parse_mip_table_frequency`
    directly; this function falls through to it for unknown table IDs so that
    existing callers work without modification.

    Args:
        compound_name: dot-separated compound name (e.g., 'Amon.tas', 'APmon.tas')

    Returns:
        pandas Timedelta representing the target frequency

    Raises:
        ValueError: if compound name format is invalid or frequency not recognized
    """
    try:
        table_id, variable = compound_name.split(".")
    except ValueError:
        raise ValueError(
            f"Invalid compound name format: {compound_name}. Expected 'table.variable'"
        )

    if not table_id or not variable:
        raise ValueError(
            f"Invalid compound name format: {compound_name}. Both table and variable must be non-empty."
        )

    # Map CMIP6 table IDs to their frequencies
    frequency_mapping = {
        # Common atmospheric tables
        "Amon": pd.Timedelta(days=30),
        "Aday": pd.Timedelta(days=1),
        "A3hr": pd.Timedelta(hours=3),
        "A6hr": pd.Timedelta(hours=6),
        "AsubhR": pd.Timedelta(minutes=30),
        "E1hr": pd.Timedelta(hours=1),
        # Aerosol tables (used in CMIP6 and CMIP7 mapping workflows)
        "AERday": pd.Timedelta(days=1),
        "AERhr": pd.Timedelta(hours=1),
        "AERmon": pd.Timedelta(days=30),
        "AERmonZ": pd.Timedelta(days=30),
        # Ocean tables
        "Omon": pd.Timedelta(days=30),
        "Oday": pd.Timedelta(days=1),
        "Oyr": pd.Timedelta(days=365),
        # Land tables
        "Lmon": pd.Timedelta(days=30),
        "Lday": pd.Timedelta(days=1),
        # Emergent/extended tables
        "Emon": pd.Timedelta(days=30),
        "Eday": pd.Timedelta(days=1),
        "Eyr": pd.Timedelta(days=365),
        "Efx": pd.Timedelta(days=0),
        "fx": pd.Timedelta(days=0),
        "Ofx": pd.Timedelta(days=0),
        # Sea ice tables
        "SImon": pd.Timedelta(days=30),
        "SIday": pd.Timedelta(days=1),
        # Additional frequency tables
        "3hr": pd.Timedelta(hours=3),
        "3hrPt": pd.Timedelta(hours=3),
        "6hr": pd.Timedelta(hours=6),
        "day": pd.Timedelta(days=1),
        "mon": pd.Timedelta(days=30),
        "yr": pd.Timedelta(days=365),
        # CF standard tables
        "CFday": pd.Timedelta(days=1),
        "CFmon": pd.Timedelta(days=30),
        "CF3hr": pd.Timedelta(hours=3),
        "CFsubhr": pd.Timedelta(minutes=30),
        # Specialized tables
        "6hrLev": pd.Timedelta(hours=6),
        "6hrPlev": pd.Timedelta(hours=6),
        "6hrPlevPt": pd.Timedelta(hours=6),
    }

    if table_id in frequency_mapping:
        return frequency_mapping[table_id]

    # Fall through to the MIP CMOR table frequency map (APmon, OPmon, …).
    from access_moppy.vocabulary_processors import parse_mip_table_frequency

    try:
        return parse_mip_table_frequency(compound_name)
    except ValueError:
        pass

    raise ValueError(
        f"Unknown table ID: {table_id!r}. Cannot determine target frequency. "
        f"Supported legacy CMIP6 tables: {sorted(frequency_mapping)}. "
        f"New MIP CMOR table names (APmon, OPmon, …) are also supported."
    )


def is_frequency_compatible(
    input_freq: pd.Timedelta, target_freq: pd.Timedelta
) -> tuple[bool, str]:
    """
    Check if input frequency is compatible with target CMIP6 frequency.

    Compatible means the input frequency is higher (more frequent) than or equal to
    the target frequency, allowing for temporal averaging/resampling.

    Special handling for monthly data: recognizes that calendar months (28-31 days)
    are all compatible with CMIP6 monthly tables (typically 30 days).

    Args:
        input_freq: Detected frequency of input files
        target_freq: Target CMIP6 frequency from table

    Returns:
        tuple of (is_compatible: bool, reason: str)
    """
    input_seconds = input_freq.total_seconds()
    target_seconds = target_freq.total_seconds()

    # Check if both frequencies are in the monthly range (20-35 days)
    monthly_min = 20 * 86400  # 20 days in seconds
    monthly_max = 35 * 86400  # 35 days in seconds

    input_is_monthly = monthly_min <= input_seconds <= monthly_max
    target_is_monthly = monthly_min <= target_seconds <= monthly_max

    if input_is_monthly and target_is_monthly:
        # Both are monthly - calendar month variations are expected and compatible
        input_days = input_seconds / 86400
        target_days = target_seconds / 86400
        return (
            True,
            f"Both frequencies are monthly (input: {input_days:.0f} days, target: {target_days:.0f} days). Calendar month variations are compatible.",
        )

    # Standard frequency compatibility check for non-monthly data
    tolerance = 0.01  # 1% tolerance for floating point comparison

    if abs(input_seconds - target_seconds) / target_seconds < tolerance:
        return True, "Frequencies match exactly"
    elif input_seconds < target_seconds:
        # Input is more frequent (higher resolution) - can be averaged down
        ratio = target_seconds / input_seconds
        if ratio == int(ratio):  # Clean integer ratio
            return (
                True,
                f"Input frequency ({input_freq}) can be averaged to target frequency ({target_freq}) with ratio 1:{int(ratio)}",
            )
        else:
            return (
                True,
                f"Input frequency ({input_freq}) can be resampled to target frequency ({target_freq}) with ratio 1:{ratio:.2f}",
            )
    else:
        # Input is less frequent (lower resolution) - cannot be upsampled meaningfully
        return (
            False,
            f"Input frequency ({input_freq}) is lower than target frequency ({target_freq}). Cannot upsample temporal data meaningfully.",
        )


def _is_monthly_target(compound_name: str) -> bool:
    """Check if CMIP6 compound name represents monthly data."""
    table_id, _ = compound_name.split(".")
    return table_id in _MONTHLY_TABLE_IDS


def _detect_frequency_from_concatenated_files(
    file_paths: Union[str, List[str]],
    time_coord: str = "time",
    max_sample_files: int = 10,
) -> pd.Timedelta:
    """
    Efficiently detect frequency using xarray concatenation approach.

    This method uses xr.open_mfdataset() to concatenate files and detect
    frequency from the resulting time coordinate, avoiding individual file processing.

    Args:
        file_paths: Path or list of paths to NetCDF files
        time_coord: name of the time coordinate
        max_sample_files: maximum number of files to sample for detection (for performance)

    Returns:
        Detected frequency as pandas Timedelta
    """
    if isinstance(file_paths, str):
        file_paths = [file_paths]

    # For very large numbers of files, sample a subset for frequency detection
    if len(file_paths) > max_sample_files:
        logger.debug(
            "Sampling %d files from %d total for efficient frequency detection",
            max_sample_files,
            len(file_paths),
        )
        # Sample files from beginning, middle, and end to get representative coverage
        sample_indices = list(range(0, min(max_sample_files // 3, len(file_paths))))
        sample_indices.extend(
            list(
                range(
                    len(file_paths) // 2 - max_sample_files // 6,
                    len(file_paths) // 2 + max_sample_files // 6,
                )
            )
        )
        sample_indices.extend(
            list(range(len(file_paths) - max_sample_files // 3, len(file_paths)))
        )
        # Remove duplicates and ensure we don't exceed bounds
        sample_indices = sorted(
            list(set([i for i in sample_indices if 0 <= i < len(file_paths)]))
        )
        sampled_files = [file_paths[i] for i in sample_indices[:max_sample_files]]
    else:
        sampled_files = file_paths

    try:
        logger.debug(
            "Opening %d files with xarray multi-file dataset...", len(sampled_files)
        )

        # Use xr.open_mfdataset for efficient concatenation
        # decode_cf=False keeps it lazy, combine='nested' with concat_dim for proper concatenation
        with (
            xr.open_mfdataset(
                sampled_files,
                engine="netcdf4",
                decode_cf=False,
                chunks={},
                concat_dim=time_coord,
                combine="nested",
                data_vars="minimal",  # Only concat variables that have the concat dim
                coords="minimal",
                compat="override",  # Skip equality check for non-concat coords (e.g. surface_altitude)
                join="override",  # Don't align indexes across files; each file has its own time slice
            ) as mf_ds
        ):
            # Detect frequency from the concatenated time coordinate
            detected_freq = detect_time_frequency_lazy(mf_ds, time_coord)

            if detected_freq is None:
                raise ValueError(
                    "Could not detect frequency from concatenated time coordinate"
                )

            logger.debug("Efficiently detected frequency: %s", detected_freq)
            return detected_freq

    except Exception as e:
        # Fallback to individual file checking if concatenation fails
        warnings.warn(
            f"Multi-file concatenation failed ({e}), falling back to individual file analysis"
        )
        return _detect_frequency_from_individual_files(sampled_files, time_coord)


def _detect_frequency_from_individual_files(
    file_paths: Union[str, List[str]], time_coord: str = "time"
) -> pd.Timedelta:
    """
    Fallback method: detect frequency from individual files (original approach).

    Used when multi-file concatenation approach fails.
    """
    if isinstance(file_paths, str):
        file_paths = [file_paths]

    frequencies = []
    file_info = []

    logger.debug("Analyzing %d files individually...", len(file_paths))

    # Detect frequency from each file
    for file_path in file_paths:
        try:
            with xr.open_dataset(
                file_path, engine="netcdf4", decode_cf=False, chunks={}
            ) as ds:
                freq = detect_time_frequency_lazy(ds, time_coord)
                if freq is not None:
                    frequencies.append(freq)
                    file_info.append((file_path, freq))
                else:
                    warnings.warn(f"Could not detect frequency for file: {file_path}")
        except Exception as e:
            warnings.warn(f"Error processing file {file_path}: {e}")
            continue

    if not frequencies:
        raise ValueError("Could not detect frequency from any input files")

    # Return the most common frequency
    from collections import Counter

    freq_counts = Counter(frequencies)
    detected_freq = freq_counts.most_common(1)[0][0]

    logger.debug("Detected frequency from individual files: %s", detected_freq)
    return detected_freq


def _validate_monthly_compatibility(
    file_paths: Union[str, List[str]],
    time_coord: str = "time",
    allow_submonthly: bool = False,
) -> pd.Timedelta:
    """
    Validate monthly files allowing for calendar month variations (28-31 days).

    Uses efficient concatenation-based approach when possible, with fallback
    to individual file analysis for validation.
    """
    if isinstance(file_paths, str):
        file_paths = [file_paths]

    # First, try efficient frequency detection
    try:
        detected_freq = _detect_frequency_from_concatenated_files(
            file_paths, time_coord
        )

        # Verify this looks like monthly data
        freq_seconds = detected_freq.total_seconds()
        monthly_min = 20 * 86400  # 20 days in seconds
        monthly_max = 35 * 86400  # 35 days in seconds

        if not (monthly_min <= freq_seconds <= monthly_max):
            # Sub-monthly input (e.g. daily) is expected and valid for variables
            # that aggregate to monthly (tasmax/tasmin). The sampled concatenated
            # detection already confirms the frequency, so accept it directly
            # rather than re-opening every input file one-by-one -- that
            # exhaustive per-file loop can take tens of minutes for a multi-year
            # daily run while verifying something already known.
            if allow_submonthly and freq_seconds < monthly_min:
                logger.debug(
                    "Sub-monthly frequency (%s) confirmed from sample - valid for "
                    "monthly aggregation, skipping per-file validation",
                    detected_freq,
                )
                return detected_freq

            # Otherwise the frequency is unexpected: fall back to opening each
            # file individually so any inconsistent/rogue file can be pinpointed.
            logger.debug(
                "Concatenated frequency (%s) not in monthly range, validating individual files...",
                detected_freq,
            )
            return _validate_monthly_files_individually(
                file_paths, time_coord, allow_submonthly=allow_submonthly
            )

        logger.debug(
            "Validated monthly data with calendar variations (detected: %s)",
            detected_freq,
        )
        return detected_freq

    except Exception as e:
        warnings.warn(f"Concatenation-based detection failed: {e}")
        return _validate_monthly_files_individually(
            file_paths, time_coord, allow_submonthly=allow_submonthly
        )


def _validate_monthly_files_individually(
    file_paths: List[str], time_coord: str = "time", allow_submonthly: bool = False
) -> pd.Timedelta:
    """
    Validate monthly files individually (original detailed validation).

    This is used as a fallback when concatenation-based detection fails
    or when we need detailed per-file validation.
    """
    frequencies = []
    file_info = []

    # Detect frequency from each file
    for file_path in file_paths:
        try:
            with xr.open_dataset(
                file_path, engine="netcdf4", decode_cf=False, chunks={}
            ) as ds:
                freq = detect_time_frequency_lazy(ds, time_coord)
                if freq is not None:
                    frequencies.append(freq)
                    file_info.append((file_path, freq))
                else:
                    warnings.warn(f"Could not detect frequency for file: {file_path}")
        except Exception as e:
            warnings.warn(f"Error processing file {file_path}: {e}")
            continue

    if not frequencies:
        raise ValueError("Could not detect frequency from any input files")

    # Check that all frequencies are in the monthly range (20-35 days)
    monthly_min = 20 * 86400  # 20 days in seconds
    monthly_max = 35 * 86400  # 35 days in seconds

    non_monthly_files = []
    for file_path, freq in file_info:
        freq_seconds = freq.total_seconds()
        if not (monthly_min <= freq_seconds <= monthly_max):
            non_monthly_files.append((file_path, freq))

    if non_monthly_files:
        # allow_submonthly=True: variables like tasmax/tasmin that aggregate daily→monthly
        if allow_submonthly and all(
            freq.total_seconds() < monthly_min for _, freq in non_monthly_files
        ):
            logger.debug(
                "Sub-monthly input detected - valid for monthly aggregation (tasmax/tasmin)"
            )
        else:
            error_msg = "Files do not appear to be monthly data:\n"
            for file_path, freq in non_monthly_files:
                days = freq.total_seconds() / 86400
                error_msg += f"  {file_path}: {freq} ({days:.1f} days)\n"
            error_msg += "\nExpected monthly files should be in range 20-35 days."
            raise FrequencyMismatchError(error_msg)

    # All files are monthly - return a representative monthly frequency
    # Use the most common frequency, or the first one if all different
    from collections import Counter

    freq_counts = Counter(frequencies)
    representative_freq = freq_counts.most_common(1)[0][0]

    logger.debug("Validated %d monthly files with calendar variations:", len(file_info))
    for file_path, freq in file_info:
        days = freq.total_seconds() / 86400
        logger.debug("   %s: %.0f days", file_path, days)
    logger.debug("Representative monthly frequency: %s", representative_freq)

    return representative_freq


def validate_cmip6_frequency_compatibility(
    file_paths: Union[str, List[str]],
    compound_name: str,
    time_coord: str = "time",
    tolerance_seconds: float = None,  # Auto-determined based on detected frequency
    interactive: bool = True,
) -> tuple[pd.Timedelta, bool]:
    """
    Validate that input files have compatible frequency with CMIP6 target frequency.

    This function:
    1. Validates frequency consistency across input files (with special handling for monthly data)
    2. Parses target frequency from CMIP6 compound name
    3. Checks compatibility and determines if resampling is needed
    4. Optionally prompts user for confirmation when resampling is required

    For monthly CMIP6 tables (Amon, Lmon, Omon, etc.), this function recognizes that
    individual monthly files have different calendar lengths (28-31 days) and validates
    them appropriately.

    Args:
        file_paths: Path or list of paths to NetCDF files
        compound_name: CMIP6 compound name (e.g., 'Amon.tas')
        time_coord: name of the time coordinate (default: "time")
        tolerance_seconds: tolerance for frequency differences in seconds.
                          If None (default), automatically determined based on frequency.
        interactive: whether to prompt user when resampling is needed

    Returns:
        tuple of (detected_frequency, resampling_required)

    Raises:
        FrequencyMismatchError: if files have inconsistent frequencies
        IncompatibleFrequencyError: if input frequency cannot be resampled to target
        ValueError: if compound name is invalid
    """
    # Parse target frequency from compound name first to determine validation strategy
    try:
        target_freq = parse_cmip6_table_frequency(compound_name)
    except ValueError as e:
        raise ValueError(
            f"Cannot determine target frequency from compound name '{compound_name}': {e}"
        )

    # Variables that require sub-monthly (e.g. daily) input for monthly aggregation
    cmor_var = compound_name.split(".")[-1] if compound_name else ""
    allow_submonthly = cmor_var in _SUBMONTHLY_INPUT_VARIABLES
    # Check if this is monthly data
    if _is_monthly_target(compound_name):
        # Use monthly-aware validation that allows calendar variations
        logger.debug(
            "Monthly CMIP6 table detected (%s) - using calendar-aware validation",
            compound_name,
        )
        detected_freq = _validate_monthly_compatibility(
            file_paths, time_coord, allow_submonthly=allow_submonthly
        )
    else:
        # Use standard strict frequency validation for non-monthly data
        logger.debug(
            "Non-monthly CMIP6 table (%s) - using strict frequency validation",
            compound_name,
        )
        detected_freq = validate_consistent_frequency(
            file_paths, time_coord, tolerance_seconds
        )

    # Check compatibility
    is_compatible, reason = is_frequency_compatible(detected_freq, target_freq)

    if not is_compatible:
        raise IncompatibleFrequencyError(
            f"Input files have incompatible temporal frequency for CMIP6 table.\n"
            f"Compound name: {compound_name}\n"
            f"Target frequency: {target_freq}\n"
            f"Input frequency: {detected_freq}\n"
            f"Reason: {reason}\n\n"
            f"CMIP6 tables require input data with frequency higher than or equal to the target frequency "
            f"to allow proper temporal averaging. You cannot upsample from lower frequency data."
        )

    # Determine if resampling is required
    input_seconds = detected_freq.total_seconds()
    target_seconds = target_freq.total_seconds()

    # Special handling for monthly data - no resampling needed if both are monthly
    if _is_monthly_target(compound_name):
        # For monthly CMIP6 tables, calendar month variations (28-31 days) are natural
        # and do not require resampling - the data is already at the correct temporal resolution
        resampling_required = False
        logger.debug(
            "Monthly data detected - no resampling required (calendar variations are natural)"
        )
    else:
        # For non-monthly data, use standard frequency comparison with 1% tolerance
        resampling_required = (
            abs(input_seconds - target_seconds) / target_seconds > 0.01
        )

    if resampling_required:
        message = (
            f"⚠️  TEMPORAL RESAMPLING REQUIRED ⚠️\n\n"
            f"CMIP6 table: {compound_name}\n"
            f"Target frequency: {target_freq}\n"
            f"Input frequency: {detected_freq}\n"
            f"Compatibility: {reason}\n\n"
            f"Your input files will be temporally averaged/resampled during CMORisation.\n"
            f"This is a common and valid operation for CMIP6 data preparation.\n"
        )

        if interactive:
            logger.warning("%s", message)
            response = (
                input("Do you want to continue with temporal resampling? [y/N]: ")
                .strip()
                .lower()
            )
            if response not in ["y", "yes"]:
                raise InterruptedError(
                    "CMORisation aborted by user due to temporal resampling requirement. "
                    "To proceed non-interactively, set interactive=False or validate_frequency=False."
                )
            logger.debug("Proceeding with temporal resampling...")
        else:
            # Non-interactive mode - just warn
            warnings.warn(message, ResamplingRequiredWarning, stacklevel=2)

    return detected_freq, resampling_required


def _parse_access_frequency_metadata(frequency_str: str) -> Optional[pd.Timedelta]:
    """
    Parse ACCESS model frequency metadata string to pandas Timedelta.

    ACCESS models use a standardized frequency schema with patterns like:
    - "fx" (fixed/time-invariant)
    - "subhr" (sub-hourly, typically 30 minutes)
    - "Nmin" (N minutes, e.g., "30min")
    - "Nhr" (N hours, e.g., "3hr", "12hr")
    - "Nday" (N days, e.g., "1day", "5day")
    - "Nmon" (N months, e.g., "1mon", "3mon")
    - "Nyr" (N years, e.g., "1yr", "10yr")
    - "Ndec" (N decades, e.g., "1dec")

    Args:
        frequency_str: ACCESS frequency string from global metadata

    Returns:
        pandas Timedelta representing the frequency, or None if cannot parse
    """
    if not isinstance(frequency_str, str):
        return None

    freq = frequency_str.strip().lower()

    try:
        # Handle special cases first
        if freq == "fx":
            # Fixed/time-invariant data - no temporal frequency
            return None
        elif freq == "subhr":
            # Sub-hourly, typically 30 minutes for ACCESS models
            return pd.Timedelta(minutes=30)

        # Parse numeric frequency patterns
        import re

        # Minutes: e.g., "30min", "15min"
        if freq.endswith("min"):
            match = re.match(r"^(\d+)min$", freq)
            if match:
                minutes = int(match.group(1))
                return pd.Timedelta(minutes=minutes)

        # Hours: e.g., "3hr", "6hr", "12hr"
        elif freq.endswith("hr"):
            match = re.match(r"^(\d+)hr$", freq)
            if match:
                hours = int(match.group(1))
                return pd.Timedelta(hours=hours)

        # Days: e.g., "1day", "5day"
        elif freq.endswith("day"):
            match = re.match(r"^(\d+)day$", freq)
            if match:
                days = int(match.group(1))
                return pd.Timedelta(days=days)

        # Months: e.g., "1mon", "3mon" (approximate)
        elif freq.endswith("mon"):
            match = re.match(r"^(\d+)mon$", freq)
            if match:
                months = int(match.group(1))
                # Approximate months as 30.44 days (365.25/12)
                return pd.Timedelta(days=months * 30.44)

        # Years: e.g., "1yr", "5yr" (approximate)
        elif freq.endswith("yr"):
            match = re.match(r"^(\d+)yr$", freq)
            if match:
                years = int(match.group(1))
                # Use 365.25 days per year (accounting for leap years)
                return pd.Timedelta(days=years * 365.25)

        # Decades: e.g., "1dec" (approximate)
        elif freq.endswith("dec"):
            match = re.match(r"^(\d+)dec$", freq)
            if match:
                decades = int(match.group(1))
                # 10 years per decade
                return pd.Timedelta(days=decades * 10 * 365.25)

        return None

    except (ValueError, AttributeError):
        return None


def _detect_frequency_from_access_metadata(ds: xr.Dataset) -> Optional[pd.Timedelta]:
    """
    Detect temporal frequency from ACCESS model global frequency metadata.

    ACCESS models include a standardized 'frequency' global attribute
    that explicitly specifies the temporal sampling frequency.

    Args:
        ds: xarray Dataset with potential ACCESS frequency metadata

    Returns:
        pandas Timedelta representing the detected frequency, or None if not found
    """
    # Check for frequency in global attributes
    frequency_attr = ds.attrs.get("frequency")
    if frequency_attr:
        parsed_freq = _parse_access_frequency_metadata(frequency_attr)
        if parsed_freq is not None:
            return parsed_freq

    # Also check for alternative attribute names that might be used
    alternative_names = [
        "freq",
        "time_frequency",
        "temporal_frequency",
        "sampling_frequency",
    ]
    for attr_name in alternative_names:
        if attr_name in ds.attrs:
            parsed_freq = _parse_access_frequency_metadata(ds.attrs[attr_name])
            if parsed_freq is not None:
                return parsed_freq

    return None


def detect_time_frequency_lazy(
    ds: xr.Dataset, time_coord: str = "time"
) -> Optional[pd.Timedelta]:
    """
    Detect the temporal frequency of a dataset using multiple methods.

    This function works lazily and uses a hierarchical approach to detect frequency
    without loading entire time dimensions into memory.

    Priority order:
    1. ACCESS model frequency metadata (most reliable for ACCESS raw data)
    2. CF-compliant time bounds (most reliable for processed/CMIP6 data)
    3. Time coordinate differences (fallback method)

    Args:
        ds: xarray Dataset with temporal coordinate
        time_coord: name of the time coordinate (default: "time")

    Returns:
        pandas Timedelta representing the detected frequency, or None if cannot detect

    Raises:
        ValueError: if time coordinate is missing or has insufficient data
    """
    if time_coord not in ds.coords:
        raise ValueError(
            f"Time coordinate '{time_coord}' not found in dataset. "
            f"Available coordinates: {sorted(ds.coords)}"
        )

    time_var = ds[time_coord]

    # Method 1: Try to detect frequency from ACCESS model metadata (highest priority)
    access_freq = _detect_frequency_from_access_metadata(ds)
    if access_freq is not None:
        logger.debug("Detected frequency from ACCESS metadata: %s", access_freq)
        return access_freq

    # Method 2: Try to detect frequency from time bounds (CF-compliant approach)
    bounds_freq = _detect_frequency_from_bounds(ds, time_coord)
    if bounds_freq is not None:
        logger.debug("Detected frequency from time bounds: %s", bounds_freq)
        return bounds_freq

    # Method 3: Fallback to time coordinate differences
    if time_var.size < 1:
        raise ValueError(
            f"Need at least 1 time point to detect frequency, got {time_var.size}"
        )

    # For single time point, we can't detect frequency from differences
    if time_var.size == 1:
        warnings.warn(
            "Only one time point available, no ACCESS metadata, and no time bounds found. "
            "Cannot determine temporal frequency reliably."
        )
        return None

    logger.debug(
        "Detecting frequency from time coordinate differences (fallback method)"
    )

    # Sample first few time points (max 10 to keep it lightweight)
    n_sample = min(10, time_var.size)

    # Load only the sample time points - this is the key to keeping it lazy
    time_sample = time_var.isel({time_coord: slice(0, n_sample)}).compute()

    # Convert to pandas datetime for easier frequency detection
    try:
        # Handle different time formats
        units = time_var.attrs.get("units")
        calendar = (
            time_var.attrs.get("calendar")
            or time_var.attrs.get("calendar_type", "standard")
        ).lower()

        # Check if values are already datetime64 (even if units suggest otherwise)
        if np.issubdtype(time_sample.values.dtype, np.datetime64):
            # Already datetime64 - use directly
            time_index = pd.to_datetime(time_sample.values)
        elif units and "since" in units:
            dates = num2date(
                time_sample.values,
                units=units,
                calendar=calendar,
                only_use_cftime_datetimes=False,
            )
            # Compute differences directly to avoid pd.to_datetime failing on
            # very old dates (e.g. year 3 CE, below pandas Timestamp minimum).
            time_diffs = []
            for i in range(1, len(dates)):
                diff = dates[i] - dates[i - 1]
                total_seconds = diff.days * 86400 + diff.seconds
                time_diffs.append(total_seconds)

            return pd.Timedelta(seconds=np.mean(time_diffs))
        else:
            # No units attribute. Values may be cftime objects (e.g. ocean model
            # output with a non-standard calendar stored without CF units).
            # pd.to_datetime cannot handle cftime objects for very old calendar
            # dates (year < ~1677), so compute differences directly from the
            # objects instead of going through pandas datetime parsing.
            if time_sample.values.dtype == object:
                try:
                    time_diffs = []
                    for i in range(1, len(time_sample.values)):
                        diff = time_sample.values[i] - time_sample.values[i - 1]
                        total_seconds = diff.days * 86400 + diff.seconds
                        time_diffs.append(total_seconds)
                    return pd.Timedelta(seconds=np.mean(time_diffs))
                except Exception:
                    pass
            # Fallback: assume already in a pandas-compatible datetime format
            time_index = pd.to_datetime(time_sample.values)

        # Infer frequency from pandas
        if len(time_index) >= 2:
            freq = pd.infer_freq(time_index)
            if freq:
                # Convert frequency string to Timedelta
                try:
                    offset = pd.tseries.frequencies.to_offset(freq)
                    # For some offsets like MonthBegin, we need to estimate the timedelta
                    if hasattr(offset, "delta") and offset.delta is not None:
                        return pd.Timedelta(offset.delta)
                    elif "M" in freq:  # Monthly frequencies
                        # Use actual time differences for monthly data
                        time_diffs = time_index[1:] - time_index[:-1]
                        avg_diff = time_diffs.mean()
                        return pd.Timedelta(avg_diff)
                    elif "Y" in freq:  # Yearly frequencies
                        # Use actual time differences for yearly data
                        time_diffs = time_index[1:] - time_index[:-1]
                        avg_diff = time_diffs.mean()
                        return pd.Timedelta(avg_diff)
                    else:
                        # Try to convert directly for simple frequencies
                        return pd.Timedelta(offset)
                except (ValueError, TypeError):
                    # Fall back to manual calculation
                    pass

            # Manual frequency calculation if pandas can't infer or convert
            time_diffs = time_index[1:] - time_index[:-1]
            # Use the most common difference as the frequency
            unique_diffs, counts = np.unique(time_diffs, return_counts=True)
            most_common_diff = unique_diffs[np.argmax(counts)]
            # Ensure we return a pandas Timedelta, not numpy timedelta64
            return pd.Timedelta(most_common_diff)

    except Exception as e:
        warnings.warn(f"Could not detect frequency from time coordinate: {e}")
        return None

    return None


def _detect_frequency_from_bounds(
    ds: xr.Dataset, time_coord: str = "time"
) -> Optional[pd.Timedelta]:
    """
    Detect temporal frequency from CF-compliant time bounds information.

    This method is preferred because time bounds explicitly define the temporal
    intervals that each time coordinate represents, making frequency detection
    more reliable than inferring from coordinate differences.

    Args:
        ds: xarray Dataset with potential time bounds
        time_coord: name of the time coordinate

    Returns:
        pandas Timedelta representing the detected frequency, or None if no bounds found
    """
    # Common names for time bounds variables
    potential_bounds_names = [
        f"{time_coord}_bnds",  # CF standard
        f"{time_coord}_bounds",  # Alternative spelling
        "time_bnds",  # Common case
        "time_bounds",  # Alternative
        "bounds_time",  # Some models
        f"{time_coord}_bnd",  # Shortened version
    ]

    bounds_var = None
    bounds_name = None

    # Check if time coordinate has bounds attribute pointing to bounds variable
    time_var = ds[time_coord]
    if hasattr(time_var, "bounds") or "bounds" in time_var.attrs:
        bounds_attr = getattr(time_var, "bounds", time_var.attrs.get("bounds"))
        if bounds_attr and bounds_attr in ds.data_vars:
            bounds_var = ds[bounds_attr]
            bounds_name = bounds_attr

    # If not found via bounds attribute, search for common bounds variable names
    if bounds_var is None:
        for name in potential_bounds_names:
            if name in ds.data_vars or name in ds.coords:
                bounds_var = ds[name]
                bounds_name = name
                break

    if bounds_var is None:
        return None

    try:
        # Load only the first bounds entry to keep it lazy
        bounds_sample = bounds_var.isel(
            {bounds_var.dims[0]: slice(0, min(3, bounds_var.sizes[bounds_var.dims[0]]))}
        )
        bounds_sample = bounds_sample.compute()

        # Time bounds should have shape (time, 2) where the last dimension is [start, end]
        if bounds_sample.ndim != 2 or bounds_sample.shape[-1] != 2:
            warnings.warn(
                f"Time bounds variable '{bounds_name}' has unexpected shape: {bounds_sample.shape}"
            )
            return None

        # Get units and calendar from bounds or time coordinate.
        # Ocean models (e.g. MOM) use the non-standard "calendar_type" attribute
        # instead of the CF-standard "calendar" attribute.
        units = bounds_var.attrs.get("units") or time_var.attrs.get("units")
        calendar = (
            bounds_var.attrs.get("calendar")
            or time_var.attrs.get("calendar")
            or time_var.attrs.get("calendar_type", "standard")
        ).lower()

        if units and "since" in units:
            # Convert bounds to datetime objects
            bounds_dates = num2date(
                bounds_sample.values,
                units=units,
                calendar=calendar,
                only_use_cftime_datetimes=False,
            )

            # Calculate the interval for the first time step
            start_time = bounds_dates[0, 0]  # Start of first interval
            end_time = bounds_dates[0, 1]  # End of first interval

            # Calculate the time difference
            if hasattr(start_time, "total_seconds"):
                # Standard datetime objects
                interval = end_time - start_time
                total_seconds = interval.total_seconds()
            else:
                # cftime objects
                diff = end_time - start_time
                total_seconds = diff.days * 86400 + diff.seconds

            frequency = pd.Timedelta(seconds=total_seconds)

            # Verify consistency with second interval if available
            if bounds_sample.shape[0] > 1:
                start_time2 = bounds_dates[1, 0]
                end_time2 = bounds_dates[1, 1]

                if hasattr(start_time2, "total_seconds"):
                    interval2 = end_time2 - start_time2
                    total_seconds2 = interval2.total_seconds()
                else:
                    diff2 = end_time2 - start_time2
                    total_seconds2 = diff2.days * 86400 + diff2.seconds

                # Check if intervals are consistent (within 5% tolerance)
                if abs(total_seconds - total_seconds2) / total_seconds > 0.05:
                    warnings.warn(
                        f"Inconsistent time intervals detected in bounds: "
                        f"{frequency} vs {pd.Timedelta(seconds=total_seconds2)}"
                    )

            return frequency

        else:
            warnings.warn(
                f"Time bounds variable '{bounds_name}' missing time units information"
            )
            return None

    except Exception as e:
        warnings.warn(f"Error processing time bounds '{bounds_name}': {e}")
        return None


def _determine_smart_tolerance(frequency: pd.Timedelta) -> float:
    """
    Determine appropriate tolerance for frequency validation based on the detected frequency.

    Args:
        frequency: Detected frequency as pandas Timedelta

    Returns:
        Tolerance in seconds
    """
    freq_seconds = frequency.total_seconds()

    # Monthly data: 20-35 days range
    if 20 * 86400 <= freq_seconds <= 35 * 86400:
        # Monthly data can vary from 28 days (Feb) to 31 days (Jan/Mar/May/Jul/Aug/Oct/Dec)
        # Allow up to 4 days difference to accommodate calendar month variations
        return 4 * 86400  # 4 days = 345,600 seconds

    # Weekly data: 6-8 days range
    elif 6 * 86400 <= freq_seconds <= 8 * 86400:
        # Weekly data should be consistent, allow 1 day tolerance
        return 1 * 86400  # 1 day = 86,400 seconds

    # Daily data: 0.8-1.2 days range
    elif 0.8 * 86400 <= freq_seconds <= 1.2 * 86400:
        # Daily data should be very consistent, allow 2 hours tolerance
        return 2 * 3600  # 2 hours = 7,200 seconds

    # Sub-daily data (hourly, 3-hourly, etc.)
    elif freq_seconds < 0.8 * 86400:
        # Sub-daily should be very consistent, allow 1 hour tolerance
        return 3600  # 1 hour = 3,600 seconds

    # Annual or longer data
    elif freq_seconds > 35 * 86400:
        # Yearly data can vary due to leap years, allow 2 days tolerance
        return 2 * 86400  # 2 days = 172,800 seconds

    # Default fallback
    else:
        # Use 5% of the frequency as tolerance, minimum 1 hour
        return max(freq_seconds * 0.05, 3600)


def validate_consistent_frequency(
    file_paths: Union[str, List[str]],
    time_coord: str = "time",
    tolerance_seconds: float = None,  # Auto-determined based on detected frequency
    use_concatenation: bool = True,  # Enable efficient concatenation approach
) -> pd.Timedelta:
    """
    Validate that all input files have consistent temporal frequency.

    Uses efficient concatenation approach when possible, falling back to
    individual file processing for detailed validation when needed.

    Args:
        file_paths: Path or list of paths to NetCDF files
        time_coord: name of the time coordinate (default: "time")
        tolerance_seconds: tolerance for frequency differences in seconds.
                          If None (default), automatically determined based on frequency.
        use_concatenation: whether to use efficient xarray concatenation approach (default: True)

    Returns:
        pandas Timedelta of the validated consistent frequency

    Raises:
        FrequencyMismatchError: if files have inconsistent frequencies
        ValueError: if no files provided or frequency cannot be detected
    """
    if isinstance(file_paths, str):
        file_paths = [file_paths]

    if not file_paths:
        raise ValueError("No file paths provided")

    # Try efficient concatenation approach first
    if use_concatenation:
        try:
            detected_freq = _detect_frequency_from_concatenated_files(
                file_paths, time_coord
            )

            # For non-monthly data or when detailed validation is needed,
            # we might still want to validate individual files for consistency
            if tolerance_seconds is not None:
                logger.debug(
                    "Performing detailed consistency validation with tolerance %ds",
                    tolerance_seconds,
                )
                return _validate_frequency_consistency_detailed(
                    file_paths, time_coord, tolerance_seconds, detected_freq
                )

            # Auto-determine tolerance and validate if needed
            auto_tolerance = _determine_smart_tolerance(detected_freq)

            # For monthly data with large tolerance, concatenation result is likely sufficient
            if auto_tolerance >= 86400:  # >= 1 day tolerance (monthly data)
                logger.debug(
                    "Large tolerance detected (%.1f days) - concatenated frequency sufficient",
                    auto_tolerance / 86400,
                )
                return detected_freq

            # For sub-daily data with tight tolerance, do detailed validation
            logger.debug(
                "Small tolerance (%ds) - performing detailed validation", auto_tolerance
            )
            return _validate_frequency_consistency_detailed(
                file_paths, time_coord, auto_tolerance, detected_freq
            )

        except Exception as e:
            warnings.warn(f"Concatenation-based frequency detection failed: {e}")
            # Fall through to individual file approach

    # Fallback to individual file processing
    return _validate_frequency_consistency_detailed(
        file_paths, time_coord, tolerance_seconds
    )


def _validate_frequency_consistency_detailed(
    file_paths: List[str],
    time_coord: str = "time",
    tolerance_seconds: float = None,
    expected_freq: pd.Timedelta = None,
) -> pd.Timedelta:
    """
    Detailed frequency consistency validation using individual file processing.

    This is the original approach, used as fallback or when detailed validation is needed.
    """
    frequencies = []
    file_info = []

    logger.debug(
        "Performing detailed frequency validation on %d files...", len(file_paths)
    )

    for file_path in file_paths:
        try:
            # Open file lazily - no data is loaded into memory here
            with xr.open_dataset(
                file_path, engine="netcdf4", decode_cf=False, chunks={}
            ) as ds:
                freq = detect_time_frequency_lazy(ds, time_coord)
                if freq is not None:
                    frequencies.append(freq)
                    file_info.append((file_path, freq))
                else:
                    warnings.warn(f"Could not detect frequency for file: {file_path}")

        except Exception as e:
            warnings.warn(f"Error processing file {file_path}: {e}")
            continue

    if not frequencies:
        raise ValueError("Could not detect frequency from any input files")

    # Use expected frequency if provided, otherwise use first detected frequency
    base_freq = expected_freq if expected_freq is not None else frequencies[0]
    base_seconds = base_freq.total_seconds()

    # Auto-determine tolerance if not provided
    if tolerance_seconds is None:
        tolerance_seconds = _determine_smart_tolerance(base_freq)
        logger.debug(
            "Auto-determined tolerance: %.1f days (%ds) for frequency ~%s",
            tolerance_seconds / 86400,
            tolerance_seconds,
            base_freq,
        )

    inconsistent_files = []

    # Check all files against the base frequency
    for file_path, freq in file_info:
        freq_seconds = freq.total_seconds()
        diff_seconds = abs(freq_seconds - base_seconds)

        if diff_seconds > tolerance_seconds:
            inconsistent_files.append(
                {
                    "file": file_path,
                    "frequency": freq,
                    "expected": base_freq,
                    "difference_seconds": diff_seconds,
                }
            )

    if inconsistent_files:
        error_msg = "Inconsistent temporal frequencies detected:\n"
        error_msg += f"Expected frequency: {base_freq}\n"
        if expected_freq is not None:
            error_msg += "(From concatenation analysis)\n"
        else:
            error_msg += f"Reference file: {file_info[0][0]}\n"
        error_msg += f"Tolerance: {tolerance_seconds}s ({tolerance_seconds / 86400:.2f} days)\n\n"
        error_msg += "Inconsistent files:\n"
        for info in inconsistent_files:
            error_msg += f"  {info['file']}: {info['frequency']} (diff: {info['difference_seconds']:.1f}s)\n"

        raise FrequencyMismatchError(error_msg)

    logger.debug(
        "Validated %d files with consistent frequency: %s", len(file_info), base_freq
    )
    return base_freq


def determine_resampling_method(
    variable_name: str, variable_attrs: dict, cmip6_table: str = None
) -> str:
    """
    Determine the appropriate temporal resampling method based on variable characteristics.

    Args:
        variable_name: Name of the variable (e.g., 'tas', 'pr', 'uas')
        variable_attrs: Variable attributes dictionary from xarray
        cmip6_table: CMIP6 table name for additional context

    Returns:
        Resampling method: 'mean', 'sum', 'min', 'max', 'first', 'last'
    """
    # Get variable metadata
    standard_name = variable_attrs.get("standard_name", "").lower()
    long_name = variable_attrs.get("long_name", "").lower()
    units = variable_attrs.get("units", "").lower()
    cell_methods = variable_attrs.get("cell_methods", "").lower()
    variable_lower = variable_name.lower()

    # Check cell_methods for guidance first (highest priority). cell_methods
    # can record a chain of time reductions, e.g. monthly tasmax:
    # "area: mean time: maximum within days time: mean over days". The last
    # "time:" clause is the outermost reduction already applied, and it is the
    # one a further temporal coarsening must continue: resampling a
    # mean-over-days field takes a mean even though an inner "time: maximum"
    # clause is present. Naive substring priority resolved that example to
    # whichever branch was tested first (#644), so parse the clauses instead.
    time_reductions = re.findall(r"time:\s*(sum|mean|maximum|minimum)\b", cell_methods)
    if time_reductions:
        return {
            "sum": "sum",
            "mean": "mean",
            "maximum": "max",
            "minimum": "min",
        }[time_reductions[-1]]

    # Extreme variables (min/max depending on context)
    if (
        "maximum" in standard_name
        or "maximum" in long_name
        or variable_lower.endswith("max")
        or "tasmax" in variable_lower
    ):
        return "max"
    if (
        "minimum" in standard_name
        or "minimum" in long_name
        or variable_lower.endswith("min")
        or "tasmin" in variable_lower
    ):
        return "min"

    # Precipitation and flux variables (should be summed)
    if any(
        keyword in standard_name or keyword in long_name or keyword in variable_lower
        for keyword in ["precipitation", "flux", "rate"]
    ):
        if "kg m-2 s-1" in units or "kg/m2/s" in units:
            return "sum"  # Convert rate to total

    # Temperature and intensive variables (should be averaged)
    temperature_keywords = ["temperature", "pressure", "density", "concentration"]
    temperature_prefixes = ["tas", "ta", "ps", "psl", "hus", "hur"]

    if any(
        keyword in standard_name or keyword in long_name
        for keyword in temperature_keywords
    ) or any(variable_lower.startswith(prefix) for prefix in temperature_prefixes):
        return "mean"

    # Wind components (vector quantities - should be averaged)
    wind_prefixes = ["uas", "vas", "ua", "va", "wap"]
    if any(variable_lower.startswith(prefix) for prefix in wind_prefixes):
        return "mean"

    # Cloud and radiation variables (typically averaged)
    cloud_keywords = ["cloud", "radiation", "albedo"]
    cloud_prefixes = ["clt", "clw", "cli", "rsdt", "rsut", "rlut", "rsds", "rlds"]

    if any(
        keyword in standard_name or keyword in long_name for keyword in cloud_keywords
    ) or any(variable_lower.startswith(prefix) for prefix in cloud_prefixes):
        return "mean"

    # Default to mean for most variables
    return "mean"


def get_resampling_frequency_string(target_freq: pd.Timedelta) -> str:
    """
    Convert pandas Timedelta to xarray/pandas resampling frequency string.

    Args:
        target_freq: Target frequency as pandas Timedelta

    Returns:
        Frequency string for pandas/xarray resampling (e.g., 'D', 'M', 'Y', '3H')
    """
    total_seconds = target_freq.total_seconds()

    # Map common CMIP6 frequencies to pandas frequency strings
    if total_seconds <= 3600:  # <= 1 hour
        hours = total_seconds / 3600
        if hours == 1:
            return "h"
        else:
            return f"{int(hours)}h"
    elif total_seconds <= 86400:  # <= 1 day
        hours = total_seconds / 3600
        if hours == 24:
            return "D"  # Daily
        elif hours == 12:
            return "12h"
        elif hours == 6:
            return "6h"
        elif hours == 3:
            return "3h"
        else:
            return f"{int(hours)}h"
    elif total_seconds <= 86400 * 31:  # <= ~1 month
        days = total_seconds / 86400
        if 28 <= days <= 31:
            return "ME"  # Monthly (end of month)
        else:
            return f"{int(days)}D"
    elif total_seconds <= 86400 * 366:  # <= ~1 year
        days = total_seconds / 86400
        if 360 <= days <= 366:
            return "YE"  # Yearly (end of year)
        else:
            return f"{int(days)}D"
    else:
        # Multi-year or very long periods
        years = total_seconds / (86400 * 365.25)
        return f"{int(years)}YE"


def _normalise_calendar_name(calendar: Optional[str]) -> Optional[str]:
    """Map the non-CF ``"GREGORIAN"`` label to ``"proleptic_gregorian"``.

    ACCESS-ESM1-5 files label their (proleptic-Gregorian) time axis with the
    non-CF name ``"GREGORIAN"``; ``base.CMORiser._check_calendar`` rewrites this
    to ``"proleptic_gregorian"`` on the written file. Date arithmetic for bounds
    and resampling must use the same calendar — otherwise cftime treats
    ``"GREGORIAN"`` as the mixed Julian/Gregorian ``"standard"`` calendar and
    shifts pre-1582 dates by ~1 day. All other names are returned unchanged.
    """
    return "proleptic_gregorian" if calendar == "GREGORIAN" else calendar


def _shift_resampled_time_to_period_midpoint(
    time_da: xr.DataArray, target_freq: pd.Timedelta
) -> xr.DataArray:
    """Move a resampled time coordinate from the period boundary to its midpoint.

    pandas/xarray ``resample`` labels each bin on the period boundary (e.g. the
    yearly frequency "YE" lands every value on 31 December). The CMOR convention
    is to centre the time coordinate on the averaging period — a yearly mean sits
    on ~2 July (12:00 in a 365-day year, 00:00 in a 366-day year), the midpoint of
    ``[Jan 1, next Jan 1]``. This recomputes the coordinate as that midpoint.

    Sub-daily or unrecognised frequencies are returned unchanged.
    """
    days = target_freq.total_seconds() / 86400
    if 360 <= days <= 366:
        bounds_fn = _calculate_yearly_bounds
    elif 28 <= days <= 31:
        bounds_fn = _calculate_monthly_bounds
    elif 0.9 <= days <= 1.1:
        bounds_fn = _calculate_daily_bounds
    else:
        return time_da

    values = time_da.values
    if values.size == 0:
        return time_da
    is_cftime = isinstance(values.flat[0], cftime.datetime)
    calendar = time_da.attrs.get("calendar", "proleptic_gregorian")

    bounds = bounds_fn(values, calendar, is_cftime)
    midpoints = np.array([lo + (hi - lo) / 2 for lo, hi in bounds], dtype=values.dtype)
    return time_da.copy(data=midpoints)


def resample_dataset_temporal(
    ds: xr.Dataset,
    target_freq: pd.Timedelta,
    variable_name: str,
    time_coord: str = "time",
    method: str = "auto",
) -> xr.Dataset:
    """
    Resample dataset to target temporal frequency using lazy xarray/Dask operations.

    Args:
        ds: xarray Dataset to resample
        target_freq: Target frequency as pandas Timedelta
        variable_name: Name of the main variable being processed
        time_coord: Name of the time coordinate
        method: Resampling method ('auto', 'mean', 'sum', 'min', 'max', 'first', 'last')

    Returns:
        Resampled xarray Dataset
    """
    if time_coord not in ds.coords:
        raise ValueError(
            f"Time coordinate '{time_coord}' not found in dataset for resampling. "
            f"Available coordinates: {sorted(ds.coords)}"
        )

    # xarray's resample requires a monotonic time index. Multi-file inputs supplied
    # in non-chronological order (e.g. an unsorted glob) concatenate into a
    # non-monotonic time axis, so sort here before resampling.
    ds = ds.sortby(time_coord)

    # Normalise the non-CF "GREGORIAN" calendar label to "proleptic_gregorian"
    # (the calendar the written file ultimately declares) before decoding, so the
    # resampled values, the period midpoint and the restored encoding are all
    # computed in that calendar rather than cftime's Julian "standard" reading.
    if ds[time_coord].attrs.get("calendar") == "GREGORIAN":
        ds = ds.assign_coords(
            {time_coord: ds[time_coord].assign_attrs(calendar="proleptic_gregorian")}
        )

    # Convert target frequency to resampling string
    freq_str = get_resampling_frequency_string(target_freq)

    logger.debug(
        "Resampling dataset to %s using frequency string '%s'", target_freq, freq_str
    )

    # Use resample approach (more robust than groupby_bins)
    try:
        # Decode time coordinate if needed for resampling
        if "units" in ds[time_coord].attrs and "since" in ds[time_coord].attrs.get(
            "units", ""
        ):
            ds_decoded = xr.decode_cf(ds, decode_times=True)
        else:
            ds_decoded = ds

        # Apply different aggregation methods to different variables
        resampled_vars = {}

        for var_name in ds.data_vars:
            if method == "auto":
                # Automatically determine method based on variable characteristics
                var_method = determine_resampling_method(
                    var_name,
                    ds[var_name].attrs,
                    cmip6_table=None,  # Could be enhanced to use table info
                )
            else:
                var_method = method

            logger.debug(
                "  Variable '%s': using '%s' aggregation", var_name, var_method
            )

            # Create resampler for this specific variable
            var_resampler = ds_decoded[var_name].resample({time_coord: freq_str})

            # Apply the chosen aggregation method
            if var_method == "mean":
                resampled_vars[var_name] = var_resampler.mean()
            elif var_method == "sum":
                resampled_vars[var_name] = var_resampler.sum()
            elif var_method == "min":
                resampled_vars[var_name] = var_resampler.min()
            elif var_method == "max":
                resampled_vars[var_name] = var_resampler.max()
            elif var_method == "first":
                resampled_vars[var_name] = var_resampler.first()
            elif var_method == "last":
                resampled_vars[var_name] = var_resampler.last()
            else:
                # Default to mean
                resampled_vars[var_name] = var_resampler.mean()

        # Create new dataset with resampled variables
        ds_resampled = xr.Dataset(resampled_vars)

        # Copy coordinates (except time which is already resampled)
        for coord_name in ds.coords:
            if coord_name != time_coord:
                ds_resampled[coord_name] = ds[coord_name]

        # Centre the resampled time coordinate on each period's midpoint
        # (CMOR convention) instead of the period boundary that resample labels it
        # with (e.g. yearly means on ~2 July rather than 31 December).
        ds_resampled[time_coord] = _shift_resampled_time_to_period_midpoint(
            ds_resampled[time_coord], target_freq
        )

        # Restore the original CF time encoding. decode_cf() moved units/calendar
        # off the coordinate (into encoding) for the resample, so without this the
        # written file would have a time axis with no units — CF-invalid. Re-encode
        # the (cftime) midpoints back to numeric using the input units/calendar and
        # reattach the original attributes, matching the decode_cf=False pipeline.
        orig_time_attrs = dict(ds[time_coord].attrs)
        orig_units = orig_time_attrs.get("units", "")
        if "since" in orig_units:
            orig_calendar = orig_time_attrs.get("calendar", "standard")
            time_vals = ds_resampled[time_coord].values
            # decode_cf yields cftime for non-standard/pre-1582 calendars but
            # numpy datetime64 otherwise; date2num needs cftime/datetime objects,
            # so convert datetime64 to python datetimes first.
            if time_vals.size and not isinstance(time_vals.flat[0], cftime.datetime):
                time_vals = pd.to_datetime(time_vals).to_pydatetime()
            numeric_time = date2num(time_vals, units=orig_units, calendar=orig_calendar)
            ds_resampled[time_coord] = xr.DataArray(
                numeric_time, dims=[time_coord], attrs=orig_time_attrs
            )

        # Update attributes
        ds_resampled.attrs = ds.attrs.copy()

        # Update variable attributes and add resampling info
        for var_name in ds_resampled.data_vars:
            ds_resampled[var_name].attrs = ds[var_name].attrs.copy()

            # Update cell_methods to reflect temporal aggregation
            cell_methods = ds_resampled[var_name].attrs.get("cell_methods", "")
            if method == "auto":
                agg_method = determine_resampling_method(var_name, ds[var_name].attrs)
            else:
                agg_method = method

            new_cell_method = f"time: {agg_method}"
            if cell_methods:
                ds_resampled[var_name].attrs["cell_methods"] = (
                    f"{cell_methods} {new_cell_method}"
                )
            else:
                ds_resampled[var_name].attrs["cell_methods"] = new_cell_method

        logger.debug(
            "Successfully resampled dataset from %d to %d time steps",
            len(ds[time_coord]),
            len(ds_resampled[time_coord]),
        )

        return ds_resampled

    except Exception as e:
        raise RuntimeError(
            f"Failed to resample variable '{variable_name}' to target_freq={target_freq} "
            f"using method='{method}': {e}"
        )


def validate_and_resample_if_needed(
    ds: xr.Dataset,
    compound_name: str,
    variable_name: str,
    time_coord: str = "time",
    method: str = "auto",
) -> tuple[xr.Dataset, bool]:
    """
    Validate temporal frequency and resample if needed for CMIP6 compatibility.

    Args:
        ds: xarray Dataset to check and potentially resample
        compound_name: CMIP6 compound name (e.g., 'Amon.tas')
        variable_name: Name of the main variable
        time_coord: Name of the time coordinate
        method: Resampling method ('auto' for automatic selection)

    Returns:
        tuple of (dataset, was_resampled)
    """
    # Get target frequency
    target_freq = parse_cmip6_table_frequency(compound_name)
    target_seconds = target_freq.total_seconds()

    # Time-invariant (fx/*fx) targets do not require temporal validation/resampling.
    # Accept datasets with no time axis or a singleton time axis; reject true
    # time-varying inputs for fixed-output tables.
    if target_seconds == 0:
        if time_coord not in ds.coords:
            logger.debug(
                "Static target table for %s with no '%s' coordinate - no resampling needed",
                compound_name,
                time_coord,
            )
            return ds, False

        time_size = ds[time_coord].size
        if time_size <= 1:
            logger.debug(
                "Static target table for %s with singleton '%s' coordinate - no resampling needed",
                compound_name,
                time_coord,
            )
            return ds, False

        raise IncompatibleFrequencyError(
            f"Cannot process '{compound_name}' as a fixed (fx) variable: "
            f"dataset has {time_size} time steps on '{time_coord}'."
        )

    # Detect current frequency
    detected_freq = detect_time_frequency_lazy(ds, time_coord)
    if detected_freq is None:
        raise ValueError(
            f"Could not detect temporal frequency from dataset for '{compound_name}'. "
            f"Check that the '{time_coord}' coordinate has valid units and sufficient time points."
        )

    # Check if resampling is needed
    input_seconds = detected_freq.total_seconds()
    # Check compatibility first
    is_compatible, reason = is_frequency_compatible(detected_freq, target_freq)
    if not is_compatible:
        raise IncompatibleFrequencyError(
            f"Cannot resample '{compound_name}': {reason} "
            f"(detected={detected_freq}, target={target_freq})"
        )

    # Check if both frequencies are monthly (special case)
    monthly_min = 20 * 86400  # 20 days in seconds
    monthly_max = 35 * 86400  # 35 days in seconds

    input_is_monthly = monthly_min <= input_seconds <= monthly_max
    target_is_monthly = monthly_min <= target_seconds <= monthly_max

    if input_is_monthly and target_is_monthly:
        # Both are monthly - no resampling needed (calendar variations are natural)
        logger.debug(
            "Both frequencies are monthly (input: %s, target: %s) - no resampling required",
            detected_freq,
            target_freq,
        )
        return ds, False

    # Allow small tolerance for exact matches
    tolerance = 0.01
    if abs(input_seconds - target_seconds) / target_seconds < tolerance:
        logger.debug(
            "Dataset frequency (%s) matches target frequency (%s)",
            detected_freq,
            target_freq,
        )
        return ds, False

    logger.debug("Resampling required: %s -> %s", detected_freq, target_freq)
    logger.debug("Reason: %s", reason)

    # Perform resampling
    ds_resampled = resample_dataset_temporal(
        ds, target_freq, variable_name, time_coord, method
    )

    return ds_resampled, True


# CF time-coordinate units take the form "<interval> since <reference datetime>".
# The WCRP ATTR004 check requires the reference datetime to be either a bare date
# or a full "YYYY-MM-DD HH:MM:SS"; partial forms such as
# "days since 0001-01-01 00:00" (no seconds — written by the UM atmosphere and
# CABLE land models) fail the check.  This pattern captures the components so the
# reference instant can be re-emitted in canonical form.
_CF_TIME_UNITS_RE = re.compile(
    r"^(?P<interval>\w+)\s+since\s+"
    r"(?P<year>\d{1,4})-(?P<month>\d{1,2})-(?P<day>\d{1,2})"
    r"(?:[ T](?P<hour>\d{1,2}):(?P<minute>\d{1,2})(?::(?P<second>\d{1,2}(?:\.\d+)?))?)?"
    r"\s*$",
    re.IGNORECASE,
)


def normalize_cf_time_units(units: Optional[str]) -> Optional[str]:
    """Return *units* with its reference datetime padded to canonical CF form.

    Converts partial or date-only reference datetimes to a full
    ``"<interval> since YYYY-MM-DD HH:MM:SS"`` string, e.g.
    ``"days since 0001-01-01 00:00"`` -> ``"days since 0001-01-01 00:00:00"``.

    The reference *instant* is preserved (an absent or partial time-of-day is
    midnight either way), so any numeric time values measured against these units
    remain correct.  Strings that are not recognisable CF time units — including
    those carrying a timezone offset — are returned unchanged.
    """
    if not isinstance(units, str):
        return units
    match = _CF_TIME_UNITS_RE.match(units.strip())
    if match is None:
        return units
    g = match.groupdict()
    return (
        f"{g['interval']} since "
        f"{int(g['year']):04d}-{int(g['month']):02d}-{int(g['day']):02d} "
        f"{int(g['hour'] or 0):02d}:{int(g['minute'] or 0):02d}:"
        f"{int(float(g['second'] or 0)):02d}"
    )


def calculate_time_bounds(
    ds: xr.Dataset,
    time_coord: str = "time",
    bnds_name: str = "nv",
    freq_hint: Optional[str] = None,
) -> xr.DataArray:
    """
    Calculate time bounds from time coordinate for CMIP6 compliance.
    Infers time bounds based on the temporal frequency of the data.
    Supports wide date ranges (0000-2200) using cftime.

    Handles three types of time coordinates:
    1. cftime objects
    2. numpy datetime64 objects
    3. numeric values with 'units' and 'calendar' attributes (converted from cftime)

    Parameters
    ----------
    ds : xr.Dataset
        Dataset containing time coordinate
    time_coord : str, default "time"
        Name of the time coordinate in the dataset
    bnds_name : str, default "nv"
        Name of the bounds dimension. Use "nv" for ocean data (default),
        or "bnds" for atmosphere data
    freq_hint : str, optional
        Frequency label ("daily", "monthly", "yearly") used only as a fallback
        when the frequency cannot be inferred from the time axis itself — i.e.
        when there is a single time point (e.g. a multi-year input resampled
        down to one year). Inference from ≥2 points always takes precedence, so
        this never changes existing multi-point behaviour.

    Returns
    -------
    xr.DataArray
        Time bounds array with shape (time_coord, bnds_name) where second dimension=2

    Raises
    ------
    ValueError
        If time coordinate is missing or cannot infer frequency
    """
    if time_coord not in ds.coords:
        raise ValueError(
            f"Dataset must contain '{time_coord}' coordinate to calculate time bounds"
        )

    time = ds[time_coord]
    n_times = len(time)

    if n_times < 1:
        raise ValueError(f"Time coordinate '{time_coord}' is empty")

    # Compute only the 1-D time coordinate.  Using .compute().values (rather than
    # plain .values) ensures that only the time coordinate's dask graph is
    # triggered, not any larger graph that happens to reference the same chunks.
    time_values = time.compute().values
    calendar = _normalise_calendar_name(
        time.attrs.get("calendar", "proleptic_gregorian")
    )
    units = time.attrs.get("units")

    # Determine the type of time coordinate
    if time_values.size > 0:
        first_val = time_values.flat[0]
        is_cftime = isinstance(first_val, cftime.datetime)
        is_numeric_with_units = (
            isinstance(first_val, (int, float, np.integer, np.floating))
            and units is not None
        )
    else:
        raise ValueError(f"Time coordinate '{time_coord}' is empty")

    # Convert numeric+units to cftime for bounds calculation
    original_was_numeric = False
    if is_numeric_with_units:
        original_was_numeric = True
        # Convert numeric values to cftime objects for bounds calculation
        time_values = num2date(
            time_values, units=units, calendar=calendar, only_use_cftime_datetimes=True
        )
        is_cftime = True

    # Infer frequency from spacing when possible. For single-point inputs,
    # accept an unambiguous monthly midpoint or fall back to a caller hint.
    if n_times == 1:
        freq = _infer_single_time_frequency(time_values[0], calendar, is_cftime)
        if freq is None:
            freq = freq_hint
    else:
        freq = _infer_frequency(time_values)

    if freq is None:
        raise ValueError(
            "Need at least 2 time points to infer time bounds, or pass freq_hint "
            "(e.g. 'yearly') derived from the target table frequency"
        )

    # Initialize bounds array
    time_bnds = np.empty((n_times, 2), dtype=object if is_cftime else time_values.dtype)

    if freq == "monthly":
        time_bnds = _calculate_monthly_bounds(time_values, calendar, is_cftime)

    elif freq == "daily":
        time_bnds = _calculate_daily_bounds(time_values, calendar, is_cftime)

    elif freq == "yearly":
        time_bnds = _calculate_yearly_bounds(time_values, calendar, is_cftime)

    else:
        time_bnds = _calculate_midpoint_bounds(time_values)

    # Convert bounds back to numeric if original was numeric
    if original_was_numeric:
        time_bnds_numeric = np.empty((n_times, 2), dtype=np.float64)
        time_bnds_numeric[:, 0] = date2num(
            time_bnds[:, 0], units=units, calendar=calendar
        )
        time_bnds_numeric[:, 1] = date2num(
            time_bnds[:, 1], units=units, calendar=calendar
        )
        time_bnds = time_bnds_numeric

    # Build attributes dictionary - start with long_name only
    attrs = {"long_name": "time bounds"}

    # Only add units if present in time coordinate
    if "units" in time.attrs:
        attrs["units"] = time.attrs["units"]

    # Add calendar attribute if present
    if "calendar" in time.attrs:
        attrs["calendar"] = time.attrs["calendar"]
    elif is_cftime and hasattr(time_values[0], "calendar"):
        attrs["calendar"] = time_values[0].calendar

    # Create DataArray with proper dimensions and attributes
    time_bnds_da = xr.DataArray(
        time_bnds,
        dims=[time_coord, bnds_name],
        coords={time_coord: time, bnds_name: np.array([0, 1])},
        attrs=attrs,
    )

    return time_bnds_da


def _infer_frequency(time_values) -> Optional[str]:
    """Infer temporal frequency from time values."""
    if len(time_values) < 2:
        return None

    # Calculate time differences
    if hasattr(time_values[0], "calendar"):  # cftime
        diffs = [
            (time_values[i + 1] - time_values[i]).days
            for i in range(min(10, len(time_values) - 1))
        ]
    else:  # numpy datetime64
        diffs = (
            np.diff(time_values[: min(11, len(time_values))])
            .astype("timedelta64[D]")
            .astype(int)
        )

    avg_diff = np.mean(diffs)

    # Classify frequency based on average difference
    if 28 <= avg_diff <= 31:
        return "monthly"
    elif 0.9 <= avg_diff <= 1.1:
        return "daily"
    elif 365 <= avg_diff <= 366:
        return "yearly"
    else:
        return "irregular"


def _infer_single_time_frequency(
    time_value, calendar: str, is_cftime: bool
) -> Optional[str]:
    """Infer frequency from a single timestamp when its position is unambiguous."""
    if _is_monthly_midpoint(time_value, calendar, is_cftime):
        return "monthly"
    return None


def _is_monthly_midpoint(time_value, calendar: str, is_cftime: bool) -> bool:
    """Return True when *time_value* is exactly the midpoint of its month."""
    if is_cftime:
        actual_calendar = (
            time_value.calendar if hasattr(time_value, "calendar") else calendar
        )
        start = cftime.datetime(
            time_value.year,
            time_value.month,
            1,
            calendar=actual_calendar,
        )
        if time_value.month == 12:
            end = cftime.datetime(time_value.year + 1, 1, 1, calendar=actual_calendar)
        else:
            end = cftime.datetime(
                time_value.year,
                time_value.month + 1,
                1,
                calendar=actual_calendar,
            )
        return time_value == start + (end - start) / 2

    ts = pd.Timestamp(time_value)
    start = pd.Timestamp(year=ts.year, month=ts.month, day=1)
    end = start + pd.offsets.MonthBegin(1)
    midpoint = start + (end - start) / 2
    return ts == midpoint


def _calculate_monthly_bounds(time_values, calendar: str, is_cftime: bool):
    """Calculate bounds for monthly data."""
    n_times = len(time_values)
    bounds = np.empty((n_times, 2), dtype=time_values.dtype)

    if is_cftime:
        actual_calendar = (
            time_values[0].calendar if hasattr(time_values[0], "calendar") else calendar
        )

        for i, t in enumerate(time_values):
            # Start of month - use the actual calendar from time values
            bounds[i, 0] = cftime.datetime(t.year, t.month, 1, calendar=actual_calendar)
            # End of month = start of next month
            if t.month == 12:
                bounds[i, 1] = cftime.datetime(
                    t.year + 1, 1, 1, calendar=actual_calendar
                )
            else:
                bounds[i, 1] = cftime.datetime(
                    t.year, t.month + 1, 1, calendar=actual_calendar
                )
    else:
        # Use numpy datetime64
        for i, t in enumerate(time_values):
            t_dt = np.datetime64(t, "D")
            year = t_dt.astype("datetime64[Y]").astype(int) + 1970
            month = t_dt.astype("datetime64[M]").astype(int) % 12 + 1

            # Start of month
            bounds[i, 0] = np.datetime64(f"{year:04d}-{month:02d}-01")
            # End of month
            if month == 12:
                bounds[i, 1] = np.datetime64(f"{year + 1:04d}-01-01")
            else:
                bounds[i, 1] = np.datetime64(f"{year:04d}-{month + 1:02d}-01")

    return bounds


def _calculate_daily_bounds(time_values, calendar: str, is_cftime: bool):
    """Calculate bounds for daily data."""
    n_times = len(time_values)
    bounds = np.empty((n_times, 2), dtype=time_values.dtype)

    if is_cftime:
        actual_calendar = (
            time_values[0].calendar if hasattr(time_values[0], "calendar") else calendar
        )

        for i, t in enumerate(time_values):
            bounds[i, 0] = cftime.datetime(
                t.year, t.month, t.day, calendar=actual_calendar
            )
            # Add one day
            next_day = t + timedelta(days=1)
            bounds[i, 1] = cftime.datetime(
                next_day.year, next_day.month, next_day.day, calendar=actual_calendar
            )
    else:
        for i, t in enumerate(time_values):
            t_day = np.datetime64(t, "D")
            bounds[i, 0] = t_day
            bounds[i, 1] = t_day + np.timedelta64(1, "D")

    return bounds


def _calculate_yearly_bounds(time_values, calendar: str, is_cftime: bool):
    """Calculate bounds for yearly data."""
    n_times = len(time_values)
    bounds = np.empty((n_times, 2), dtype=time_values.dtype)

    if is_cftime:
        actual_calendar = (
            time_values[0].calendar if hasattr(time_values[0], "calendar") else calendar
        )

        for i, t in enumerate(time_values):
            bounds[i, 0] = cftime.datetime(t.year, 1, 1, calendar=actual_calendar)
            bounds[i, 1] = cftime.datetime(t.year + 1, 1, 1, calendar=actual_calendar)
    else:
        for i, t in enumerate(time_values):
            year = np.datetime64(t, "Y").astype(int) + 1970
            bounds[i, 0] = np.datetime64(f"{year:04d}-01-01")
            bounds[i, 1] = np.datetime64(f"{year + 1:04d}-01-01")

    return bounds


def _calculate_midpoint_bounds(time_values):
    """Calculate bounds using midpoint method for irregular data."""
    n_times = len(time_values)
    bounds = np.empty((n_times, 2), dtype=time_values.dtype)

    # First bound: extrapolate backward
    if hasattr(time_values[0], "calendar"):  # cftime
        dt_first = time_values[1] - time_values[0]
        bounds[0, 0] = time_values[0] - dt_first / 2
        bounds[0, 1] = time_values[0] + (time_values[1] - time_values[0]) / 2
    else:  # numpy datetime64
        dt_first = time_values[1] - time_values[0]
        bounds[0, 0] = time_values[0] - dt_first / 2
        bounds[0, 1] = time_values[0] + (time_values[1] - time_values[0]) / 2

    # Middle bounds: midpoint between adjacent times
    for i in range(1, n_times - 1):
        bounds[i, 0] = time_values[i - 1] + (time_values[i] - time_values[i - 1]) / 2
        bounds[i, 1] = time_values[i] + (time_values[i + 1] - time_values[i]) / 2

    # Last bound: extrapolate forward
    if hasattr(time_values[-1], "calendar"):  # cftime
        dt_last = time_values[-1] - time_values[-2]
        bounds[-1, 0] = time_values[-1] - dt_last / 2
        bounds[-1, 1] = time_values[-1] + dt_last / 2
    else:
        dt_last = time_values[-1] - time_values[-2]
        bounds[-1, 0] = time_values[-1] - dt_last / 2
        bounds[-1, 1] = time_values[-1] + dt_last / 2

    return bounds


def calculate_latitude_bounds(
    ds: xr.Dataset, lat_coord: str = "lat", bnds_name: str = "bnds"
) -> xr.DataArray:
    """
    Calculate latitude bounds for CMIP6 compliance.

    This function calculates the boundaries of each latitude cell by finding
    midpoints between adjacent latitude values. For the first and last cells,
    it extrapolates the boundaries based on the grid spacing.

    Handles both regular (uniform spacing) and irregular latitude grids.
    Ensures all bounds are within the valid latitude range [-90°, 90°].

    Args:
        ds: xarray Dataset containing the latitude coordinate
        lat_coord: Name of the latitude coordinate (default: "lat")
        bnds_name: Name of the bounds dimension (default: "bnds", ocean models use "nv")

    Returns:
        xarray DataArray with dimensions (lat_coord, bnds_name) containing the bounds

    Raises:
        ValueError: If latitude coordinate is missing or has insufficient points
    """
    if lat_coord not in ds.coords:
        raise ValueError(
            f"Latitude coordinate '{lat_coord}' not found in dataset. "
            f"Available coordinates: {sorted(ds.coords)}"
        )

    lat_var = ds[lat_coord]
    lat_values = lat_var.values

    if len(lat_values) < 2:
        raise ValueError(
            f"Need at least 2 latitude points to calculate bounds, got {len(lat_values)}"
        )

    # Initialize bounds array
    bounds = np.zeros((len(lat_values), 2), dtype="float64")

    # Check if latitude grid is regular (uniform spacing)
    lat_diffs = np.diff(lat_values)
    is_regular = np.allclose(lat_diffs, lat_diffs[0], rtol=1e-6)

    if is_regular:
        # Regular grid: use half the grid spacing
        spacing = lat_diffs[0]
        bounds[:, 0] = lat_values - spacing / 2
        bounds[:, 1] = lat_values + spacing / 2

    else:
        # Irregular grid: calculate bounds using midpoints between adjacent points
        for i in range(len(lat_values)):
            if i == 0:
                # First point: extrapolate backward using spacing to next point
                spacing_forward = lat_values[i + 1] - lat_values[i]
                bounds[i, 0] = lat_values[i] - spacing_forward / 2
                bounds[i, 1] = (lat_values[i] + lat_values[i + 1]) / 2
            elif i == len(lat_values) - 1:
                # Last point: extrapolate forward using spacing from previous point
                spacing_backward = lat_values[i] - lat_values[i - 1]
                bounds[i, 0] = (lat_values[i - 1] + lat_values[i]) / 2
                bounds[i, 1] = lat_values[i] + spacing_backward / 2
            else:
                # Middle points: midpoint between adjacent values
                bounds[i, 0] = (lat_values[i - 1] + lat_values[i]) / 2
                bounds[i, 1] = (lat_values[i] + lat_values[i + 1]) / 2

    # Clip bounds to valid latitude range [-90°, 90°]
    bounds = np.clip(bounds, -90.0, 90.0)

    # Verify bounds are monotonic
    if not np.all(bounds[1:, 0] >= bounds[:-1, 1]):
        warnings.warn(
            "Calculated latitude bounds are not monotonic. This may indicate "
            "issues with the input latitude coordinate ordering."
        )

    # Create and return xarray DataArray with specified bnds_name
    return xr.DataArray(
        bounds,
        dims=(lat_coord, bnds_name),
        attrs={},  # No attributes for bounds variables per CMIP6 standards
    )


def calculate_longitude_bounds(
    ds: xr.Dataset, lon_coord: str = "lon", bnds_name: str = "bnds"
) -> xr.DataArray:
    """
    Calculate longitude bounds for CMIP6 compliance.

    This function handles both 0-360° and -180-180° longitude conventions,
    and properly accounts for periodic boundary conditions at the date line.
    It distinguishes between global grids (wrapping around the globe) and
    regional grids (covering only part of the globe).

    Handles both regular (uniform spacing) and irregular longitude grids.

    Args:
        ds: xarray Dataset containing the longitude coordinate
        lon_coord: Name of the longitude coordinate (default: "lon")
        bnds_name: Name of the bounds dimension (default: "bnds", ocean models use "nv")

    Returns:
        xarray DataArray with dimensions (lon_coord, bnds_name) containing the bounds

    Raises:
        ValueError: If longitude coordinate is missing, has insufficient points,
                   or contains values outside expected ranges
    """
    if lon_coord not in ds.coords:
        raise ValueError(
            f"Longitude coordinate '{lon_coord}' not found in dataset. "
            f"Available coordinates: {sorted(ds.coords)}"
        )

    lon_var = ds[lon_coord]
    lon_values = lon_var.values

    if len(lon_values) < 2:
        raise ValueError(
            f"Need at least 2 longitude points to calculate bounds, got {len(lon_values)}"
        )

    # Initialize bounds array
    bounds = np.zeros((len(lon_values), 2), dtype="float64")

    # Detect longitude convention and validate range
    lon_min, lon_max = lon_values.min(), lon_values.max()

    if -1e-6 <= lon_min and lon_max <= 360.0 + 1e-6:
        if lon_max <= 180.0 + 1e-6:
            convention = "-180-180"
        else:
            convention = "0-360"
    else:
        raise ValueError(
            f"Longitude values outside expected range. "
            f"Found: [{lon_min:.2f}, {lon_max:.2f}]. "
            f"Expected: [0, 360] or [-180, 180]"
        )

    # Check if longitude grid is regular (uniform spacing)
    lon_diffs = np.diff(lon_values)
    is_regular = np.allclose(lon_diffs, lon_diffs[0], rtol=1e-6)

    # Determine if this is a global grid (wraps around the Earth)
    is_global = False

    if is_regular:
        spacing = lon_diffs[0]

        # Check if grid is global by comparing total span + one spacing to 360°
        total_span = lon_max - lon_min
        expected_global_span = 360.0 - spacing

        # Also check if the wrap-around spacing matches the regular spacing
        if convention == "0-360":
            wrap_spacing = (lon_values[0] + 360.0) - lon_values[-1]
        else:  # -180-180
            if lon_values[0] < 0 and lon_values[-1] > 0:
                # Grid crosses the date line
                wrap_spacing = (lon_values[0] + 360.0) - lon_values[-1]
            else:
                wrap_spacing = (lon_values[0] + 360.0) - lon_values[-1]

        # Grid is global if:
        # 1. Total span is close to 360° - spacing, OR
        # 2. Wrap-around spacing matches the regular spacing
        is_global = (
            np.abs(total_span - expected_global_span) < abs(spacing) * 0.1
            or np.abs(wrap_spacing - spacing) < abs(spacing) * 0.1
        )

        # Calculate bounds for regular grid
        bounds[:, 0] = lon_values - spacing / 2
        bounds[:, 1] = lon_values + spacing / 2

    else:
        # Irregular grid
        for i in range(len(lon_values)):
            if i == 0:
                # First point: check if grid might be global
                spacing_forward = lon_values[i + 1] - lon_values[i]

                # Calculate potential wrap-around spacing
                if convention == "0-360":
                    wrap_spacing = (lon_values[i] + 360.0) - lon_values[-1]
                else:
                    wrap_spacing = (lon_values[i] + 360.0) - lon_values[-1]

                # If wrap spacing is similar to forward spacing, likely global
                if np.abs(wrap_spacing - spacing_forward) < abs(spacing_forward) * 0.2:
                    is_global = True
                    bounds[i, 0] = lon_values[i] - wrap_spacing / 2
                else:
                    bounds[i, 0] = lon_values[i] - spacing_forward / 2

                bounds[i, 1] = (lon_values[i] + lon_values[i + 1]) / 2

            elif i == len(lon_values) - 1:
                # Last point: use wrap-around if global
                spacing_backward = lon_values[i] - lon_values[i - 1]
                bounds[i, 0] = (lon_values[i - 1] + lon_values[i]) / 2

                if is_global:
                    if convention == "0-360":
                        wrap_spacing = (lon_values[0] + 360.0) - lon_values[i]
                    else:
                        wrap_spacing = (lon_values[0] + 360.0) - lon_values[i]
                    bounds[i, 1] = lon_values[i] + wrap_spacing / 2
                else:
                    bounds[i, 1] = lon_values[i] + spacing_backward / 2

            else:
                # Middle points: midpoint between adjacent values
                bounds[i, 0] = (lon_values[i - 1] + lon_values[i]) / 2
                bounds[i, 1] = (lon_values[i] + lon_values[i + 1]) / 2

    # Normalize bounds to the detected convention
    if convention == "0-360":
        # Ensure all bounds are in [0, 360] range
        bounds = np.where(bounds < 0, bounds + 360, bounds)
        bounds = np.where(bounds > 360, bounds - 360, bounds)
    else:  # -180-180
        # Ensure all bounds are in [-180, 180] range
        bounds = np.where(bounds > 180, bounds - 360, bounds)
        bounds = np.where(bounds < -180, bounds + 360, bounds)

    # Additional check for global grids: ensure continuity at boundaries.
    # A global grid's first/last cell straddles the seam (0°/360° or
    # -180°/180°), so the blanket normalization above can leave its bound on
    # the seam side wrapped back into the nominal range, making the pair
    # non-monotonic (e.g. [359.0625, 0.9375]) and no longer bounding its own
    # coordinate value. Detect that and let the bound excurse past the
    # nominal range instead, matching the convention real grid files use.
    if is_global:
        if bounds[-1, 1] < bounds[-1, 0]:
            bounds[-1, 1] += 360
        if bounds[0, 0] > bounds[0, 1]:
            bounds[0, 0] -= 360

    # Create and return xarray DataArray with specified bnds_name
    return xr.DataArray(
        bounds,
        dims=(lon_coord, bnds_name),
        attrs={},  # No attributes for bounds variables per CMIP6 standards
    )


def generate_cmip7_to_cmip6_mapping(
    version: str = "latest_stable", output_path: Optional[str] = None
) -> Dict[str, str]:
    """
    Generate a mapping from CMIP7 compound names to CMIP6 compound names.

    This function uses the data_request_api to query the latest CMIP7 data request
    and creates a mapping between CMIP7 and CMIP6 compound names. The mapping
    is optionally saved to a JSON file.

    Note: This function internally calls generate_both_cmip_mappings() for efficiency
    and only returns the forward mapping.

    Args:
        version: Version of the data request to use (default: "latest_stable")
        output_path: Optional path to save the JSON mapping file. If None,
                    saves to the vocabularies directory within the package.

    Returns:
        Dictionary mapping CMIP7 compound names to CMIP6 compound names

    Raises:
        ImportError: If data_request_api package is not available

    Example:
        >>> mapping = generate_cmip7_to_cmip6_mapping()
        >>> print(mapping["Amon.tas"])  # Should return corresponding CMIP6 name
    """
    if not DATA_REQUEST_API_AVAILABLE:
        raise ImportError(
            "data_request_api package is required for generating CMIP7 mappings. "
            "Install it with: pip install CMIP7-data-request-api"
        )

    # Generate both mappings efficiently and return only the forward mapping
    forward_mapping, _ = generate_both_cmip_mappings(
        version=version,
        forward_output_path=output_path,
        reverse_output_path=None,  # Use default path for reverse mapping
    )
    return forward_mapping


def load_cmip7_to_cmip6_mapping(mapping_path: Optional[str] = None) -> Dict[str, str]:
    """
    Load the CMIP7 to CMIP6 compound name mapping from a JSON file.

    Args:
        mapping_path: Optional path to the mapping JSON file. If None,
                     loads from the default location in the vocabularies directory.

    Returns:
        Dictionary mapping CMIP7 compound names to CMIP6 compound names

    Raises:
        FileNotFoundError: If the mapping file doesn't exist
        json.JSONDecodeError: If the mapping file contains invalid JSON
    """
    if mapping_path is None:
        # Default to mappings directory within the package
        import access_moppy

        package_path = Path(access_moppy.__file__).parent
        mappings_path = package_path / "mappings"
        mapping_path = mappings_path / "cmip7_to_cmip6_compound_name_mapping.json"
    else:
        mapping_path = Path(mapping_path)

    if not mapping_path.exists():
        raise FileNotFoundError(
            f"CMIP7 to CMIP6 mapping file not found: {mapping_path}. "
            "Please run generate_cmip7_to_cmip6_mapping() first to create it."
        )

    with open(mapping_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    # Filter out metadata if present
    mapping = {k: v for k, v in data.items() if not k.startswith("_")}

    logger.debug("Loaded mapping for %d variables from: %s", len(mapping), mapping_path)
    return mapping


_CMIP7_FILENAME_INDEX: Optional[Dict[Tuple[str, str, str, str], str]] = None


def _cmip7_filename_index() -> Dict[Tuple[str, str, str, str], str]:
    """
    Build (and cache) a lookup from CMIP7 filename facets to CMIP6 compound name.

    The CMIP7 compound names used as keys in the mapping file are
    ``<realm>.<physical_parameter>.<branding_suffix>.<frequency>.<REGION>``, but a
    CMIP7 filename carries no realm.  Dropping the realm is safe: it leaves all
    1974 mapping entries distinct.
    """
    global _CMIP7_FILENAME_INDEX
    if _CMIP7_FILENAME_INDEX is None:
        index: Dict[Tuple[str, str, str, str], str] = {}
        for cmip7_name, cmip6_name in load_cmip7_to_cmip6_mapping().items():
            parts = cmip7_name.split(".")
            if len(parts) != 5:
                continue
            _realm, parameter, branding, frequency, region = parts
            index[(parameter, branding, frequency.lower(), region.lower())] = cmip6_name
        _CMIP7_FILENAME_INDEX = index
    return _CMIP7_FILENAME_INDEX


def cmip7_filename_to_cmip6(filename: Union[str, Path]) -> Optional[Tuple[str, str]]:
    """
    Resolve a CMIP7 output filename to its CMIP6 ``(table_id, variable_id)``.

    CMIP7 filenames start with
    ``<variable_id>_<branding_suffix>_<frequency>_<region>_...``, where
    ``variable_id`` is the physical parameter.  Several branded variables share one
    physical parameter (``tas`` covers CMIP6 ``tas``, ``tasmax`` and ``tasmin``), so
    the branding suffix is what recovers the CMIP6 name.

    Args:
        filename: A CMIP7 filename or path.

    Returns:
        ``(table_id, variable_id)`` such as ``("Amon", "tasmax")``, or ``None`` if
        the name cannot be parsed or has no entry in the mapping.

    Examples:
        >>> cmip7_filename_to_cmip6(
        ...     "tas_tmaxavg-h2m-hxy-u_mon_glb_gn_ACCESS-ESM1-6_historical_r1i1p1f1_185001-186012.nc"
        ... )
        ('Amon', 'tasmax')
    """
    parts = Path(filename).name
    if parts.endswith(".nc"):
        parts = parts[: -len(".nc")]
    facets = parts.split("_")
    if len(facets) < 4:
        return None
    parameter, branding, frequency, region = facets[:4]
    compound_name = _cmip7_filename_index().get(
        (parameter, branding, frequency.lower(), region.lower())
    )
    if compound_name is None or "." not in compound_name:
        return None
    table_id, variable_id = compound_name.split(".", 1)
    return table_id, variable_id


def generate_cmip6_to_cmip7_mapping(
    version: str = "latest_stable", output_path: Optional[str] = None
) -> Dict[str, str]:
    """
    Generate a reverse mapping from CMIP6 compound names to CMIP7 compound names.

    This function uses the data_request_api to query the latest CMIP7 data request
    and creates a reverse mapping between CMIP6 and CMIP7 compound names. The mapping
    is optionally saved to a JSON file.

    Note: This function internally calls generate_both_cmip_mappings() for efficiency
    and only returns the reverse mapping.

    Args:
        version: Version of the data request to use (default: "latest_stable")
        output_path: Optional path to save the JSON mapping file. If None,
                    saves to the vocabularies directory within the package.

    Returns:
        Dictionary mapping CMIP6 compound names to CMIP7 compound names

    Raises:
        ImportError: If data_request_api package is not available

    Example:
        >>> reverse_mapping = generate_cmip6_to_cmip7_mapping()
        >>> print(reverse_mapping["AERmon.abs550aer"])  # Should return corresponding CMIP7 name
    """
    if not DATA_REQUEST_API_AVAILABLE:
        raise ImportError(
            "data_request_api package is required for generating CMIP7 mappings. "
            "Install it with: pip install CMIP7-data-request-api"
        )

    # Generate both mappings efficiently and return only the reverse mapping
    _, reverse_mapping = generate_both_cmip_mappings(
        version=version,
        forward_output_path=None,  # Use default path for forward mapping
        reverse_output_path=output_path,
    )
    return reverse_mapping


def load_cmip6_to_cmip7_mapping(mapping_path: Optional[str] = None) -> Dict[str, str]:
    """
    Load the CMIP6 to CMIP7 compound name mapping from a JSON file.

    Args:
        mapping_path: Optional path to the mapping JSON file. If None,
                     loads from the default location in the vocabularies directory.

    Returns:
        Dictionary mapping CMIP6 compound names to CMIP7 compound names

    Raises:
        FileNotFoundError: If the mapping file doesn't exist
        json.JSONDecodeError: If the mapping file contains invalid JSON
    """
    if mapping_path is None:
        # Default to mappings directory within the package
        import access_moppy

        package_path = Path(access_moppy.__file__).parent
        mappings_path = package_path / "mappings"
        mapping_path = mappings_path / "cmip6_to_cmip7_compound_name_mapping.json"
    else:
        mapping_path = Path(mapping_path)

    if not mapping_path.exists():
        raise FileNotFoundError(
            f"CMIP6 to CMIP7 mapping file not found: {mapping_path}. "
            "Please run generate_cmip6_to_cmip7_mapping() first to create it."
        )

    with open(mapping_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    # Filter out metadata if present
    mapping = {k: v for k, v in data.items() if not k.startswith("_")}

    logger.debug(
        "Loaded reverse mapping for %d variables from: %s", len(mapping), mapping_path
    )
    return mapping


def get_requested_variables_from_data_request(
    experiment: str = "historical",
    priority: str = "Core",
    variable_name: str = "CMIP6",
    dreq_version: str = "v1.2.2.3",
) -> List[str]:
    """
    Return requested variables for a given experiment and priority from a data request.

    Args:
        experiment: Experiment key under ``requested["experiment"]``.
        priority: Priority class key (for example ``"Core"``).
        variable_name: Variable naming convention to use; must be ``"CMIP6"`` or
            ``"CMIP7"``.
        dreq_version: Data request version string to retrieve.

    Returns:
        A list of requested variable names.

    Raises:
        ValueError: If ``variable_name`` is not ``"CMIP6"`` or ``"CMIP7"``.
        ImportError: If ``DATA_REQUEST_API_AVAILABLE`` is ``False``.

    Example:
        >>> get_requested_variables_from_data_request("historical", "Core")
    """
    if variable_name not in ("CMIP6", "CMIP7"):
        raise ValueError(
            f"Invalid variable_name {variable_name!r}. Must be 'CMIP6' or 'CMIP7'."
        )

    if not DATA_REQUEST_API_AVAILABLE:
        raise ImportError(
            "data_request_api package is required for querying requested variables. "
            "Install it with: pip install CMIP7-data-request-api"
        )

    from data_request_api.content import dreq_content as dc
    from data_request_api.query import dreq_query as dq
    from data_request_api.utilities.config import update_config

    update_config("variable_name", f"{variable_name} Compound Name")

    dc.retrieve(dreq_version)
    dreq_content = dc.load(dreq_version)
    dreq_tables = dq.create_dreq_tables_for_request(
        content=dreq_content,
        dreq_version=dreq_version,
    )
    requested = dq.get_requested_variables(
        content=dreq_tables,
        dreq_version=dreq_version,
        verbose=False,
        check_core_variables=False,
        priority_cutoff=priority.lower(),
    )

    if experiment not in requested.get("experiment", {}):
        raise KeyError(f"Experiment '{experiment}' not found in data request.")

    if priority.capitalize() not in requested["experiment"][experiment]:
        raise KeyError(
            f"Priority '{priority}' not found for experiment '{experiment}' in data request."
        )

    return list(requested["experiment"][experiment][priority.capitalize()])


def get_cmip_mapping_metadata(mapping_type: str = "forward") -> Dict:
    """
    Get metadata about the CMIP7↔CMIP6 compound name mapping files.

    Args:
        mapping_type: Either "forward" (CMIP7→CMIP6) or "reverse" (CMIP6→CMIP7)

    Returns:
        Dictionary containing metadata about the mapping file

    Raises:
        ValueError: If mapping_type is not "forward" or "reverse"
        FileNotFoundError: If the mapping file doesn't exist
    """
    if mapping_type not in ["forward", "reverse"]:
        raise ValueError("mapping_type must be 'forward' or 'reverse'")

    import access_moppy

    package_path = Path(access_moppy.__file__).parent
    mappings_path = package_path / "mappings"

    if mapping_type == "forward":
        mapping_path = mappings_path / "cmip7_to_cmip6_compound_name_mapping.json"
    else:
        mapping_path = mappings_path / "cmip6_to_cmip7_compound_name_mapping.json"

    if not mapping_path.exists():
        raise FileNotFoundError(
            f"Mapping file not found: {mapping_path}. "
            f"Please run generate_both_cmip_mappings() first to create it."
        )

    with open(mapping_path, "r", encoding="utf-8") as f:
        data = json.load(f)

    # Extract metadata
    metadata = data.get("_metadata", {})

    if not metadata:
        return {"error": "No metadata found in file"}

    return metadata


def generate_both_cmip_mappings(
    version: str = "latest_stable",
    forward_output_path: Optional[str] = None,
    reverse_output_path: Optional[str] = None,
) -> tuple[Dict[str, str], Dict[str, str]]:
    """
    Generate both forward (CMIP7->CMIP6) and reverse (CMIP6->CMIP7) mappings efficiently.

    This function queries the CMIP7 data request API once and generates both mappings
    from the same data, which is more efficient than calling the individual functions separately.

    Args:
        version: Version of the data request to use (default: "latest_stable")
        forward_output_path: Optional path for CMIP7->CMIP6 mapping JSON file
        reverse_output_path: Optional path for CMIP6->CMIP7 mapping JSON file

    Returns:
        Tuple of (forward_mapping, reverse_mapping) dictionaries

    Raises:
        ImportError: If data_request_api package is not available

    Example:
        >>> forward, reverse = generate_both_cmip_mappings()
        >>> cmip6_name = forward["aerosol.abs550aer.tavg-u-hxy-u.mon.GLB"]
        >>> cmip7_name = reverse[cmip6_name]
    """
    if not DATA_REQUEST_API_AVAILABLE:
        raise ImportError(
            "data_request_api package is required for generating CMIP7 mappings. "
            "Install it with: pip install CMIP7-data-request-api"
        )

    logger.debug("Generating both CMIP7<->CMIP6 compound name mappings...")
    logger.debug("This may take a moment as it queries the CMIP7 data request API...")

    # Use the latest_stable version of the DR content (default)
    content_dic = dt.get_transformed_content(
        version=version, force_variable_name="CMIP7 Compound Name"
    )

    # Create DataRequest object from the content
    DR = dr.DataRequest.from_separated_inputs(**content_dic)

    # Find all CMIP7 variables
    cmip7_variables = DR.find_variables(operation="any", skip_if_missing=True)

    # Create both mapping dictionaries
    forward_mapping = {}  # CMIP7 -> CMIP6
    reverse_mapping = {}  # CMIP6 -> CMIP7

    for var in cmip7_variables:
        if hasattr(var, "cmip7_compound_name") and hasattr(var, "cmip6_compound_name"):
            if var.cmip7_compound_name and var.cmip6_compound_name:
                cmip7_name = var.cmip7_compound_name.name
                cmip6_name = var.cmip6_compound_name.name

                # Forward mapping (CMIP7 -> CMIP6)
                forward_mapping[cmip7_name] = cmip6_name

                # Reverse mapping (CMIP6 -> CMIP7) - handle potential one-to-many
                if cmip6_name in reverse_mapping:
                    # If CMIP6 name already exists, store as list
                    if isinstance(reverse_mapping[cmip6_name], str):
                        reverse_mapping[cmip6_name] = [
                            reverse_mapping[cmip6_name],
                            cmip7_name,
                        ]
                    else:
                        reverse_mapping[cmip6_name].append(cmip7_name)
                else:
                    reverse_mapping[cmip6_name] = cmip7_name

    # Save forward mapping
    if forward_output_path is None:
        import access_moppy

        package_path = Path(access_moppy.__file__).parent
        mappings_path = package_path / "mappings"
        forward_output_path = (
            mappings_path / "cmip7_to_cmip6_compound_name_mapping.json"
        )
    else:
        forward_output_path = Path(forward_output_path)

    # Create metadata for the JSON files
    from datetime import datetime

    metadata = {
        "_metadata": {
            "description": "CMIP7 to CMIP6 compound name mapping",
            "generated_by": "access_moppy.utilities.generate_both_cmip_mappings()",
            "source": "CMIP7 Data Request API",
            "data_request_version": version,
            "generated_on": datetime.now().isoformat(),
            "total_mappings": len(forward_mapping),
            "usage": "Use access_moppy.utilities.load_cmip7_to_cmip6_mapping() to load this file",
        }
    }

    reverse_metadata = {
        "_metadata": {
            "description": "CMIP6 to CMIP7 compound name mapping (reverse of forward mapping)",
            "generated_by": "access_moppy.utilities.generate_both_cmip_mappings()",
            "source": "CMIP7 Data Request API",
            "data_request_version": version,
            "generated_on": datetime.now().isoformat(),
            "total_mappings": len(reverse_mapping),
            "usage": "Use access_moppy.utilities.load_cmip6_to_cmip7_mapping() to load this file",
            "note": "Some CMIP6 names may map to multiple CMIP7 names (stored as arrays)",
        }
    }

    # Combine metadata with mappings
    forward_data = {**metadata, **forward_mapping}
    reverse_data = {**reverse_metadata, **reverse_mapping}

    forward_output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(forward_output_path, "w", encoding="utf-8") as f:
        json.dump(forward_data, f, indent=2, sort_keys=True)

    # Save reverse mapping
    if reverse_output_path is None:
        import access_moppy

        package_path = Path(access_moppy.__file__).parent
        mappings_path = package_path / "mappings"
        reverse_output_path = (
            mappings_path / "cmip6_to_cmip7_compound_name_mapping.json"
        )
    else:
        reverse_output_path = Path(reverse_output_path)

    reverse_output_path.parent.mkdir(parents=True, exist_ok=True)
    with open(reverse_output_path, "w", encoding="utf-8") as f:
        json.dump(reverse_data, f, indent=2, sort_keys=True)

    logger.debug("Generated forward mapping for %d variables", len(forward_mapping))
    logger.debug("Saved forward mapping to: %s", forward_output_path)
    logger.debug("Generated reverse mapping for %d variables", len(reverse_mapping))
    logger.debug("Saved reverse mapping to: %s", reverse_output_path)

    return forward_mapping, reverse_mapping


_ILAMB_DEFAULT_FREQUENCY = "mon"
# Empty by design: CMIP7 carries tasmax/tasmin as the monthly branded variants
# tmaxavg-h2m-hxy-u / tminavg-h2m-hxy-u, so they need no per-variable exception.
# Populate this (or pass frequency_overrides) to take a variable from another
# frequency, e.g. {"tasmax": "day"}.
_ILAMB_FREQUENCY_OVERRIDES: Dict[str, str] = {}
_DRS_VERSION_DIR_RE = re.compile(r"^v\d{8}$")
_CMIP7_TIME_RANGE_RE = re.compile(r"^\d{4,}-\d{4,}$")


def _drs_version_dir(nc_file: Path) -> Optional[Path]:
    """Return the ``v<YYYYMMDD>`` ancestor of *nc_file*, if the tree is versioned."""
    for parent in nc_file.parents:
        if _DRS_VERSION_DIR_RE.match(parent.name):
            return parent
    return None


def _keep_latest_drs_versions(nc_files: List[Path]) -> List[Path]:
    """Drop files that live under a superseded ``v<YYYYMMDD>`` directory."""
    newest: Dict[Path, str] = {}
    for nc_file in nc_files:
        version_dir = _drs_version_dir(nc_file)
        if version_dir is not None:
            key = version_dir.parent
            if version_dir.name > newest.get(key, ""):
                newest[key] = version_dir.name
    if not newest:
        return nc_files
    kept = []
    for nc_file in nc_files:
        version_dir = _drs_version_dir(nc_file)
        if version_dir is None or newest[version_dir.parent] == version_dir.name:
            kept.append(nc_file)
    return kept


def _cmip7_time_range(nc_file: Path) -> Optional[str]:
    """Return the trailing ``<start>-<end>`` component of a CMIP7 filename."""
    last = nc_file.name[: -len(".nc")].rsplit("_", 1)[-1]
    return last if _CMIP7_TIME_RANGE_RE.match(last) else None


def _looks_like_cmip7(nc_files: List[Path]) -> bool:
    """True when sampled filenames resolve through the CMIP7 mapping."""
    return any(cmip7_filename_to_cmip6(f) is not None for f in nc_files[:5])


def create_ilamb_model_symlinks(
    output_dir: Union[str, Path],
    ilamb_dir: Union[str, Path],
    drs_format: str = "auto",
    overwrite: bool = False,
    frequency: str = _ILAMB_DEFAULT_FREQUENCY,
    frequency_overrides: Optional[Dict[str, str]] = None,
    variables: Optional[List[str]] = None,
) -> Dict[str, Path]:
    """
    Create a directory of CMIP6-named symlinks for ILAMB input.

    Scans MOPPY output and creates a symbolic link named ``<variable_id>.nc``
    for each variable found, pointing to the original NetCDF file.  Three
    output layouts are supported:

    * **flat** – ``.nc`` files written directly into *output_dir* with
      names like ``<variable_id>_<table_id>_…[_<time_range>].nc``.
    * **CMIP6 DRS** – ``.nc`` files nested inside the standard directory
      hierarchy
      ``<mip_era>/<activity_id>/…/<variable_id>/<grid_label>/<version>/``.
    * **CMIP7** – flat or DRS output whose filenames carry a branding suffix,
      ``<variable_id>_<branding_suffix>_<frequency>_<region>_…``.  CMIP7
      collapses several CMIP6 variables onto one physical parameter (``tas``
      covers ``tas``, ``tasmax`` and ``tasmin``), so link names are recovered
      from the branding suffix via
      :func:`cmip7_filename_to_cmip6` rather than from the filename prefix.

    Format auto-detection (``drs_format='auto'``): filenames are sampled and
    tested against the CMIP7 mapping; failing that, ``.nc`` files directly
    inside *output_dir* mean **flat** and nested ones mean **cmip6**.

    Time-chunked variables get a ``<variable_id>/`` subdirectory holding one
    ``<variable_id>_<time_range>.nc`` link per chunk.  ILAMB walks
    subdirectories and concatenates the chunks, so this is equivalent to a
    single file from its point of view.  A variable with exactly one source
    file is linked directly as ``<variable_id>.nc``.

    In CMIP7 layouts only files at *frequency* are linked, since ILAMB indexes
    by the variable name inside each file and cannot hold two frequencies of
    the same variable at once.  CMIP6 ``tasmax`` and ``tasmin`` come from the
    monthly branded variants ``tmaxavg-h2m-hxy-u`` and ``tminavg-h2m-hxy-u``,
    so they need no special case.  ``fx`` files are always kept — ILAMB needs
    them for cell measures.

    Args:
        output_dir: Root directory of MOPPY output to scan.
        ilamb_dir: Directory in which symlinks are created (created if absent).
        drs_format: ``'flat'``, ``'cmip6'``, ``'cmip7'``, or ``'auto'`` (default).
        overwrite: Replace existing symlinks when ``True``. Default ``False``.
        frequency: CMIP7 frequency to link. Default ``'mon'``.
        frequency_overrides: Per-variable frequency, overriding *frequency*,
            e.g. ``{"tasmax": "day"}``.  Defaults to
            :data:`_ILAMB_FREQUENCY_OVERRIDES`, which is empty — every variable
            is taken at *frequency*.
        variables: CMIP6 variable names to link, e.g.
            ``["gpp", "nbp", "tas", "areacella"]``. ``None`` (default) links
            every variable found.  The selection is exact — list
            ``areacella``/``sftlf`` explicitly if ILAMB should get them for cell
            measures.  Names that match nothing are reported in a warning.

    Returns:
        Mapping of *variable_id* to the :class:`~pathlib.Path` of each created
        link, or of the subdirectory holding them for a time-chunked variable.

    Raises:
        FileNotFoundError: If *output_dir* does not exist.
        ValueError: If *drs_format* is not a recognised value, if two source
            files would produce the same link name, or if a non-CMIP7 layout
            yields more than one file for the same variable_id (time-chunked
            output must be concatenated before building ILAMB symlinks).

    Examples:
        >>> # Flat DRS output
        >>> links = create_ilamb_model_symlinks("/path/to/flat_output", "/path/to/ilamb_input")

        >>> # CMIP7 DRS output, monthly
        >>> links = create_ilamb_model_symlinks(
        ...     "/path/to/drs_root",
        ...     "/path/to/ilamb_input",
        ...     drs_format="cmip7",
        ... )

        >>> # Only the variables a particular ILAMB config needs
        >>> links = create_ilamb_model_symlinks(
        ...     "/path/to/drs_root",
        ...     "/path/to/ilamb_input",
        ...     variables=["gpp", "nbp", "lai", "areacella", "sftlf"],
        ... )
    """
    output_dir = Path(output_dir).resolve()
    ilamb_dir = Path(ilamb_dir).resolve()

    if not output_dir.exists():
        raise FileNotFoundError(f"Output directory does not exist: {output_dir}")

    valid_formats = ("flat", "cmip6", "cmip7", "auto")
    if drs_format not in valid_formats:
        raise ValueError(
            f"Invalid drs_format {drs_format!r}. Expected one of {valid_formats}."
        )

    # Skip anything already inside ilamb_dir to avoid following previously
    # created symlinks back into the scan.  Path.rglob does not descend into
    # symlinked directories, so DRS 'latest' links are not double-counted.
    ilamb_prefix = str(ilamb_dir) + "/"
    top_level = sorted(output_dir.glob("*.nc"))
    nested = sorted(
        f for f in output_dir.rglob("*.nc") if not str(f).startswith(ilamb_prefix)
    )

    if drs_format == "auto":
        if _looks_like_cmip7(top_level or nested):
            drs_format = "cmip7"
        else:
            drs_format = "flat" if top_level else "cmip6"

    if drs_format == "flat":
        nc_files = top_level
    else:
        nc_files = _keep_latest_drs_versions(nested)

    if not nc_files:
        warnings.warn(f"No .nc files found in {output_dir} (drs_format={drs_format!r})")
        return {}

    if drs_format == "cmip7":
        variable_files = _group_cmip7_files(nc_files, frequency, frequency_overrides)
    else:
        # Group by variable_id (first '_'-delimited component of the stem)
        variable_files = {}
        for nc_file in nc_files:
            variable_files.setdefault(nc_file.stem.split("_")[0], []).append(nc_file)

    # Narrow to the requested variables before anything else inspects the
    # grouping, so an unwanted variable cannot fail the whole call.
    if variables is not None:
        requested = list(dict.fromkeys(variables))
        missing = [v for v in requested if v not in variable_files]
        variable_files = {
            v: variable_files[v] for v in requested if v in variable_files
        }
        if missing:
            warnings.warn(
                f"These requested variables were not found in {output_dir}: {missing}"
            )

    if drs_format != "cmip7":
        # Outside CMIP7 there is no time-range facet to build unique link names
        # from, so time-chunked output must be concatenated first.
        multi_file_vars = {v: fs for v, fs in variable_files.items() if len(fs) > 1}
        if multi_file_vars:
            details = "\n".join(
                f"  {v}:\n" + "\n".join(f"    {f}" for f in sorted(fs))
                for v, fs in sorted(multi_file_vars.items())
            )
            raise ValueError(
                "Multiple source files found for the same variable_id. "
                "Concatenate time-chunked files before creating ILAMB symlinks:\n"
                + details
            )

    if not variable_files:
        warnings.warn(
            f"No files in {output_dir} matched frequency={frequency!r} "
            f"(drs_format={drs_format!r})"
        )
        return {}

    ilamb_dir.mkdir(parents=True, exist_ok=True)

    created: Dict[str, Path] = {}
    for variable_id, src_files in sorted(variable_files.items()):
        if len(src_files) == 1:
            targets = {ilamb_dir / f"{variable_id}.nc": src_files[0]}
        else:
            var_dir = ilamb_dir / variable_id
            targets = {}
            for src_file in src_files:
                time_range = _cmip7_time_range(src_file)
                name = f"{variable_id}_{time_range}.nc" if time_range else src_file.name
                link_path = var_dir / name
                if link_path in targets:
                    raise ValueError(
                        f"Two source files map to the same link {link_path}:\n"
                        f"  {targets[link_path]}\n  {src_file}"
                    )
                targets[link_path] = src_file
            var_dir.mkdir(parents=True, exist_ok=True)

        linked = False
        for link_path, src_file in sorted(targets.items()):
            if link_path.exists() or link_path.is_symlink():
                if overwrite:
                    link_path.unlink()
                else:
                    warnings.warn(
                        f"Symlink already exists and overwrite=False: {link_path}"
                    )
                    continue
            link_path.symlink_to(src_file)
            linked = True

        if linked:
            created[variable_id] = (
                next(iter(targets)) if len(src_files) == 1 else ilamb_dir / variable_id
            )

    return created


def _group_cmip7_files(
    nc_files: List[Path],
    frequency: str,
    frequency_overrides: Optional[Dict[str, str]],
) -> Dict[str, List[Path]]:
    """Group CMIP7 files by their CMIP6 variable_id, filtered to one frequency."""
    overrides = (
        _ILAMB_FREQUENCY_OVERRIDES
        if frequency_overrides is None
        else frequency_overrides
    )
    variable_files: Dict[str, List[Path]] = {}
    unresolved = []
    skipped: Dict[str, set] = {}
    for nc_file in nc_files:
        resolved = cmip7_filename_to_cmip6(nc_file)
        if resolved is None:
            unresolved.append(nc_file.name)
            continue
        _table_id, variable_id = resolved
        file_frequency = nc_file.name.split("_")[2].lower()
        # fx fields (areacella, sftlf, …) are frequency-less and always needed.
        if file_frequency != "fx" and file_frequency != overrides.get(
            variable_id, frequency
        ):
            skipped.setdefault(variable_id, set()).add(file_frequency)
            continue
        variable_files.setdefault(variable_id, []).append(nc_file)
    if unresolved:
        warnings.warn(
            f"{len(unresolved)} file(s) could not be resolved through the CMIP7 "
            f"mapping and were skipped, e.g. {unresolved[0]}"
        )
    # A variable present only at an unwanted frequency would otherwise vanish
    # without a trace, which is how a run silently loses tasmax/tasmin.
    dropped = {v: fs for v, fs in skipped.items() if v not in variable_files}
    if dropped:
        detail = ", ".join(
            f"{v} (wanted {overrides.get(v, frequency)!r}, found {sorted(fs)})"
            for v, fs in sorted(dropped.items())
        )
        warnings.warn(
            "No files matched the requested frequency for these variables, so they "
            f"are absent from the ILAMB input: {detail}"
        )
    return variable_files


def create_ilamb_observational_symlinks(
    ilamb_root: Union[str, Path],
    obs_source: Union[str, Path] = "/g/data/ct11/access-nri/replicas/ILAMB",
    overwrite: bool = False,
) -> Path:
    """
    Create the ``DATA`` symlink inside an ILAMB-ROOT directory.

    ILAMB expects observational datasets to be located under
    ``<ILAMB_ROOT>/DATA``.  This function creates that directory entry as a
    symbolic link pointing to *obs_source*.

    Args:
        ilamb_root: Root of the ILAMB tree (created if absent).
        obs_source: Path to the observational data directory.  Defaults to
            ``/g/data/ct11/access-nri/replicas/ILAMB``.
        overwrite: Replace an existing ``DATA`` symlink when ``True``.
            Default ``False``.

    Returns:
        The :class:`~pathlib.Path` of the ``DATA`` entry inside *ilamb_root*.

    Raises:
        FileNotFoundError: If *obs_source* does not exist.
        FileExistsError: If ``DATA`` already exists and *overwrite* is
            ``False``.

    Examples:
        >>> create_ilamb_observational_symlinks("/path/to/ilamb_root")

        >>> create_ilamb_observational_symlinks(
        ...     "/path/to/ilamb_root",
        ...     obs_source="/custom/obs/path",
        ...     overwrite=True,
        ... )
    """
    ilamb_root = Path(ilamb_root).resolve()
    obs_source = Path(obs_source).resolve()

    if not obs_source.exists():
        raise FileNotFoundError(
            f"Observational data source does not exist: {obs_source}"
        )

    ilamb_root.mkdir(parents=True, exist_ok=True)

    data_link = ilamb_root / "DATA"

    if data_link.exists() or data_link.is_symlink():
        if overwrite:
            if data_link.is_symlink() or data_link.is_file():
                data_link.unlink()
            else:
                import shutil

                shutil.rmtree(data_link)
        else:
            raise FileExistsError(
                f"DATA already exists at {data_link}. Use overwrite=True to replace it."
            )

    data_link.symlink_to(obs_source, target_is_directory=True)
    return data_link


def create_ilamb_data_tree(
    output_dir: Union[str, Path],
    ilamb_root: Union[str, Path],
    model_name: str,
    obs_source: Union[str, Path] = "/g/data/ct11/access-nri/replicas/ILAMB",
    drs_format: str = "auto",
    overwrite: bool = False,
) -> Dict[str, Path]:
    """
    Build a complete ILAMB-ROOT directory tree for a single model.

    Creates the standard two-level structure expected by ILAMB:

    .. code-block:: text

        <ilamb_root>/
            DATA  ->  <obs_source>
            MODELS/
                <model_name>/
                    <variable_id>.nc  ->  <original file>

    Calls :func:`create_ilamb_observational_symlinks` to set up ``DATA`` and
    :func:`create_ilamb_model_symlinks` to populate ``MODELS/<model_name>``.

    Args:
        output_dir: Root directory of MOPPY output to scan for model files.
        ilamb_root: Root of the ILAMB tree (created if absent).
        model_name: Name used for the model sub-directory under
            ``<ilamb_root>/MODELS/``.
        obs_source: Path to observational data; forwarded to
            :func:`create_ilamb_observational_symlinks`.
        drs_format: ``'flat'``, ``'cmip6'``, or ``'auto'`` (default);
            forwarded to :func:`create_ilamb_model_symlinks`.
        overwrite: Replace existing symlinks when ``True``; applies to both
            the ``DATA`` link and the per-variable model links.

    Returns:
        Mapping of *variable_id* to the :class:`~pathlib.Path` of each
        model symlink created (same as the return value of
        :func:`create_ilamb_model_symlinks`).

    Raises:
        FileNotFoundError: If *output_dir* or *obs_source* does not exist.
        FileExistsError: If the ``DATA`` symlink already exists and
            *overwrite* is ``False``.
        ValueError: If *drs_format* is not recognised, or if multiple source
            files are found for the same variable.

    Examples:
        >>> create_ilamb_data_tree(
        ...     output_dir="/path/to/moppy_output",
        ...     ilamb_root="/path/to/ilamb_root",
        ...     model_name="ACCESS-ESM1-6",
        ... )
    """
    ilamb_root = Path(ilamb_root).resolve()
    model_dir = ilamb_root / "MODELS" / model_name

    create_ilamb_observational_symlinks(
        ilamb_root=ilamb_root,
        obs_source=obs_source,
        overwrite=overwrite,
    )

    return create_ilamb_model_symlinks(
        output_dir=output_dir,
        ilamb_dir=model_dir,
        drs_format=drs_format,
        overwrite=overwrite,
    )


def check_for_updates() -> None:
    """Check if a newer version of access_moppy is available on PyPI.

    Compares the currently installed version against the latest release on
    PyPI and issues a warning if a newer version is available.  Silently
    does nothing when there is no internet connection or any other network
    error occurs.

    Set the environment variable ``ACCESS_MOPPY_DISABLE_UPDATE_CHECK=1``
    to skip the check entirely.
    """
    import os

    if os.environ.get("ACCESS_MOPPY_DISABLE_UPDATE_CHECK"):
        return

    try:
        from packaging.version import Version

        current_version = importlib_metadata.version("access_moppy")

        response = requests.get(_PYPI_URL, timeout=5)
        response.raise_for_status()
        latest_version = response.json()["info"]["version"]

        if Version(latest_version) > Version(current_version):
            warnings.warn(
                f"A newer version of access_moppy is available: {latest_version} "
                f"(you have {current_version}). "
                "Upgrade with: pip install --upgrade access_moppy",
                UserWarning,
                stacklevel=2,
            )
        else:
            logger.debug("access_moppy is up to date (version %s).", current_version)
    except Exception:
        # Fail silently: no internet, network timeout, parse error, etc.
        logger.debug("Version check failed (no internet connection or other error).")
