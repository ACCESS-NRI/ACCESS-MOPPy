"""Unit tests for mapping and ocean file discovery utilities."""

import importlib.resources as resources
import json
from unittest.mock import MagicMock, patch

import numpy as np
import pytest
import xarray as xr

from access_moppy.derivations import custom_functions, evaluate_expression
from access_moppy.utilities import (
    _get_cmip7_to_cmip6_mapping,
    get_monthly_ocean_files,
    is_self_contained_variable,
    load_cmip6_to_cmip7_mapping,
    load_model_mappings,
    mapping_entry_is_self_contained,
)


@pytest.mark.unit
def test_get_cmip7_to_cmip6_mapping_exact_match_case_insensitive():
    result = _get_cmip7_to_cmip6_mapping("ATMOS.AREACELLA.TI-U-HXY-U.FX.GLB")
    assert result == "fx.areacella"


@pytest.mark.unit
def test_monthly_ocean_rsntds_uses_monthly_mapping():
    name = "ocean.rsntds.tavg-u-hxy-sea.mon.glb"
    assert _get_cmip7_to_cmip6_mapping(name) == "OPmon.rsntds"
    entry = load_model_mappings("OPmon.rsntds", model_id="ACCESS-ESM1-6")
    assert entry["rsntds"]["model_variables"] == ["swflx"]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("branded_name", "legacy_name"),
    [
        ("ocean.bigthetao.tavg-u-hm-sea.mon.glb", "Omon.bigthetaoga"),
        ("ocean.so.tavg-u-hm-sea.mon.glb", "Omon.soga"),
        ("ocean.thetao.tavg-u-hm-sea.mon.glb", "Omon.thetaoga"),
    ],
)
def test_ocean_global_means_use_cmip7_table_branding(branded_name, legacy_name):
    """The CMIP7 tables brand these global means tavg-u-hm, not tavg-ol-hm."""
    assert _get_cmip7_to_cmip6_mapping(branded_name) == legacy_name
    assert load_cmip6_to_cmip7_mapping()[legacy_name].lower() == branded_name


@pytest.mark.unit
def test_get_cmip7_to_cmip6_mapping_single_regex_match():
    result = _get_cmip7_to_cmip6_mapping(r"^atmos\.areacella\.ti-u-hxy-u\.fx\.GLB$")
    assert result == "fx.areacella"


@pytest.mark.unit
def test_get_cmip7_to_cmip6_mapping_regex_multiple_matches_returns_none():
    result = _get_cmip7_to_cmip6_mapping(r"^aerosol\.od550.*")
    assert result is None


@pytest.mark.unit
def test_get_cmip7_to_cmip6_mapping_invalid_regex_returns_none():
    result = _get_cmip7_to_cmip6_mapping("[")
    assert result is None


@pytest.mark.unit
def test_get_cmip7_to_cmip6_mapping_unknown_returns_none():
    result = _get_cmip7_to_cmip6_mapping("not.a.real.cmip7.variable")
    assert result is None


@pytest.mark.unit
def test_load_model_mappings_esm1_6_success():
    result = load_model_mappings("Amon.tas", model_id="ACCESS-ESM1-6")
    assert "tas" in result
    assert "model_variables" in result["tas"]


@pytest.mark.unit
@pytest.mark.parametrize(
    ("compound_name", "model_variables"),
    [
        ("Amon.prra", ["fld_s05i214"]),
        ("AERmon.od550dust", ["fld_s02i285"]),
        ("AERmon.ztp", ["fld_s30i453", "fld_s00i033"]),
        ("Emon.co2s", ["fld_s00i252"]),
    ],
)
def test_esm16_new_monthly_mappings(compound_name, model_variables):
    entry = load_model_mappings(compound_name, model_id="ACCESS-ESM1-6")[
        compound_name.split(".")[1]
    ]
    assert entry["supported_compound_names"] == [compound_name]
    assert entry["model_variables"] == model_variables


@pytest.mark.unit
@pytest.mark.parametrize(
    "compound_name",
    [
        "6hrPlev.prra",
        "Eday.prra",
        "ImonAnt.prra",
        "ImonGre.prra",
        "Omon.prra",
        "Amon.ztp",
        "Eday.od550dust",
        "Amon.fco2fos",
        "LImon.hfdsn",
        "Amon.co2s",
        "Eday.co2s",
    ],
)
def test_esm16_new_mappings_do_not_claim_other_products(compound_name):
    assert load_model_mappings(compound_name, model_id="ACCESS-ESM1-6") == {}


@pytest.mark.unit
@pytest.mark.parametrize(
    ("branded_name", "legacy_name"),
    [
        ("atmos.prra.tavg-u-hxy-u.mon.GLB", "Amon.prra"),
        ("aerosol.od550dust.tavg-u-hxy-u.mon.GLB", "AERmon.od550dust"),
        ("atmos.ztp.tavg-u-hxy-u.mon.GLB", "AERmon.ztp"),
        ("atmos.co2.tavg-h2m-hxy-u.mon.GLB", "Emon.co2s"),
    ],
)
def test_esm16_new_mappings_resolve_cmip7_alias(branded_name, legacy_name):
    assert _get_cmip7_to_cmip6_mapping(branded_name) == legacy_name
    assert load_model_mappings(legacy_name, model_id="ACCESS-ESM1-6")


@pytest.mark.unit
def test_esm16_new_monthly_formulas():
    model_id = "ACCESS-ESM1-6"
    rain = xr.DataArray([0.001, 0.002], dims="time")
    prra = load_model_mappings("Amon.prra", model_id)["prra"]
    xr.testing.assert_identical(
        rain,
        evaluate_expression(prra["calculation"]["formula"], {"fld_s05i214": rain}),
    )

    dust = xr.DataArray(
        [[0.1, 0.2, 0.3, 0.4, 0.5, 0.6]],
        dims=("time", "pseudo_level"),
        coords={"pseudo_level": [1, 2, 3, 4, 5, 6]},
    )
    od550dust = load_model_mappings("AERmon.od550dust", model_id)["od550dust"]
    result = evaluate_expression(od550dust["calculation"], {"fld_s02i285": dust})
    np.testing.assert_allclose(result.values, [0.3])
    assert "pseudo_level" not in result.dims

    tropopause = xr.DataArray([8000.0, 11000.0], dims="lat")
    orography = xr.DataArray([3000.0, 0.0], dims="lat")
    ztp = load_model_mappings("AERmon.ztp", model_id)["ztp"]
    result = evaluate_expression(
        ztp["calculation"],
        {"fld_s30i453": tropopause, "fld_s00i033": orography},
    )
    np.testing.assert_allclose(result.values, [11000.0, 11000.0])


@pytest.mark.unit
@pytest.mark.parametrize("model_id", ["ACCESS-ESM1-5", "ACCESS-ESM1-6"])
def test_co2_pressure_level_mapping(model_id):
    entry = load_model_mappings("Amon.co2", model_id=model_id)["co2"]
    assert entry["model_variables"] == ["fld_s00i252", "fld_s00i408", "fld_s30i301"]
    assert entry["calculation"]["operation"] == "co2_to_plev19"
    assert entry["dimensions"]["plev"] == "plev"
    assert entry["units"] == "mol mol-1"


@pytest.mark.unit
@pytest.mark.parametrize("model_id", ["ACCESS-ESM1-5", "ACCESS-ESM1-6"])
def test_co23d_model_level_mapping(model_id):
    # Emon.co23D is on alevel, which needs an explicit hybrid-height zaxis.
    entry = load_model_mappings("Emon.co23D", model_id=model_id)["co23D"]
    assert entry["model_variables"] == ["fld_s00i252"]
    assert entry["dimensions"]["theta_level_height"] == "lev"
    assert entry["zaxis"]["type"] == "hybrid_height"
    assert entry["calculation"]["function"] == "level_to_height"
    assert entry["units"] == "kg kg-1"


@pytest.mark.unit
def test_near_surface_co2_mapping_is_specific_to_esm16_and_vocabulary_units():
    cmip7_name = "atmos.co2.tavg-h2m-hxy-u.mon.glb"
    assert load_model_mappings("Emon.co2s", "ACCESS-ESM1-5") == {}
    assert load_model_mappings("Emon.co2s", "ACCESS-ESM1-6")["co2s"]["units"] == "1e-06"
    for name in (cmip7_name, "Emon.co2s"):
        mapping = load_model_mappings(name, "ACCESS-ESM1-6", cmip_version="CMIP7")[
            "co2s"
        ]
        assert mapping["units"] == "1E-06"
        assert mapping["calculation"]["operation"] == "co2_near_surface"
        assert mapping["input_coordinates"] == ["theta_level_height"]
        assert mapping["dimensions"] == {"time": "time", "lat": "lat", "lon": "lon"}


@pytest.mark.unit
def test_load_model_mappings_oyr_osalttend_uses_yearly_salt_tendency_expl():
    result = load_model_mappings("Oyr.osalttend", model_id="ACCESS-ESM1-6")
    assert "osalttend" in result
    assert result["osalttend"]["model_variables"] == ["salt_tendency_expl"]
    assert result["osalttend"]["calculation"]["type"] == "direct"
    assert result["osalttend"]["calculation"]["formula"] == "salt_tendency_expl"


@pytest.mark.unit
def test_load_model_mappings_unknown_variable_returns_empty():
    result = load_model_mappings("Amon.thisdoesnotexist", model_id="ACCESS-ESM1-6")
    assert result == {}


@pytest.mark.unit
def test_load_model_mappings_unknown_model_returns_empty():
    result = load_model_mappings("Amon.tas", model_id="ACCESS-DOES-NOT-EXIST")
    assert result == {}


def _make_mock_entry(name: str, content: dict):
    """Return a mock Traversable-like entry for a mapping file."""
    entry = MagicMock()
    entry.name = name
    entry.read_text.return_value = json.dumps(content)
    return entry


@pytest.mark.unit
def test_load_model_mappings_component_organised_structure():
    """Variable found in a component sub-dict (e.g. 'atmosphere') is returned."""
    mapping_content = {
        "atmosphere": {"tas": {"model_variables": ["temp"], "units": "K"}}
    }
    mock_entry = _make_mock_entry("MY-MODEL_mappings.json", mapping_content)
    mock_dir = MagicMock()
    mock_dir.__truediv__.return_value = mock_entry

    with patch("access_moppy.utilities.files", return_value=mock_dir):
        result = load_model_mappings("Amon.tas", model_id="MY-MODEL")

    assert result == {"tas": {"model_variables": ["temp"], "units": "K"}}


@pytest.mark.unit
def test_load_model_mappings_flat_variables_fallback():
    """Variable found in the legacy flat 'variables' dict is returned."""
    mapping_content = {
        "variables": {"tas": {"model_variables": ["temp"], "units": "K"}}
    }
    mock_entry = _make_mock_entry("MY-MODEL_mappings.json", mapping_content)
    mock_dir = MagicMock()
    mock_dir.__truediv__.return_value = mock_entry

    with patch("access_moppy.utilities.files", return_value=mock_dir):
        result = load_model_mappings("Amon.tas", model_id="MY-MODEL")

    assert result == {"tas": {"model_variables": ["temp"], "units": "K"}}


@pytest.mark.unit
def test_load_model_mappings_variable_absent_in_found_file_returns_empty():
    """File exists but requested variable is not present → empty dict."""
    mapping_content = {"atmosphere": {"pr": {"model_variables": ["precip"]}}}
    mock_entry = _make_mock_entry("MY-MODEL_mappings.json", mapping_content)
    mock_dir = MagicMock()
    mock_dir.__truediv__.return_value = mock_entry

    with patch("access_moppy.utilities.files", return_value=mock_dir):
        result = load_model_mappings("Amon.tas", model_id="MY-MODEL")

    assert result == {}


@pytest.mark.unit
def test_get_monthly_ocean_files_invalid_compound_name_raises_value_error():
    with pytest.raises(ValueError, match="Invalid compound_name format"):
        get_monthly_ocean_files("badname", model_id="ACCESS-ESM1-6")


@pytest.mark.unit
def test_get_monthly_ocean_files_missing_root(tmp_path):
    missing_root = tmp_path / "does_not_exist"
    with pytest.raises(FileNotFoundError, match="Root folder does not exist"):
        get_monthly_ocean_files(
            "Omon.so", model_id="ACCESS-ESM1-6", root_folder=str(missing_root)
        )


@pytest.mark.unit
def test_get_monthly_ocean_files_mapping_exception_warns_and_returns_empty(tmp_path):
    with patch(
        "access_moppy.utilities.load_model_mappings",
        side_effect=RuntimeError("boom"),
    ):
        with pytest.warns(UserWarning, match="Could not load mapping"):
            result = get_monthly_ocean_files(
                "Omon.so", model_id="ACCESS-ESM1-6", root_folder=str(tmp_path)
            )
    assert result == []


@pytest.mark.unit
def test_get_monthly_ocean_files_empty_mapping_warns_and_returns_empty(tmp_path):
    with patch("access_moppy.utilities.load_model_mappings", return_value={}):
        with pytest.warns(UserWarning, match="No mapping found"):
            result = get_monthly_ocean_files(
                "Omon.so", model_id="ACCESS-ESM1-6", root_folder=str(tmp_path)
            )
    assert result == []


@pytest.mark.unit
def test_get_monthly_ocean_files_missing_model_variables_warns_and_returns_empty(
    tmp_path,
):
    with patch(
        "access_moppy.utilities.load_model_mappings",
        return_value={"so": {"model_variables": []}},
    ):
        with pytest.warns(UserWarning, match="No model variables found"):
            result = get_monthly_ocean_files(
                "Omon.so", model_id="ACCESS-ESM1-6", root_folder=str(tmp_path)
            )
    assert result == []


@pytest.mark.unit
def test_get_monthly_ocean_files_monthly_pattern_finds_files(tmp_path):
    ocean_dir = tmp_path / "output401" / "ocean"
    ocean_dir.mkdir(parents=True)
    file_a = ocean_dir / "run-temp-1monthly-mean-200001.nc"
    file_b = ocean_dir / "run-salt-1monthly-mean-200001.nc"
    file_a.write_text("a")
    file_b.write_text("b")

    with patch(
        "access_moppy.utilities.load_model_mappings",
        return_value={"so": {"model_variables": ["temp", "salt"]}},
    ):
        result = get_monthly_ocean_files(
            "Omon.so", model_id="ACCESS-ESM1-6", root_folder=str(tmp_path)
        )

    assert result == sorted([str(file_a), str(file_b)])


@pytest.mark.unit
def test_get_monthly_ocean_files_ofx_patterns_deduplicate(tmp_path):
    ocean_dir = tmp_path / "output401" / "ocean"
    ocean_dir.mkdir(parents=True)
    file_a = ocean_dir / "ocean-2d-area_t.nc"
    file_b = ocean_dir / "prefix-area_t-suffix.nc"
    file_a.write_text("a")
    file_b.write_text("b")

    with patch(
        "access_moppy.utilities.load_model_mappings",
        return_value={"areacello": {"model_variables": ["area_t"]}},
    ):
        result = get_monthly_ocean_files(
            "Ofx.areacello", model_id="ACCESS-ESM1-6", root_folder=str(tmp_path)
        )

    assert result == sorted([str(file_a), str(file_b)])


@pytest.mark.unit
def test_get_monthly_ocean_files_no_files_warns(tmp_path):
    ocean_dir = tmp_path / "output401" / "ocean"
    ocean_dir.mkdir(parents=True)

    with patch(
        "access_moppy.utilities.load_model_mappings",
        return_value={"so": {"model_variables": ["temp"]}},
    ):
        with pytest.warns(UserWarning, match="No ocean files found"):
            result = get_monthly_ocean_files(
                "Omon.so", model_id="ACCESS-ESM1-6", root_folder=str(tmp_path)
            )

    assert result == []


# ---------------------------------------------------------------------------
# Mapping invariants for variables that exist in both Ofx and a time-bearing
# table (Omon / Odec). The same mapping entry must serve every table; per-table
# differences are resolved at runtime by Ocean_CMORiser._align_main_var_dims_with_vocab.
# ---------------------------------------------------------------------------


@pytest.mark.unit
@pytest.mark.parametrize(
    "cmor_name,source_var",
    [
        ("masscello", "rho_dzt"),
        ("thkcello", "dzt"),
    ],
)
def test_dual_table_mapping_uses_direct_calculation_and_keeps_time(
    cmor_name, source_var
):
    """Mapping must describe the time-aware form so it works for both Ofx and Omon.

    The historic shape (calculation.operation == 'drop_time_axis' and no 'time'
    key in 'dimensions') would silently break the Omon variant of these
    variables again; lock the new shape in.
    """
    mapping = load_model_mappings(f"Omon.{cmor_name}", model_id="ACCESS-ESM1-6")
    assert mapping, f"No mapping found for Omon.{cmor_name}"
    entry = mapping[cmor_name]

    # Calculation must be a plain rename, not a time-stripping formula.
    calc = entry["calculation"]
    assert calc["type"] == "direct", (
        f"{cmor_name} calculation type should be 'direct' so the time axis is "
        f"preserved by default; got {calc!r}"
    )
    assert calc["formula"] == source_var

    # dimensions must include time so the rename map sees it for Omon/Odec.
    dims = entry["dimensions"]
    assert (
        "time" in dims and dims["time"] == "time"
    ), f"{cmor_name} mapping must declare 'time': 'time' in dimensions; got {dims!r}"
    # Spatial dims must still be present.
    for d in ("st_ocean", "yt_ocean", "xt_ocean"):
        assert d in dims, f"{cmor_name} mapping missing spatial dim '{d}'"


@pytest.mark.unit
@pytest.mark.parametrize("model_id", ["ACCESS-ESM1-5", "ACCESS-ESM1-6"])
def test_sftgif_mapping_keeps_time_for_limon(model_id):
    # One entry serves fx.sftgif and LImon.sftgif; without 'time' in dimensions
    # LImon gets no time_bnds. fx drops time via _squeeze_fx_time.
    entry = load_model_mappings("LImon.sftgif", model_id=model_id)["sftgif"]
    assert entry["dimensions"] == {"time": "time", "lat": "lat", "lon": "lon"}


# ---------------------------------------------------------------------------
# Self-contained mapping predicates
# ---------------------------------------------------------------------------


class TestMappingEntryIsSelfContained:
    """The entry-level predicate: does a mapping declare 'no model input needed'?"""

    @pytest.mark.unit
    def test_internal_calculation_is_self_contained(self):
        entry = {"model_variables": None, "calculation": {"type": "internal"}}
        assert mapping_entry_is_self_contained(entry) is True

    @pytest.mark.unit
    def test_empty_model_variables_is_self_contained(self):
        # [] is a declaration (all data via load_ressource_data), not an omission.
        entry = {"model_variables": [], "calculation": {"type": "formula"}}
        assert mapping_entry_is_self_contained(entry) is True

    @pytest.mark.unit
    def test_populated_model_variables_is_not(self):
        entry = {"model_variables": ["fld_s03i395"], "calculation": {"type": "formula"}}
        assert mapping_entry_is_self_contained(entry) is False

    @pytest.mark.unit
    def test_none_model_variables_without_internal_calc_is_not(self):
        # None (absent) is NOT the same declaration as []: fall back to the
        # normal input-file path.
        entry = {"model_variables": None, "calculation": {"type": "formula"}}
        assert mapping_entry_is_self_contained(entry) is False

    @pytest.mark.unit
    def test_empty_entry_is_not(self):
        assert mapping_entry_is_self_contained({}) is False


class TestIsSelfContainedVariable:
    """The name-level predicate used by the batch worker before discovery."""

    @pytest.mark.unit
    def test_cmip7_branded_internal_variable(self):
        # areacella: internal calculation, reached through the CMIP7 name.
        assert (
            is_self_contained_variable(
                "atmos.areacella.ti-u-hxy-u.fx.glb", "ACCESS-ESM1-6"
            )
            is True
        )

    @pytest.mark.unit
    def test_cmip6_bundled_resource_variable(self):
        # areacello: model_variables == [], data from a bundled resource.
        assert is_self_contained_variable("Ofx.areacello", "ACCESS-ESM1-6") is True

    @pytest.mark.unit
    def test_regular_variable_is_not(self):
        assert is_self_contained_variable("Amon.tas", "ACCESS-ESM1-6") is False

    @pytest.mark.unit
    def test_fx_variable_reading_model_fields_is_not(self):
        # sftlf reads a real STASH field: it must go through discovery.
        assert is_self_contained_variable("fx.sftlf", "ACCESS-ESM1-6") is False

    @pytest.mark.unit
    def test_unknown_variable_returns_false(self):
        assert is_self_contained_variable("Amon.nosuchvar", "ACCESS-ESM1-6") is False

    @pytest.mark.unit
    def test_untranslatable_cmip7_name_returns_false(self):
        # No CMIP7→CMIP6 mapping: fall back to the input-file path rather
        # than guessing.
        assert (
            is_self_contained_variable(
                "atmos.nosuchvar.ti-u-hxy-u.fx.glb", "ACCESS-ESM1-6"
            )
            is False
        )

    @pytest.mark.unit
    def test_malformed_name_returns_false(self):
        assert is_self_contained_variable("notacompoundname", "ACCESS-ESM1-6") is False


# ---------------------------------------------------------------------------
# Temperature scale invariants (ACCESS-MOPPy #204, #719)
# ---------------------------------------------------------------------------

#: MOM5 fields whose values really are Kelvin, so converting them is correct.
_KELVIN_MODEL_FIELDS = ("temp", "surface_temp", "squared_surface_temp")

#: MOM5 fields whose values are degrees Celsius, whatever the file says.
#: ``pot_temp`` is labelled ``units = "K"`` in legacy ACCESS-ESM output but
#: holds degC.  That was a MOM5 bug, fixed upstream in the attribute only —
#: the values never changed — so converting it is always wrong.
_CELSIUS_MODEL_FIELDS = ("pot_temp",)

#: Operations that turn a Kelvin field into degC. ``temperature_to_celsius``
#: reads the input's units, so it is safe for ``temp``/``surface_temp`` in both
#: layouts, but would still mis-convert legacy ``pot_temp`` (labelled K).
_KELVIN_CONVERSIONS = ("kelvin_to_celsius", "temperature_to_celsius")

_MAPPING_FILES = ("ACCESS-ESM1-6", "ACCESS-ESM1-5")


def _iter_ocean_mappings(model_id):
    """Yield (variable_id, mapping) for every ocean variable of a model."""
    resource = (
        resources.files("access_moppy") / "mappings" / f"{model_id}_mappings.json"
    )
    with resources.as_file(resource) as path:
        with open(path, "r", encoding="utf-8") as handle:
            mapping = json.load(handle)
    for variable_id, metadata in mapping.get("ocean", {}).items():
        if isinstance(metadata, dict):
            yield variable_id, metadata


def _conversion_operands(calculation, operations):
    """Collect every model-variable name that one of `operations` is applied to."""
    found = []

    def walk(node, under):
        if isinstance(node, dict):
            this_op = node.get("operation")
            nested = under or this_op in operations
            for key, value in node.items():
                walk(value, nested if key in ("args", "operands") else under)
        elif isinstance(node, list):
            for item in node:
                walk(item, under)
        elif isinstance(node, str) and under:
            found.append(node)

    walk(calculation, False)
    return found


@pytest.mark.unit
@pytest.mark.parametrize("model_id", _MAPPING_FILES)
def test_no_mapping_converts_pot_temp_from_kelvin(model_id):
    """pot_temp holds degC, so no Kelvin conversion may be applied to it.

    Doing so produced tob at -275 degC and thetaoga at -269 degC (#719).
    """
    offenders = []
    for variable_id, metadata in _iter_ocean_mappings(model_id):
        converted = _conversion_operands(
            metadata.get("calculation", {}), _KELVIN_CONVERSIONS
        )
        for field in _CELSIUS_MODEL_FIELDS:
            if field in converted:
                offenders.append(f"{variable_id} converts {field}")
    assert not offenders, (
        f"{model_id}: these mappings subtract 273.15 from a Celsius field: "
        + ", ".join(offenders)
    )


@pytest.mark.unit
@pytest.mark.parametrize("model_id", _MAPPING_FILES)
def test_genuinely_kelvin_fields_are_still_converted(model_id):
    """The counterpart guard: `temp` and `surface_temp` really are Kelvin.

    Present so that a blanket removal of kelvin_to_celsius does not sail
    through, and so the distinction between the two groups stays documented.
    """
    converted = set()
    for _, metadata in _iter_ocean_mappings(model_id):
        converted.update(
            _conversion_operands(metadata.get("calculation", {}), _KELVIN_CONVERSIONS)
        )
    assert converted, f"{model_id}: expected some Kelvin conversions to remain"
    assert converted <= set(_KELVIN_MODEL_FIELDS), (
        f"{model_id}: Kelvin conversion applied to unexpected fields: "
        f"{sorted(converted - set(_KELVIN_MODEL_FIELDS))}"
    )


@pytest.mark.unit
@pytest.mark.parametrize("model_id", ["ACCESS-ESM1-5", "ACCESS-ESM1-6"])
@pytest.mark.parametrize(
    "compound_name",
    [
        "SImon.sisnthick",
        "Omon.vmo",
        "Omon.hfds",
        "Omon.volcello",
        # Identical data bytes partitioned and unpartitioned on ESM1-6
        # piControl 101-1120 (103 10-year partitions).
        "Omon.tos",
        "Lmon.cVeg",
        "Amon.cl",
        "Omon.umo",
    ],
)
def test_time_local_formula_mappings_are_partitionable(model_id, compound_name):
    cmor_name = compound_name.split(".")[1]
    calc = load_model_mappings(compound_name, model_id)[cmor_name]["calculation"]
    assert calc["type"] in ("formula", "dataset_function")
    assert calc.get("partitionable") is True


@pytest.mark.unit
@pytest.mark.parametrize("model_id", ["ACCESS-ESM1-5", "ACCESS-ESM1-6"])
def test_zostoga_is_not_partitionable(model_id):
    """calc_zostoga takes its reference state from the first time step and
    averages dzt over time, so each source partition would restart from zero."""
    calc = load_model_mappings("Omon.zostoga", model_id)["zostoga"]["calculation"]
    assert calc.get("partitionable") is not True


@pytest.mark.unit
@pytest.mark.parametrize("model_id", ["ACCESS-ESM1-5", "ACCESS-ESM1-6"])
def test_zostoga_is_not_resumable(model_id):
    """A resumed run reads only the remaining years, so zostoga would take a
    different reference state and restart from zero at the resume point."""
    calc = load_model_mappings("Omon.zostoga", model_id)["zostoga"]["calculation"]
    assert calc.get("resumable") is False


@pytest.mark.unit
@pytest.mark.parametrize("compound_name", ["Omon.tossq", "Oday.tossq"])
def test_esm16_tossq_uses_mean_of_squared_sst(compound_name):
    """tossq must come from MOM5's mean(T^2), not from squaring the mean SST."""
    mapping = load_model_mappings(compound_name, "ACCESS-ESM1-6")["tossq"]
    assert mapping["calculation"]["operation"] == "calc_tossq"
    assert mapping["calculation"]["args"] == ["squared_surface_temp", "surface_temp"]
    assert set(mapping["model_variables"]) == {"squared_surface_temp", "surface_temp"}


# ---------------------------------------------------------------------------
# Hemispheric sea-ice totals (siarea/siextent/sivol/sisnmass, n and s)
# ---------------------------------------------------------------------------

_HEMI_SEAICE = [
    "SImon.siarean",
    "SImon.siareas",
    "SImon.siextentn",
    "SImon.siextents",
    "SImon.sivoln",
    "SImon.sivols",
    "SImon.sisnmassn",
    "SImon.sisnmasss",
]


@pytest.mark.unit
@pytest.mark.parametrize("model_id", ["ACCESS-ESM1-5", "ACCESS-ESM1-6"])
@pytest.mark.parametrize("compound_name", _HEMI_SEAICE)
def test_hemi_seaice_uses_cice_tarea_and_tlat(model_id, compound_name):
    """Area and latitude come from the CICE history file itself.

    The bundled ocean areacello is on (yt_ocean, xt_ocean) and broadcast against
    CICE's (nj, ni) into an outer product (OOM); ``t_area`` is not a CICE field.
    """
    cmor_name = compound_name.split(".")[1]
    mapping = load_model_mappings(compound_name, model_id)[cmor_name]
    args = mapping["calculation"]["args"]
    assert args[1:] == ["tarea", "TLAT"]
    assert {"tarea", "TLAT"} <= set(mapping["model_variables"])
    assert "load_ressource_data" not in json.dumps(mapping["calculation"])
    assert "t_area" not in json.dumps(mapping)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("model_id", "compound_name", "fields", "expected"),
    [
        # 1 m of ice over 1e12 m^2 = 1e3 km^3
        ("ACCESS-ESM1-6", "SImon.sivoln", {"sivol": 1.0}, 1.0),
        # CICE4.1 in ESM1-5 writes hi (grid-cell mean thickness), not sivol
        ("ACCESS-ESM1-5", "SImon.sivoln", {"hi": 1.0}, 1.0),
        ("ACCESS-ESM1-6", "SImon.sisnmassn", {"sisnmass": 2.0}, 2.0e12),
        # ... and hs (snow depth); snow density 330 kg m-3 as in APP4
        ("ACCESS-ESM1-5", "SImon.sisnmassn", {"hs": 2.0}, 660.0e12),
        ("ACCESS-ESM1-6", "SImon.siarean", {"aice": 0.5}, 0.5),
    ],
)
def test_hemi_seaice_mapping_evaluates(model_id, compound_name, fields, expected):
    """Evaluate the mapping expression on a one-cell northern-hemisphere grid."""
    cmor_name = compound_name.split(".")[1]
    mapping = load_model_mappings(compound_name, model_id)[cmor_name]
    context = {
        name: xr.DataArray([[[value]]], dims=["time", "nj", "ni"])
        for name, value in fields.items()
    }
    context["tarea"] = xr.DataArray([[1e12]], dims=["nj", "ni"])
    context["TLAT"] = xr.DataArray([[75.0]], dims=["nj", "ni"])
    assert set(mapping["model_variables"]) == set(context)
    context.update(custom_functions)
    result = evaluate_expression(mapping["calculation"], context)
    assert float(result.squeeze()) == pytest.approx(expected)


@pytest.mark.unit
def test_esm16_spco2_converts_surface_pco2_without_level_selection():
    """WOMBATlite writes pco2 as a 2-D surface field in uatm; 1 uatm = 0.101325 Pa."""
    mapping = load_model_mappings("Omon.spco2", "ACCESS-ESM1-6")["spco2"]
    pco2 = xr.DataArray([[[280.0, 400.0]]], dims=["time", "yt_ocean", "xt_ocean"])
    context = {"pco2": pco2, **custom_functions}
    result = evaluate_expression(mapping["calculation"], context)
    assert result.dims == pco2.dims
    assert result.values.ravel() == pytest.approx([28.371, 40.53])


@pytest.mark.unit
def test_esm16_phyc_from_wombatlite_carbon_pool():
    """The single WOMBATlite phy carbon pool yields total, depth-resolved phyc."""
    branded = "ocnBgchem.phyc.tavg-ol-hxy-sea.mon.GLB"
    assert _get_cmip7_to_cmip6_mapping(branded) == "Omon.phyc"
    mapping = load_model_mappings("Omon.phyc", "ACCESS-ESM1-6")["phyc"]
    assert mapping["model_variables"] == ["phy"]
    assert mapping["supported_compound_names"] == ["Omon.phyc"]

    phy = xr.DataArray(
        [[[[0.001]], [[0.002]]]],
        dims=("time", "st_ocean", "yt_ocean", "xt_ocean"),
    )
    result = evaluate_expression(mapping["calculation"], {"phy": phy})
    assert result.dims == phy.dims
    np.testing.assert_allclose(result.values.ravel(), [1.035, 2.07])


def _land_tiles(value, ntiles=3):
    """One time step on one land point, ``value`` on every tile."""
    return xr.DataArray(
        [[[[value]]] * ntiles], dims=["time", "pseudo_level_0", "lat", "lon"]
    )


@pytest.mark.unit
@pytest.mark.parametrize("model_id", ["ACCESS-ESM1-5", "ACCESS-ESM1-6"])
@pytest.mark.parametrize(
    ("compound_name", "first_pool"),
    [("Lmon.cProduct", 898), ("Emon.nProduct", 901)],
)
def test_product_pools_are_not_weighted_by_tile_fraction(
    model_id, compound_name, first_pool
):
    """CABLE's harvest pools are already per land area (s03i898-903)."""
    cmor_name = compound_name.split(".")[1]
    mapping = load_model_mappings(compound_name, model_id)[cmor_name]
    pools = [f"fld_s03i{first_pool + i}" for i in range(3)]
    assert set(mapping["model_variables"]) == set(pools) | {"fld_s03i395"}

    context = {name: _land_tiles(1000.0) for name in pools}
    context["fld_s03i395"] = xr.DataArray([[0.5]], dims=["lat", "lon"])
    context.update(custom_functions)
    result = evaluate_expression(mapping["calculation"], context)

    # 3 pools x 3 tiles x 1 kg m-2 of land; a 50% coast retains the land mean.
    assert float(result.squeeze()) == pytest.approx(9.0)


@pytest.mark.unit
@pytest.mark.parametrize("model_id", ["ACCESS-ESM1-5", "ACCESS-ESM1-6"])
def test_nland_weights_plant_and_soil_pools_but_not_products(model_id):
    mapping = load_model_mappings("Emon.nLand", model_id)["nLand"]
    context = {f"fld_s03i{n}": _land_tiles(1000.0) for n in range(861, 871)}
    context.update({f"fld_s03i{n}": _land_tiles(1000.0) for n in (901, 902, 903)})
    context["fld_s03i317"] = _land_tiles(0.25)
    context["fld_s03i395"] = xr.DataArray([[1.0]], dims=["lat", "lon"])
    assert set(mapping["model_variables"]) == set(context)
    context.update(custom_functions)
    result = evaluate_expression(mapping["calculation"], context)

    # Pools: 10 x 3 tiles x 0.25 x 1 kg m-2; products: 3 x 3 tiles x 1 kg m-2.
    assert float(result.squeeze()) == pytest.approx(7.5 + 9.0)
