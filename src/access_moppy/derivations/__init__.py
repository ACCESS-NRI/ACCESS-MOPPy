import operator
from functools import partial, reduce

import numpy as np

from access_moppy.derivations.calc_aerosol import optical_depth
from access_moppy.derivations.calc_atmos import (
    calculate_areacella,
    cl_level_to_height,
    cli_level_to_height,
    cloud_condensate_level_to_height,
    clw_level_to_height,
    co2_near_surface,
    co2_to_plev19,
    level_to_height,
    prepare_near_surface_co2_inputs,
)
from access_moppy.derivations.calc_land import (
    calc_carbon_pool_kg_m2,
    calc_cland_with_wood_products,
    calc_esm16_mrfso,
    calc_esm16_mrsfl,
    calc_esm16_mrsll,
    calc_land_sbl,
    calc_landcover,
    calc_mass_pool_kg_m2,
    calc_monthly_snow_cover,
    calc_mrsfl,
    calc_mrsll,
    calc_mrsol,
    calc_nitrogen_pool_kg_m2,
    calc_nland_with_wood_products,
    calc_product_pool_kg_m2,
    calc_rootd,
    calc_slthick,
    calc_snc,
    calc_topsoil,
    calc_tsl,
    calc_vegheight,
    extract_tilefrac,
    land_tile_mean,
    mask_land,
    weighted_tile_sum,
)
from access_moppy.derivations.calc_ocean import (
    calc_areacello,
    calc_basin,
    calc_global_ave_ocean,
    calc_hfds,
    calc_hfgeou,
    calc_msftbarot,
    calc_opottempmint,
    calc_overturning_streamfunction,
    calc_rsdoabsorb,
    calc_tossq,
    calc_total_mass_transport,
    calc_umo_corrected,
    calc_vmo_corrected,
    calc_zos,
    calc_zossq,
    calc_zostoga,
    ocean_floor,
    temperature_to_celsius,
)
from access_moppy.derivations.calc_seaice import (
    calc_hemi_seaice,
    calc_line_transport,
    calc_monthly_ice_mass_transport,
    calc_seaice_extent,
    calc_siarean,
    calc_siareas,
    calc_siextentn,
    calc_siextents,
    calc_sisnconc,
    calc_sisnmassn,
    calc_sisnmasss,
    calc_sisnthick,
    calc_sivoln,
    calc_sivols,
)
from access_moppy.derivations.calc_utils import (
    calculate_monthly_maximum,
    calculate_monthly_mean,
    calculate_monthly_minimum,
    drop_axis,
    drop_time_axis,
    load_ressource_data,
    squeeze_axis,
)

# Operations that perform the variable's temporal reduction themselves
# (e.g. daily extrema -> monthly). The CMORiser must not auto-resample the
# raw input before such a formula runs: that would apply a second, wrong
# reduction on top of the one the formula encodes (#644).
TIME_REDUCTION_OPERATIONS = frozenset(
    {
        "calculate_monthly_minimum",
        "calculate_monthly_maximum",
        "calculate_monthly_mean",
        "calc_monthly_ice_mass_transport",
        "calc_monthly_snow_cover",
    }
)

custom_functions = {
    "add": lambda *args: reduce(operator.add, args),
    "subtract": lambda a, b: a - b,
    "multiply": lambda a, b: a * b,
    "divide": lambda a, b: a / b,
    "power": lambda a, b: a**b,
    "log10": lambda x: np.log10(x),
    "clip": lambda x, **kwargs: x.clip(**kwargs),
    "sum": lambda x, **kwargs: x.sum(**kwargs),
    "mean": lambda *args: sum(args) / len(args),
    "kelvin_to_celsius": lambda x: x - 273.15,
    "celsius_to_kelvin": lambda x: x + 273.15,
    "temperature_to_celsius": temperature_to_celsius,
    "cli_level_to_height": cli_level_to_height,
    "clw_level_to_height": clw_level_to_height,
    "cl_level_to_height": cl_level_to_height,
    "cloud_ice_level_to_height": partial(
        cloud_condensate_level_to_height, cmor_name="cli"
    ),
    "cloud_liquid_level_to_height": partial(
        cloud_condensate_level_to_height, cmor_name="clw"
    ),
    "level_to_height": level_to_height,
    "co2_near_surface": co2_near_surface,
    "prepare_near_surface_co2_inputs": prepare_near_surface_co2_inputs,
    "co2_to_plev19": co2_to_plev19,
    "calculate_areacella": calculate_areacella,
    "isel": lambda x, **kwargs: x.isel(**kwargs),
    "calc_snc": calc_snc,
    "calc_monthly_snow_cover": calc_monthly_snow_cover,
    "calc_topsoil": calc_topsoil,
    "calc_landcover": calc_landcover,
    "extract_tilefrac": extract_tilefrac,
    "mask_land": mask_land,
    "land_tile_mean": land_tile_mean,
    "calc_land_sbl": calc_land_sbl,
    "optical_depth": optical_depth,
    "calculate_monthly_minimum": calculate_monthly_minimum,
    "calculate_monthly_maximum": calculate_monthly_maximum,
    "calculate_monthly_mean": calculate_monthly_mean,
    "drop_axis": drop_axis,
    "drop_time_axis": drop_time_axis,
    "squeeze_axis": squeeze_axis,
    "weighted_tile_sum": weighted_tile_sum,
    "calc_cland_with_wood_products": calc_cland_with_wood_products,
    "calc_carbon_pool_kg_m2": calc_carbon_pool_kg_m2,
    "calc_mass_pool_kg_m2": calc_mass_pool_kg_m2,
    "calc_nitrogen_pool_kg_m2": calc_nitrogen_pool_kg_m2,
    "calc_nland_with_wood_products": calc_nland_with_wood_products,
    "calc_product_pool_kg_m2": calc_product_pool_kg_m2,
    "calc_mrsfl": calc_mrsfl,
    "calc_esm16_mrfso": calc_esm16_mrfso,
    "calc_esm16_mrsfl": calc_esm16_mrsfl,
    "calc_esm16_mrsll": calc_esm16_mrsll,
    "calc_mrsll": calc_mrsll,
    "calc_mrsol": calc_mrsol,
    "calc_rootd": calc_rootd,
    "calc_slthick": calc_slthick,
    "calc_tsl": calc_tsl,
    "calc_vegheight": calc_vegheight,
    "calc_hfds": calc_hfds,
    "calc_msftbarot": calc_msftbarot,
    "calc_hfgeou": calc_hfgeou,
    "calc_overturning_streamfunction": calc_overturning_streamfunction,
    "calc_rsdoabsorb": calc_rsdoabsorb,
    "calc_tossq": calc_tossq,
    "calc_zos": calc_zos,
    "calc_zossq": calc_zossq,
    "calc_zostoga": calc_zostoga,
    "calc_global_ave_ocean": calc_global_ave_ocean,
    "calc_opottempmint": calc_opottempmint,
    "calc_total_mass_transport": calc_total_mass_transport,
    "calc_umo_corrected": calc_umo_corrected,
    "calc_vmo_corrected": calc_vmo_corrected,
    "ocean_floor": ocean_floor,
    "calc_areacello": calc_areacello,
    "calc_basin": calc_basin,
    "calc_seaice_extent": calc_seaice_extent,
    "calc_hemi_seaice": calc_hemi_seaice,
    "calc_line_transport": calc_line_transport,
    "calc_monthly_ice_mass_transport": calc_monthly_ice_mass_transport,
    "calc_siarean": calc_siarean,
    "calc_siareas": calc_siareas,
    "calc_sivoln": calc_sivoln,
    "calc_sivols": calc_sivols,
    "calc_sisnconc": calc_sisnconc,
    "calc_sisnmassn": calc_sisnmassn,
    "calc_sisnmasss": calc_sisnmasss,
    "calc_sisnthick": calc_sisnthick,
    "calc_siextentn": calc_siextentn,
    "calc_siextents": calc_siextents,
    "load_ressource_data": load_ressource_data,
}


def optional_model_variables(expr):
    """Return the names a formula reads only through ``{"optional": name}``.

    ``evaluate_expression`` passes ``None`` for these when they are absent from
    the input, so they are not required inputs. A name that the formula also
    reads directly (as a bare string) stays required.
    """
    optional, required = set(), set()

    def walk(node):
        if isinstance(node, dict):
            if "literal" in node:
                return
            if "optional" in node:
                optional.add(node["optional"])
                return
            for arg in node.get("args", node.get("operands", [])):
                walk(arg)
            for value in node.get("kwargs", {}).values():
                walk(value)
        elif isinstance(node, list):
            for item in node:
                walk(item)
        elif isinstance(node, str):
            required.add(node)

    walk(expr)
    return optional - required


def evaluate_expression(expr, context):
    if isinstance(expr, dict):
        if "literal" in expr:
            return expr["literal"]
        if "optional" in expr:
            # Return the variable if present in context, else None
            return context.get(expr["optional"])
        op = expr["operation"]
        args = [
            evaluate_expression(arg, context)
            for arg in expr.get("args", expr.get("operands", []))
        ]
        kwargs = {
            k: evaluate_expression(v, context)
            for k, v in expr.get("kwargs", {}).items()
        }
        return custom_functions[op](*args, **kwargs)

    elif isinstance(expr, list):
        # Recursively evaluate items in the list
        return [evaluate_expression(item, context) for item in expr]

    elif isinstance(expr, str):
        # Lookup variable name in context
        try:
            return context[expr]
        except KeyError:
            # A bare string is a *variable lookup*, not a literal. Dimension
            # names, coordinate names and other constants must be wrapped as
            # {"literal": "..."} or they are searched for among the loaded
            # model variables and fail here.
            available = sorted(k for k, v in context.items() if not callable(v))
            raise KeyError(
                f"{expr!r} is not one of the model variables available to this "
                f"formula (available: {available}). If {expr!r} is meant as a "
                f"literal value such as a dimension name, write it as "
                f'{{"literal": "{expr}"}} in the mapping.'
            ) from None

    elif isinstance(expr, (int, float)):
        return expr

    else:
        raise ValueError(f"Unsupported expression: {expr}")
