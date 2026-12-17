"""Sidebar filter controls, URL state restoration, and display options."""

from typing import Any, Dict, List, Optional, Tuple

import streamlit as st

from dashboard.config import CURRENCY_OPTIONS, TOOLTIPS
from dashboard.db import (
    get_building_year_range,
    get_current_fx_rate,
    get_districts,
    get_districts_by_prefecture,
    get_floor_plans,
    get_historical_fx_rates,
    get_municipalities,
    get_prefectures,
    get_property_types,
    get_structures,
    get_year_range,
    search_districts,
)
from dashboard.url_state import parse_url_filters

_SIDEBAR_KEYS = (
    "sb_prefecture",
    "sb_municipalities",
    "sb_districts",
    "sb_district_search",
    "sb_district_search_pick",
    "sb_property_types",
    "sb_structures",
    "sb_floor_plans",
    "sb_area_range",
    "sb_price_range",
    "sb_price_m2_range",
    "sb_year_range",
    "sb_building_year_range",
    "sb_price_unit",
    "sb_currency",
    "sb_quality_mode",
)


def _clamp_range(bounds: Tuple[int, int], lo: int, hi: int) -> Tuple[int, int]:
    c_lo = max(lo, min(hi, int(bounds[0])))
    c_hi = max(lo, min(hi, int(bounds[1])))
    return (min(c_lo, c_hi), max(c_lo, c_hi))


def _reset_sidebar_filters() -> None:
    for key in _SIDEBAR_KEYS:
        st.session_state.pop(key, None)
    tab = st.query_params.get("tab")
    st.query_params.clear()
    if tab:
        st.query_params["tab"] = tab


def render_sidebar() -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Render sidebar filters + display options and return (filters, display_ctx)."""
    url_defaults = parse_url_filters(st.query_params)
    apply_url = "_url_applied" not in st.session_state
    if apply_url:
        st.session_state["_url_applied"] = True

    with st.sidebar:
        st.info(
            "**🔌 Public API Available!**\n\n"
            "Access our data via REST API or MCP tools.\n\n"
            "[📖 API Documentation](https://anil.diwi.org/japan-realestate/api-docs.html) • "
            "[🔗 Swagger Docs](https://anil.diwi.org/japan-realestate/api/docs)"
        )
        st.divider()

    header_col1, header_col2 = st.sidebar.columns([2, 1])
    with header_col1:
        st.markdown("### 📍 Filters")
    with header_col2:
        if st.button("🔄 Reset", help="Reset all filters to defaults", width="stretch"):
            _reset_sidebar_filters()
            st.rerun()

    # ------------------------------------------------------------------
    # Location Filters
    # ------------------------------------------------------------------
    prefectures = get_prefectures()
    prefecture_options = dict(zip(prefectures["name_en"], prefectures["code"]))
    pref_names = list(prefecture_options.keys())
    code_to_pref_name = {v: k for k, v in prefecture_options.items()}

    default_pref_name = "Tokyo" if "Tokyo" in prefecture_options else (pref_names[0] if pref_names else "")
    if apply_url and url_defaults.get("pref") in code_to_pref_name:
        default_pref_name = code_to_pref_name[url_defaults["pref"]]
    if "sb_prefecture" not in st.session_state or st.session_state["sb_prefecture"] not in prefecture_options:
        st.session_state["sb_prefecture"] = default_pref_name

    selected_prefecture_name = st.sidebar.selectbox(
        "Prefecture",
        options=pref_names,
        key="sb_prefecture",
    )
    selected_prefecture = prefecture_options[selected_prefecture_name]

    municipalities = get_municipalities(selected_prefecture)
    if not municipalities.empty and "name" in municipalities.columns:
        municipality_options = dict(zip(municipalities["name"], municipalities["code"]))
    else:
        municipality_options = {}
    code_to_muni_name = {v: k for k, v in municipality_options.items()}
    has_municipality_data = len(municipality_options) > 0

    selected_municipalities: List[str] = []
    selected_municipality_codes: Optional[List[str]] = None
    selected_districts: Optional[List[str]] = None

    if has_municipality_data:
        if apply_url and url_defaults.get("muni"):
            default_munis = [code_to_muni_name[c] for c in url_defaults["muni"] if c in code_to_muni_name]
        elif selected_prefecture_name == "Tokyo" and "Minato Ward" in municipality_options:
            default_munis = ["Minato Ward"]
        else:
            default_munis = []

        if "sb_municipalities" not in st.session_state:
            st.session_state["sb_municipalities"] = default_munis
        else:
            # Keep only municipalities valid for the active prefecture
            st.session_state["sb_municipalities"] = [
                m for m in st.session_state["sb_municipalities"] if m in municipality_options
            ]

        selected_municipalities = st.sidebar.multiselect(
            "Ward / City",
            options=list(municipality_options.keys()),
            key="sb_municipalities",
        )
        selected_municipality_codes = (
            [municipality_options[m] for m in selected_municipalities]
            if selected_municipalities
            else None
        )

        if selected_municipality_codes:
            districts_df = get_districts(selected_municipality_codes)
            if not districts_df.empty:
                dist_opts = districts_df["district_name"].tolist()
                if apply_url and url_defaults.get("dist"):
                    st.session_state["sb_districts"] = [d for d in url_defaults["dist"] if d in dist_opts]
                elif "sb_districts" in st.session_state:
                    st.session_state["sb_districts"] = [
                        d for d in st.session_state["sb_districts"] if d in dist_opts
                    ]
                picked = st.sidebar.multiselect(
                    "District / Chome",
                    options=dist_opts,
                    help=TOOLTIPS["chome"],
                    key="sb_districts",
                )
                selected_districts = picked or None
    else:
        st.sidebar.caption("ℹ️ No ward/city data - use search to find districts")
        district_search = st.sidebar.text_input(
            "🔍 Search District",
            placeholder="e.g. Niseko, Kutchan, Sapporo",
            help="Type at least 2 characters to search",
            key="sb_district_search",
        )
        if district_search and len(district_search) >= 2:
            search_results = search_districts(selected_prefecture, district_search)
            if not search_results.empty:
                district_options = [
                    f"{row['district_name']} ({row['tx_count']:,})"
                    for _, row in search_results.iterrows()
                ]
                district_map = {
                    f"{row['district_name']} ({row['tx_count']:,})": row["district_name"]
                    for _, row in search_results.iterrows()
                }
                if "sb_district_search_pick" in st.session_state:
                    st.session_state["sb_district_search_pick"] = [
                        d for d in st.session_state["sb_district_search_pick"] if d in district_map
                    ]
                picked_labels = st.sidebar.multiselect(
                    "Matching Districts",
                    options=district_options,
                    key="sb_district_search_pick",
                )
                selected_districts = [district_map[lbl] for lbl in picked_labels] if picked_labels else None
            else:
                st.sidebar.caption("No districts found matching your search")
        else:
            districts_df = get_districts_by_prefecture(selected_prefecture)
            if not districts_df.empty:
                dist_opts = districts_df["district_name"].tolist()
                if apply_url and url_defaults.get("dist"):
                    st.session_state["sb_districts"] = [d for d in url_defaults["dist"] if d in dist_opts]
                elif "sb_districts" in st.session_state:
                    st.session_state["sb_districts"] = [
                        d for d in st.session_state["sb_districts"] if d in dist_opts
                    ]
                picked = st.sidebar.multiselect(
                    "District / Area (top 500)",
                    options=dist_opts,
                    key="sb_districts",
                )
                selected_districts = picked or None

    # ------------------------------------------------------------------
    # Primary Property & Year Filters
    # ------------------------------------------------------------------
    property_types_df = get_property_types()
    property_type_list = property_types_df["property_type_raw"].tolist()
    default_prop = (
        ["Pre-owned Condominiums, etc."]
        if "Pre-owned Condominiums, etc." in property_type_list
        else []
    )
    if apply_url and url_defaults.get("prop"):
        default_prop = [p for p in url_defaults["prop"] if p in property_type_list]
    if "sb_property_types" not in st.session_state:
        st.session_state["sb_property_types"] = default_prop
    else:
        st.session_state["sb_property_types"] = [
            p for p in st.session_state["sb_property_types"] if p in property_type_list
        ]

    selected_property_types = st.sidebar.multiselect(
        "Property Type",
        options=property_type_list,
        key="sb_property_types",
    )
    selected_property_types = selected_property_types or None

    min_year, max_year = get_year_range()
    if min_year is None or max_year is None:
        min_year, max_year = 2005, 2026
    default_yr = (min_year, max_year)
    if apply_url and url_defaults.get("yr"):
        default_yr = _clamp_range(url_defaults["yr"], min_year, max_year)

    if min_year == max_year:
        st.sidebar.caption(f"Transaction Year: **{min_year}**")
        year_range = (min_year, max_year)
    else:
        if "sb_year_range" not in st.session_state:
            st.session_state["sb_year_range"] = default_yr
        else:
            st.session_state["sb_year_range"] = _clamp_range(st.session_state["sb_year_range"], min_year, max_year)

        year_range = st.sidebar.slider(
            "Transaction Year",
            min_value=min_year,
            max_value=max_year,
            key="sb_year_range",
        )

    # ------------------------------------------------------------------
    # Display Options (Currency & Unit)
    # ------------------------------------------------------------------
    st.sidebar.header("🔄 Display Options")

    if "sb_price_unit" not in st.session_state:
        st.session_state["sb_price_unit"] = "per tsubo" if url_defaults.get("tsubo") else "per m2"
    price_unit = st.sidebar.radio(
        "Price Unit",
        options=["per m2", "per tsubo"],
        horizontal=True,
        help=TOOLTIPS["tsubo"],
        key="sb_price_unit",
    )
    use_tsubo = price_unit == "per tsubo"

    if "sb_currency" not in st.session_state:
        st.session_state["sb_currency"] = url_defaults.get("cur", "JPY")
    currency = st.sidebar.radio(
        "Currency",
        options=CURRENCY_OPTIONS,
        horizontal=True,
        key="sb_currency",
    )
    use_fx = currency != "JPY"

    fx_rates = {}
    current_fx_rate = None
    if use_fx:
        fx_rates = get_historical_fx_rates(min_year, max_year, currency)
        current_fx_rate = get_current_fx_rate(currency)
        if current_fx_rate:
            st.sidebar.caption(f"Latest rate: ¥1 = {currency} {current_fx_rate:.6f}")

    # ------------------------------------------------------------------
    # Advanced Filters (Collapsible Expander)
    # ------------------------------------------------------------------
    structures_list = get_structures()["structure"].tolist()
    floor_plans_list = get_floor_plans()["floor_plan"].tolist()
    min_build_year, max_build_year = get_building_year_range()

    if apply_url:
        if url_defaults.get("struct"):
            st.session_state["sb_structures"] = [s for s in url_defaults["struct"] if s in structures_list]
        if url_defaults.get("fp"):
            st.session_state["sb_floor_plans"] = [f for f in url_defaults["fp"] if f in floor_plans_list]
        if url_defaults.get("area"):
            st.session_state["sb_area_range"] = _clamp_range(url_defaults["area"], 0, 500)
        if url_defaults.get("price"):
            st.session_state["sb_price_range"] = _clamp_range(url_defaults["price"], 0, 500)
        if url_defaults.get("pm2"):
            st.session_state["sb_price_m2_range"] = _clamp_range(url_defaults["pm2"], 0, 500)
        if (
            url_defaults.get("byr")
            and min_build_year is not None
            and max_build_year is not None
            and min_build_year < max_build_year
        ):
            st.session_state["sb_building_year_range"] = _clamp_range(
                url_defaults["byr"], min_build_year, max_build_year
            )
        if url_defaults.get("qual"):
            st.session_state["sb_quality_mode"] = url_defaults["qual"]

    # Count active advanced filters before rendering expander label
    adv_active = 0
    if st.session_state.get("sb_structures"):
        adv_active += 1
    if st.session_state.get("sb_floor_plans"):
        adv_active += 1
    if st.session_state.get("sb_area_range", (0, 500)) != (0, 500):
        adv_active += 1
    if st.session_state.get("sb_price_range", (0, 500)) != (0, 500):
        adv_active += 1
    if st.session_state.get("sb_price_m2_range", (0, 500)) != (0, 500):
        adv_active += 1
    if (
        min_build_year is not None
        and max_build_year is not None
        and st.session_state.get("sb_building_year_range", (min_build_year, max_build_year))
        != (min_build_year, max_build_year)
    ):
        adv_active += 1
    if st.session_state.get("sb_quality_mode", "Exclude Suspicious") != "Exclude Suspicious":
        adv_active += 1

    exp_label = f"⚙️ More Filters ({adv_active} active)" if adv_active else "⚙️ More Filters"
    with st.sidebar.expander(exp_label, expanded=adv_active > 0):
        selected_structures = st.multiselect(
            "Structure (RC, Wood, etc.)",
            options=structures_list,
            help=TOOLTIPS["rc"],
            key="sb_structures",
        ) or None

        selected_floor_plans = st.multiselect(
            "Layout (1LDK, 2DK, etc.)",
            options=floor_plans_list,
            help=TOOLTIPS["ldk"],
            key="sb_floor_plans",
        ) or None

        if "sb_area_range" not in st.session_state:
            st.session_state["sb_area_range"] = (0, 500)
        raw_area = st.slider(
            "Area (m2)",
            min_value=0,
            max_value=500,
            step=10,
            key="sb_area_range",
        )
        area_range = raw_area if raw_area != (0, 500) else None

        if "sb_price_range" not in st.session_state:
            st.session_state["sb_price_range"] = (0, 500)
        raw_price = st.slider(
            "Total Price (¥ millions)",
            min_value=0,
            max_value=500,
            step=5,
            key="sb_price_range",
        )
        price_range = raw_price if raw_price != (0, 500) else None

        if "sb_price_m2_range" not in st.session_state:
            st.session_state["sb_price_m2_range"] = (0, 500)
        raw_pm2 = st.slider(
            "Price per m2 (¥ 万)",
            min_value=0,
            max_value=500,
            step=10,
            help=TOOLTIPS["unit_price"],
            key="sb_price_m2_range",
        )
        price_m2_range = raw_pm2 if raw_pm2 != (0, 500) else None

        if min_build_year is None or max_build_year is None:
            building_year_range = None
            st.info("No valid building-year data available for filtering.")
        elif min_build_year == max_build_year:
            building_year_range = None
            st.caption(f"Year Built: **{min_build_year}**")
        else:
            if "sb_building_year_range" not in st.session_state:
                st.session_state["sb_building_year_range"] = (min_build_year, max_build_year)
            else:
                st.session_state["sb_building_year_range"] = _clamp_range(
                    st.session_state["sb_building_year_range"], min_build_year, max_build_year
                )
            raw_byr = st.slider(
                "Year Built",
                min_value=min_build_year,
                max_value=max_build_year,
                help=TOOLTIPS["building_age"],
                key="sb_building_year_range",
            )
            building_year_range = raw_byr if raw_byr != (min_build_year, max_build_year) else None

        if "sb_quality_mode" not in st.session_state:
            st.session_state["sb_quality_mode"] = "Exclude Suspicious"
        quality_mode = st.selectbox(
            "Data Quality Mode",
            options=["Exclude Suspicious", "Include All", "View Suspicious Only"],
            help=(
                "Exclude Suspicious: Remove records with area=9999/8888, area<=0, or trade price < ¥1,000\n"
                "Include All: Show all records\n"
                "View Suspicious Only: Focus on flagged records"
            ),
            key="sb_quality_mode",
        )
        quality_filter = {
            "Exclude Suspicious": "exclude_critical",
            "Include All": "all",
            "View Suspicious Only": "only_suspicious",
        }[quality_mode]

    filters: Dict[str, Any] = {
        "prefecture_code": selected_prefecture,
        "municipality_codes": selected_municipality_codes,
        "no_municipality_data": not has_municipality_data,
        "districts": selected_districts,
        "property_types": selected_property_types,
        "structures": selected_structures,
        "floor_plans": selected_floor_plans,
        "year_range": year_range,
        "building_year_range": building_year_range,
        "price_range": price_range,
        "price_m2_range": price_m2_range,
        "area_range": area_range,
        "quality_filter": quality_filter,
    }

    display_ctx: Dict[str, Any] = {
        "currency": currency,
        "use_tsubo": use_tsubo,
        "use_fx": use_fx,
        "fx_rates": fx_rates,
        "current_fx_rate": current_fx_rate,
        "prefecture_name": selected_prefecture_name,
        "municipality_options": municipality_options,
        "has_municipality_data": has_municipality_data,
        "selected_municipalities": selected_municipalities,
        "property_type_list": property_type_list,
        "min_year": min_year,
        "max_year": max_year,
        "url_cohort": url_defaults.get("cohort", "Building Age"),
    }

    return filters, display_ctx
