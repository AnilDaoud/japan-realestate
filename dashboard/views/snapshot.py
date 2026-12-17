"""Area Snapshot tab: percentile comparison (p25/p50/p75/p90), visual dumbbell chart, segments, size bands."""

from typing import Any, Dict

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from dashboard.formatting import convert_scalar_price, format_price, get_unit_label
from dashboard.queries import get_area_snapshot_data
from snapshot_utils import (
    CONDO_PROPERTY_TYPE,
    MAX_SNAPSHOT_MUNICIPALITIES,
    SNAPSHOT_DISTRICT_LIMIT_DEFAULT,
    SNAPSHOT_DISTRICT_LIMIT_MAX,
    parse_municipality_codes,
)


def render_snapshot_tab(filters: Dict[str, Any], ctx: Dict[str, Any]) -> None:
    st.subheader("Area Snapshot")
    st.caption(
        "One-stop percentile comparison (p25/p50/p75/p90) for up to "
        f"{MAX_SNAPSHOT_MUNICIPALITIES} municipalities — overall, by property "
        "segment, and by condo size band, plus top districts by median unit "
        "price. Sidebar filters are applied before the snapshot. Same "
        "computation as the public API endpoint `GET /area-snapshot`."
    )

    if not ctx["has_municipality_data"]:
        st.info(
            "This prefecture has no ward/city data. Pick a prefecture with "
            "municipalities to use the Area Snapshot."
        )
        return

    municipality_options = ctx["municipality_options"]
    municipality_names = list(municipality_options.keys())
    pref_code = filters.get("prefecture_code")

    # Clear stale selection if user switched prefectures
    if st.session_state.get("_snapshot_pref") != pref_code:
        st.session_state["_snapshot_pref"] = pref_code
        st.session_state.pop("snapshot_municipalities", None)

    if "snapshot_municipalities" in st.session_state:
        current_selection = [
            m for m in (st.session_state["snapshot_municipalities"] or []) if m in municipality_options
        ]
    else:
        current_selection = list(ctx["selected_municipalities"] or [])
    snapshot_defaults = [m for m in municipality_names if m in current_selection][:MAX_SNAPSHOT_MUNICIPALITIES]

    snapshot_selection = st.multiselect(
        "Municipalities to compare",
        options=municipality_names,
        default=snapshot_defaults,
        max_selections=MAX_SNAPSHOT_MUNICIPALITIES,
        help=f"Pick 1-{MAX_SNAPSHOT_MUNICIPALITIES} wards/cities for a side-by-side snapshot.",
        key="snapshot_municipalities",
    )

    snapshot_district_limit = st.slider(
        "Top districts to show",
        min_value=1,
        max_value=SNAPSHOT_DISTRICT_LIMIT_MAX,
        value=SNAPSHOT_DISTRICT_LIMIT_DEFAULT,
        key="snapshot_district_limit",
    )

    if not snapshot_selection:
        st.info("👈 Select 1-3 municipalities above to build the snapshot.")
        return

    raw_codes = [municipality_options[m] for m in snapshot_selection]
    try:
        snapshot_codes = parse_municipality_codes(",".join(raw_codes))
    except ValueError as e:
        st.error(str(e))
        return

    snap_conditions = []
    snap_params = []
    if filters.get("districts"):
        snap_conditions.append("t.district_name = ANY(%s)")
        snap_params.append(filters["districts"])
    if filters.get("property_types"):
        snap_conditions.append("t.property_type_raw = ANY(%s)")
        snap_params.append(filters["property_types"])
    if filters.get("structures"):
        snap_conditions.append("t.structure = ANY(%s)")
        snap_params.append(filters["structures"])
    if filters.get("floor_plans"):
        snap_conditions.append("t.floor_plan = ANY(%s)")
        snap_params.append(filters["floor_plans"])
    if filters.get("year_range"):
        snap_conditions.append("t.transaction_year BETWEEN %s AND %s")
        snap_params.extend(filters["year_range"])
    if filters.get("building_year_range"):
        snap_conditions.append("t.building_year BETWEEN %s AND %s")
        snap_params.extend(filters["building_year_range"])
    if filters.get("price_range"):
        snap_conditions.append("t.trade_price BETWEEN %s AND %s")
        snap_params.extend([filters["price_range"][0] * 1_000_000, filters["price_range"][1] * 1_000_000])
    if filters.get("price_m2_range"):
        snap_conditions.append("t.unit_price BETWEEN %s AND %s")
        snap_params.extend([filters["price_m2_range"][0] * 10_000, filters["price_m2_range"][1] * 10_000])
    if filters.get("area_range"):
        snap_conditions.append("t.area_m2 BETWEEN %s AND %s")
        snap_params.extend(filters["area_range"])

    quality_filter = filters.get("quality_filter", "exclude_critical")
    if quality_filter == "exclude_critical":
        snap_conditions.append(
            "t.area_m2 NOT IN (9999, 8888) AND t.area_m2 > 0 AND t.trade_price >= 1000"
        )
    elif quality_filter == "only_suspicious":
        snap_conditions.append(
            "(t.area_m2 IN (9999, 8888) OR t.area_m2 <= 0 OR t.trade_price < 1000)"
        )

    with st.spinner("Loading area snapshot..."):
        snapshot = get_area_snapshot_data(
            snapshot_codes,
            snap_conditions,
            snap_params,
            snapshot_district_limit,
        )

    currency = ctx["currency"]
    use_tsubo = ctx["use_tsubo"]
    current_fx_rate = ctx["current_fx_rate"]
    unit_label = get_unit_label(currency, use_tsubo)
    low_sample_threshold = snapshot["parameters"]["low_sample_threshold"]

    def fmt_unit(val):
        return format_price(val, currency=currency, use_tsubo=use_tsubo, current_fx_rate=current_fx_rate, is_unit_price=True)

    def fmt_total(val):
        return format_price(val, currency=currency, use_tsubo=False, current_fx_rate=current_fx_rate, is_unit_price=False)

    # Metric cards + percentile tables per municipality
    snap_cols = st.columns(len(snapshot["municipalities"]))
    for col, entry in zip(snap_cols, snapshot["municipalities"]):
        name = entry.get("municipality_name") or entry["municipality_code"]
        with col:
            st.markdown(f"##### {name}")
            count = entry["transaction_count"] or 0
            if count == 0:
                st.info("No transactions match the current filters for this area.")
                continue
            if count < low_sample_threshold:
                st.warning(f"⚠️ Low sample: {count} transactions (< {low_sample_threshold}). Treat with caution.")

            st.metric("Median unit price", fmt_unit(entry["unit_price_p50"]))
            st.metric("Median total price", fmt_total(entry["total_price_p50"]))
            span = ""
            if entry.get("earliest_year") and entry.get("latest_year"):
                span = f"{int(entry['earliest_year'])}–{int(entry['latest_year'])}"
            st.caption(f"{count:,} transactions • {span} • avg area {entry.get('avg_area_m2') or 'N/A'} m²")

            pct_df = pd.DataFrame([
                {
                    "Metric": f"Total price ({currency})",
                    "p25": fmt_total(entry["total_price_p25"]),
                    "p50": fmt_total(entry["total_price_p50"]),
                    "p75": fmt_total(entry["total_price_p75"]),
                    "p90": fmt_total(entry["total_price_p90"]),
                },
                {
                    "Metric": f"Unit price ({unit_label})",
                    "p25": fmt_unit(entry["unit_price_p25"]),
                    "p50": fmt_unit(entry["unit_price_p50"]),
                    "p75": fmt_unit(entry["unit_price_p75"]),
                    "p90": fmt_unit(entry["unit_price_p90"]),
                },
            ])
            st.dataframe(pct_df, hide_index=True, width="stretch")

    # Visual Percentile Range / Dumbbell Chart
    populated = [e for e in snapshot["municipalities"] if (e["transaction_count"] or 0) > 0]
    if populated:
        st.subheader(f"Unit Price Percentile Spread ({unit_label})")
        fig_range = go.Figure()
        for entry in populated:
            m_name = entry.get("municipality_name") or entry["municipality_code"]
            p25 = convert_scalar_price(entry["unit_price_p25"], currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo)
            p50 = convert_scalar_price(entry["unit_price_p50"], currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo)
            p75 = convert_scalar_price(entry["unit_price_p75"], currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo)
            p90 = convert_scalar_price(entry["unit_price_p90"], currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo)
            fig_range.add_trace(
                go.Scatter(
                    x=[p25, p90],
                    y=[m_name, m_name],
                    mode="lines",
                    line=dict(color="#CBD5E1", width=6),
                    showlegend=False,
                    hoverinfo="skip",
                )
            )
            fig_range.add_trace(
                go.Scatter(
                    x=[p25, p50, p75, p90],
                    y=[m_name] * 4,
                    mode="markers+text",
                    text=["p25", "p50", "p75", "p90"],
                    textposition="top center",
                    marker=dict(
                        size=[10, 14, 10, 10],
                        color=["#64748B", "#2E86AB", "#475569", "#A23B72"],
                    ),
                    name=m_name,
                    hovertemplate=f"{m_name} %{{text}}: %{{x:,.0f}} {unit_label}<extra></extra>",
                )
            )
        fig_range.update_layout(
            xaxis_title=f"Unit Price ({unit_label})",
            xaxis_tickformat=",",
            height=max(240, 110 * len(populated)),
            showlegend=False,
            margin=dict(l=10, r=20, t=20, b=30),
        )
        st.plotly_chart(fig_range, width="stretch")

    # Converted Snapshot Summary Table & CSV Export
    summary_rows = []
    for entry in snapshot["municipalities"]:
        summary_rows.append({
            "Municipality": entry.get("municipality_name") or entry["municipality_code"],
            "Code": entry["municipality_code"],
            "Transactions": entry["transaction_count"],
            f"Total p25 ({currency})": convert_scalar_price(entry["total_price_p25"], currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False),
            f"Total p50 ({currency})": convert_scalar_price(entry["total_price_p50"], currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False),
            f"Total p75 ({currency})": convert_scalar_price(entry["total_price_p75"], currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False),
            f"Total p90 ({currency})": convert_scalar_price(entry["total_price_p90"], currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False),
            f"Unit p25 ({unit_label})": convert_scalar_price(entry["unit_price_p25"], currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo),
            f"Unit p50 ({unit_label})": convert_scalar_price(entry["unit_price_p50"], currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo),
            f"Unit p75 ({unit_label})": convert_scalar_price(entry["unit_price_p75"], currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo),
            f"Unit p90 ({unit_label})": convert_scalar_price(entry["unit_price_p90"], currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo),
            "Avg area (m2)": entry["avg_area_m2"],
            "Low sample": (entry["transaction_count"] or 0) < low_sample_threshold,
        })

    summary_df = pd.DataFrame(summary_rows)
    st.subheader("Snapshot Summary")
    st.dataframe(
        summary_df.style.format(
            {
                "Transactions": "{:,.0f}",
                **{c: "{:,.0f}" for c in summary_df.columns if c.startswith(("Total", "Unit"))},
                "Avg area (m2)": "{:.1f}",
            },
            na_rep="N/A",
        ),
        width="stretch",
    )

    st.download_button(
        label="📥 Download CSV",
        data=summary_df.to_csv(index=False),
        file_name=f"area_snapshot_{'+'.join(snapshot_codes)}_{currency}.csv",
        mime="text/csv",
    )

    # Per-municipality breakdowns
    st.subheader("Segments by Municipality")
    st.caption("Rows are property-type segments (as recorded by MLIT) within each compared area.")
    for entry in snapshot["municipalities"]:
        name = entry.get("municipality_name") or entry["municipality_code"]
        segs = entry.get("segments") or []
        if not segs:
            continue
        seg_df = pd.DataFrame(segs)
        seg_display = pd.DataFrame({
            "Municipality": name,
            "Segment": seg_df["segment"],
            "Transactions": seg_df["transaction_count"],
            "Median total": seg_df["total_price_p50"].map(fmt_total),
            f"Median unit ({unit_label})": seg_df["unit_price_p50"].map(fmt_unit),
            "Low sample": seg_df["transaction_count"].map(lambda c: (c or 0) < low_sample_threshold),
        })
        with st.expander(f"📦 {name} — segments ({len(segs)})"):
            st.dataframe(seg_display, width="stretch", hide_index=True)

    st.subheader(f"Condo Size Bands ({CONDO_PROPERTY_TYPE})")
    bands_any = False
    for entry in snapshot["municipalities"]:
        name = entry.get("municipality_name") or entry["municipality_code"]
        bands = entry.get("size_bands") or []
        if not bands:
            continue
        bands_any = True
        band_df = pd.DataFrame(bands)
        band_display = pd.DataFrame({
            "Size band": band_df["size_band"],
            "Transactions": band_df["transaction_count"],
            "Median total": band_df["total_price_p50"].map(fmt_total),
            f"Median unit ({unit_label})": band_df["unit_price_p50"].map(fmt_unit),
            "Low sample": band_df["transaction_count"].map(lambda c: (c or 0) < low_sample_threshold),
        })
        with st.expander(f"📐 {name} — size bands ({len(bands)})", expanded=len(snapshot["municipalities"]) == 1):
            st.dataframe(band_display, width="stretch", hide_index=True)
    if not bands_any:
        st.info("No condominium size-band data for the current selection and filters.")

    st.subheader(f"Top Districts by Median Unit Price ({unit_label})")
    districts_rows = snapshot.get("top_districts") or []
    if districts_rows:
        dist_df = pd.DataFrame(districts_rows)
        dist_display = pd.DataFrame({
            "Municipality": dist_df["municipality_name"],
            "District": dist_df["district_name"],
            "Transactions": dist_df["transaction_count"],
            f"Median unit ({unit_label})": dist_df["unit_price_p50"].map(fmt_unit),
            "Low sample": dist_df["transaction_count"].map(lambda c: (c or 0) < low_sample_threshold),
        })
        st.dataframe(dist_display, width="stretch", hide_index=True)
    else:
        st.info("No district-level data for the current selection and filters.")
