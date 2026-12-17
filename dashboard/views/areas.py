"""Area Comparison tab: Wards/Cities, YoY growth, Tokyo ward choropleth, and All-Japan prefecture map."""

from typing import Any, Dict

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.formatting import convert_series_fx, get_unit_label
from dashboard.maps import render_prefecture_choropleth, render_tokyo_ward_choropleth
from dashboard.queries import get_area_comparison_data, get_prefecture_comparison_data


@st.fragment
def render_areas_tab(filters: Dict[str, Any], ctx: Dict[str, Any]) -> None:
    pref_name = ctx["prefecture_name"]
    pref_code = filters.get("prefecture_code")
    currency = ctx["currency"]
    use_tsubo = ctx["use_tsubo"]
    current_fx_rate = ctx["current_fx_rate"]
    year_range = filters.get("year_range", (2005, 2026))
    unit_label = get_unit_label(currency, use_tsubo)

    header_slot = st.empty()

    scope_options = [f"Within {pref_name}", "Tokyo 23 Wards", "All Japan (47 Prefectures)"]
    if st.session_state.get("area_scope_mode") not in scope_options:
        st.session_state["area_scope_mode"] = scope_options[0]

    ctrl1, ctrl2, ctrl3 = st.columns([2.0, 1.3, 1.1])
    with ctrl1:
        scope_mode = st.radio(
            "Geographic Scope",
            options=scope_options,
            horizontal=True,
            key="area_scope_mode",
        )
    area_mode_options = ["Trailing 4 Quarters", f"Full Period ({year_range[0]}-{year_range[1]})"]
    if st.session_state.get("area_mode") not in area_mode_options:
        st.session_state["area_mode"] = area_mode_options[0]

    with ctrl2:
        area_mode = st.radio(
            "Price Data",
            options=area_mode_options,
            horizontal=True,
            key="area_mode",
        )
    with ctrl3:
        metric_mode = st.radio(
            "Color / Rank By",
            options=["Median Price", "YoY % Change"],
            horizontal=True,
            key="area_metric_mode",
        )

    use_latest_only = area_mode == "Trailing 4 Quarters"
    is_national = scope_mode == "All Japan (47 Prefectures)"
    is_tokyo_23 = scope_mode == "Tokyo 23 Wards"

    if is_national:
        header_slot.subheader("Area Comparison: All Japan (47 Prefectures)")
        with st.spinner("Loading all-Japan prefecture comparison..."):
            area_data = get_prefecture_comparison_data(filters, latest_only=use_latest_only)
        ttm_window = area_data.attrs.get("ttm_window", f"{year_range[1]}")
        ttm_prev_window = area_data.attrs.get("ttm_prev_window", f"{year_range[1] - 1}")
        area_label = "Prefecture"
    elif is_tokyo_23:
        header_slot.subheader("Area Comparison: Tokyo 23 Special Wards")
        with st.spinner("Loading Tokyo 23 special wards..."):
            area_data = get_area_comparison_data(
                {**filters, "prefecture_code": "13"}, latest_only=use_latest_only
            )
        ttm_window = area_data.attrs.get("ttm_window", f"{year_range[1]}")
        ttm_prev_window = area_data.attrs.get("ttm_prev_window", f"{year_range[1] - 1}")
        if not area_data.empty:
            muni_codes = area_data["municipality_code"].astype(str).str.strip()
            area_data = area_data[(muni_codes >= "13101") & (muni_codes <= "13123")]
        area_label = "Special Ward"
    else:
        header_slot.subheader(f"Area Comparison: {pref_name}")
        with st.spinner("Loading area comparison data..."):
            area_data = get_area_comparison_data(filters, latest_only=use_latest_only)
        ttm_window = area_data.attrs.get("ttm_window", f"{year_range[1]}")
        ttm_prev_window = area_data.attrs.get("ttm_prev_window", f"{year_range[1] - 1}")
        area_label = "Ward / City"

    if area_data.empty:
        st.warning("No data available for selected filters")
        return

    period_display = f"Trailing 4Q ({ttm_window})" if use_latest_only else f"{year_range[0]}-{year_range[1]}"

    area_data = area_data.copy()
    area_data["display_median"] = convert_series_fx(
        area_data,
        "median_price_m2",
        currency=currency,
        current_fx_rate=current_fx_rate,
        use_tsubo=use_tsubo,
        is_unit_price=True,
        year_col=None,
    )
    area_data["display_avg"] = convert_series_fx(
        area_data,
        "avg_price_m2",
        currency=currency,
        current_fx_rate=current_fx_rate,
        use_tsubo=use_tsubo,
        is_unit_price=True,
        year_col=None,
    )

    use_yoy = metric_mode == "YoY % Change"
    value_col = "yoy_pct" if use_yoy else "display_median"
    color_label = f"YoY % ({ttm_window} vs {ttm_prev_window})" if use_yoy else unit_label
    color_scale = "RdBu_r" if use_yoy else "RdYlGn_r"
    midpoint = 0.0 if use_yoy else None

    # Interactive Choropleth Map (All Japan, or Tokyo wards/cities)
    if is_national:
        map_df = area_data.dropna(subset=[value_col])
        fig_map = render_prefecture_choropleth(
            map_df,
            value_col=value_col,
            color_label=color_label,
            title=f"Japan Prefectures — {color_label}",
            color_scale=color_scale,
            midpoint=midpoint,
        )
        if fig_map is not None:
            st.plotly_chart(fig_map, width="stretch")
    elif is_tokyo_23 or pref_code == "13":
        map_df = area_data.dropna(subset=[value_col])
        map_title = (
            f"Tokyo 23 Special Wards — {color_label}"
            if is_tokyo_23
            else f"Tokyo Wards & Cities — {color_label}"
        )
        fig_map = render_tokyo_ward_choropleth(
            map_df,
            value_col=value_col,
            color_label=color_label,
            title=map_title,
            color_scale=color_scale,
            midpoint=midpoint,
        )
        if fig_map is not None:
            st.plotly_chart(fig_map, width="stretch")

    # Bar chart
    ranked = area_data.dropna(subset=[value_col]).sort_values(value_col, ascending=False)
    if len(ranked) <= 60:
        bar_df = ranked
        title_suffix = ""
    elif use_yoy:
        bar_df = pd.concat([ranked.head(20), ranked.tail(20)])
        title_suffix = f" (Top 20 & Bottom 20 of {len(ranked)})"
    else:
        bar_df = ranked.head(40)
        title_suffix = f" (Top 40 of {len(ranked)})"

    if bar_df.empty:
        st.info(f"No {metric_mode} data available for the selected period.")
    else:
        fig = px.bar(
            bar_df,
            x="name",
            y=value_col,
            color=value_col,
            color_continuous_scale=color_scale,
            color_continuous_midpoint=midpoint,
            title=f"{metric_mode} by {area_label} ({color_label}) — {period_display}{title_suffix}",
            labels={value_col: color_label, "name": area_label},
            text="transactions",
        )
        if use_yoy:
            fig.update_layout(
                xaxis_tickangle=-45,
                yaxis_tickformat="+.1f",
                yaxis_ticksuffix="%",
                height=480,
                showlegend=False,
            )
            fig.add_hline(y=0, line_dash="dash", line_color="gray", opacity=0.6)
        else:
            fig.update_layout(xaxis_tickangle=-45, yaxis_tickformat=",", height=480, showlegend=False)
        fig.update_traces(texttemplate="%{text:,}", textposition="outside")
        st.plotly_chart(fig, width="stretch")

    # Treemap
    st.subheader("Price Treemap")
    tree_df = area_data.dropna(subset=[value_col])
    if not tree_df.empty:
        fig2 = px.treemap(
            tree_df,
            path=["name"],
            values="transactions",
            color=value_col,
            color_continuous_scale=color_scale,
            color_continuous_midpoint=midpoint,
            title=f"Transactions by {area_label} (color = {color_label})",
        )
        fig2.update_layout(height=480)
        st.plotly_chart(fig2, width="stretch")

    # Table & CSV Download
    st.subheader(f"Data by {area_label}")
    table_df = area_data.sort_values(value_col, ascending=False, na_position="last")
    export_df = table_df[["name", "transactions", "display_median", "display_avg", "yoy_pct"]].copy()
    export_df.columns = [
        area_label,
        "Transactions",
        f"Median ({unit_label})",
        f"Average ({unit_label})",
        f"YoY % ({ttm_window} vs prior 4Q)",
    ]
    yoy_col_name = export_df.columns[-1]

    st.dataframe(
        export_df.style.format(
            {
                "Transactions": "{:,.0f}",
                f"Median ({unit_label})": "{:,.0f}",
                f"Average ({unit_label})": "{:,.0f}",
                yoy_col_name: "{:+.1f}%",
            },
            na_rep="N/A",
        ),
        width="stretch",
        height=400,
    )

    period_tag = ttm_window.replace(" ", "").replace("–", "_") if use_latest_only else f"{year_range[0]}-{year_range[1]}"
    scope_tag = "all_japan" if is_national else ("tokyo_23_wards" if is_tokyo_23 else pref_name)
    st.download_button(
        label="📥 Download CSV",
        data=export_df.to_csv(index=False),
        file_name=f"area_prices_{scope_tag}_{currency}_{period_tag}.csv",
        mime="text/csv",
    )
