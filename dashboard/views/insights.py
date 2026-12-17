"""Insights tab: 15 curated macro & micro real estate research charts."""

from typing import Any, Dict

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from dashboard.config import GITHUB_REPO_URL, INSIGHT_CHOICES
from dashboard.db import get_db_stats
from dashboard.formatting import convert_series_fx, get_currency_symbol, get_unit_label
from dashboard.queries import (
    get_auction_discount_data,
    get_big_ticket_data,
    get_city_comparison_data,
    get_condo_depreciation_data,
    get_fx_returns_data,
    get_land_shape_data,
    get_property_type_trends,
    get_renovation_premium_data,
    get_road_width_data,
    get_rural_surge_data,
    get_seasonal_index_data,
    get_structure_type_data,
    get_tokyo_premium_data,
    get_tokyo_ward_rankings_data,
    get_volume_price_data,
    get_zoning_density_data,
)


def _insights_location_filter(filters: Dict[str, Any], key: str):
    use_location = st.checkbox(
        "Limit to sidebar location",
        value=False,
        key=f"insight_loc_{key}",
        help="When checked, filters to the prefecture/city selected in the sidebar. Default shows national data.",
    )
    pref = filters.get("prefecture_code") if use_location else None
    munis = (filters.get("municipality_codes") or None) if use_location else None
    scope = "📍 Filtered to sidebar location" if use_location else "🌐 National data"
    return pref, munis, scope


def render_insights_tab(filters: Dict[str, Any], ctx: Dict[str, Any]) -> None:
    currency = ctx["currency"]
    use_tsubo = ctx["use_tsubo"]
    fx_rates = ctx["fx_rates"]
    current_fx_rate = ctx["current_fx_rate"]
    unit_label = get_unit_label(currency, use_tsubo)
    sym = get_currency_symbol(currency)
    max_year = ctx["max_year"]
    year_range = filters.get("year_range", (2005, max_year))

    db_stats = get_db_stats()
    latest_q_note = (
        f"latest data: {db_stats['latest_year']} Q{db_stats['latest_quarter']}"
        if db_stats
        else f"latest year: {max_year}"
    )

    def _conv(df: pd.DataFrame, col: str = "median_price", year_col: str | None = "transaction_year") -> pd.Series:
        return convert_series_fx(
            df,
            col,
            currency=currency,
            fx_rates=fx_rates,
            current_fx_rate=current_fx_rate,
            use_tsubo=use_tsubo,
            is_unit_price=True,
            year_col=year_col,
            quarter_col=None,
        )

    selected_label = st.selectbox("Select analysis:", list(INSIGHT_CHOICES.keys()), key="insight_select")
    selected_key = INSIGHT_CHOICES[selected_label]
    st.divider()

    quality_filter = filters.get("quality_filter", "exclude_critical")

    if selected_key == "renovation":
        st.subheader("Renovation Premium Crossover")
        _pref, _munis, scope_caption = _insights_location_filter(filters, "renovation")
        st.caption(f"{scope_caption} — pre-owned condominiums only | prices in {unit_label}")
        with st.spinner("Loading renovation premium data..."):
            df = get_renovation_premium_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
        if not df.empty:
            df = df.copy()
            df["display_price"] = _conv(df, year_col=None)
            fig = px.line(
                df,
                x="age_bucket",
                y="display_price",
                color="renovation",
                markers=True,
                height=500,
                labels=dict(
                    age_bucket="Building Age (years)",
                    display_price=f"Median Unit Price ({unit_label})",
                    renovation="Renovation Status",
                ),
                title="Renovation Premium: Does Renovating a Condo Pay Off?",
            )
            fig.update_layout(yaxis_tickformat=",")
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available.")
        st.markdown(
            "**What this shows:** Un-renovated units command a premium in newer buildings, while "
            "for older buildings (>~17 years) renovated units fetch substantially more."
        )

    elif selected_key == "volume_price":
        st.subheader("Condo Market: Volume & Price History")
        _pref, _munis, scope_caption = _insights_location_filter(filters, "volume_price")
        st.caption(f"{scope_caption} — pre-owned condominiums | {latest_q_note}")
        with st.spinner("Loading volume & price data..."):
            df = get_volume_price_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
        if not df.empty:
            df = df.copy()
            df["display_price"] = _conv(df, year_col="transaction_year")
            fig = go.Figure()
            fig.add_trace(
                go.Bar(
                    x=df["transaction_year"],
                    y=df["condo_count"],
                    name="Transaction Count",
                    yaxis="y2",
                    marker_color="rgba(173,216,230,0.6)",
                    hovertemplate="%{x}: %{y:,} transactions<extra></extra>",
                )
            )
            fig.add_trace(
                go.Scatter(
                    x=df["transaction_year"],
                    y=df["display_price"],
                    name=f"Median ({unit_label})",
                    yaxis="y1",
                    mode="lines+markers",
                    line=dict(color="#E63946", width=3),
                    marker=dict(size=7),
                    hovertemplate=f"%{{x}}: {sym}%{{y:,.0f}}<extra></extra>",
                )
            )
            fig.update_layout(
                title="Condo Market: Transaction Volume vs. Median Price",
                height=500,
                hovermode="x unified",
                yaxis=dict(title=f"Median Unit Price ({unit_label})", side="left", tickformat=","),
                yaxis2=dict(title="Transaction Count", side="right", overlaying="y", showgrid=False),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
            )
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available.")
        st.markdown(
            "**What this shows:** Transaction volume roughly doubled in 2021 (an MLIT reporting expansion) "
            "while unit prices rose steadily post-2019."
        )

    elif selected_key == "depreciation":
        st.subheader("Condo Depreciation Curve")
        _pref, _munis, scope_caption = _insights_location_filter(filters, "depreciation")
        st.caption(f"{scope_caption} — pre-owned condominiums | 2022–{max_year} transactions to isolate age from time")
        with st.spinner("Loading depreciation data..."):
            df = get_condo_depreciation_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
        if not df.empty:
            df = df.copy()
            df["display_price"] = _conv(df, year_col=None)
            fig = px.line(
                df,
                x="building_age",
                y="display_price",
                markers=True,
                height=500,
                labels=dict(building_age="Building Age (years)", display_price=f"Median Unit Price ({unit_label})"),
                title="Pre-owned Condo Price by Building Age",
            )
            fig.add_vline(x=30, line_dash="dot", line_color="orange", annotation_text="30yr plateau", annotation_position="top right")
            fig.update_layout(yaxis_tickformat=",")
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available.")
        st.markdown(
            "**What this shows:** Condo prices fall rapidly over the first ~30 years, then plateau around a floor value."
        )

    elif selected_key == "structure":
        st.subheader("Structure Type Premium")
        _pref, _munis, scope_caption = _insights_location_filter(filters, "structure")
        st.caption(f"{scope_caption} — residential land + building | SRC & RC grouped | prices in {unit_label}")
        with st.spinner("Loading structure type data..."):
            df = get_structure_type_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
        if not df.empty:
            df = df.copy()
            df["display_price"] = _conv(df, year_col="transaction_year")
            fig = px.line(
                df,
                x="transaction_year",
                y="display_price",
                color="structure_group",
                markers=True,
                height=500,
                labels=dict(
                    transaction_year="Year",
                    display_price=f"Median Unit Price ({unit_label})",
                    structure_group="Structure",
                ),
                title="House Prices by Building Material Over Time",
            )
            fig.update_layout(hovermode="x unified", yaxis_tickformat=",")
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available.")
        st.markdown("**What this shows:** RC/SRC structures command a persistent premium over wood (W) and light steel (LS).")

    elif selected_key == "seasonality":
        st.subheader("Quarterly Seasonality")
        st.caption("🌐 National data — all property types | deviation from each year's annual median")
        with st.spinner("Loading seasonality data..."):
            df = get_seasonal_index_data(quality_filter)
        if not df.empty:
            df = df.copy()
            annual = df.groupby("transaction_year")["median_price"].mean().reset_index().rename(columns={"median_price": "annual_median"})
            df = df.merge(annual, on="transaction_year")
            df["pct_deviation"] = (df["median_price"] - df["annual_median"]) / df["annual_median"] * 100
            df["quarter_label"] = "Q" + df["transaction_quarter"].astype(int).astype(str)
            fig = px.line(
                df,
                x="transaction_year",
                y="pct_deviation",
                color="quarter_label",
                markers=True,
                height=500,
                labels=dict(transaction_year="Year", pct_deviation="Deviation from Annual Median (%)", quarter_label="Quarter"),
                title="Price Seasonality: Each Quarter vs. Annual Median",
            )
            fig.add_hline(y=0, line_dash="dash", line_color="gray")
            fig.update_layout(hovermode="x unified")
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available.")
        st.markdown("**What this shows:** Q1 (Jan–Mar) and Q3 tend to trade slightly above the annual median; Q4 tends to be softer.")

    elif selected_key == "auction":
        st.subheader("Auction & Non-Arms-Length Discount")
        _pref, _munis, scope_caption = _insights_location_filter(filters, "auction")
        st.caption(f"{scope_caption} — condominiums and houses | prices in {unit_label}")
        with st.spinner("Loading auction discount data..."):
            df = get_auction_discount_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
        if not df.empty:
            df = df.copy()
            df["display_price"] = _conv(df, year_col=None)
            fig = px.bar(
                df,
                x="display_price",
                y="deal_type",
                color="deal_type",
                orientation="h",
                facet_col="property_type_raw",
                height=450,
                labels=dict(display_price=f"Median Unit Price ({unit_label})", deal_type="Deal Type"),
                title="Price Discount by Transaction Type",
            )
            fig.for_each_annotation(lambda a: a.update(text=a.text.split("=")[-1]))
            fig.update_layout(showlegend=False, xaxis_tickformat=",")
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available.")
        st.markdown("**What this shows:** Auction/court and related-party sales transact substantially below arms-length market prices.")

    elif selected_key == "land_chars":
        st.subheader("Land Shape & Road Frontage Effects")
        _pref, _munis, scope_caption = _insights_location_filter(filters, "land_chars")
        st.caption(f"{scope_caption} — residential land (land only) | 2020–present | prices in {unit_label}")
        with st.spinner("Loading land characteristics..."):
            shape_df = get_land_shape_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
            road_df = get_road_width_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
        col1, col2 = st.columns(2)
        with col1:
            if not shape_df.empty:
                shape_df = shape_df.copy()
                shape_df["display_price"] = _conv(shape_df, year_col=None)
                fig_shape = px.bar(
                    shape_df,
                    x="display_price",
                    y="land_shape",
                    orientation="h",
                    height=400,
                    title="Median Price by Land Shape",
                    labels=dict(display_price=f"Median Unit Price ({unit_label})", land_shape="Land Shape"),
                )
                fig_shape.update_layout(xaxis_tickformat=",")
                st.plotly_chart(fig_shape, width="stretch")
            else:
                st.info("No land shape data available.")
        with col2:
            if not road_df.empty:
                road_df = road_df.copy()
                road_df["display_price"] = _conv(road_df, year_col=None)
                fig_road = px.bar(
                    road_df,
                    x="display_price",
                    y="road_band",
                    orientation="h",
                    height=400,
                    title="Median Price by Road Width",
                    labels=dict(display_price=f"Median Unit Price ({unit_label})", road_band="Fronting Road Width"),
                )
                fig_road.update_layout(xaxis_tickformat=",")
                st.plotly_chart(fig_road, width="stretch")
            else:
                st.info("No road width data available.")
        st.markdown("**What this shows:** Irregular lots and narrow fronting roads (<4m building-code setbacks) trade at deep discounts.")

    elif selected_key == "ward_rankings":
        st.subheader("Tokyo Ward Price Rankings")
        with st.spinner("Loading Tokyo ward data..."):
            df = get_tokyo_ward_rankings_data(quality_filter)
        if not df.empty:
            df = df.copy()
            df["display_price"] = _conv(df, year_col="transaction_year")
            latest_yr = int(df["transaction_year"].max())
            st.caption(f"🌐 Tokyo only — pre-owned condominiums | top 10 wards by {latest_yr} median ({unit_label})")
            top10 = df[df["transaction_year"] == latest_yr].nlargest(10, "display_price")["ward"].tolist()
            df_top10 = df[df["ward"].isin(top10)]
            fig = px.line(
                df_top10,
                x="transaction_year",
                y="display_price",
                color="ward",
                markers=True,
                height=550,
                labels=dict(transaction_year="Year", display_price=f"Median Unit Price ({unit_label})", ward="Ward"),
                title="Tokyo Ward Condo Prices: Top 10 Wards",
            )
            fig.update_layout(
                hovermode="x unified",
                yaxis_tickformat=",",
                legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
            )
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available.")
        st.markdown("**What this shows:** Minato, Chiyoda, and Shibuya consistently lead Tokyo's ward hierarchy.")

    elif selected_key == "big_ticket":
        st.subheader("Price Bracket Trends")
        _pref, _munis, scope_caption = _insights_location_filter(filters, "big_ticket")
        st.caption(f"{scope_caption} — all property types | {latest_q_note}")
        with st.spinner("Loading price bracket data..."):
            df = get_big_ticket_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
        if not df.empty:
            df = df.copy()
            brackets = ["bracket_under_10m", "bracket_10_50m", "bracket_50_100m", "bracket_over_100m"]
            bracket_labels = {
                "bracket_under_10m": "<¥10M",
                "bracket_10_50m": "¥10–50M",
                "bracket_50_100m": "¥50–100M",
                "bracket_over_100m": "¥100M+",
            }
            df["total"] = df[brackets].sum(axis=1)
            for b in brackets:
                df[f"{b}_pct"] = df[b] / df["total"] * 100
            long_df = df.melt(
                id_vars="transaction_year",
                value_vars=[f"{b}_pct" for b in brackets],
                var_name="bracket",
                value_name="pct",
            )
            long_df["bracket"] = long_df["bracket"].str.replace("_pct", "").map(bracket_labels)
            fig = px.bar(
                long_df,
                x="transaction_year",
                y="pct",
                color="bracket",
                height=500,
                barmode="stack",
                labels=dict(transaction_year="Year", pct="% of Transactions", bracket="Price Bracket"),
                title="Share of Transactions by Price Bracket",
            )
            fig.update_layout(hovermode="x unified")
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available.")
        st.markdown("**What this shows:** The ¥100M+ segment has expanded substantially while sub-¥10M share has shrunk.")

    elif selected_key == "zoning":
        st.subheader("Zoning Density Premium (FAR)")
        _pref, _munis, scope_caption = _insights_location_filter(filters, "zoning")
        st.caption(f"{scope_caption} — residential land (land only) | 2020–present | prices in {unit_label}")
        with st.spinner("Loading zoning density data..."):
            df = get_zoning_density_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
        if not df.empty:
            df = df.copy()
            df["display_price"] = _conv(df, year_col=None)
            fig = px.bar(
                df,
                x="display_price",
                y="far_band",
                orientation="h",
                height=400,
                labels=dict(display_price=f"Median Unit Price ({unit_label})", far_band="Floor Area Ratio"),
                title="Land Value by Zoning Floor Area Ratio",
                color_discrete_sequence=["#457B9D"],
            )
            fig.update_layout(xaxis_tickformat=",")
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available.")
        st.markdown("**What this shows:** Higher FAR zoning directly expands buildable floor space, driving up land value per m².")

    elif selected_key == "rural_surge":
        st.subheader("Post-Pandemic Rural Surge")
        st.caption(f"🌐 National data — 2016–{max_year} | YoY % change in median unit price")
        with st.spinner("Loading rural surge data..."):
            rural_df = get_rural_surge_data(quality_filter, max_year=max_year)
        if not rural_df.empty:
            pivot_df = rural_df.pivot(index="prefecture", columns="year", values="median_price").dropna(how="all")
            yoy_pct = (pivot_df.pct_change(axis=1) * 100).dropna(how="all")
            if not yoy_pct.empty:
                fig = px.imshow(
                    yoy_pct,
                    color_continuous_scale="RdBu_r",
                    color_continuous_midpoint=0,
                    zmin=-30,
                    zmax=50,
                    aspect="auto",
                    height=700,
                    labels=dict(color="YoY % Change", x="Year", y="Prefecture"),
                    title="YoY Median Price Change (%) by Prefecture",
                )
                st.plotly_chart(fig, width="stretch")
        else:
            st.info("No data available for rural surge analysis")
        st.markdown("**What this shows:** Year-over-year price shifts across all 47 prefectures from 2016 to present.")

    elif selected_key == "city_comparison":
        st.subheader("Major Cities Condo Price Comparison")
        st.caption(
            f"🌐 National 6-city comparison — pre-owned condominiums | "
            f"{year_range[0]}–{year_range[1]} | prices in {unit_label}"
        )
        with st.spinner("Loading city comparison data..."):
            city_df = get_city_comparison_data(quality_filter, year_range=tuple(year_range))
        if not city_df.empty and "city" in city_df.columns:
            city_df = city_df.copy()
            city_df["display_price"] = _conv(city_df, year_col="year")
            fig = px.line(
                city_df,
                x="year",
                y="display_price",
                color="city",
                markers=True,
                height=500,
                labels=dict(year="Year", display_price=f"Median Unit Price ({unit_label})", city="City"),
                title="Major Cities Condo Price Trends",
            )
            fig.update_layout(hovermode="x unified", yaxis_tickformat=",")
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("No city-level condo data available for the selected range")
        st.markdown("**What this shows:** Median pre-owned condo unit prices across Tokyo, Osaka, Nagoya, Fukuoka, Kyoto, and Sapporo.")

    elif selected_key == "tokyo_premium":
        st.subheader("Tokyo Premium Gap")
        st.caption(f"🌐 National data — sidebar location filters ignored | prices in {unit_label}")
        with st.spinner("Loading Tokyo premium data..."):
            tokyo_df = get_tokyo_premium_data(quality_filter)
        if not tokyo_df.empty:
            tokyo_df = tokyo_df.copy()
            tokyo_df["display_price"] = _conv(tokyo_df, year_col="year")
            tokyo_wide = tokyo_df.pivot(index="year", columns="segment", values="display_price").reset_index()
            if "Tokyo" in tokyo_wide.columns and "National (ex-Tokyo)" in tokyo_wide.columns:
                tokyo_wide["ratio"] = tokyo_wide["Tokyo"] / tokyo_wide["National (ex-Tokyo)"]
                col1, col2 = st.columns(2)
                with col1:
                    fig_abs = go.Figure()
                    fig_abs.add_trace(go.Scatter(x=tokyo_wide["year"], y=tokyo_wide["Tokyo"], mode="lines+markers", name="Tokyo", line=dict(color="#E63946", width=3)))
                    fig_abs.add_trace(go.Scatter(x=tokyo_wide["year"], y=tokyo_wide["National (ex-Tokyo)"], mode="lines+markers", name="National (ex-Tokyo)", line=dict(color="#457B9D", width=3)))
                    fig_abs.update_layout(title="Absolute Prices", xaxis_title="Year", yaxis_title=f"Median ({unit_label})", yaxis_tickformat=",", hovermode="x unified", height=450)
                    st.plotly_chart(fig_abs, width="stretch")
                with col2:
                    fig_ratio = px.line(tokyo_wide, x="year", y="ratio", height=450, labels=dict(year="Year", ratio="Price Ratio (Tokyo / National ex-Tokyo)"), title="Tokyo Premium Ratio")
                    fig_ratio.add_hline(y=1.0, line_dash="dash", line_color="gray", annotation_text="Parity (1.0x)")
                    st.plotly_chart(fig_ratio, width="stretch")
            else:
                st.info("Insufficient data to compare Tokyo vs. National segments.")
        else:
            st.info("No data available for Tokyo premium analysis")
        st.markdown("**What this shows:** Tokyo's unit-price premium multiple relative to the rest of Japan.")

    elif selected_key == "fx_returns":
        st.subheader("JPY vs. Foreign Currency Returns (Condominiums)")
        _pref, _munis, scope_caption = _insights_location_filter(filters, "fx_returns")
        st.caption(f"{scope_caption} — pre-owned condominiums indexed to base year = 100 using historical FX rates")
        with st.spinner("Loading FX-adjusted return data..."):
            df = get_fx_returns_data(quality_filter, prefecture_code=_pref, municipality_codes=_munis)
        if not df.empty and len(df) >= 2:
            df = df.copy().astype({"median_jpy": float, "usd_rate": float, "eur_rate": float, "gbp_rate": float})
            base_year = st.selectbox(
                "Index Base Year (= 100)",
                options=df["year"].tolist()[:-1],
                index=min(5, max(0, len(df) - 2)),
                key="fx_returns_base_year",
            )
            sub = df[df["year"] >= base_year].copy()
            sub["JPY Index"] = sub["median_jpy"] / sub["median_jpy"].iloc[0] * 100.0
            for cur_code, rate_col in (("USD", "usd_rate"), ("EUR", "eur_rate"), ("GBP", "gbp_rate")):
                cur_price = sub["median_jpy"] * sub[rate_col]
                sub[f"{cur_code} Index"] = cur_price / cur_price.iloc[0] * 100.0

            melted = sub.melt(
                id_vars="year",
                value_vars=["JPY Index", "USD Index", "EUR Index", "GBP Index"],
                var_name="Currency",
                value_name="Index",
            )
            fig = px.line(
                melted,
                x="year",
                y="Index",
                color="Currency",
                markers=True,
                height=500,
                title=f"Cumulative Condo Price Return by Currency ({base_year} = 100)",
                labels={"year": "Year", "Index": f"Price Index ({base_year} = 100)"},
            )
            fig.add_hline(y=100, line_dash="dash", line_color="gray")
            fig.update_layout(hovermode="x unified")
            st.plotly_chart(fig, width="stretch")
        else:
            st.info("Not enough historical FX & transaction data for this location.")
        st.markdown(
            "**What this shows:** Compares nominal JPY condo appreciation against what a USD, EUR, or GBP "
            "investor experienced after yen exchange-rate movements."
        )

    elif selected_key == "property_type":
        st.subheader("Property Type Comparison")
        st.caption(f"📍 Respects sidebar location & year range | prices in {unit_label}")
        with st.spinner("Loading property type data..."):
            prop_df = get_property_type_trends(filters)
        if not prop_df.empty:
            types_with_data = prop_df.groupby("property_type")["year"].count()
            sufficient = types_with_data[types_with_data >= 3].index.tolist()
            if len(sufficient) >= 2:
                f_df = prop_df[prop_df["property_type"].isin(sufficient)].copy()
                f_df["display_price"] = _conv(f_df, year_col="year")
                fig = px.line(
                    f_df,
                    x="year",
                    y="display_price",
                    color="property_type",
                    markers=True,
                    height=500,
                    labels=dict(year="Year", display_price=f"Median Unit Price ({unit_label})", property_type="Property Type"),
                    title="Property Type Trends in Selected Location",
                )
                fig.update_layout(
                    yaxis_tickformat=",",
                    legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
                )
                st.plotly_chart(fig, width="stretch")
            else:
                st.info("Only one property type has ≥3 years of data in the selected location.")
        else:
            st.info("No data available.")
        st.markdown("**What this shows:** Median price trajectories across condominiums, houses, and residential land.")

    st.divider()
    st.markdown(
        f"**Want to see a new analysis here?** "
        f"[Open an issue on GitHub]({GITHUB_REPO_URL}/issues/new?labels=insights&title=Insights+request%3A+) "
        "and describe what you'd like to explore."
    )
