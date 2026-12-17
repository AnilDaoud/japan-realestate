"""District tab: micro-market rankings and time-series trends by chome/district."""

from typing import Any, Dict

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.config import TOOLTIPS
from dashboard.db import get_districts, get_districts_by_prefecture
from dashboard.formatting import convert_series_fx, get_unit_label
from dashboard.queries import get_district_price_trends, get_district_rankings


@st.fragment
def render_district_tab(filters: Dict[str, Any], ctx: Dict[str, Any]) -> None:
    st.subheader("District Analysis")
    st.caption("Analyze price trends at the micro-market level by district/chome")

    currency = ctx["currency"]
    use_tsubo = ctx["use_tsubo"]
    fx_rates = ctx["fx_rates"]
    current_fx_rate = ctx["current_fx_rate"]
    unit_label = get_unit_label(currency, use_tsubo)

    frequency = st.radio(
        "Aggregation",
        options=["Quarterly", "Yearly"],
        horizontal=True,
        key="district_freq",
    )

    micro_col1, micro_col2 = st.columns([1, 2])

    with micro_col1:
        st.markdown("##### Select Districts to Compare")

        muni_codes = filters.get("municipality_codes")
        if muni_codes:
            available_districts = get_districts(muni_codes)
        elif ctx["has_municipality_data"]:
            st.info("Select a Ward/City in the sidebar to filter districts")
            available_districts = pd.DataFrame()
        else:
            available_districts = get_districts_by_prefecture(filters["prefecture_code"])

        selected_micro_districts = None
        if not available_districts.empty:
            opts = available_districts["district_name"].tolist()
            sidebar_dists = [d for d in (filters.get("districts") or []) if d in opts][:8]
            if "micro_districts_pick" not in st.session_state:
                st.session_state["micro_districts_pick"] = sidebar_dists
            else:
                st.session_state["micro_districts_pick"] = [
                    d for d in st.session_state["micro_districts_pick"] if d in opts
                ]
            selected_micro_districts = st.multiselect(
                "Districts",
                options=opts,
                max_selections=8,
                help=TOOLTIPS["chome"] + " Select up to 8 to compare.",
                key="micro_districts_pick",
            )

        st.markdown("##### Top Districts by Price")
        with st.spinner("Loading district rankings..."):
            district_rankings = get_district_rankings(filters)

        if not district_rankings.empty:
            district_rankings = district_rankings.copy()
            district_rankings["display_median"] = convert_series_fx(
                district_rankings,
                "median_price_m2",
                currency=currency,
                current_fx_rate=current_fx_rate,
                use_tsubo=use_tsubo,
                is_unit_price=True,
                year_col=None,
            )
            display_rankings = district_rankings[["district_name", "display_median", "transaction_count"]].head(15)
            display_rankings.columns = ["District", unit_label, "Transactions"]
            st.dataframe(
                display_rankings.style.format({unit_label: "{:,.0f}", "Transactions": "{:,}"}),
                height=400,
                width="stretch",
            )

    with micro_col2:
        if selected_micro_districts:
            st.markdown(f"##### Price Trends by District ({unit_label})")
            with st.spinner("Loading district price trends..."):
                district_trends = get_district_price_trends(selected_micro_districts, filters, frequency=frequency)

            if district_trends.empty:
                st.warning("No data available for the selected districts. Try adjusting filters.")
                return

            district_trends = district_trends.copy()
            if frequency == "Yearly":
                district_trends["quarter"] = 2
                district_trends["period_date"] = pd.to_datetime(
                    district_trends["transaction_year"].astype(str) + "-07-01"
                )
            else:
                district_trends["quarter"] = district_trends["transaction_quarter"].fillna(2).astype(int)
                month = (district_trends["quarter"] - 1) * 3 + 1
                district_trends["period_date"] = pd.to_datetime(
                    district_trends["transaction_year"].astype(str)
                    + "-"
                    + month.astype(str).str.zfill(2)
                    + "-01"
                )

            district_trends["display_median"] = convert_series_fx(
                district_trends,
                "median_price_m2",
                currency=currency,
                fx_rates=fx_rates,
                current_fx_rate=current_fx_rate,
                use_tsubo=use_tsubo,
                is_unit_price=True,
                quarter_col="quarter",
            )

            fig = px.line(
                district_trends,
                x="period_date",
                y="display_median",
                color="district_name",
                markers=True,
                title="Median Price Trends by District",
                labels={"display_median": unit_label, "period_date": "Period", "district_name": "District"},
            )
            fig.update_layout(yaxis_tickformat=",", height=450, hovermode="x unified")
            st.plotly_chart(fig, width="stretch")

            st.markdown("##### Transaction Volume by District")
            fig2 = px.bar(
                district_trends,
                x="period_date",
                y="transaction_count",
                color="district_name",
                title="Transaction Volume",
                labels={"transaction_count": "Transactions", "period_date": "Period", "district_name": "District"},
            )
            fig2.update_layout(height=300, barmode="group")
            st.plotly_chart(fig2, width="stretch")

            st.markdown("##### Summary Statistics")
            summary = (
                district_trends.groupby("district_name")
                .agg(
                    avg_median=("display_median", "mean"),
                    total_transactions=("transaction_count", "sum"),
                )
                .reset_index()
            )
            summary.columns = ["District", f"Avg Median ({unit_label})", "Total Transactions"]
            st.dataframe(
                summary.style.format({f"Avg Median ({unit_label})": "{:,.0f}", "Total Transactions": "{:,}"}),
                width="stretch",
            )
        else:
            st.info("👈 Select districts from the list to see price trends")
            if not district_rankings.empty:
                st.markdown(f"##### District Price Comparison ({unit_label})")
                fig = px.bar(
                    district_rankings.head(20),
                    x="district_name",
                    y="display_median",
                    color="display_median",
                    color_continuous_scale="RdYlGn_r",
                    title="Top 20 Districts by Median Price",
                    labels={"display_median": unit_label, "district_name": "District"},
                )
                fig.update_layout(xaxis_tickangle=-45, yaxis_tickformat=",", height=450, showlegend=False)
                st.plotly_chart(fig, width="stretch")
