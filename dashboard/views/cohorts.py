"""Cohorts tab: SQL-aggregated comparison across Building Age, Property Size, or Total Price cohorts."""

from typing import Any, Dict

import plotly.express as px
import streamlit as st

from dashboard.formatting import convert_series_fx, get_unit_label
from dashboard.queries import get_cohort_trends


@st.fragment
def render_cohorts_tab(filters: Dict[str, Any], ctx: Dict[str, Any]) -> None:
    st.subheader("Cohort Analysis")
    st.caption(
        "Compare price trends across different market segments over time. "
        "Sidebar filters are applied before analysis."
    )

    cohort_options = ["Building Age", "Property Size", "Total Price"]
    url_cohort = ctx.get("url_cohort", "Building Age")
    url_cohort_idx = cohort_options.index(url_cohort) if url_cohort in cohort_options else 0

    col_cohort_type, col_threshold = st.columns([3, 1])
    with col_cohort_type:
        cohort_type = st.radio(
            "Cohort Type",
            options=cohort_options,
            index=url_cohort_idx,
            horizontal=True,
            key="cohort_type",
            help="Choose how to segment the market for comparison",
        )
    with col_threshold:
        min_transactions = st.number_input(
            "Min transactions/quarter",
            min_value=1,
            max_value=20,
            value=5,
            help="Minimum transactions per quarter to include in price charts.",
        )

    selected_names = None
    if cohort_type == "Building Age":
        selected_cohorts = st.multiselect(
            "Age Cohorts (years)",
            options=[5, 10, 15, 20, 25, 30, 35, 40, 50],
            default=[10, 20, 30],
            help="Compare properties that were X years old (±2 years) at time of transaction.",
        )
        cohort_label = "Building Age"
    elif cohort_type == "Property Size":
        size_options = {
            "Compact (≤30m2)": (0, 30),
            "Small (>30-50m2)": (30, 50),
            "Medium (>50-70m2)": (50, 70),
            "Large (>70-100m2)": (70, 100),
            "XL (>100m2)": (100, 9999),
        }
        selected_names = st.multiselect(
            "Size Cohorts",
            options=list(size_options.keys()),
            default=list(size_options.keys()),
            help="Select property size ranges to compare",
        )
        selected_cohorts = [size_options[name] for name in selected_names]
        cohort_label = "Size"
    else:
        price_options = {
            "Entry (≤30M¥)": (0, 30),
            "Affordable (>30-50M¥)": (30, 50),
            "Mid-range (>50-80M¥)": (50, 80),
            "Upper (>80-120M¥)": (80, 120),
            "Premium (>120-200M¥)": (120, 200),
            "Luxury (>200M¥)": (200, 9999),
        }
        selected_names = st.multiselect(
            "Price Cohorts",
            options=list(price_options.keys()),
            default=list(price_options.keys()),
            help="Select total price ranges to compare (in millions of yen)",
        )
        selected_cohorts = [price_options[name] for name in selected_names]
        cohort_label = "Price Range"

    if not selected_cohorts:
        st.info(f"👈 Select {cohort_type.lower()} cohorts to compare")
        return

    with st.spinner("Loading cohort trends..."):
        agg_data_all = get_cohort_trends(filters, cohort_type, selected_cohorts, selected_names)

    if agg_data_all.empty:
        st.warning("No data available for the selected filters and cohorts.")
        return

    agg_data_all = agg_data_all.copy()
    agg_data_all["transaction_quarter"] = agg_data_all["transaction_quarter"].astype(int)
    agg_data_all["period"] = (
        agg_data_all["transaction_year"].astype(int).astype(str)
        + " Q"
        + agg_data_all["transaction_quarter"].astype(str)
    )
    agg_data_all = agg_data_all.sort_values(["transaction_year", "transaction_quarter"])

    cohort_volumes = agg_data_all.groupby("cohort")["count"].sum()
    low_volume_cohorts = cohort_volumes[cohort_volumes < 50].index.tolist()

    agg_data = agg_data_all[agg_data_all["count"] >= min_transactions].copy()
    if agg_data.empty:
        st.warning(
            "Not enough data points for the selected cohorts. "
            "Try lowering the minimum transactions threshold or expanding the year range."
        )
        return

    currency = ctx["currency"]
    use_tsubo = ctx["use_tsubo"]
    fx_rates = ctx["fx_rates"]
    current_fx_rate = ctx["current_fx_rate"]
    unit_label = get_unit_label(currency, use_tsubo)

    agg_data["display_median"] = convert_series_fx(
        agg_data,
        "median_price",
        currency=currency,
        fx_rates=fx_rates,
        current_fx_rate=current_fx_rate,
        use_tsubo=use_tsubo,
        is_unit_price=True,
    )
    agg_data["display_avg"] = convert_series_fx(
        agg_data,
        "avg_price",
        currency=currency,
        fx_rates=fx_rates,
        current_fx_rate=current_fx_rate,
        use_tsubo=use_tsubo,
        is_unit_price=True,
    )

    period_order = agg_data["period"].unique().tolist()
    fig = px.line(
        agg_data,
        x="period",
        y="display_median",
        color="cohort",
        title=f"Median Price ({unit_label}) by {cohort_label} Cohort",
        labels={"display_median": f"Median {unit_label}", "period": "Period", "cohort": cohort_label},
        markers=True,
        category_orders={"period": period_order},
    )
    fig.update_layout(
        yaxis_tickformat=",",
        height=450,
        hovermode="x unified",
        xaxis_tickangle=-45,
        xaxis_nticks=20,
    )
    st.plotly_chart(fig, width="stretch")

    st.markdown("##### Average vs Median Comparison")
    st.caption("Diverging average and median can indicate market segmentation or outlier effects")
    fig2 = px.line(
        agg_data,
        x="period",
        y="display_avg",
        color="cohort",
        title=f"Average Price ({unit_label}) by {cohort_label} Cohort",
        labels={"display_avg": f"Average {unit_label}", "period": "Period", "cohort": cohort_label},
        markers=True,
        line_dash_sequence=["dash"],
        category_orders={"period": period_order},
    )
    fig2.update_layout(
        yaxis_tickformat=",",
        height=400,
        hovermode="x unified",
        xaxis_tickangle=-45,
        xaxis_nticks=20,
    )
    st.plotly_chart(fig2, width="stretch")

    st.markdown("##### Transaction Volume by Cohort")
    period_order_all = agg_data_all["period"].drop_duplicates().tolist()
    fig3 = px.bar(
        agg_data_all,
        x="period",
        y="count",
        color="cohort",
        title="Transaction Volume (All Data)",
        labels={"count": "Transactions", "period": "Period", "cohort": cohort_label},
        category_orders={"period": period_order_all},
    )
    fig3.update_layout(height=300, barmode="stack", xaxis_tickangle=-45, xaxis_nticks=20)
    st.plotly_chart(fig3, width="stretch")

    if low_volume_cohorts:
        st.warning(
            f"⚠️ Low data volume for: **{', '.join(low_volume_cohorts)}** "
            "(<50 total transactions). Price trends may be unreliable."
        )

    if cohort_type == "Building Age":
        st.info(
            "**How to read this chart:** Each line shows the median price for properties that were "
            "X years old *at the time of sale* (e.g., 10yr in 2020 = built 2010; 10yr in 2023 = built 2013)."
        )
    elif cohort_type == "Property Size":
        st.info(
            "**How to read this chart:** Compares unit prices across floor/land size bands to reveal "
            "premiums or shifts between compact and family-sized units."
        )
    else:
        st.info(
            "**How to read this chart:** Compares unit prices across total deal-size brackets to reveal "
            "luxury vs. mainstream market divergence."
        )

    summary = (
        agg_data.groupby("cohort")
        .agg(
            avg_median=("display_median", "mean"),
            avg_average=("display_avg", "mean"),
            total_transactions=("count", "sum"),
        )
        .reset_index()
    )
    summary["median_avg_gap"] = ((summary["avg_average"] - summary["avg_median"]) / summary["avg_median"] * 100).round(1)
    summary.columns = [
        cohort_label,
        f"Avg Median ({unit_label})",
        f"Avg Mean ({unit_label})",
        "Total Transactions",
        "Mean-Median Gap %",
    ]
    st.dataframe(
        summary.style.format(
            {
                f"Avg Median ({unit_label})": "{:,.0f}",
                f"Avg Mean ({unit_label})": "{:,.0f}",
                "Total Transactions": "{:,}",
                "Mean-Median Gap %": "{:+.1f}%",
            }
        ),
        width="stretch",
    )
