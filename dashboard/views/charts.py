"""Charts tab: Time Series (with multi-ward overlay, indexing, rolling avg), Histogram, Scatter."""

from typing import Any, Dict, Optional

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from dashboard.formatting import convert_series_fx, get_currency_symbol, get_unit_label
from dashboard.queries import get_histogram_data, get_price_trends, get_scatter_data


def _add_period_date(df: pd.DataFrame, frequency: str) -> pd.DataFrame:
    out = df.copy()
    if frequency == "Yearly":
        out["quarter"] = 2
        out["period_date"] = pd.to_datetime(out["transaction_year"].astype(str) + "-07-01")
        out["period_label"] = out["transaction_year"].astype(str)
    else:
        out["quarter"] = out["transaction_quarter"].fillna(2).astype(int)
        month = (out["quarter"] - 1) * 3 + 1
        out["period_date"] = pd.to_datetime(
            out["transaction_year"].astype(str) + "-" + month.astype(str).str.zfill(2) + "-01"
        )
        out["period_label"] = out["transaction_year"].astype(str) + " Q" + out["quarter"].astype(str)
    return out


@st.fragment
def render_charts_tab(
    filters: Dict[str, Any],
    ctx: Dict[str, Any],
    matching_count: Optional[int] = None,
) -> None:
    currency = ctx["currency"]
    use_tsubo = ctx["use_tsubo"]
    fx_rates = ctx["fx_rates"]
    current_fx_rate = ctx["current_fx_rate"]
    unit_label = get_unit_label(currency, use_tsubo)
    sym = get_currency_symbol(currency)

    ctrl1, ctrl2, ctrl3, ctrl4 = st.columns([2.2, 1.2, 1.3, 1.3])
    with ctrl1:
        chart_mode = st.radio(
            "Chart Mode",
            options=["Time Series", "Histogram", "Scatter (X vs Y)"],
            horizontal=True,
            key="charts_mode",
        )
    with ctrl2:
        frequency = st.selectbox(
            "Aggregation",
            options=["Quarterly", "Yearly"],
            index=0,
            key="charts_freq",
            disabled=(chart_mode != "Time Series"),
        )
    with ctrl3:
        if chart_mode == "Scatter (X vs Y)":
            scatter_x = st.selectbox(
                "X Axis",
                options=["Building Age", "Area (m2)", "Year Built", "Transaction Year"],
                index=0,
                key="charts_scatter_x",
            )
        else:
            scatter_x = None
            rolling_avg = st.checkbox(
                "4-Period Moving Avg",
                value=False,
                key="charts_rolling",
                disabled=(chart_mode != "Time Series"),
            )
    with ctrl4:
        if chart_mode == "Scatter (X vs Y)":
            scatter_y = st.selectbox(
                "Y Axis",
                options=[f"Price ({unit_label})", f"Total Price ({currency})"],
                index=0,
                key="charts_scatter_y",
            )
        else:
            scatter_y = None
            index_100 = st.checkbox(
                "Index (Base = 100)",
                value=False,
                key="charts_index_100",
                disabled=(chart_mode != "Time Series"),
            )

    if chart_mode == "Time Series":
        st.subheader("Historical Price Trends")

        muni_codes = filters.get("municipality_codes") or []
        compare_wards = False
        if 2 <= len(muni_codes) <= 5:
            compare_wards = st.checkbox(
                f"Compare selected {len(muni_codes)} wards/cities separately",
                value=True,
                key="charts_compare_wards",
            )

        with st.spinner("Loading price trends..."):
            trends = get_price_trends(filters, frequency=frequency, by_municipality=compare_wards)

        if trends.empty:
            st.warning("No data available for selected filters")
            return

        trends = _add_period_date(trends, frequency).sort_values("period_date")
        trends["display_median"] = convert_series_fx(
            trends,
            "median_price_m2",
            currency=currency,
            fx_rates=fx_rates,
            current_fx_rate=current_fx_rate,
            use_tsubo=use_tsubo,
            is_unit_price=True,
            quarter_col="quarter",
        )
        trends["display_avg"] = convert_series_fx(
            trends,
            "avg_price_m2",
            currency=currency,
            fx_rates=fx_rates,
            current_fx_rate=current_fx_rate,
            use_tsubo=use_tsubo,
            is_unit_price=True,
            quarter_col="quarter",
        )

        if compare_wards and "ward" in trends.columns:
            y_col = "display_median"
            y_title = f"Median Price ({unit_label})"
            if rolling_avg:
                win = 4 if frequency == "Quarterly" else 2
                trends["plot_val"] = trends.groupby("ward")["display_median"].transform(
                    lambda s: s.rolling(win, min_periods=1).mean()
                )
                y_col = "plot_val"
            else:
                trends["plot_val"] = trends["display_median"]

            if index_100:
                trends["plot_val"] = trends.groupby("ward")["plot_val"].transform(
                    lambda s: (s / s.iloc[0] * 100.0) if s.iloc[0] else s
                )
                y_col = "plot_val"
                y_title = "Price Index (Start = 100)"

            fig = px.line(
                trends,
                x="period_date",
                y=y_col,
                color="ward",
                markers=True,
                custom_data=["period_label", "transaction_count"],
                labels={"period_date": "Period", y_col: y_title, "ward": "Ward / City"},
                title=f"Multi-Area Comparison ({y_title})",
            )
            fig.update_traces(
                hovertemplate="%{fullData.name}<br>%{customdata[0]}: %{y:,.1f} (n=%{customdata[1]:,})<extra></extra>"
            )
            fig.update_layout(height=500, hovermode="x unified", yaxis_tickformat=",")
            st.plotly_chart(fig, width="stretch")

            fig2 = px.bar(
                trends,
                x="period_date",
                y="transaction_count",
                color="ward",
                title="Transaction Volume by Ward / City",
                labels={"transaction_count": "Transactions", "period_date": "Period", "ward": "Ward / City"},
            )
            fig2.update_layout(height=300, barmode="stack")
            st.plotly_chart(fig2, width="stretch")
        else:
            med_series = trends["display_median"]
            avg_series = trends["display_avg"]
            if rolling_avg:
                win = 4 if frequency == "Quarterly" else 2
                med_series = med_series.rolling(win, min_periods=1).mean()
                avg_series = avg_series.rolling(win, min_periods=1).mean()
            if index_100 and len(med_series) > 0 and med_series.iloc[0]:
                base_med = med_series.iloc[0]
                base_avg = avg_series.iloc[0] or base_med
                med_series = med_series / base_med * 100.0
                avg_series = avg_series / base_avg * 100.0
                y_title = "Price Index (Start = 100)"
            else:
                y_title = f"Price ({unit_label})"

            fig = go.Figure()
            fig.add_trace(
                go.Scatter(
                    x=trends["period_date"],
                    y=med_series,
                    customdata=trends["period_label"],
                    mode="lines+markers",
                    name=f"Median ({unit_label})" if not index_100 else "Median Index",
                    line=dict(color="#2E86AB", width=2.5),
                    hovertemplate="%{customdata}: %{y:,.1f}<extra></extra>",
                )
            )
            fig.add_trace(
                go.Scatter(
                    x=trends["period_date"],
                    y=avg_series,
                    customdata=trends["period_label"],
                    mode="lines",
                    name=f"Average ({unit_label})" if not index_100 else "Average Index",
                    line=dict(color="#A23B72", width=1.5, dash="dash"),
                    hovertemplate="%{customdata}: %{y:,.1f}<extra></extra>",
                )
            )
            fig.update_layout(
                xaxis_title="Period",
                yaxis_title=y_title,
                hovermode="x unified",
                yaxis_tickformat=",",
                height=500,
            )
            st.plotly_chart(fig, width="stretch")

            fig2 = px.bar(
                trends,
                x="period_date",
                y="transaction_count",
                title="Transaction Volume",
                labels={"transaction_count": "Transactions", "period_date": "Period"},
            )
            fig2.update_layout(height=300)
            st.plotly_chart(fig2, width="stretch")

    elif chart_mode == "Histogram":
        st.subheader("Price Distribution")
        with st.spinner("Loading price distribution..."):
            hist_data = get_histogram_data(filters)

        if hist_data.empty:
            st.warning("No data available for selected filters")
            return

        hist_data = hist_data.copy()
        hist_data["display_price"] = convert_series_fx(
            hist_data,
            "unit_price",
            currency=currency,
            fx_rates=fx_rates,
            current_fx_rate=current_fx_rate,
            use_tsubo=use_tsubo,
            is_unit_price=True,
        )
        fig = px.histogram(
            hist_data,
            x="display_price",
            nbins=50,
            title=f"Distribution of Price ({unit_label})",
            labels={"display_price": f"Price ({unit_label})", "count": "Count"},
        )
        fig.update_layout(xaxis_tickformat=",", height=500)
        st.plotly_chart(fig, width="stretch")

        stat_col1, stat_col2, stat_col3, stat_col4 = st.columns(4)
        stat_col1.metric("Sample Size", f"{len(hist_data):,}")
        stat_col2.metric("Median", f"{sym}{hist_data['display_price'].median():,.0f}")
        stat_col3.metric("Mean", f"{sym}{hist_data['display_price'].mean():,.0f}")
        stat_col4.metric("Std Dev", f"{sym}{hist_data['display_price'].std():,.0f}")

    else:  # Scatter (X vs Y)
        st.subheader(f"{scatter_y} vs {scatter_x}")
        with st.spinner("Loading scatter data..."):
            scatter_data = get_scatter_data(filters, total_matching=matching_count)

        if scatter_data.empty:
            st.warning("No data available for selected filters")
            return

        scatter_data = scatter_data.copy()
        scatter_data["display_unit_price"] = convert_series_fx(
            scatter_data,
            "unit_price",
            currency=currency,
            fx_rates=fx_rates,
            current_fx_rate=current_fx_rate,
            use_tsubo=use_tsubo,
            is_unit_price=True,
        )
        scatter_data["display_trade_price"] = convert_series_fx(
            scatter_data,
            "trade_price",
            currency=currency,
            fx_rates=fx_rates,
            current_fx_rate=current_fx_rate,
            use_tsubo=False,
            is_unit_price=False,
        )

        x_col_map = {
            "Building Age": "building_age",
            "Area (m2)": "area_m2",
            "Year Built": "building_year",
            "Transaction Year": "transaction_year",
        }
        x_col = x_col_map.get(scatter_x or "Building Age", "building_age")
        y_col = "display_unit_price" if (scatter_y or "").startswith("Price (") else "display_trade_price"

        plot_data = scatter_data.dropna(subset=[x_col, y_col])
        if x_col == "building_age":
            plot_data = plot_data[(plot_data["building_age"] >= 0) & (plot_data["building_age"] <= 60)]

        if plot_data.empty:
            st.warning("No valid data for the selected axes")
            return

        try:
            fig = px.scatter(
                plot_data,
                x=x_col,
                y=y_col,
                color="structure" if "structure" in plot_data.columns else None,
                opacity=0.35,
                trendline="ols",
                title=f"{scatter_y} vs {scatter_x}",
                labels={x_col: scatter_x, y_col: scatter_y},
            )
        except Exception:
            fig = px.scatter(
                plot_data,
                x=x_col,
                y=y_col,
                color="structure" if "structure" in plot_data.columns else None,
                opacity=0.35,
                title=f"{scatter_y} vs {scatter_x}",
                labels={x_col: scatter_x, y_col: scatter_y},
            )
        fig.update_layout(yaxis_tickformat=",", height=600)
        st.plotly_chart(fig, width="stretch")

        if len(plot_data) > 10:
            try:
                from scipy import stats

                valid = plot_data.dropna(subset=[x_col, y_col])
                if len(valid) > 10:
                    slope, _intercept, r_value, _p, _se = stats.linregress(valid[x_col], valid[y_col])
                    if x_col == "building_age":
                        st.info(
                            f"**Regression:** {scatter_y} changes by {sym}{slope:,.0f} per year of age "
                            f"(R² = {r_value**2:.3f})"
                        )
                    else:
                        st.info(f"**Regression:** R² = {r_value**2:.3f}")
            except Exception:
                pass
