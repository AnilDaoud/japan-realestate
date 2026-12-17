"""Valuation tab: IQR valuation with time-adjustment, listing check, fixed depreciation, hedonic OLS, escaped HTML report."""

from datetime import datetime
import html
from typing import Any, Dict, List

import numpy as np
import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.config import GITHUB_REPO_URL, M2_TO_TSUBO
from dashboard.db import get_districts, run_query
from dashboard.formatting import convert_scalar_price, format_price, get_unit_label


def generate_valuation_pdf(valuation_data: Dict[str, Any], comparables: pd.DataFrame | None = None) -> str:
    """Generate an HTML-escaped printable valuation report (including comparables)."""
    esc = lambda v: html.escape(str(v)) if v is not None else "N/A"
    sym = esc(valuation_data.get("currency_symbol", "¥"))
    unit_lbl = esc(valuation_data.get("unit_label", "¥/m2"))

    comp_rows_html = ""
    if comparables is not None and not comparables.empty:
        rows_parts: List[str] = []
        for _, r in comparables.head(10).iterrows():
            yr_str = str(int(r["transaction_year"])) if pd.notna(r.get("transaction_year")) else "N/A"
            q_str = f"Q{int(r['transaction_quarter'])}" if pd.notna(r.get("transaction_quarter")) else ""
            rows_parts.append(
                "<tr>"
                f"<td>{yr_str} {q_str}</td>"
                f"<td>{esc(r.get('district_name') or '—')}</td>"
                f"<td>{float(r['area_m2']):.1f} m²</td>"
                f"<td>{esc(int(r['building_age']) if pd.notna(r.get('building_age')) else 'N/A')} yr</td>"
                f"<td>{sym}{float(r['display_unit_price']):,.0f}</td>"
                f"<td>{sym}{float(r['display_trade_price']):,.0f}</td>"
                "</tr>"
            )
        comp_rows_html = f"""
        <div class="section">
            <h2>Recent Comparable Transactions (Top 10)</h2>
            <table>
                <tr><th>Period</th><th>District</th><th>Area</th><th>Age</th><th>Unit Price ({unit_lbl})</th><th>Total Price</th></tr>
                {''.join(rows_parts)}
            </table>
        </div>
        """

    listing_html = ""
    if valuation_data.get("listing_price"):
        listing_html = f"""
        <div class="section">
            <h2>Listing Analysis</h2>
            <table>
                <tr><th>Listing Price</th><td>{sym}{valuation_data.get('listing_price', 0):,.0f}</td></tr>
                <tr><th>Listing Unit Price</th><td>{sym}{valuation_data.get('listing_price_unit', 0):,.0f} ({unit_lbl})</td></tr>
                <tr><th>Difference from Market</th><td>{sym}{valuation_data.get('price_diff', 0):+,.0f} ({valuation_data.get('price_diff_pct', 0):+.1f}%)</td></tr>
                <tr><th>Price Percentile</th><td>{valuation_data.get('percentile', 0):.0f}%</td></tr>
            </table>
        </div>
        """

    area_val = float(valuation_data.get("area", 0) or 0)
    return f"""
    <!DOCTYPE html>
    <html>
    <head>
        <meta charset="UTF-8">
        <title>Property Valuation Report</title>
        <style>
            body {{ font-family: Arial, sans-serif; margin: 40px; line-height: 1.6; }}
            .header {{ text-align: center; border-bottom: 2px solid #333; padding-bottom: 20px; margin-bottom: 30px; }}
            .header h1 {{ color: #2E86AB; margin-bottom: 5px; }}
            .section {{ margin-bottom: 25px; }}
            .section h2 {{ color: #333; border-bottom: 1px solid #ddd; padding-bottom: 5px; }}
            table {{ width: 100%; border-collapse: collapse; margin: 15px 0; }}
            th, td {{ padding: 8px 10px; text-align: left; border-bottom: 1px solid #ddd; }}
            th {{ background-color: #f5f5f5; }}
            .highlight {{ background-color: #e8f4f8; font-weight: bold; }}
            .verdict {{ font-size: 1.3em; padding: 15px; border-radius: 8px; text-align: center; margin: 20px 0; }}
            .verdict.good {{ background-color: #d4edda; color: #155724; }}
            .verdict.fair {{ background-color: #fff3cd; color: #856404; }}
            .verdict.high {{ background-color: #f8d7da; color: #721c24; }}
            .footer {{ margin-top: 40px; padding-top: 20px; border-top: 1px solid #ddd; font-size: 0.9em; color: #666; }}
            .disclaimer {{ font-size: 0.8em; color: #999; margin-top: 30px; }}
            @media print {{ body {{ margin: 20px; }} }}
        </style>
    </head>
    <body>
        <div class="header">
            <h1>🏠 Property Valuation Report</h1>
            <p>Generated on {datetime.now().strftime('%Y-%m-%d %H:%M')}</p>
        </div>

        <div class="section">
            <h2>Property Details</h2>
            <table>
                <tr><th>Location</th><td>{esc(valuation_data.get('location'))}</td></tr>
                <tr><th>District</th><td>{esc(valuation_data.get('district'))}</td></tr>
                <tr><th>Property Type</th><td>{esc(valuation_data.get('property_type'))}</td></tr>
                <tr><th>Area</th><td>{area_val:.1f} m2 ({area_val * M2_TO_TSUBO:.1f} tsubo)</td></tr>
                <tr><th>Year Built</th><td>{esc(valuation_data.get('building_year'))}</td></tr>
                <tr><th>Building Age</th><td>{esc(valuation_data.get('building_age'))} years</td></tr>
                <tr><th>Layout</th><td>{esc(valuation_data.get('floor_plan'))}</td></tr>
            </table>
        </div>

        <div class="section">
            <h2>Valuation Summary (IQR Range, Time-Adjusted)</h2>
            <div class="verdict {esc(valuation_data.get('verdict_class', 'fair'))}">
                {esc(valuation_data.get('verdict', 'Fair Price'))}
            </div>
            <table>
                <tr class="highlight"><th>Estimated Market Value (Median)</th><td>{sym}{valuation_data.get('estimated_value', 0):,.0f}</td></tr>
                <tr><th>Low Estimate (p25)</th><td>{sym}{valuation_data.get('low_estimate', 0):,.0f}</td></tr>
                <tr><th>High Estimate (p75)</th><td>{sym}{valuation_data.get('high_estimate', 0):,.0f}</td></tr>
                <tr><th>Median Unit Price ({unit_lbl})</th><td>{sym}{valuation_data.get('median_unit_price', 0):,.0f}</td></tr>
                <tr><th>Comparable Transactions</th><td>{int(valuation_data.get('comparable_count', 0))}</td></tr>
            </table>
        </div>

        {listing_html}
        {comp_rows_html}

        <div class="section">
            <h2>Market Context</h2>
            <p>Based on <strong>{int(valuation_data.get('comparable_count', 0))}</strong> comparable
            transactions in <strong>{esc(valuation_data.get('location', 'the selected area'))}</strong> from the
            past 3 years, time-adjusted to the latest quarter in the ward.</p>
        </div>

        <div class="disclaimer">
            <p><strong>Disclaimer:</strong> Informational purposes only; not professional appraisal advice.</p>
        </div>

        <div class="footer">
            <p>Data source: MLIT Real Estate Information Library (国土交通省不動産情報ライブラリ)</p>
            <p>Report generated by Japan Real Estate Analytics | <a href="{GITHUB_REPO_URL}">{GITHUB_REPO_URL}</a></p>
        </div>
    </body>
    </html>
    """


def render_valuation_tab(filters: Dict[str, Any], ctx: Dict[str, Any]) -> None:
    st.subheader("Property Valuation")

    municipality_options = ctx["municipality_options"]
    property_type_list = ctx["property_type_list"]
    max_year = ctx["max_year"]
    max_build_input_year = max(max_year, datetime.now().year)
    currency = ctx["currency"]
    use_tsubo = ctx["use_tsubo"]
    current_fx_rate = ctx["current_fx_rate"]
    unit_label = get_unit_label(currency, use_tsubo)

    valuation_mode = st.radio(
        "Mode",
        options=["Estimate Value", "Check Listing Price", "Track Depreciation"],
        horizontal=True,
        key="valuation_mode",
    )

    val_col1, val_col2 = st.columns(2)

    with val_col1:
        st.markdown("##### Property Details")

        muni_choices = [""] + list(municipality_options.keys())
        sidebar_muni_default = (
            ctx["selected_municipalities"][0]
            if ctx["selected_municipalities"] and ctx["selected_municipalities"][0] in municipality_options
            else ""
        )
        if "val_municipality" not in st.session_state or st.session_state["val_municipality"] not in muni_choices:
            st.session_state["val_municipality"] = sidebar_muni_default

        val_municipality = st.selectbox(
            "Ward / City",
            options=muni_choices,
            key="val_municipality",
        )

        if valuation_mode != "Track Depreciation":
            district_choices = [""]
            if val_municipality and val_municipality in municipality_options:
                dist_df = get_districts([municipality_options[val_municipality]])
                if not dist_df.empty:
                    district_choices.extend(dist_df["district_name"].tolist())
            val_district = st.selectbox(
                "District / Chome (optional)",
                options=district_choices,
                key="val_district_select",
            )
            val_property_type = st.selectbox(
                "Property Type",
                options=property_type_list,
                key="val_property_type",
            )
        else:
            val_district = ""
            val_property_type = "Pre-owned Condominiums, etc."

        if valuation_mode == "Check Listing Price":
            val_listing_price = st.number_input(
                "Listing Price (¥)",
                min_value=1_000_000,
                max_value=2_000_000_000,
                value=50_000_000,
                step=1_000_000,
                format="%d",
                key="val_listing_price",
            )
        else:
            val_listing_price = None

        if valuation_mode == "Track Depreciation":
            dep_min_yr = min(ctx.get("min_year", 2005), max_year)
            dep_max_yr = max(dep_min_yr, max_year)
            if dep_min_yr == dep_max_yr:
                dep_purchase_year = dep_min_yr
                st.caption(f"Year Purchased: **{dep_purchase_year}**")
            else:
                dep_purchase_year = st.number_input(
                    "Year Purchased",
                    min_value=dep_min_yr,
                    max_value=dep_max_yr,
                    value=min(max(2015, dep_min_yr), dep_max_yr),
                    step=1,
                    key="dep_purchase_year",
                )
            dep_purchase_price = st.number_input(
                "Purchase Price (¥)",
                min_value=1_000_000,
                max_value=2_000_000_000,
                value=50_000_000,
                step=1_000_000,
                format="%d",
                key="dep_purchase_price",
            )

        val_area = st.number_input(
            "Area (m2)",
            min_value=10.0,
            max_value=500.0,
            value=60.0,
            step=5.0,
            key="val_area",
        )

        val_building_year = st.number_input(
            "Year Built",
            min_value=1960,
            max_value=max_build_input_year,
            value=min(2010, max_build_input_year),
            step=1,
            key="val_building_year",
        )

        if valuation_mode != "Track Depreciation":
            val_floor_plan = st.selectbox(
                "Layout (optional)",
                options=["", "1K", "1DK", "1LDK", "2K", "2DK", "2LDK", "3K", "3DK", "3LDK", "4LDK+"],
                key="val_floor_plan",
            )
        else:
            val_floor_plan = ""

        btn_label = {
            "Estimate Value": "💰 Estimate Value",
            "Check Listing Price": "🔍 Check Listing",
            "Track Depreciation": "📉 Calculate Depreciation",
        }[valuation_mode]
        action_button = st.button(btn_label, type="primary", width="stretch")

    with val_col2:
        heading = {
            "Estimate Value": "##### Estimated Value",
            "Check Listing Price": "##### Market Comparison",
            "Track Depreciation": "##### Estimated Current Value (Market + Aging)",
        }[valuation_mode]
        st.markdown(heading)

        if not action_button:
            prompts = {
                "Estimate Value": "👈 Enter property details and click **Estimate Value**",
                "Check Listing Price": "👈 Enter listing details and click **Check Listing**",
                "Track Depreciation": "👈 Enter your property details and click **Calculate Depreciation**",
            }
            st.info(prompts[valuation_mode])
            return

        if not val_municipality:
            st.warning("Please select a Ward/City")
            return

        val_muni_code = municipality_options[val_municipality]
        current_year = max_year
        building_age = max(0, current_year - val_building_year)

        # ------------------------------------------------------------------
        # TRACK DEPRECIATION (Market Trend + Empirical Building Aging)
        # ------------------------------------------------------------------
        if valuation_mode == "Track Depreciation":
            age_at_purchase = max(0, int(dep_purchase_year) - int(val_building_year))
            age_now = max(0, int(max_year) - int(val_building_year))

            # 1. Market trend for same-age cohorts (±7 years around age_at_purchase)
            dep_query = """
                SELECT
                    t.transaction_year,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)::INTEGER as median_price_m2,
                    COUNT(*) as count
                FROM transactions t
                WHERE t.municipality_code = %s
                  AND t.property_type_raw = 'Pre-owned Condominiums, etc.'
                  AND t.unit_price IS NOT NULL AND t.unit_price > 0 AND t.unit_price < 50000000
                  AND t.area_m2 BETWEEN %s AND %s
                  AND t.area_m2 NOT IN (9999, 8888) AND t.trade_price >= 1000
                  AND t.building_year IS NOT NULL
                  AND (t.transaction_year - t.building_year) BETWEEN %s AND %s
                GROUP BY t.transaction_year
                HAVING COUNT(*) >= 5
                ORDER BY t.transaction_year
            """
            dep_params = [
                val_muni_code,
                val_area * 0.7,
                val_area * 1.3,
                max(0, age_at_purchase - 7),
                age_at_purchase + 7,
            ]

            # 2. Cross-sectional empirical aging factor in recent transactions (age_now vs age_at_purchase)
            aging_query = """
                SELECT
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                        FILTER (WHERE (t.transaction_year - t.building_year) BETWEEN %s AND %s) as price_at_purchase_age,
                    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price)
                        FILTER (WHERE (t.transaction_year - t.building_year) BETWEEN %s AND %s) as price_at_current_age
                FROM transactions t
                WHERE t.municipality_code = %s
                  AND t.property_type_raw = 'Pre-owned Condominiums, etc.'
                  AND t.transaction_year >= %s
                  AND t.unit_price IS NOT NULL AND t.unit_price > 0 AND t.unit_price < 50000000
                  AND t.area_m2 NOT IN (9999, 8888) AND t.trade_price >= 1000
                  AND t.building_year IS NOT NULL
            """
            aging_params = [
                max(0, age_at_purchase - 4),
                age_at_purchase + 4,
                max(0, age_now - 4),
                age_now + 4,
                val_muni_code,
                max_year - 3,
            ]

            with st.spinner("Calculating market & aging depreciation..."):
                dep_data = run_query(dep_query, dep_params)
                aging_df = run_query(aging_query, aging_params)

            if dep_data.empty or len(dep_data) < 2:
                st.warning("Not enough comparable transactions found. Try a different ward or area.")
                return

            purchase_row = dep_data[dep_data["transaction_year"] == dep_purchase_year]
            current_row = dep_data[dep_data["transaction_year"] == max_year]
            if purchase_row.empty or current_row.empty:
                st.warning("Not enough data for the purchase year or latest year. Try adjusting parameters.")
                return

            purchase_mkt = float(purchase_row["median_price_m2"].iloc[0])
            current_mkt = float(current_row["median_price_m2"].iloc[0])
            market_factor = current_mkt / purchase_mkt

            aging_factor = 1.0
            if not aging_df.empty:
                p_old = aging_df["price_at_purchase_age"].iloc[0]
                p_new = aging_df["price_at_current_age"].iloc[0]
                if p_old and p_new and float(p_old) > 0:
                    aging_factor = float(p_new) / float(p_old)

            combined_factor = market_factor * aging_factor
            estimated_current = dep_purchase_price * combined_factor
            value_change = estimated_current - dep_purchase_price
            value_change_pct = (combined_factor - 1.0) * 100.0
            market_pct = (market_factor - 1.0) * 100.0
            aging_pct = (aging_factor - 1.0) * 100.0

            fmt_tot = lambda v: format_price(v, currency=currency, use_tsubo=False, current_fx_rate=current_fx_rate, is_unit_price=False)
            fmt_u = lambda v: format_price(v, currency=currency, use_tsubo=use_tsubo, current_fx_rate=current_fx_rate, is_unit_price=True)

            if value_change >= 0:
                st.success(f"### {fmt_tot(estimated_current)}")
                st.caption(f"Net appreciation: {fmt_tot(value_change)} ({value_change_pct:+.1f}%)")
            else:
                st.error(f"### {fmt_tot(estimated_current)}")
                st.caption(f"Net change: {fmt_tot(value_change)} ({value_change_pct:+.1f}%)")

            st.markdown(
                f"""
                | Metric | Value |
                |--------|-------|
                | **Purchase Price** | {fmt_tot(dep_purchase_price)} |
                | **Estimated Current Value** | {fmt_tot(estimated_current)} |
                | **Net Change** | {value_change_pct:+.1f}% |
                | **Market Appreciation Effect** | {market_pct:+.1f}% (same-age cohort trend) |
                | **Building Aging Effect** | {aging_pct:+.1f}% ({age_at_purchase}yr → {age_now}yr) |
                | **Cohort {unit_label} ({dep_purchase_year})** | {fmt_u(purchase_mkt)} |
                | **Cohort {unit_label} ({max_year})** | {fmt_u(current_mkt)} |
                """
            )

            st.divider()
            dep_plot = dep_data.copy()
            dep_plot["display_price"] = dep_plot["median_price_m2"].apply(
                lambda v: convert_scalar_price(v, currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo)
            )
            fig = px.line(
                dep_plot,
                x="transaction_year",
                y="display_price",
                markers=True,
                title=f"Same-Age Cohort Trend ({unit_label})",
                labels={"display_price": unit_label, "transaction_year": "Year"},
            )
            fig.add_vline(x=dep_purchase_year, line_dash="dash", line_color="green", annotation_text="Purchased")
            fig.add_vline(x=max_year, line_dash="dash", line_color="blue", annotation_text="Latest")
            fig.update_layout(yaxis_tickformat=",", height=340)
            st.plotly_chart(fig, width="stretch")
            return

        # ------------------------------------------------------------------
        # ESTIMATE VALUE & CHECK LISTING PRICE (IQR + Time Adjustment)
        # ------------------------------------------------------------------
        comp_query = """
            SELECT
                t.trade_price,
                t.unit_price,
                t.area_m2,
                t.building_year,
                (t.transaction_year - t.building_year) as building_age,
                t.floor_plan,
                t.district_name,
                t.renovation,
                t.transaction_year,
                t.transaction_quarter
            FROM transactions t
            WHERE t.municipality_code = %s
              AND t.property_type_raw = %s
              AND t.unit_price IS NOT NULL AND t.unit_price > 0 AND t.unit_price < 50000000
              AND t.area_m2 NOT IN (9999, 8888) AND t.trade_price >= 1000
              AND t.transaction_year BETWEEN %s AND %s
              AND t.area_m2 BETWEEN %s AND %s
        """
        comp_params: List[Any] = [
            val_muni_code,
            val_property_type,
            current_year - 3,
            current_year,
            val_area * 0.7,
            val_area * 1.3,
        ]
        if val_building_year > 0:
            comp_query += " AND t.building_year IS NOT NULL AND (t.transaction_year - t.building_year) BETWEEN %s AND %s"
            comp_params.extend([max(0, building_age - 10), building_age + 10])
        if val_floor_plan:
            comp_query += " AND t.floor_plan = %s"
            comp_params.append(val_floor_plan)
        if val_district:
            comp_query += " AND t.district_name = %s"
            comp_params.append(val_district)
        comp_query += " ORDER BY t.transaction_year DESC, t.transaction_quarter DESC LIMIT 200"

        # Ward quarterly index to time-adjust older comparables to the latest quarter
        ward_idx_query = """
            SELECT
                t.transaction_year,
                t.transaction_quarter,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY t.unit_price) as ward_median
            FROM transactions t
            WHERE t.municipality_code = %s
              AND t.property_type_raw = %s
              AND t.unit_price IS NOT NULL AND t.unit_price > 0 AND t.unit_price < 50000000
              AND t.transaction_year BETWEEN %s AND %s
              AND t.transaction_quarter IS NOT NULL
            GROUP BY t.transaction_year, t.transaction_quarter
            ORDER BY t.transaction_year DESC, t.transaction_quarter DESC NULLS LAST
        """

        with st.spinner("Finding and time-adjusting comparable properties..."):
            comparables = run_query(comp_query, comp_params)
            ward_idx = run_query(ward_idx_query, [val_muni_code, val_property_type, current_year - 3, current_year])

        if comparables.empty or len(comparables) < 3:
            st.warning(f"Only {len(comparables)} comparable transactions found. Try adjusting criteria.")
            st.info("Tips: Remove layout or district filter, or adjust area/year range.")
            return

        comparables = comparables.copy()
        # Time-adjust each comparable to the latest quarter in the ward index
        if not ward_idx.empty and ward_idx["ward_median"].iloc[0]:
            latest_ward_med = float(ward_idx["ward_median"].iloc[0])
            idx_map = {
                (int(r["transaction_year"]), int(r["transaction_quarter"])): float(r["ward_median"])
                for _, r in ward_idx.iterrows()
                if r["ward_median"] and pd.notna(r["transaction_quarter"])
            }
            adj_factors = [
                (latest_ward_med / idx_map[(int(y), int(q))])
                if pd.notna(y) and pd.notna(q) and idx_map.get((int(y), int(q)))
                else 1.0
                for y, q in zip(comparables["transaction_year"], comparables["transaction_quarter"])
            ]
            comparables["adj_unit_price"] = comparables["unit_price"].astype(float) * np.array(adj_factors)
        else:
            comparables["adj_unit_price"] = comparables["unit_price"].astype(float)

        p25_jpy = float(comparables["adj_unit_price"].quantile(0.25))
        median_jpy = float(comparables["adj_unit_price"].quantile(0.50))
        p75_jpy = float(comparables["adj_unit_price"].quantile(0.75))

        est_jpy = median_jpy * val_area
        low_jpy = p25_jpy * val_area
        high_jpy = p75_jpy * val_area

        fmt_tot = lambda v: format_price(v, currency=currency, use_tsubo=False, current_fx_rate=current_fx_rate, is_unit_price=False)
        fmt_u = lambda v: format_price(v, currency=currency, use_tsubo=use_tsubo, current_fx_rate=current_fx_rate, is_unit_price=True)

        if valuation_mode == "Estimate Value":
            st.metric(
                "Estimated Market Value",
                fmt_tot(est_jpy),
                help="Time-adjusted p50 median unit price × area; Low/High use p25–p75 IQR.",
            )
            st.markdown(
                f"""
                | Metric | Value |
                |--------|-------|
                | **Low Estimate (p25)** | {fmt_tot(low_jpy)} |
                | **Median Estimate (p50)** | {fmt_tot(est_jpy)} |
                | **High Estimate (p75)** | {fmt_tot(high_jpy)} |
                | **Median ({unit_label})** | {fmt_u(median_jpy)} |
                | **Comparable Transactions** | {len(comparables)} |
                """
            )
            verdict_text = "Estimated Market Value"
            verdict_class = "fair"
            listing_conv = price_diff_conv = price_diff_pct = percentile = listing_unit_conv = None
        else:
            listing_unit_jpy = val_listing_price / val_area
            price_diff_jpy = val_listing_price - est_jpy
            price_diff_pct = (price_diff_jpy / est_jpy) * 100.0
            percentile = float((comparables["adj_unit_price"] < listing_unit_jpy).mean() * 100.0)

            if price_diff_pct < -15:
                verdict, verdict_detail, verdict_class = "🟢 **UNDERPRICED**", "Significantly below market value", "good"
            elif price_diff_pct < -5:
                verdict, verdict_detail, verdict_class = "🟢 **GOOD VALUE**", "Below market median", "good"
            elif price_diff_pct < 5:
                verdict, verdict_detail, verdict_class = "🟡 **FAIR PRICE**", "Around market value", "fair"
            elif price_diff_pct < 15:
                verdict, verdict_detail, verdict_class = "🟠 **ABOVE MARKET**", "Above market median", "fair"
            else:
                verdict, verdict_detail, verdict_class = "🔴 **OVERPRICED**", "Significantly above market value", "high"

            st.markdown(f"### {verdict}")
            st.caption(verdict_detail)
            st.markdown(
                f"""
                | Metric | Value |
                |--------|-------|
                | **Listing Price** | {fmt_tot(val_listing_price)} |
                | **Listing ({unit_label})** | {fmt_u(listing_unit_jpy)} |
                | **Market Median ({unit_label})** | {fmt_u(median_jpy)} |
                | **Fair Value Estimate** | {fmt_tot(est_jpy)} |
                | **Difference** | {fmt_tot(price_diff_jpy)} ({price_diff_pct:+.1f}%) |
                | **Price Percentile** | {percentile:.0f}% |
                | **Comparables Found** | {len(comparables)} |
                """
            )
            verdict_text = verdict.replace("🟢 ", "").replace("🟡 ", "").replace("🟠 ", "").replace("🔴 ", "").replace("**", "")
            listing_conv = convert_scalar_price(val_listing_price, currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False)
            listing_unit_conv = convert_scalar_price(listing_unit_jpy, currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo)
            price_diff_conv = convert_scalar_price(price_diff_jpy, currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False)

        # Comparable table & histogram in active currency/unit
        comparables["display_unit_price"] = comparables["adj_unit_price"].apply(
            lambda v: convert_scalar_price(v, currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo)
        )
        comparables["display_trade_price"] = comparables["trade_price"].apply(
            lambda v: convert_scalar_price(v, currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False)
        )

        st.divider()
        st.markdown("##### Recent Comparable Sales (Time-Adjusted)")
        display_data = comparables[
            ["transaction_year", "transaction_quarter", "district_name", "area_m2", "building_age", "display_unit_price", "display_trade_price"]
        ].head(10).copy()
        sym = "¥" if currency == "JPY" else {"USD": "$", "EUR": "€", "GBP": "£"}.get(currency, "¥")
        display_data.columns = ["Year", "Quarter", "District", "Area (m2)", "Age (yr)", f"Adj {unit_label}", f"Total ({currency})"]

        st.dataframe(
            display_data.style.format(
                {
                    "Area (m2)": "{:.1f}",
                    "Age (yr)": "{:.0f}",
                    f"Adj {unit_label}": f"{sym}{{:,.0f}}",
                    f"Total ({currency})": f"{sym}{{:,.0f}}",
                },
                na_rep="N/A",
            ),
            width="stretch",
            height=330,
        )

        med_disp = convert_scalar_price(median_jpy, currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo)
        fig = px.histogram(
            comparables,
            x="display_unit_price",
            nbins=20,
            title=f"Time-Adjusted Distribution of Comparable Properties ({unit_label})",
            labels={"display_unit_price": f"Unit Price ({unit_label})"},
        )
        fig.add_vline(x=med_disp, line_dash="dash", line_color="green", annotation_text=f"Median: {sym}{med_disp:,.0f}")
        if valuation_mode == "Check Listing Price":
            list_disp = convert_scalar_price(val_listing_price / val_area, currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo)
            fig.add_vline(x=list_disp, line_dash="solid", line_color="red", line_width=3, annotation_text=f"Listing: {sym}{list_disp:,.0f}")
        fig.update_layout(height=300, xaxis_tickformat=",")
        st.plotly_chart(fig, width="stretch")

        # Optional Hedonic OLS breakdown when n >= 25
        if len(comparables) >= 25:
            with st.expander("📐 Hedonic Price Drivers (OLS on Comparables)"):
                try:
                    import statsmodels.api as sm

                    ols_df = comparables[["display_unit_price", "building_age", "area_m2", "renovation"]].dropna(
                        subset=["display_unit_price", "building_age", "area_m2"]
                    ).copy()
                    ols_df["is_renovated"] = (ols_df["renovation"] == "Done").astype(int)
                    if len(ols_df) >= 20:
                        X = sm.add_constant(ols_df[["building_age", "area_m2", "is_renovated"]].astype(float))
                        y = ols_df["display_unit_price"].astype(float)
                        model = sm.OLS(y, X).fit()
                        st.caption(f"R² = {model.rsquared:.2f} across {len(ols_df)} comparables ({unit_label})")
                        coef_df = pd.DataFrame(
                            {
                                "Factor": ["Building Age (+1 yr)", "Floor Area (+1 m²)", "Renovated (Done)"],
                                f"Impact ({unit_label})": [
                                    model.params.get("building_age", 0.0),
                                    model.params.get("area_m2", 0.0),
                                    model.params.get("is_renovated", 0.0),
                                ],
                                "p-value": [
                                    model.pvalues.get("building_age", 1.0),
                                    model.pvalues.get("area_m2", 1.0),
                                    model.pvalues.get("is_renovated", 1.0),
                                ],
                            }
                        )
                        st.dataframe(
                            coef_df.style.format({f"Impact ({unit_label})": f"{sym}{{:+,.0f}}", "p-value": "{:.3f}"}),
                            width="stretch",
                            hide_index=True,
                        )
                    else:
                        st.info("Not enough comparables with complete age/area fields for hedonic OLS.")
                except Exception as exc:
                    st.info(f"Hedonic OLS unavailable: {exc}")

        st.divider()
        valuation_pdf_data: Dict[str, Any] = {
            "location": val_municipality,
            "district": val_district or "Not specified",
            "property_type": val_property_type,
            "area": val_area,
            "building_year": val_building_year,
            "building_age": building_age,
            "floor_plan": val_floor_plan or "Not specified",
            "currency_symbol": sym,
            "unit_label": unit_label,
            "median_unit_price": convert_scalar_price(median_jpy, currency=currency, current_fx_rate=current_fx_rate, use_tsubo=use_tsubo),
            "estimated_value": convert_scalar_price(est_jpy, currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False),
            "low_estimate": convert_scalar_price(low_jpy, currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False),
            "high_estimate": convert_scalar_price(high_jpy, currency=currency, current_fx_rate=current_fx_rate, is_unit_price=False),
            "comparable_count": len(comparables),
            "verdict": verdict_text,
            "verdict_class": verdict_class,
        }
        if valuation_mode == "Check Listing Price":
            valuation_pdf_data.update(
                {
                    "listing_price": listing_conv,
                    "listing_price_unit": listing_unit_conv,
                    "price_diff": price_diff_conv,
                    "price_diff_pct": price_diff_pct,
                    "percentile": percentile,
                }
            )

        pdf_html = generate_valuation_pdf(valuation_pdf_data, comparables=comparables)
        st.download_button(
            label="📄 Download Valuation Report (HTML)",
            data=pdf_html,
            file_name=f"valuation_report_{val_municipality}_{datetime.now().strftime('%Y%m%d')}.html",
            mime="text/html",
            help="Open in browser and use Print → Save as PDF.",
        )
