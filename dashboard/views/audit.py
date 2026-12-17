"""Data Audit tab: MV-backed database coverage, quarterly completeness, and suspicious-record browser."""

import pandas as pd
import plotly.express as px
import streamlit as st

from dashboard.db import get_audit_summary, get_db_metadata, get_db_stats, run_query


def render_audit_tab() -> None:
    st.subheader("Database Status & Data Quality")

    with st.spinner("Loading database statistics..."):
        stats = get_db_stats()
        meta = get_db_metadata()

    if stats:
        col1, col2, col3, col4 = st.columns(4)
        col1.metric("Total Records", f"{stats['total_records']:,}")
        col2.metric("Latest Quarter", f"{stats['latest_year']} Q{stats['latest_quarter']}")
        col3.metric("Latest Q Records", f"{stats['latest_count']:,}")
        col4.metric("Years Covered", len(stats["yearly"]))

        if meta.get("last_ingest_at"):
            inserted_info = f" (+{meta['last_ingest_inserted']} new)" if meta.get("last_ingest_inserted") else ""
            st.caption(f"Last pipeline refresh: `{meta['last_ingest_at']}`{inserted_info}")

        st.divider()
        st.subheader("Records by Transaction Year")
        yearly_df = pd.DataFrame(stats["yearly"]).sort_values("transaction_year")
        fig = px.bar(
            yearly_df,
            x="transaction_year",
            y="count",
            labels={"transaction_year": "Year", "count": "Record Count"},
            height=380,
            title="Transactions by Year",
        )
        fig.update_layout(hovermode="x unified")
        st.plotly_chart(fig, width="stretch")

        st.divider()
        st.subheader("Transactions by Quarter (Latest 3 Years)")
        q_df = pd.DataFrame(stats["quarterly"])
        max_yr = int(q_df["transaction_year"].max())
        quarter_df = q_df[q_df["transaction_year"] >= max_yr - 2].copy()
        if not quarter_df.empty:
            quarter_df["period"] = (
                quarter_df["transaction_year"].astype(str)
                + " Q"
                + quarter_df["transaction_quarter"].astype(str)
            )
            avg_quarterly = quarter_df["count"].mean()
            threshold = avg_quarterly * 0.5
            quarter_df["status"] = quarter_df["count"].apply(
                lambda x: "⚠️ Low" if x < threshold else ("✅ Normal" if x > avg_quarterly * 0.8 else "⚡ Below avg")
            )
            fig_q = px.bar(
                quarter_df,
                x="period",
                y="count",
                color="status",
                color_discrete_map={"✅ Normal": "#2ecc71", "⚡ Below avg": "#f39c12", "⚠️ Low": "#e74c3c"},
                labels={"count": "Transaction Count", "period": "Quarter"},
                height=300,
                title="Transactions Per Quarter (detect incomplete ingests)",
            )
            fig_q.update_layout(hovermode="x unified", showlegend=False)
            st.plotly_chart(fig_q, width="stretch")

            st.dataframe(
                quarter_df[["period", "count", "status"]].rename(
                    columns={"period": "Quarter", "count": "Transactions", "status": "Status"}
                ),
                width="stretch",
                hide_index=True,
            )
            if (quarter_df["count"] < threshold).any():
                st.warning(
                    "⚠️ Some quarters have significantly fewer transactions. "
                    "This typically indicates partial publication for the most recent quarter."
                )
    else:
        st.error("Could not load database statistics")

    st.divider()
    st.subheader("Data Quality Issues")

    with st.spinner("Loading data quality info..."):
        audit = get_audit_summary()

    total_count = int(audit.get("total_records") or 0)
    flagged_count = int(audit.get("flagged_count") or 0)

    col1, col2, col3 = st.columns(3)
    col1.metric("Total Transactions", f"{total_count:,}")
    col2.metric("Flagged Records", f"{flagged_count:,}")
    col3.metric("Clean Records", f"{total_count - flagged_count:,}")

    st.subheader("Issues by Type")
    issues_df = pd.DataFrame(
        [
            {"issue_code": "Sentinel area (9999)", "count": int(audit.get("sentinel_9999") or 0)},
            {"issue_code": "Sentinel area (8888)", "count": int(audit.get("sentinel_8888") or 0)},
            {"issue_code": "Invalid area (<= 0)", "count": int(audit.get("invalid_area") or 0)},
            {"issue_code": "Extreme low price (< 1000 JPY)", "count": int(audit.get("extreme_low_price") or 0)},
        ]
    )
    st.bar_chart(issues_df.sort_values("count", ascending=True).set_index("issue_code"))
    st.dataframe(
        issues_df.rename(columns={"issue_code": "Issue Type", "count": "Records Affected"}),
        width="stretch",
        hide_index=True,
    )

    st.subheader("View Suspicious Records")
    c1, c2 = st.columns([2, 1])
    with c1:
        selected_issues = st.multiselect(
            "Filter by issue type",
            options=issues_df["issue_code"].tolist(),
            default=None,
            help="Leave empty to show all flagged records",
        )
    with c2:
        limit_records = st.number_input("Show up to N records", min_value=10, max_value=1000, value=50, step=10)

    issue_conditions = {
        "Sentinel area (9999)": "t.area_m2 = 9999",
        "Sentinel area (8888)": "t.area_m2 = 8888",
        "Invalid area (<= 0)": "t.area_m2 <= 0",
        "Extreme low price (< 1000 JPY)": "t.trade_price < 1000",
    }
    if selected_issues:
        chosen = [issue_conditions[i] for i in selected_issues if i in issue_conditions]
        where_clause = " WHERE (" + " OR ".join(chosen) + ")" if chosen else ""
    else:
        where_clause = " WHERE (t.area_m2 IN (9999, 8888) OR t.area_m2 <= 0 OR t.trade_price < 1000)"

    view_query = f"""
        SELECT
            t.id, t.prefecture_code, t.district_name, t.property_type_raw,
            t.trade_price, t.unit_price, t.area_m2, t.building_year,
            CASE
                WHEN t.area_m2 = 9999 THEN 'Sentinel area (9999)'
                WHEN t.area_m2 = 8888 THEN 'Sentinel area (8888)'
                WHEN t.area_m2 <= 0 THEN 'Invalid area (<= 0)'
                WHEN t.trade_price < 1000 THEN 'Extreme low price (< 1000 JPY)'
            END as issue_code
        FROM transactions t
        {where_clause}
        ORDER BY t.id DESC
        LIMIT %s
    """
    with st.spinner(f"Loading up to {int(limit_records)} suspicious records..."):
        suspicious_df = run_query(view_query, (int(limit_records),))

    if not suspicious_df.empty:
        st.write(f"Showing {len(suspicious_df)} records")
        display_sus = suspicious_df.copy()
        display_sus["Price"] = display_sus["trade_price"].apply(lambda x: f"¥{x:,.0f}" if pd.notna(x) else "N/A")
        display_sus["Unit Price"] = display_sus["unit_price"].apply(lambda x: f"¥{x:,.0f}" if pd.notna(x) else "N/A")
        display_sus["Area (m2)"] = display_sus["area_m2"].apply(lambda x: f"{x:.1f}" if pd.notna(x) else "N/A")
        st.dataframe(
            display_sus[
                ["prefecture_code", "district_name", "property_type_raw", "Price", "Unit Price", "Area (m2)", "building_year", "issue_code"]
            ].rename(
                columns={
                    "prefecture_code": "Pref",
                    "district_name": "District",
                    "property_type_raw": "Type",
                    "building_year": "Year Built",
                    "issue_code": "Issue",
                }
            ),
            width="stretch",
            height=500,
        )
        st.download_button(
            label="📥 Download Suspicious Records (CSV)",
            data=suspicious_df[
                ["id", "prefecture_code", "district_name", "property_type_raw", "trade_price", "unit_price", "area_m2", "building_year", "issue_code"]
            ].to_csv(index=False),
            file_name=f"suspicious_transactions_{pd.Timestamp.now().strftime('%Y%m%d')}.csv",
            mime="text/csv",
        )
    else:
        st.info("No suspicious records found matching the selected criteria")

    st.divider()
    st.markdown(
        """
        **About Data Quality Flags (Excluded by Default):**
        - **Sentinel area (9999 / 8888)**: Placeholder values used in raw MLIT records to indicate undisclosed large areas.
        - **Invalid area (<= 0)**: Missing or non-positive floor/land area.
        - **Extreme low price (< 1000 JPY)**: Likely data entry error.

        **NOT Flagged (Considered Valid):**
        - Any positive unit price up to ¥50M/m² (ultra-prime central Tokyo properties).
        - Unit prices < ¥500/m² (valid for agricultural and forest land).
        - Missing `municipality_code` with `district_name` populated (normal for parts of Hokkaido in MLIT data).
        """
    )
