# -*- coding: utf-8 -*-
"""
MLIT Real Estate Dashboard
==========================
Slim Streamlit entrypoint for Japan Real Estate Analytics.

Run: streamlit run app.py --server.port=9001
"""

import json
import logging
import time
from typing import Any, Dict, List

import streamlit as st
import streamlit.components.v1 as components

from dashboard.config import (
    COFFEE_URL,
    FILTER_DRIVEN_TABS,
    GITHUB_REPO_URL,
    TAB_LABELS,
    TAB_NAMES,
)
from dashboard.db import get_total_transactions, has_transactions
from dashboard.formatting import format_price, get_matomo_visitors, get_unit_label
from dashboard.queries import get_latest_median_and_yoy, get_period_summary_stats
from dashboard.sidebar import render_sidebar
from dashboard.url_state import encode_share_query, get_current_tab_index
from dashboard.views.api_mcp import render_api_mcp_tab
from dashboard.views.areas import render_areas_tab
from dashboard.views.audit import render_audit_tab
from dashboard.views.charts import render_charts_tab
from dashboard.views.cohorts import render_cohorts_tab
from dashboard.views.district import render_district_tab
from dashboard.views.insights import render_insights_tab
from dashboard.views.snapshot import render_snapshot_tab
from dashboard.views.valuation import render_valuation_tab


class _UTCFormatter(logging.Formatter):
    converter = time.gmtime


def configure_logging() -> None:
    """Configure harmonized ISO-8601 UTC logging (YYYY-MM-DDTHH:MM:SSZ LEVEL <msg>)."""
    handler = logging.StreamHandler()
    handler.setFormatter(
        _UTCFormatter("%(asctime)s %(levelname)s %(message)s", datefmt="%Y-%m-%dT%H:%M:%SZ")
    )
    logging.basicConfig(level=logging.INFO, handlers=[handler], force=True)


configure_logging()

st.set_page_config(
    page_title="Japan Real Estate Analytics",
    page_icon="🏠",
    layout="wide",
)


def _on_tab_change() -> None:
    selected = st.session_state.main_nav
    tab_idx = TAB_LABELS.index(selected)
    st.query_params["tab"] = TAB_NAMES[tab_idx]


def _active_filter_badges(filters: Dict[str, Any], ctx: Dict[str, Any]) -> List[str]:
    badges: List[str] = [f"Prefecture: {ctx['prefecture_name']}"]
    if ctx["selected_municipalities"]:
        munis = ctx["selected_municipalities"]
        badges.append(f"Areas: {', '.join(munis[:3])}{'…' if len(munis) > 3 else ''}")
    if filters.get("districts"):
        badges.append(f"Districts: {len(filters['districts'])}")
    if filters.get("property_types"):
        badges.append(f"Types: {', '.join(filters['property_types'])}")
    if filters.get("structures"):
        badges.append(f"Structure: {', '.join(filters['structures'])}")
    if filters.get("floor_plans"):
        badges.append(f"Layout: {', '.join(filters['floor_plans'])}")
    if filters.get("area_range"):
        badges.append(f"Area: {filters['area_range'][0]}–{filters['area_range'][1]}m²")
    if filters.get("price_range"):
        badges.append(f"Price: ¥{filters['price_range'][0]}–{filters['price_range'][1]}M")
    if filters.get("price_m2_range"):
        badges.append(f"Unit: ¥{filters['price_m2_range'][0]}–{filters['price_m2_range'][1]}万/m²")
    if filters.get("building_year_range"):
        badges.append(f"Built: {filters['building_year_range'][0]}–{filters['building_year_range'][1]}")
    if filters.get("quality_filter") != "exclude_critical":
        badges.append(f"Quality: {filters['quality_filter']}")
    return badges


# Guard against an empty database before rendering filter widgets
if not has_transactions():
    st.info(
        "**The database is empty.**\n\n"
        "Import your data backup or ingest fresh data from the MLIT API:\n\n"
        "```bash\n"
        "docker exec -i japan-realestate-db psql -U postgres -d mlit_realestate < backup.sql\n"
        "```\n\n"
        "or\n\n"
        "```bash\n"
        "docker exec -it japan-realestate-app python dbutils/ingest_data.py --full\n"
        "```\n\n"
        "See the **Data Management** section of the README for details."
    )
    st.stop()

filters, ctx = render_sidebar()
total_txns = get_total_transactions()

# Header + Share View
title_col, share_col = st.columns([6, 1])
with title_col:
    st.title("🏠 Japan Real Estate Analytics")
    txn_display = f"{total_txns / 1e6:.1f}M" if total_txns >= 1e6 else f"{total_txns / 1e3:.0f}K"
    st.caption(f"Data source: MLIT Real Estate Information Library | {txn_display}+ transactions")
with share_col:
    st.write("")
    if st.button("🔗 Share View", help="Copy a link to this view with your current filters", width="stretch"):
        st.session_state["show_share_url"] = True

current_tab_idx = get_current_tab_index(st.query_params)
current_tab_name = TAB_NAMES[current_tab_idx]

if st.session_state.get("show_share_url"):
    display_options = {
        "currency": ctx["currency"],
        "use_tsubo": ctx["use_tsubo"],
        "cohort_type": st.session_state.get("cohort_type", "Building Age"),
    }
    share_query = encode_share_query(filters, current_tab_name, display_options)
    share_query_json = json.dumps(share_query)
    share_js = f"""
    <div id="share-container" style="font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;">
        <div style="background: #d4edda; border: 1px solid #c3e6cb; border-radius: 4px; padding: 10px 12px; margin-bottom: 8px;">
            <strong>Share URL</strong> <span id="copy-status" style="margin-left: 10px; color: #155724;"></span>
        </div>
        <div style="display: flex; gap: 8px; align-items: center;">
            <input type="text" id="share-url" readonly
                   style="flex: 1; padding: 9px; font-family: monospace; font-size: 13px; border: 1px solid #ccc; border-radius: 4px; background: #f8f9fa;" />
            <button id="copy-btn" onclick="copyUrl()"
                    style="padding: 9px 16px; background: #0066cc; color: white; border: none; border-radius: 4px; cursor: pointer; font-size: 14px;">
                📋 Copy
            </button>
        </div>
    </div>
    <script>
        const baseUrl = window.parent.location.origin + window.parent.location.pathname;
        const queryString = {share_query_json};
        const fullUrl = baseUrl + queryString;
        document.getElementById('share-url').value = fullUrl;
        function copyUrl() {{
            const urlInput = document.getElementById('share-url');
            urlInput.select();
            urlInput.setSelectionRange(0, 99999);
            navigator.clipboard.writeText(fullUrl).then(function() {{
                document.getElementById('copy-status').innerText = '✅ Copied!';
                document.getElementById('copy-btn').innerText = '✅ Copied';
                setTimeout(function() {{
                    document.getElementById('copy-status').innerText = '';
                    document.getElementById('copy-btn').innerText = '📋 Copy';
                }}, 2000);
            }}).catch(function() {{
                document.execCommand('copy');
                document.getElementById('copy-status').innerText = '✅ Copied!';
            }});
        }}
    </script>
    """
    components.html(share_js, height=98)
    if st.button("✕ Close"):
        st.session_state["show_share_url"] = False
        st.rerun()

# Tab navigation
selected_tab = st.radio(
    "Navigation",
    options=TAB_LABELS,
    index=current_tab_idx,
    horizontal=True,
    label_visibility="collapsed",
    on_change=_on_tab_change,
    key="main_nav",
)
st.divider()

# Top KPI Strip (computed only for filter-driven tabs)
transaction_count = None
if current_tab_name in FILTER_DRIVEN_TABS:
    year_range = filters["year_range"]
    currency = ctx["currency"]
    use_tsubo = ctx["use_tsubo"]
    fx_rates = ctx["fx_rates"]
    current_fx_rate = ctx["current_fx_rate"]
    unit_label = get_unit_label(currency, use_tsubo)

    with st.spinner("Loading summary stats..."):
        transaction_count, median_price = get_period_summary_stats(filters)
        latest_median_price, latest_period, latest_year, latest_quarter, yoy_pct = get_latest_median_and_yoy(filters)
        if latest_median_price is None:
            latest_median_price = median_price
            latest_period = f"{year_range[1]}"
            latest_year = year_range[1]
            latest_quarter = 4
            yoy_pct = None

    col1, col2, col3, col4 = st.columns(4)
    col1.metric("Matching Transactions", f"{transaction_count:,}")
    col2.metric(
        f"Trailing 4Q ({latest_period})",
        format_price(
            latest_median_price,
            currency=currency,
            use_tsubo=use_tsubo,
            fx_rates=fx_rates,
            current_fx_rate=current_fx_rate,
            year=latest_year,
            quarter=latest_quarter,
            is_unit_price=True,
        ),
        delta=f"{yoy_pct:+.1f}% YoY" if yoy_pct is not None else None,
        help=f"Median price ({unit_label}) over the trailing 4 quarters ({latest_period}) vs the prior 4 quarters",
    )
    col3.metric(
        f"Period Median ({year_range[0]}-{year_range[1]})",
        format_price(
            median_price,
            currency=currency,
            use_tsubo=use_tsubo,
            current_fx_rate=current_fx_rate,
            is_unit_price=True,
        ),
        help=f"Median price ({unit_label}) over the entire selected period",
    )
    col4.metric("Prefecture", ctx["prefecture_name"])
    st.caption("Active filters: " + " • ".join(_active_filter_badges(filters, ctx)))
    st.divider()

# Dispatch active tab
if selected_tab == "📈 Charts":
    render_charts_tab(filters, ctx, matching_count=transaction_count)
elif selected_tab == "🏙️ Area Comparison":
    render_areas_tab(filters, ctx)
elif selected_tab == "🏘️ Area Snapshot":
    render_snapshot_tab(filters, ctx)
elif selected_tab == "📊 Cohorts":
    render_cohorts_tab(filters, ctx)
elif selected_tab == "📍 District":
    render_district_tab(filters, ctx)
elif selected_tab == "💰 Valuation":
    render_valuation_tab(filters, ctx)
elif selected_tab == "🔭 Insights":
    render_insights_tab(filters, ctx)
elif selected_tab == "🔌 API & MCP":
    render_api_mcp_tab(filters, ctx)
elif selected_tab == "📊 Data Audit":
    render_audit_tab()

# Footer
st.divider()
footer_col1, footer_col2, footer_col3 = st.columns([2, 1.5, 1.5])
with footer_col1:
    st.caption(
        "このサービスは、国土交通省不動産情報ライブラリのAPI機能を使用していますが、"
        "提供情報の最新性、正確性、完全性等が保証されたものではありません。"
    )
with footer_col2:
    visitor_count = get_matomo_visitors()
    if visitor_count:
        st.caption(f"📊 Page Visits: {visitor_count:,}")
with footer_col3:
    footer_links = f"[⭐ GitHub]({GITHUB_REPO_URL})"
    if COFFEE_URL:
        footer_links += f" | [☕ Buy Me a Coffee]({COFFEE_URL})"
    st.markdown(footer_links)
