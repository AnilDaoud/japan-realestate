"""API & MCP tab: live query builder matching sidebar filters, MCP Streamable HTTP docs, transaction browser."""

import json
from typing import Any, Dict, List

import streamlit as st

from dashboard.config import API_BASE_URL, MCP_BASE_URL
from dashboard.db import build_query, run_query
from dashboard.formatting import convert_series_fx, get_currency_symbol, get_unit_label


def _build_api_query_params(filters: Dict[str, Any]) -> Dict[str, Any]:
    params: Dict[str, Any] = {}
    if filters.get("prefecture_code"):
        params["prefecture_code"] = filters["prefecture_code"]
    if filters.get("municipality_codes"):
        params["municipality_codes"] = ",".join(filters["municipality_codes"])
    if filters.get("districts"):
        params["districts"] = ",".join(filters["districts"])
    if filters.get("property_types"):
        params["property_types"] = ",".join(filters["property_types"])
    if filters.get("structures"):
        params["structures"] = ",".join(filters["structures"])
    if filters.get("floor_plans"):
        params["floor_plans"] = ",".join(filters["floor_plans"])
    if filters.get("year_range"):
        params["year_min"] = filters["year_range"][0]
        params["year_max"] = filters["year_range"][1]
    if filters.get("building_year_range"):
        params["building_year_min"] = filters["building_year_range"][0]
        params["building_year_max"] = filters["building_year_range"][1]
    if filters.get("area_range"):
        params["area_min"] = filters["area_range"][0]
        params["area_max"] = filters["area_range"][1]
    if filters.get("price_range"):
        params["price_min"] = filters["price_range"][0] * 1_000_000
        params["price_max"] = filters["price_range"][1] * 1_000_000
    if filters.get("price_m2_range"):
        params["unit_price_min"] = filters["price_m2_range"][0] * 10_000
        params["unit_price_max"] = filters["price_m2_range"][1] * 10_000
    return params


def render_api_mcp_tab(filters: Dict[str, Any], ctx: Dict[str, Any]) -> None:
    st.subheader("Programmatic Access (REST API & MCP)")
    st.markdown(
        "This API is **fully public** — no authentication required! "
        "Rate limit: **100 requests/minute per IP** (resets every 60s)."
    )

    col1, col2 = st.columns(2)
    with col1:
        st.markdown(
            f"""
            ### 🔌 REST API

            **Base URL:** `{API_BASE_URL}`

            **Key Endpoints:**
            - `/prefectures`, `/municipalities`, `/districts`
            - `/transactions?...` — Paginated deals
            - `/price-trends?...` — Historical time series
            - `/price-by-district?...` — Neighborhood medians
            - `/area-snapshot?...` — Percentile snapshot (1–3 municipalities)
            - `/valuation?...` — Comparable property valuation

            **Example:**
            ```bash
            curl --get "{API_BASE_URL}/transactions" \\
              --data-urlencode "prefecture_code=13" \\
              --data-urlencode "property_types=Pre-owned Condominiums, etc." \\
              --data-urlencode "limit=10"
            ```

            **Swagger Docs:** {API_BASE_URL}/docs
            """
        )

    with col2:
        st.markdown(
            f"""
            ### 🤖 MCP (AI Agents)

            **Streamable HTTP (JSON-RPC 2.0):** `POST {MCP_BASE_URL}/`

            ```bash
            curl -X POST "{MCP_BASE_URL}/" \\
              -H "Content-Type: application/json" \\
              -d '{{"jsonrpc":"2.0","id":1,"method":"tools/list"}}'
            ```

            **REST Tool Shortcut:**
            ```bash
            curl -X POST "{MCP_BASE_URL}/call/search_transactions" \\
              -H "Content-Type: application/json" \\
              -d '{{"prefecture_code": "13", "property_types": "Pre-owned Condominiums, etc.", "limit": 5}}'
            ```

            **Tools:** `search_transactions`, `get_price_trends`, `get_district_prices`,
            `get_median_price`, `get_area_snapshot`, `estimate_property_value`,
            `list_prefectures`, `list_municipalities`, `list_districts`,
            `list_property_types`, `list_structures`, `list_floor_plans`, `get_statistics`
            """
        )

    # Live Query Builder from Sidebar Filters
    api_params = _build_api_query_params(filters)
    with st.expander("🛠️ Live Query Builder (from your current sidebar filters)", expanded=True):
        curl_lines: List[str] = [f'curl --get "{API_BASE_URL}/transactions" \\']
        for k, v in api_params.items():
            curl_lines.append(f'  --data-urlencode "{k}={v}" \\')
        curl_lines.append('  --data-urlencode "limit=100"')

        py_args = ", ".join(f"{k}={v!r}" for k, v in api_params.items())
        py_snippet = (
            "from api_client import APIClient\n"
            f'client = APIClient("{API_BASE_URL}")\n'
            f"res = client.get_transactions({py_args}, limit=100)\n"
            'print(res["count"], "transactions")'
        )

        mcp_payload = json.dumps(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": {"name": "search_transactions", "arguments": {**api_params, "limit": 10}},
            },
            indent=2,
        )

        q_tab1, q_tab2, q_tab3 = st.tabs(["curl (REST)", "Python (APIClient)", "MCP JSON-RPC 2.0"])
        with q_tab1:
            st.code("\n".join(curl_lines), language="bash")
        with q_tab2:
            st.code(py_snippet, language="python")
        with q_tab3:
            st.code(
                f'curl -X POST "{MCP_BASE_URL}/" \\\n  -H "Content-Type: application/json" \\\n  -d \'{mcp_payload}\'',
                language="bash",
            )

    st.divider()
    st.subheader("Sample Transactions")

    sample_query, sample_params = build_query(
        """t.transaction_year, t.transaction_quarter, t.municipality_code,
           t.district_name, t.property_type_raw, t.trade_price, t.unit_price,
           t.area_m2, t.building_year, t.floor_plan, t.structure""",
        filters,
        order_by="t.transaction_year DESC, t.transaction_quarter DESC",
        limit=100,
    )
    with st.spinner("Loading transactions..."):
        sample_data = run_query(sample_query, sample_params)

    if sample_data.empty:
        st.warning("No data available for selected filters")
        return

    currency = ctx["currency"]
    use_tsubo = ctx["use_tsubo"]
    fx_rates = ctx["fx_rates"]
    current_fx_rate = ctx["current_fx_rate"]
    unit_label = get_unit_label(currency, use_tsubo)
    sym = get_currency_symbol(currency)

    sample_data = sample_data.copy()
    sample_data["display_trade_price"] = convert_series_fx(
        sample_data,
        "trade_price",
        currency=currency,
        fx_rates=fx_rates,
        current_fx_rate=current_fx_rate,
        use_tsubo=False,
        is_unit_price=False,
    )
    sample_data["display_unit_price"] = convert_series_fx(
        sample_data,
        "unit_price",
        currency=currency,
        fx_rates=fx_rates,
        current_fx_rate=current_fx_rate,
        use_tsubo=use_tsubo,
        is_unit_price=True,
    )

    display_cols = [
        "transaction_year",
        "transaction_quarter",
        "district_name",
        "property_type_raw",
        "display_trade_price",
        "display_unit_price",
        "area_m2",
        "building_year",
        "floor_plan",
        "structure",
    ]
    display_df = sample_data[[c for c in display_cols if c in sample_data.columns]].copy()
    display_df.columns = [
        "Year",
        "Quarter",
        "District",
        "Property Type",
        f"Total Price ({sym})",
        f"Price ({unit_label})",
        "Area (m2)",
        "Year Built",
        "Layout",
        "Structure",
    ]

    rows_per_page = 50
    total_pages = max(1, (len(display_df) + rows_per_page - 1) // rows_per_page)
    c1, c2 = st.columns([3, 1])
    with c1:
        st.caption(f"Showing {len(display_df)} transactions • {total_pages} pages")
    with c2:
        current_page = st.selectbox("Page", range(1, total_pages + 1), key="raw_data_page") if total_pages > 1 else 1

    start_idx = (current_page - 1) * rows_per_page
    page_df = display_df.iloc[start_idx : start_idx + rows_per_page]
    st.dataframe(
        page_df.style.format(
            {
                f"Total Price ({sym})": "{:,.0f}",
                f"Price ({unit_label})": "{:,.0f}",
                "Area (m2)": "{:.1f}",
            },
            na_rep="N/A",
        ),
        width="stretch",
        height=500,
    )

    st.download_button(
        label="📥 Download CSV",
        data=display_df.to_csv(index=False),
        file_name=f"transactions_{ctx['prefecture_name']}_{currency}.csv",
        mime="text/csv",
    )
