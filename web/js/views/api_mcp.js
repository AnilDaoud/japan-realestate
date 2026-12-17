import { API_BASE, buildFilterParams, fetchJson } from "../api.js";
import {
  createSegmentedControl,
  createSortableTable,
  disposeViewCharts,
  showToast,
} from "../components.js";
import {
  convertPrice,
  downloadCsv,
  escapeHtml,
  formatConvertedPrice,
  formatNumber,
  getCurrencySymbol,
  getUnitLabel,
} from "../format.js";

function shQuote(val) {
  return `'${String(val).replace(/'/g, `'\\''`)}'`;
}

function pyLiteral(val) {
  return JSON.stringify(val);
}

function buildSnippets(filters, apiUrl, mcpUrl) {
  const apiParams = buildFilterParams(filters, {
    exclude: ["no_municipality_data", "quality_filter"],
  });
  const keys = Object.keys(apiParams);

  const curlLines = [`curl --get ${shQuote(`${apiUrl}/transactions`)} \\`];
  for (const k of keys) {
    curlLines.push(`  --data-urlencode ${shQuote(`${k}=${apiParams[k]}`)} \\`);
  }
  curlLines.push(`  --data-urlencode ${shQuote("limit=100")}`);

  const pyArgs = keys.map((k) => `${k}=${pyLiteral(apiParams[k])}`).join(", ");
  const pySnippet = [
    "from api_client import APIClient",
    `client = APIClient(${pyLiteral(apiUrl)})`,
    `res = client.get_transactions(${pyArgs}${pyArgs ? ", " : ""}limit=100)`,
    'print(res["count"], "transactions")',
  ].join("\n");

  const mcpPayload = JSON.stringify(
    {
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: { name: "search_transactions", arguments: { ...apiParams, limit: 10 } },
    },
    null,
    2
  );
  const mcpCmd = `curl -X POST ${shQuote(`${mcpUrl}/`)} \\\n  -H "Content-Type: application/json" \\\n  -d ${shQuote(mcpPayload)}`;

  return {
    "curl (REST)": curlLines.join("\n"),
    "Python (APIClient)": pySnippet,
    "MCP JSON-RPC 2.0": mcpCmd,
  };
}

export function createApiMcpView() {
  let cachedTxKey = null;
  let cachedTxData = null;

  const ui = {
    snippetMode: "curl (REST)",
  };

  async function render({ rootEl, state, forceFetch = false }) {
    disposeViewCharts();
    const { filters, display, bootstrap } = state;
    const currency = display.currency;
    const useTsubo = display.useTsubo;
    const fxRates = bootstrap?.fx_rates;
    const unitLabel = getUnitLabel(currency, useTsubo);
    const sym = getCurrencySymbol(currency);
    const dec = currency === "JPY" ? 0 : 1;

    const apiUrl = `${window.location.origin}${API_BASE}`;
    const mcpUrl = apiUrl.endsWith("/api")
      ? apiUrl.replace(/\/api$/, "/mcp")
      : `${apiUrl}/mcp`;

    rootEl.innerHTML = "";

    // 1. REST API & MCP Cards
    const infoGrid = document.createElement("div");
    infoGrid.className = "grid-2";

    const restCard = document.createElement("div");
    restCard.className = "card";
    restCard.innerHTML = `
      <h3 class="card-title">🔌 Public REST API</h3>
      <p class="card-subtitle">No authentication required · 100 requests/minute per IP.</p>
      <p style="margin:10px 0 6px"><strong>Base URL:</strong> <code>${escapeHtml(apiUrl)}</code></p>
      <ul style="margin:6px 0 12px;padding-left:18px;font-size:13px">
        <li><code>/prefectures</code>, <code>/municipalities</code>, <code>/districts</code></li>
        <li><code>/transactions?...</code> — Paginated transaction records</li>
        <li><code>/price-trends?...</code> — Historical time series</li>
        <li><code>/price-by-district?...</code> — Neighborhood medians</li>
        <li><code>/area-snapshot?...</code> — Percentile snapshot (1–3 municipalities)</li>
        <li><code>/valuation?...</code> — Comparable property valuation</li>
      </ul>
      <div style="display:flex;gap:8px;flex-wrap:wrap">
        <a class="btn btn-secondary btn-sm" href="${escapeHtml(
          `${API_BASE}/docs`
        )}" target="_blank" rel="noopener noreferrer">🔗 Swagger Docs ↗</a>
        <a class="btn btn-secondary btn-sm" href="/japan-realestate/api-docs.html" target="_blank" rel="noopener noreferrer">📖 Static Guide ↗</a>
      </div>
    `;
    infoGrid.appendChild(restCard);

    const mcpCard = document.createElement("div");
    mcpCard.className = "card";
    mcpCard.innerHTML = `
      <h3 class="card-title">🤖 MCP Server (AI Agents)</h3>
      <p class="card-subtitle">Streamable HTTP (JSON-RPC 2.0) at <code>POST ${escapeHtml(mcpUrl)}/</code></p>
      <div id="mcp-tools-list" style="margin-top:10px;font-size:12.5px;color:var(--text-muted)">Loading MCP tools...</div>
    `;
    infoGrid.appendChild(mcpCard);
    rootEl.appendChild(infoGrid);

    // 2. Live Query Builder
    const builderCard = document.createElement("div");
    builderCard.className = "card";
    builderCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">🛠️ Live Query Builder (from your current sidebar filters)</h3></div></div>`;
    const snippets = buildSnippets(filters, apiUrl, mcpUrl);
    const seg = createSegmentedControl({
      options: Object.keys(snippets),
      value: ui.snippetMode,
      onChange: (val) => {
        ui.snippetMode = val;
        updateSnippet();
      },
    });
    builderCard.appendChild(seg);

    const codeBox = document.createElement("div");
    codeBox.className = "code-box";
    codeBox.style.marginTop = "10px";
    const codeToolbar = document.createElement("div");
    codeToolbar.className = "code-toolbar";
    const codeLang = document.createElement("span");
    const copyBtn = document.createElement("button");
    copyBtn.type = "button";
    copyBtn.className = "btn btn-secondary btn-sm";
    copyBtn.textContent = "📋 Copy";
    codeToolbar.appendChild(codeLang);
    codeToolbar.appendChild(copyBtn);

    const pre = document.createElement("pre");
    pre.className = "code-pre";
    const codeEl = document.createElement("code");
    pre.appendChild(codeEl);
    codeBox.appendChild(codeToolbar);
    codeBox.appendChild(pre);
    builderCard.appendChild(codeBox);
    rootEl.appendChild(builderCard);

    function updateSnippet() {
      codeLang.textContent = ui.snippetMode;
      codeEl.textContent = snippets[ui.snippetMode] || "";
    }
    updateSnippet();

    copyBtn.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(codeEl.textContent || "");
        showToast("Snippet copied to clipboard", "success");
      } catch {
        showToast("Copy failed", "error");
      }
    });

    // 3. Sample Transactions Host
    const txHost = document.createElement("div");
    txHost.className = "card";
    txHost.innerHTML = `<div class="loading-state">Loading sample transactions...</div>`;
    rootEl.appendChild(txHost);

    const mcpPromise = fetchJson("/mcp/tools", {}, { channel: "view-mcp-tools" })
      .then((res) => {
        const listEl = document.getElementById("mcp-tools-list");
        if (!listEl || !listEl.isConnected) return;
        const tools = res?.tools || [];
        listEl.innerHTML = tools.length
          ? `<div style="display:flex;flex-wrap:wrap;gap:6px">${tools
              .map((t) => `<span class="filter-badge mono">${escapeHtml(t.name)}</span>`)
              .join("")}</div>`
          : "No MCP tools reported.";
      })
      .catch((err) => {
        const listEl = document.getElementById("mcp-tools-list");
        if (listEl && err?.name !== "AbortError") {
          listEl.textContent = `Could not load MCP tools (${err.message})`;
        }
      });

    const txParams = {
      ...buildFilterParams(filters, { exclude: ["no_municipality_data", "quality_filter"] }),
      limit: 100,
    };
    const txKey = JSON.stringify(txParams);
    const txPromise =
      !forceFetch && cachedTxKey === txKey && cachedTxData
        ? Promise.resolve(cachedTxData)
        : fetchJson("/transactions", txParams, { channel: "view-api-tx" }).then((res) => {
            cachedTxKey = txKey;
            cachedTxData = res;
            return res;
          });

    try {
      const [, txRes] = await Promise.all([mcpPromise, txPromise]);
      if (!txHost.isConnected) return;

      const rawRows = txRes?.data || [];
      txHost.innerHTML = `<div class="card-header"><div><h3 class="card-title">Sample Transactions (Latest ${formatNumber(
        rawRows.length
      )} matching)</h3></div></div>`;

      if (!rawRows.length) {
        txHost.innerHTML += `<div class="notice notice-warn">No transactions match current filters.</div>`;
        return;
      }

      const displayRows = rawRows.map((r) => ({
        year: r.transaction_year,
        quarter: r.transaction_quarter,
        district: r.district_name || "—",
        type: r.property_type_raw || "",
        total_price: convertPrice(r.trade_price, {
          currency,
          fxRates,
          isUnitPrice: false,
          year: r.transaction_year,
          quarter: r.transaction_quarter,
        }),
        unit_price: convertPrice(r.unit_price, {
          currency,
          useTsubo,
          fxRates,
          isUnitPrice: true,
          year: r.transaction_year,
          quarter: r.transaction_quarter,
        }),
        area_m2: r.area_m2 != null ? Number(r.area_m2) : null,
        building_year: r.building_year,
        floor_plan: r.floor_plan || "",
        structure: r.structure || "",
      }));

      const csvBtn = document.createElement("button");
      csvBtn.type = "button";
      csvBtn.className = "btn btn-secondary btn-sm";
      csvBtn.textContent = "📥 Download CSV";
      csvBtn.addEventListener("click", () => {
        downloadCsv(
          `transactions_${state.prefectureName}_${currency}.csv`,
          [
            "Year",
            "Quarter",
            "District",
            "Property Type",
            `Total Price (${sym})`,
            `Price (${unitLabel})`,
            "Area (m2)",
            "Year Built",
            "Layout",
            "Structure",
          ],
          displayRows.map((r) => [
            r.year ?? "",
            r.quarter ?? "",
            r.district,
            r.type,
            r.total_price != null ? Math.round(r.total_price) : "",
            r.unit_price != null ? r.unit_price.toFixed(dec) : "",
            r.area_m2 != null ? r.area_m2.toFixed(1) : "",
            r.building_year ?? "",
            r.floor_plan,
            r.structure,
          ])
        );
      });

      const tblDiv = document.createElement("div");
      txHost.appendChild(tblDiv);

      createSortableTable({
        container: tblDiv,
        maxHeight: "480px",
        columns: [
          { key: "year", label: "Year", numeric: true },
          { key: "quarter", label: "Qtr", numeric: true },
          { key: "district", label: "District" },
          { key: "type", label: "Property Type" },
          { key: "total_price", label: `Total (${sym})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, 0) },
          { key: "unit_price", label: `Unit (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
          { key: "area_m2", label: "Area (m²)", numeric: true, format: (v) => (v != null ? v.toFixed(1) : "N/A") },
          { key: "building_year", label: "Built", numeric: true, format: (v) => (v != null ? String(v) : "N/A") },
          { key: "floor_plan", label: "Layout" },
          { key: "structure", label: "Structure" },
        ],
        rows: displayRows,
        toolbarExtra: csvBtn,
      });
    } catch (err) {
      if (err?.name === "AbortError") return;
      txHost.innerHTML = `<div class="notice notice-error">Failed to load sample transactions: ${escapeHtml(
        err.message
      )}</div>`;
    }
  }

  return { render };
}
