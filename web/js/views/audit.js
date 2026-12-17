import { fetchJson } from "../api.js";
import {
  createMultiSelect,
  createSortableTable,
  disposeViewCharts,
  initChart,
  tooltipText,
} from "../components.js";
import {
  downloadCsv,
  escapeHtml,
  formatConvertedPrice,
  formatNumber,
} from "../format.js";

const ISSUE_OPTIONS = [
  { value: "sentinel_9999", label: "Sentinel area (9999)" },
  { value: "sentinel_8888", label: "Sentinel area (8888)" },
  { value: "invalid_area", label: "Invalid area (<= 0)" },
  { value: "extreme_low_price", label: "Extreme low price (< 1000 JPY)" },
];

export function createAuditView() {
  const ui = {
    selectedIssues: [],
    limit: 50,
  };

  let cachedSummary = null;

  async function render({ rootEl, forceFetch = false }) {
    disposeViewCharts();
    const host = document.createElement("div");
    host.className = "view-root";
    host.innerHTML = `<div class="card loading-card">Loading database statistics &amp; audit summary...</div>`;
    rootEl.innerHTML = "";
    rootEl.appendChild(host);

    try {
      const summary =
        !forceFetch && cachedSummary
          ? cachedSummary
          : await fetchJson("/dashboard/audit/summary", {}, { channel: "view-audit-summary" });
      cachedSummary = summary;
      if (!host.isConnected) return;

      host.innerHTML = "";
      const dbStats = summary?.db_stats || {};
      const meta = summary?.metadata || {};
      const quality = summary?.quality || {};

      // 1. Coverage KPIs
      const kpiWrap = document.createElement("div");
      kpiWrap.className = "kpi-grid";
      for (const [lbl, val] of [
        ["Total Records", formatNumber(dbStats.total_records)],
        ["Latest Quarter", `${dbStats.latest_year || "—"} Q${dbStats.latest_quarter || "—"}`],
        ["Latest Q Records", formatNumber(dbStats.latest_count)],
        ["Years Covered", formatNumber((dbStats.yearly || []).length)],
      ]) {
        const card = document.createElement("div");
        card.className = "kpi-card";
        card.innerHTML = `<div class="kpi-label">${escapeHtml(
          lbl
        )}</div><div class="kpi-value-row"><span class="kpi-value">${escapeHtml(val)}</span></div>`;
        kpiWrap.appendChild(card);
      }
      host.appendChild(kpiWrap);

      if (meta.last_ingest_at) {
        const cap = document.createElement("p");
        cap.className = "caption";
        const extra = meta.last_ingest_inserted ? ` (+${meta.last_ingest_inserted} new)` : "";
        cap.textContent = `Last pipeline refresh: ${meta.last_ingest_at}${extra}`;
        host.appendChild(cap);
      }

      // 2. Yearly Chart
      const yearly = [...(dbStats.yearly || [])].sort(
        (a, b) => a.transaction_year - b.transaction_year
      );
      if (yearly.length) {
        const yCard = document.createElement("div");
        yCard.className = "card";
        yCard.innerHTML = `<div class="card-header"><h3 class="card-title">Transactions by Year</h3></div>`;
        const yEl = document.createElement("div");
        yEl.className = "chart-box chart-med";
        yCard.appendChild(yEl);
        host.appendChild(yCard);

        initChart(yEl).setOption({
          tooltip: { trigger: "axis" },
          grid: { left: 72, right: 20, top: 24, bottom: 34 },
          xAxis: { type: "category", data: yearly.map((r) => String(r.transaction_year)) },
          yAxis: { type: "value", name: "Record Count" },
          series: [{ type: "bar", itemStyle: { color: "#2563eb" }, data: yearly.map((r) => r.count) }],
        });
      }

      // 3. Quarterly Completeness (Latest 3 Years)
      const qAll = dbStats.quarterly || [];
      if (qAll.length) {
        const maxYr = Math.max(...qAll.map((r) => r.transaction_year));
        const qRecent = qAll
          .filter((r) => r.transaction_year >= maxYr - 2)
          .sort((a, b) => a.transaction_year - b.transaction_year || a.transaction_quarter - b.transaction_quarter);

        const avgQ = qRecent.reduce((s, r) => s + Number(r.count || 0), 0) / Math.max(1, qRecent.length);
        const lowThreshold = avgQ * 0.5;
        const enrichedQ = qRecent.map((r) => {
          const cnt = Number(r.count || 0);
          let status = "✅ Normal";
          let color = "#10b981";
          if (cnt < lowThreshold) {
            status = "⚠️ Low";
            color = "#ef4444";
          } else if (cnt <= avgQ * 0.8) {
            status = "⚡ Below avg";
            color = "#f59e0b";
          }
          return {
            period: `${r.transaction_year} Q${r.transaction_quarter}`,
            count: cnt,
            status,
            color,
          };
        });

        const qCard = document.createElement("div");
        qCard.className = "card";
        qCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">Transactions by Quarter (Latest 3 Years)</h3><p class="card-subtitle">Detect incomplete quarterly publications</p></div></div>`;
        const qEl = document.createElement("div");
        qEl.className = "chart-box chart-short";
        qCard.appendChild(qEl);

        initChart(qEl).setOption({
          tooltip: {
            trigger: "axis",
            formatter: (ps) => {
              const item = enrichedQ[ps?.[0]?.dataIndex ?? 0];
              if (!item) return "";
              return tooltipText(item.period, [
                ["Transactions", formatNumber(item.count)],
                ["Status", item.status],
              ]);
            },
          },
          grid: { left: 68, right: 20, top: 20, bottom: 34 },
          xAxis: { type: "category", data: enrichedQ.map((r) => r.period) },
          yAxis: { type: "value", name: "Count" },
          series: [
            {
              type: "bar",
              data: enrichedQ.map((r) => ({ value: r.count, itemStyle: { color: r.color } })),
            },
          ],
        });

        const qTblHost = document.createElement("div");
        qTblHost.style.marginTop = "12px";
        qCard.appendChild(qTblHost);
        createSortableTable({
          container: qTblHost,
          searchable: false,
          maxHeight: "260px",
          columns: [
            { key: "period", label: "Quarter" },
            { key: "count", label: "Transactions", numeric: true, format: (v) => formatNumber(v) },
            { key: "status", label: "Status" },
          ],
          rows: [...enrichedQ].reverse(),
        });

        if (enrichedQ.some((r) => r.count < lowThreshold)) {
          const warn = document.createElement("div");
          warn.className = "notice notice-warn";
          warn.style.marginTop = "10px";
          warn.textContent =
            "⚠️ Some quarters have significantly fewer transactions — typically indicating partial early publication for the most recent quarter.";
          qCard.appendChild(warn);
        }
        host.appendChild(qCard);
      }

      // 4. Data Quality Issues Breakdown
      const qKpis = document.createElement("div");
      qKpis.className = "kpi-grid-3";
      for (const [lbl, val] of [
        ["Total Transactions", formatNumber(quality.total_records)],
        ["Flagged Records", formatNumber(quality.flagged_count)],
        ["Clean Records", formatNumber(quality.clean_count)],
      ]) {
        const card = document.createElement("div");
        card.className = "kpi-card";
        card.innerHTML = `<div class="kpi-label">${escapeHtml(
          lbl
        )}</div><div class="kpi-value-row"><span class="kpi-value">${escapeHtml(val)}</span></div>`;
        qKpis.appendChild(card);
      }
      host.appendChild(qKpis);

      const issues = quality.issues || [];
      if (issues.length) {
        const iCard = document.createElement("div");
        iCard.className = "card";
        iCard.innerHTML = `<div class="card-header"><h3 class="card-title">Issues by Type</h3></div>`;
        const iGrid = document.createElement("div");
        iGrid.className = "grid-2";
        const iChartEl = document.createElement("div");
        iChartEl.className = "chart-box chart-short";
        const iTblHost = document.createElement("div");
        iGrid.appendChild(iChartEl);
        iGrid.appendChild(iTblHost);
        iCard.appendChild(iGrid);
        host.appendChild(iCard);

        const sortedAsc = [...issues].sort((a, b) => a.count - b.count);
        initChart(iChartEl).setOption({
          tooltip: { trigger: "axis" },
          grid: { left: 175, right: 20, top: 16, bottom: 32 },
          xAxis: { type: "value" },
          yAxis: { type: "category", data: sortedAsc.map((i) => i.label) },
          series: [{ type: "bar", itemStyle: { color: "#ef4444" }, data: sortedAsc.map((i) => i.count) }],
        });

        createSortableTable({
          container: iTblHost,
          searchable: false,
          columns: [
            { key: "label", label: "Issue Type" },
            { key: "count", label: "Records Affected", numeric: true, format: (v) => formatNumber(v) },
          ],
          rows: issues,
          defaultSortKey: "count",
        });
      }

      // 5. Suspicious Records Browser
      const susCard = document.createElement("div");
      susCard.className = "card";
      susCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">View Suspicious Records</h3><p class="card-subtitle">Leave issue filter empty to view all flagged records.</p></div></div>`;

      const susCtrl = document.createElement("div");
      susCtrl.className = "controls-bar";
      susCtrl.style.marginBottom = "12px";

      const issueGroup = document.createElement("div");
      issueGroup.className = "control-group";
      issueGroup.style.flex = "1";
      issueGroup.style.minWidth = "260px";
      issueGroup.innerHTML = `<span class="control-label">Filter by issue type</span>`;
      issueGroup.appendChild(
        createMultiSelect({
          options: ISSUE_OPTIONS,
          selected: ui.selectedIssues,
          placeholder: "All flagged issues",
          onChange: (picked) => {
            ui.selectedIssues = picked;
            loadSuspicious();
          },
        }).el
      );
      susCtrl.appendChild(issueGroup);

      const limGroup = document.createElement("div");
      limGroup.className = "control-group";
      limGroup.style.width = "160px";
      limGroup.innerHTML = `<span class="control-label">Max records (10–1000)</span>`;
      const limInp = document.createElement("input");
      limInp.type = "number";
      limInp.className = "num-input";
      limInp.min = "10";
      limInp.max = "1000";
      limInp.step = "10";
      limInp.value = String(ui.limit);
      limInp.addEventListener("change", () => {
        const parsed = Number.parseInt(limInp.value, 10);
        const clamped = Number.isFinite(parsed) ? Math.max(10, Math.min(1000, parsed)) : 50;
        limInp.value = String(clamped);
        if (clamped !== ui.limit) {
          ui.limit = clamped;
          loadSuspicious();
        }
      });
      limGroup.appendChild(limInp);
      susCtrl.appendChild(limGroup);

      susCard.appendChild(susCtrl);
      const susHost = document.createElement("div");
      susCard.appendChild(susHost);
      host.appendChild(susCard);

      async function loadSuspicious() {
        susHost.innerHTML = `<div class="loading-state">Loading suspicious records...</div>`;
        try {
          const res = await fetchJson(
            "/dashboard/audit/suspicious",
            {
              limit: ui.limit,
              ...(ui.selectedIssues.length ? { issues: ui.selectedIssues.join(",") } : {}),
            },
            { channel: "view-audit-suspicious" }
          );
          if (!susHost.isConnected) return;

          const rows = res?.rows || [];
          if (!rows.length) {
            susHost.innerHTML = `<div class="notice notice-info">No suspicious records match selected criteria.</div>`;
            return;
          }

          const csvBtn = document.createElement("button");
          csvBtn.type = "button";
          csvBtn.className = "btn btn-secondary btn-sm";
          csvBtn.textContent = "📥 Download Suspicious CSV";
          csvBtn.addEventListener("click", () => {
            downloadCsv(
              `suspicious_transactions_${new Date().toISOString().slice(0, 10)}.csv`,
              ["id", "prefecture_code", "district_name", "property_type_raw", "trade_price", "unit_price", "area_m2", "building_year", "issue_code"],
              rows.map((r) => [
                r.id,
                r.prefecture_code ?? "",
                r.district_name ?? "",
                r.property_type_raw ?? "",
                r.trade_price ?? "",
                r.unit_price ?? "",
                r.area_m2 ?? "",
                r.building_year ?? "",
                r.issue_code ?? "",
              ])
            );
          });

          createSortableTable({
            container: susHost,
            maxHeight: "460px",
            columns: [
              { key: "prefecture_code", label: "Pref" },
              { key: "district_name", label: "District", format: (v) => v || "—" },
              { key: "property_type_raw", label: "Type" },
              { key: "trade_price", label: "Price (¥)", numeric: true, format: (v) => formatConvertedPrice(v, "JPY", 0) },
              { key: "unit_price", label: "Unit (¥/m²)", numeric: true, format: (v) => formatConvertedPrice(v, "JPY", 0) },
              { key: "area_m2", label: "Area (m²)", numeric: true, format: (v) => (v != null ? Number(v).toFixed(1) : "N/A") },
              { key: "building_year", label: "Built", numeric: true, format: (v) => (v != null ? String(v) : "N/A") },
              { key: "issue_code", label: "Issue" },
            ],
            rows,
            toolbarExtra: csvBtn,
          });
        } catch (err) {
          if (err?.name === "AbortError") return;
          susHost.innerHTML = `<div class="notice notice-error">Failed to load suspicious records: ${escapeHtml(
            err.message
          )}</div>`;
        }
      }

      loadSuspicious();

      // 6. Methodology note
      const docCard = document.createElement("div");
      docCard.className = "card";
      docCard.innerHTML = `
        <h4 style="margin:0 0 8px">About Data Quality Flags (Excluded by Default)</h4>
        <ul style="margin:0 0 10px;padding-left:18px;font-size:13px">
          <li><strong>Sentinel area (9999 / 8888):</strong> Placeholder values in raw MLIT records indicating undisclosed large areas.</li>
          <li><strong>Invalid area (&lt;= 0):</strong> Missing or non-positive floor/land area.</li>
          <li><strong>Extreme low price (&lt; 1000 JPY):</strong> Likely data entry error.</li>
        </ul>
        <p class="caption">NOT flagged (considered valid): positive unit prices up to ¥50M/m² (ultra-prime central Tokyo), agricultural/forest land &lt; ¥500/m², and missing municipality codes with district populated (normal for parts of Hokkaido).</p>
      `;
      host.appendChild(docCard);
    } catch (err) {
      if (err?.name === "AbortError" || !host.isConnected) return;
      host.innerHTML = `<div class="notice notice-error">Failed to load audit summary: ${escapeHtml(
        err.message
      )}</div>`;
    }
  }

  return { render };
}
