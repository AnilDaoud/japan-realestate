import { buildFilterParams, fetchJson } from "../api.js";
import {
  createMultiSelect,
  createSortableTable,
  disposeViewCharts,
  initChart,
  tooltipText,
} from "../components.js";
import {
  convertPrice,
  downloadCsv,
  escapeHtml,
  formatConvertedPrice,
  formatNumber,
  formatPrice,
  getUnitLabel,
} from "../format.js";

const MAX_SNAPSHOT_MUNICIPALITIES = 3;

export function createSnapshotView() {
  let lastScopeKey = null;
  let cachedKey = null;
  let cachedData = null;

  const ui = {
    selectedMunis: [],
    districtLimit: 10,
  };

  async function render({ rootEl, state, forceFetch = false }) {
    disposeViewCharts();
    const { filters, display, bootstrap } = state;
    const prefCode = filters.prefecture_code || "13";
    const prefName = state.prefectureName || "Selected Prefecture";
    const currency = display.currency;
    const useTsubo = display.useTsubo;
    const fxRates = bootstrap?.fx_rates;
    const unitLabel = getUnitLabel(currency, useTsubo);
    const dec = currency === "JPY" ? 0 : 1;

    rootEl.innerHTML = "";

    if (!state.hasMunicipalityData) {
      rootEl.innerHTML = `<div class="notice notice-info"><strong>${escapeHtml(
        prefName
      )}</strong> has no ward/city breakdown in MLIT data. Pick a prefecture with municipalities (e.g. Tokyo, Osaka, Kanagawa) to use Area Snapshot.</div>`;
      return;
    }

    const muniOpts = state.municipalityOptions || [];
    const validCodes = new Set(muniOpts.map((m) => m.code));

    const scopeKey = `${prefCode}::${(filters.municipality_codes || []).join(",")}`;
    if (lastScopeKey !== scopeKey) {
      lastScopeKey = scopeKey;
      ui.selectedMunis = (filters.municipality_codes || [])
        .filter((c) => validCodes.has(c))
        .slice(0, MAX_SNAPSHOT_MUNICIPALITIES);
    } else {
      ui.selectedMunis = ui.selectedMunis.filter((c) => validCodes.has(c));
    }

    // Controls card
    const ctrlCard = document.createElement("div");
    ctrlCard.className = "card";
    ctrlCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">Area Snapshot</h3><p class="card-subtitle">Percentile comparison (p25/p50/p75/p90) for up to ${MAX_SNAPSHOT_MUNICIPALITIES} municipalities — overall, by segment, condo size bands, and top districts (same SQL as <code>GET /area-snapshot</code>).</p></div></div>`;

    const ctrlBar = document.createElement("div");
    ctrlBar.className = "controls-bar";

    const muniGroup = document.createElement("div");
    muniGroup.className = "control-group";
    muniGroup.style.flex = "1";
    muniGroup.style.minWidth = "260px";
    muniGroup.innerHTML = `<span class="control-label">Municipalities to compare (1–${MAX_SNAPSHOT_MUNICIPALITIES})</span>`;
    const muniMs = createMultiSelect({
      options: muniOpts.map((m) => ({ value: m.code, label: m.name })),
      selected: ui.selectedMunis,
      maxSelections: MAX_SNAPSHOT_MUNICIPALITIES,
      placeholder: "Select 1–3 wards / cities...",
      onChange: (codes) => {
        ui.selectedMunis = codes;
        render({ rootEl, state, forceFetch: true });
      },
    });
    muniGroup.appendChild(muniMs.el);
    ctrlBar.appendChild(muniGroup);

    const limitGroup = document.createElement("div");
    limitGroup.className = "control-group";
    limitGroup.style.width = "160px";
    limitGroup.innerHTML = `<span class="control-label">Top districts to show</span>`;
    const limitInput = document.createElement("input");
    limitInput.type = "number";
    limitInput.className = "num-input";
    limitInput.min = "1";
    limitInput.max = "50";
    limitInput.value = String(ui.districtLimit);
    limitInput.addEventListener("change", () => {
      const parsed = Number.parseInt(limitInput.value, 10);
      const clamped = Number.isFinite(parsed) ? Math.max(1, Math.min(50, parsed)) : 10;
      limitInput.value = String(clamped);
      if (clamped !== ui.districtLimit) {
        ui.districtLimit = clamped;
        render({ rootEl, state, forceFetch: true });
      }
    });
    limitGroup.appendChild(limitInput);
    ctrlBar.appendChild(limitGroup);

    ctrlCard.appendChild(ctrlBar);
    rootEl.appendChild(ctrlCard);

    if (!ui.selectedMunis.length) {
      const info = document.createElement("div");
      info.className = "notice notice-info";
      info.textContent = "Select 1–3 municipalities above to build the Area Snapshot.";
      rootEl.appendChild(info);
      return;
    }

    const host = document.createElement("div");
    host.className = "view-root";
    host.innerHTML = `<div class="card loading-card">Loading area snapshot...</div>`;
    rootEl.appendChild(host);

    const params = {
      ...buildFilterParams(filters, {
        exclude: ["municipality_codes", "no_municipality_data", "quality_filter"],
      }),
      municipality_codes: ui.selectedMunis.join(","),
      district_limit: ui.districtLimit,
    };
    const reqKey = JSON.stringify(params);

    try {
      let data;
      if (!forceFetch && cachedKey === reqKey && cachedData) {
        data = cachedData;
      } else {
        data = await fetchJson("/area-snapshot", params, { channel: "view-snapshot" });
        cachedKey = reqKey;
        cachedData = data;
      }

      if (!host.isConnected) return;
      host.innerHTML = "";

      const entries = data?.municipalities || [];
      const lowThresh = data?.parameters?.low_sample_threshold ?? 10;
      const condoType = data?.condo_property_type || "Pre-owned Condominiums, etc.";

      const fmtUnit = (v) =>
        formatPrice(v, { currency, useTsubo, fxRates, isUnitPrice: true });
      const fmtTotal = (v) =>
        formatPrice(v, { currency, useTsubo: false, fxRates, isUnitPrice: false });

      // 1. Per-municipality summary cards + p25..p90 mini-table
      const colsClass = entries.length === 1 ? "" : entries.length === 2 ? "grid-2" : "grid-3";
      const cardsWrap = document.createElement("div");
      if (colsClass) cardsWrap.className = colsClass;

      for (const entry of entries) {
        const card = document.createElement("div");
        card.className = "card";
        const name = entry.municipality_name || entry.municipality_code;
        const count = Number(entry.transaction_count || 0);

        if (count === 0) {
          card.innerHTML = `<h3 class="card-title">${escapeHtml(
            name
          )}</h3><div class="notice notice-info" style="margin-top:10px">No transactions match the current filters for this area.</div>`;
          cardsWrap.appendChild(card);
          continue;
        }

        const warnHtml =
          count < lowThresh
            ? `<div class="notice notice-warn" style="margin:8px 0">⚠️ Low sample: ${formatNumber(
                count
              )} transactions (&lt; ${lowThresh}). Treat with caution.</div>`
            : "";

        const span =
          entry.earliest_year && entry.latest_year
            ? `${Math.trunc(entry.earliest_year)}–${Math.trunc(entry.latest_year)}`
            : "";
        const avgArea =
          entry.avg_area_m2 !== null && entry.avg_area_m2 !== undefined
            ? `${Number(entry.avg_area_m2).toFixed(1)} m²`
            : "N/A";

        card.innerHTML = `
          <h3 class="card-title">${escapeHtml(name)}</h3>
          <p class="card-subtitle">${escapeHtml(formatNumber(count))} transactions${
          span ? ` · ${escapeHtml(span)}` : ""
        } · avg area ${escapeHtml(avgArea)}</p>
          ${warnHtml}
          <div class="grid-2" style="margin:12px 0">
            <div class="kpi-card">
              <div class="kpi-label">Median Unit Price</div>
              <div class="kpi-value-row"><span class="kpi-value" style="font-size:18px">${escapeHtml(
                fmtUnit(entry.unit_price_p50)
              )}</span></div>
            </div>
            <div class="kpi-card">
              <div class="kpi-label">Median Total Price</div>
              <div class="kpi-value-row"><span class="kpi-value" style="font-size:18px">${escapeHtml(
                fmtTotal(entry.total_price_p50)
              )}</span></div>
            </div>
          </div>
          <div class="table-scroll">
            <table class="kv-table">
              <thead>
                <tr>
                  <th>Metric</th>
                  <th class="num">p25</th>
                  <th class="num">p50</th>
                  <th class="num">p75</th>
                  <th class="num">p90</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td>Total (${escapeHtml(currency)})</td>
                  <td class="num">${escapeHtml(fmtTotal(entry.total_price_p25))}</td>
                  <td class="num"><strong>${escapeHtml(fmtTotal(entry.total_price_p50))}</strong></td>
                  <td class="num">${escapeHtml(fmtTotal(entry.total_price_p75))}</td>
                  <td class="num">${escapeHtml(fmtTotal(entry.total_price_p90))}</td>
                </tr>
                <tr>
                  <td>Unit (${escapeHtml(unitLabel)})</td>
                  <td class="num">${escapeHtml(fmtUnit(entry.unit_price_p25))}</td>
                  <td class="num"><strong>${escapeHtml(fmtUnit(entry.unit_price_p50))}</strong></td>
                  <td class="num">${escapeHtml(fmtUnit(entry.unit_price_p75))}</td>
                  <td class="num">${escapeHtml(fmtUnit(entry.unit_price_p90))}</td>
                </tr>
              </tbody>
            </table>
          </div>
        `;
        cardsWrap.appendChild(card);
      }
      host.appendChild(cardsWrap);

      // 2. Unit Price Percentile Dumbbell Chart
      const populated = entries.filter((e) => Number(e.transaction_count || 0) > 0);
      if (populated.length) {
        const dumbCard = document.createElement("div");
        dumbCard.className = "card";
        dumbCard.innerHTML = `<div class="card-header"><h3 class="card-title">Unit Price Percentile Spread (${escapeHtml(
          unitLabel
        )})</h3></div>`;
        const dumbEl = document.createElement("div");
        dumbEl.className = "chart-box";
        dumbEl.style.minHeight = `${Math.max(240, 105 * populated.length)}px`;
        dumbEl.style.height = `${Math.max(240, 105 * populated.length)}px`;
        dumbCard.appendChild(dumbEl);
        host.appendChild(dumbCard);

        const convUnit = (v) =>
          convertPrice(v, { currency, useTsubo, fxRates, isUnitPrice: true });

        const yNames = populated.map((e) => e.municipality_name || e.municipality_code);
        const spanData = populated.map((e, idx) => [convUnit(e.unit_price_p25), convUnit(e.unit_price_p90), idx]);
        const pctSeries = [
          { key: "unit_price_p25", name: "p25", color: "#64748b", size: 10 },
          { key: "unit_price_p50", name: "p50 (Median)", color: "#1d4ed8", size: 15 },
          { key: "unit_price_p75", name: "p75", color: "#475569", size: 10 },
          { key: "unit_price_p90", name: "p90", color: "#a23b72", size: 10 },
        ];

        const dumbChart = initChart(dumbEl);
        dumbChart.setOption({
          tooltip: {
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (items) => {
              const idx = items?.[0]?.dataIndex ?? 0;
              const entry = populated[idx];
              if (!entry) return "";
              return tooltipText(entry.municipality_name || entry.municipality_code, [
                ["p25", formatConvertedPrice(convUnit(entry.unit_price_p25), currency, dec)],
                ["p50 (Median)", formatConvertedPrice(convUnit(entry.unit_price_p50), currency, dec)],
                ["p75", formatConvertedPrice(convUnit(entry.unit_price_p75), currency, dec)],
                ["p90", formatConvertedPrice(convUnit(entry.unit_price_p90), currency, dec)],
              ]);
            },
          },
          legend: { top: 0, data: pctSeries.map((s) => s.name) },
          grid: { left: 140, right: 28, top: 38, bottom: 38 },
          xAxis: {
            type: "value",
            name: unitLabel,
            scale: true,
            axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) },
          },
          yAxis: { type: "category", data: yNames, inverse: true },
          series: [
            {
              type: "custom",
              encode: { x: [0, 1], y: 2 },
              silent: true,
              renderItem: (_params, api) => {
                const start = api.coord([api.value(0), api.value(2)]);
                const end = api.coord([api.value(1), api.value(2)]);
                return {
                  type: "line",
                  shape: { x1: start[0], y1: start[1], x2: end[0], y2: end[1] },
                  style: { stroke: "#cbd5e1", lineWidth: 6, lineCap: "round" },
                };
              },
              data: spanData,
            },
            ...pctSeries.map((s) => ({
              name: s.name,
              type: "scatter",
              symbolSize: s.size,
              itemStyle: { color: s.color },
              data: populated.map((e, idx) => [convUnit(e[s.key]), idx]),
            })),
          ],
        });
      }

      // 3. Snapshot Summary Table & CSV Export
      const summaryRows = entries.map((e) => ({
        name: e.municipality_name || e.municipality_code,
        code: e.municipality_code,
        transactions: Number(e.transaction_count || 0),
        total_p25: convertPrice(e.total_price_p25, { currency, fxRates, isUnitPrice: false }),
        total_p50: convertPrice(e.total_price_p50, { currency, fxRates, isUnitPrice: false }),
        total_p75: convertPrice(e.total_price_p75, { currency, fxRates, isUnitPrice: false }),
        total_p90: convertPrice(e.total_price_p90, { currency, fxRates, isUnitPrice: false }),
        unit_p25: convertPrice(e.unit_price_p25, { currency, useTsubo, fxRates, isUnitPrice: true }),
        unit_p50: convertPrice(e.unit_price_p50, { currency, useTsubo, fxRates, isUnitPrice: true }),
        unit_p75: convertPrice(e.unit_price_p75, { currency, useTsubo, fxRates, isUnitPrice: true }),
        unit_p90: convertPrice(e.unit_price_p90, { currency, useTsubo, fxRates, isUnitPrice: true }),
        avg_area_m2: e.avg_area_m2 !== null && e.avg_area_m2 !== undefined ? Number(e.avg_area_m2) : null,
        low_sample: Number(e.transaction_count || 0) < lowThresh,
      }));

      const summaryCard = document.createElement("div");
      summaryCard.className = "card";
      summaryCard.innerHTML = `<div class="card-header"><h3 class="card-title">Snapshot Summary</h3></div>`;
      const csvBtn = document.createElement("button");
      csvBtn.type = "button";
      csvBtn.className = "btn btn-secondary btn-sm";
      csvBtn.textContent = "📥 Download CSV";
      const totDec = currency === "JPY" ? 0 : 0;
      csvBtn.addEventListener("click", () => {
        downloadCsv(
          `area_snapshot_${ui.selectedMunis.join("+")}_${currency}.csv`,
          [
            "Municipality",
            "Code",
            "Transactions",
            `Total p25 (${currency})`,
            `Total p50 (${currency})`,
            `Total p75 (${currency})`,
            `Total p90 (${currency})`,
            `Unit p25 (${unitLabel})`,
            `Unit p50 (${unitLabel})`,
            `Unit p75 (${unitLabel})`,
            `Unit p90 (${unitLabel})`,
            "Avg area (m2)",
            "Low sample",
          ],
          summaryRows.map((r) => [
            r.name,
            r.code,
            r.transactions,
            r.total_p25 !== null ? r.total_p25.toFixed(totDec) : "",
            r.total_p50 !== null ? r.total_p50.toFixed(totDec) : "",
            r.total_p75 !== null ? r.total_p75.toFixed(totDec) : "",
            r.total_p90 !== null ? r.total_p90.toFixed(totDec) : "",
            r.unit_p25 !== null ? r.unit_p25.toFixed(dec) : "",
            r.unit_p50 !== null ? r.unit_p50.toFixed(dec) : "",
            r.unit_p75 !== null ? r.unit_p75.toFixed(dec) : "",
            r.unit_p90 !== null ? r.unit_p90.toFixed(dec) : "",
            r.avg_area_m2 !== null ? r.avg_area_m2.toFixed(1) : "",
            r.low_sample ? "Yes" : "No",
          ])
        );
      });
      const summaryHost = document.createElement("div");
      summaryCard.appendChild(summaryHost);
      host.appendChild(summaryCard);

      createSortableTable({
        container: summaryHost,
        columns: [
          { key: "name", label: "Municipality" },
          { key: "transactions", label: "Transactions", numeric: true, format: (v) => formatNumber(v) },
          { key: "total_p25", label: `Total p25 (${currency})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, 0) },
          { key: "total_p50", label: `Total p50 (${currency})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, 0) },
          { key: "total_p75", label: `Total p75 (${currency})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, 0) },
          { key: "total_p90", label: `Total p90 (${currency})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, 0) },
          { key: "unit_p25", label: `Unit p25 (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
          { key: "unit_p50", label: `Unit p50 (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
          { key: "unit_p75", label: `Unit p75 (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
          { key: "unit_p90", label: `Unit p90 (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
          { key: "avg_area_m2", label: "Avg m²", numeric: true, format: (v) => (v !== null ? v.toFixed(1) : "N/A") },
        ],
        rows: summaryRows,
        defaultSortKey: "unit_p50",
        searchable: false,
        toolbarExtra: csvBtn,
      });

      // 4. Segments by Municipality
      const segEntries = entries.filter((e) => (e.segments || []).length > 0);
      if (segEntries.length) {
        const segCard = document.createElement("div");
        segCard.className = "card";
        segCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">Segments by Municipality</h3><p class="card-subtitle">Property-type segments as recorded by MLIT</p></div></div>`;
        const segWrap = document.createElement("div");
        segWrap.className = "view-root";
        for (const entry of segEntries) {
          const mName = entry.municipality_name || entry.municipality_code;
          const det = document.createElement("details");
          det.className = "accordion-section";
          det.open = segEntries.length === 1;
          det.innerHTML = `<summary>📦 ${escapeHtml(mName)} — segments (${entry.segments.length})</summary>`;
          const body = document.createElement("div");
          body.className = "accordion-body";
          createSortableTable({
            container: body,
            searchable: false,
            columns: [
              { key: "segment", label: "Segment" },
              { key: "transaction_count", label: "Transactions", numeric: true, format: (v) => formatNumber(v) },
              { key: "total_p50", label: `Median Total (${currency})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, 0) },
              { key: "unit_p50", label: `Median Unit (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
              { key: "low_sample", label: "Low Sample", format: (v) => (v ? "⚠️ Yes" : "No") },
            ],
            rows: entry.segments.map((s) => ({
              segment: s.segment,
              transaction_count: Number(s.transaction_count || 0),
              total_p50: convertPrice(s.total_price_p50, { currency, fxRates, isUnitPrice: false }),
              unit_p50: convertPrice(s.unit_price_p50, { currency, useTsubo, fxRates, isUnitPrice: true }),
              low_sample: Number(s.transaction_count || 0) < lowThresh,
            })),
            defaultSortKey: "transaction_count",
          });
          det.appendChild(body);
          segWrap.appendChild(det);
        }
        segCard.appendChild(segWrap);
        host.appendChild(segCard);
      }

      // 5. Condo Size Bands
      const bandEntries = entries.filter((e) => (e.size_bands || []).length > 0);
      const bandCard = document.createElement("div");
      bandCard.className = "card";
      bandCard.innerHTML = `<div class="card-header"><h3 class="card-title">Condo Size Bands (${escapeHtml(
        condoType
      )})</h3></div>`;
      if (!bandEntries.length) {
        bandCard.innerHTML += `<div class="notice notice-info">No condominium size-band data for the current selection and filters.</div>`;
      } else {
        const bandWrap = document.createElement("div");
        bandWrap.className = "view-root";
        for (const entry of bandEntries) {
          const mName = entry.municipality_name || entry.municipality_code;
          const det = document.createElement("details");
          det.className = "accordion-section";
          det.open = bandEntries.length === 1;
          det.innerHTML = `<summary>📐 ${escapeHtml(mName)} — size bands (${entry.size_bands.length})</summary>`;
          const body = document.createElement("div");
          body.className = "accordion-body";
          createSortableTable({
            container: body,
            searchable: false,
            columns: [
              { key: "size_band", label: "Size Band" },
              { key: "transaction_count", label: "Transactions", numeric: true, format: (v) => formatNumber(v) },
              { key: "total_p50", label: `Median Total (${currency})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, 0) },
              { key: "unit_p50", label: `Median Unit (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
              { key: "low_sample", label: "Low Sample", format: (v) => (v ? "⚠️ Yes" : "No") },
            ],
            rows: entry.size_bands.map((b) => ({
              size_band: b.size_band,
              transaction_count: Number(b.transaction_count || 0),
              total_p50: convertPrice(b.total_price_p50, { currency, fxRates, isUnitPrice: false }),
              unit_p50: convertPrice(b.unit_price_p50, { currency, useTsubo, fxRates, isUnitPrice: true }),
              low_sample: Number(b.transaction_count || 0) < lowThresh,
            })),
          });
          det.appendChild(body);
          bandWrap.appendChild(det);
        }
        bandCard.appendChild(bandWrap);
      }
      host.appendChild(bandCard);

      // 6. Top Districts
      const distRows = data?.top_districts || [];
      const distCard = document.createElement("div");
      distCard.className = "card";
      distCard.innerHTML = `<div class="card-header"><h3 class="card-title">Top Districts by Median Unit Price (${escapeHtml(
        unitLabel
      )})</h3></div>`;
      if (!distRows.length) {
        distCard.innerHTML += `<div class="notice notice-info">No district-level data for the current selection and filters.</div>`;
      } else {
        const distHost = document.createElement("div");
        distCard.appendChild(distHost);
        createSortableTable({
          container: distHost,
          columns: [
            { key: "municipality_name", label: "Municipality" },
            { key: "district_name", label: "District" },
            { key: "transaction_count", label: "Transactions", numeric: true, format: (v) => formatNumber(v) },
            { key: "unit_p50", label: `Median (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
            { key: "low_sample", label: "Low Sample", format: (v) => (v ? "⚠️ Yes" : "No") },
          ],
          rows: distRows.map((d) => ({
            municipality_name: d.municipality_name,
            district_name: d.district_name,
            transaction_count: Number(d.transaction_count || 0),
            unit_p50: convertPrice(d.unit_price_p50, { currency, useTsubo, fxRates, isUnitPrice: true }),
            low_sample: Number(d.transaction_count || 0) < lowThresh,
          })),
          defaultSortKey: "unit_p50",
        });
      }
      host.appendChild(distCard);
    } catch (err) {
      if (err?.name === "AbortError") return;
      host.innerHTML = `<div class="notice notice-error">Failed to load area snapshot: ${escapeHtml(
        err.message
      )}</div>`;
    }
  }

  return { render };
}
