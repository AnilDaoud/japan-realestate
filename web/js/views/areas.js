import { buildFilterParams, fetchJson, loadGeoJson } from "../api.js";
import {
  createSegmentedControl,
  createSortableTable,
  disposeViewCharts,
  initChart,
  showToast,
  tooltipText,
} from "../components.js";
import {
  convertPrice,
  downloadCsv,
  escapeHtml,
  formatConvertedPrice,
  formatNumber,
  formatPct,
  getUnitLabel,
} from "../format.js";

const REGISTERED_MAPS = new Set();
const GEO_NAME_BY_CODE = new Map();

function indexGeoNames(mapName, geo) {
  const byCode = new Map();
  for (const f of geo?.features || []) {
    const code = String(f.properties?.code || "").trim();
    const label = f.properties?.name || f.properties?.name_ja || code;
    if (code) byCode.set(code, String(label));
  }
  GEO_NAME_BY_CODE.set(mapName, byCode);
}

async function ensureMapRegistered(mapName) {
  if (REGISTERED_MAPS.has(mapName)) return;
  if (mapName === "japan") {
    const geo = await loadGeoJson("japan_prefectures.geojson");
    window.echarts.registerMap("japan", geo);
    indexGeoNames("japan", geo);
  } else if (mapName === "tokyo") {
    const geo = await loadGeoJson("tokyo_municipalities.geojson");
    window.echarts.registerMap("tokyo", geo);
    indexGeoNames("tokyo", geo);
  } else if (mapName === "tokyo23") {
    const geo = await loadGeoJson("tokyo_municipalities.geojson");
    const filtered = {
      ...geo,
      features: (geo.features || []).filter((f) => {
        const c = String(f.properties?.code || "").trim();
        return c >= "13101" && c <= "13123";
      }),
    };
    window.echarts.registerMap("tokyo23", filtered);
    indexGeoNames("tokyo23", filtered);
  }
  REGISTERED_MAPS.add(mapName);
}

function colorForValue(val, minV, maxV, useYoy) {
  if (val === null || val === undefined || !Number.isFinite(val)) return "#cbd5e1";
  if (useYoy) {
    const limit = Math.max(Math.abs(minV), Math.abs(maxV), 1);
    const t = Math.max(-1, Math.min(1, val / limit));
    if (t >= 0) {
      const g = Math.round(220 - t * 170);
      return `rgb(${Math.round(225 - t * 5)}, ${g}, ${Math.round(225 - t * 185)})`;
    }
    const a = -t;
    return `rgb(${Math.round(225 - a * 185)}, ${Math.round(225 - a * 125)}, ${Math.round(230 + a * 15)})`;
  }
  const span = maxV > minV ? maxV - minV : 1;
  const t = Math.max(0, Math.min(1, (val - minV) / span));
  if (t < 0.5) {
    const k = t * 2;
    return `rgb(${Math.round(22 + k * 218)}, ${Math.round(163 + k * 37)}, ${Math.round(74 - k * 54)})`;
  }
  const k = (t - 0.5) * 2;
  return `rgb(${Math.round(240 - k * 20)}, ${Math.round(200 - k * 160)}, ${Math.round(20 + k * 18)})`;
}

export function createAreasView() {
  let cachedKey = null;
  let cachedData = null;

  const ui = {
    scope: "prefecture",
    priceData: "ttm",
    metric: "median",
  };

  async function render({ rootEl, state, onSelectArea, forceFetch = false }) {
    disposeViewCharts();
    const { filters, display, bootstrap } = state;
    const prefCode = filters.prefecture_code || "13";
    const prefName = state.prefectureName || "Selected Prefecture";
    const yrRange = filters.year_range || [2005, 2026];
    const currency = display.currency;
    const useTsubo = display.useTsubo;
    const fxRates = bootstrap?.fx_rates;
    const unitLabel = getUnitLabel(currency, useTsubo);

    const scopeOptions = [
      { value: "prefecture", label: `Within ${prefName}` },
      { value: "tokyo23", label: "Tokyo 23 Wards" },
      { value: "national", label: "All Japan (47 Prefectures)" },
    ];
    const priceOptions = [
      { value: "ttm", label: "Trailing 4 Quarters" },
      { value: "full", label: `Full Period (${yrRange[0]}–${yrRange[1]})` },
    ];

    rootEl.innerHTML = "";

    const ctrlCard = document.createElement("div");
    ctrlCard.className = "card";
    const ctrlBar = document.createElement("div");
    ctrlBar.className = "controls-bar";

    const scopeGroup = document.createElement("div");
    scopeGroup.className = "control-group";
    scopeGroup.innerHTML = `<span class="control-label">Geographic Scope</span>`;
    scopeGroup.appendChild(
      createSegmentedControl({
        options: scopeOptions,
        value: ui.scope,
        onChange: (val) => {
          ui.scope = val;
          render({ rootEl, state, onSelectArea, forceFetch: true });
        },
      })
    );
    ctrlBar.appendChild(scopeGroup);

    const dataGroup = document.createElement("div");
    dataGroup.className = "control-group";
    dataGroup.innerHTML = `<span class="control-label">Price Data</span>`;
    dataGroup.appendChild(
      createSegmentedControl({
        options: priceOptions,
        value: ui.priceData,
        onChange: (val) => {
          ui.priceData = val;
          render({ rootEl, state, onSelectArea, forceFetch: true });
        },
      })
    );
    ctrlBar.appendChild(dataGroup);

    const metricGroup = document.createElement("div");
    metricGroup.className = "control-group";
    metricGroup.innerHTML = `<span class="control-label">Color / Rank By</span>`;
    metricGroup.appendChild(
      createSegmentedControl({
        options: [
          { value: "median", label: "Median Price" },
          { value: "yoy", label: "YoY % Change" },
        ],
        value: ui.metric,
        onChange: (val) => {
          ui.metric = val;
          render({ rootEl, state, onSelectArea, forceFetch: false });
        },
      })
    );
    ctrlBar.appendChild(metricGroup);
    ctrlCard.appendChild(ctrlBar);
    rootEl.appendChild(ctrlCard);

    const host = document.createElement("div");
    host.className = "view-root";
    host.innerHTML = `<div class="card loading-card">Loading area comparison...</div>`;
    rootEl.appendChild(host);

    const latestOnly = ui.priceData === "ttm";
    const params = {
      ...buildFilterParams(filters, {
        exclude: ui.scope === "national" ? ["prefecture_code", "municipality_codes", "districts"] : ["municipality_codes", "districts"],
      }),
      scope: ui.scope,
      latest_only: String(latestOnly),
    };
    if (ui.scope === "tokyo23") {
      params.prefecture_code = "13";
    }
    const reqKey = JSON.stringify(params);

    try {
      let data;
      if (!forceFetch && cachedKey === reqKey && cachedData) {
        data = cachedData;
      } else {
        data = await fetchJson("/dashboard/areas/comparison", params, { channel: "view-areas" });
        cachedKey = reqKey;
        cachedData = data;
      }

      if (!host.isConnected) return;
      host.innerHTML = "";

      const rawRows = data?.rows || [];
      if (!rawRows.length) {
        host.innerHTML =
          ui.scope === "prefecture" && !state.hasMunicipalityData
            ? `<div class="notice notice-info">${escapeHtml(prefName)} has no ward/city breakdown in MLIT data. Switch to <strong>All Japan (47 Prefectures)</strong> or <strong>Tokyo 23 Wards</strong> above.</div>`
            : `<div class="notice notice-warn">No area comparison data matches the current filters.</div>`;
        return;
      }

      const ttmWindow = data.ttm_window || `${yrRange[1]}`;
      const ttmPrevWindow = data.ttm_prev_window || `${yrRange[1] - 1}`;
      const periodDisplay = latestOnly ? `Trailing 4Q (${ttmWindow})` : `${yrRange[0]}–${yrRange[1]}`;
      const useYoy = ui.metric === "yoy";
      const areaLabel =
        ui.scope === "national"
          ? "Prefecture"
          : ui.scope === "tokyo23"
          ? "Special Ward"
          : "Ward / City";
      const colorLabel = useYoy ? `YoY % (${ttmWindow} vs ${ttmPrevWindow})` : unitLabel;

      const rows = rawRows.map((r) => {
        const displayMedian = convertPrice(r.median_price_m2, {
          currency,
          useTsubo,
          fxRates,
          isUnitPrice: true,
        });
        const displayAvg = convertPrice(r.avg_price_m2, {
          currency,
          useTsubo,
          fxRates,
          isUnitPrice: true,
        });
        const metricVal = useYoy ? r.yoy_pct : displayMedian;
        return {
          ...r,
          display_median: displayMedian,
          display_avg: displayAvg,
          metric_val: metricVal,
        };
      });

      const validMetrics = rows
        .map((r) => r.metric_val)
        .filter((v) => v !== null && v !== undefined && Number.isFinite(v));
      const minVal = validMetrics.length ? Math.min(...validMetrics) : 0;
      const maxVal = validMetrics.length ? Math.max(...validMetrics) : 1;
      const maxAbs = validMetrics.length
        ? Math.max(...validMetrics.map((v) => Math.abs(v)), 1)
        : 5;

      // 1. Interactive Choropleth Map
      const mapName =
        ui.scope === "national"
          ? "japan"
          : ui.scope === "tokyo23"
          ? "tokyo23"
          : prefCode === "13"
          ? "tokyo"
          : null;

      if (mapName && validMetrics.length) {
        const mapCard = document.createElement("div");
        mapCard.className = "card";
        const mapTitle =
          ui.scope === "national"
            ? `Japan Prefectures — ${colorLabel}`
            : ui.scope === "tokyo23"
            ? `Tokyo 23 Special Wards — ${colorLabel}`
            : `Tokyo Wards & Cities — ${colorLabel}`;
        mapCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">${escapeHtml(
          mapTitle
        )}</h3><p class="card-subtitle">Scroll to zoom, drag to pan, or click any area to filter the dashboard</p></div></div>`;
        const mapEl = document.createElement("div");
        mapEl.className = "chart-box chart-map";
        mapCard.appendChild(mapEl);
        host.appendChild(mapCard);

        await ensureMapRegistered(mapName);
        if (!mapEl.isConnected) return;

        const mapChart = initChart(mapEl);
        const dec = currency === "JPY" ? 0 : 1;
        const mapSeriesData = rows
          .filter((r) => r.metric_val !== null && r.metric_val !== undefined && Number.isFinite(r.metric_val))
          .map((r) => ({
            name: String(r.code),
            areaName: r.name,
            value: Number(r.metric_val),
            display_median: r.display_median,
            yoy_pct: r.yoy_pct,
            transactions: r.transactions,
          }));

        mapChart.setOption({
          tooltip: {
            trigger: "item",
            formatter: (p) => {
              const d = p.data;
              const code = String(d?.name || p.name || "").trim();
              if (!d || d.transactions === undefined || !Number.isFinite(Number(d.value))) {
                const areaLabelFallback = GEO_NAME_BY_CODE.get(mapName)?.get(code) || p.name || "Area";
                return tooltipText(areaLabelFallback, [["Status", "No matching transactions"]]);
              }
              return tooltipText(d.areaName || p.name, [
                [`Median (${unitLabel})`, formatConvertedPrice(d.display_median, currency, dec)],
                ["YoY % (TTM)", formatPct(d.yoy_pct)],
                ["Transactions", formatNumber(d.transactions)],
                ["Action", "Click to filter"],
              ]);
            },
          },
          visualMap: {
            left: 16,
            bottom: 16,
            min: useYoy ? -maxAbs : minVal,
            max: useYoy ? maxAbs : maxVal,
            calculable: true,
            text: useYoy
              ? [`+${maxAbs.toFixed(1)}%`, `-${maxAbs.toFixed(1)}%`]
              : [formatConvertedPrice(maxVal, currency, 0), formatConvertedPrice(minVal, currency, 0)],
            inRange: {
              color: useYoy
                ? ["#2563eb", "#e2e8f0", "#dc2626"]
                : ["#15803d", "#84cc16", "#facc15", "#f97316", "#dc2626"],
            },
          },
          series: [
            {
              name: mapTitle,
              type: "map",
              map: mapName,
              nameProperty: "code",
              roam: true,
              emphasis: {
                label: { show: false },
                itemStyle: { areaColor: "#fde047", borderColor: "#0f172a", borderWidth: 1.5 },
              },
              itemStyle: { borderColor: "#ffffff", borderWidth: 0.9, areaColor: "#e2e8f0" },
              data: mapSeriesData,
            },
          ],
        });

        mapChart.on("click", async (params) => {
          const d = params.data;
          if (!d || d.transactions === undefined || !Number.isFinite(Number(d.value))) {
            const code = String(d?.name || params.name || "").trim();
            const label = GEO_NAME_BY_CODE.get(mapName)?.get(code) || params.name || "Area";
            showToast(`No matching transactions in ${label}`, "info", 2000);
            return;
          }
          const code = String(d.name || "").trim();
          const areaName = d.areaName || code;
          if (!code || !onSelectArea) return;
          try {
            const ok = await onSelectArea(
              ui.scope === "national"
                ? { type: "prefecture", code, name: areaName }
                : { type: "municipality", prefectureCode: "13", code, name: areaName }
            );
            if (ok !== false) {
              showToast(`Filtered to ${areaName}`, "success");
            }
          } catch (err) {
            if (err?.name !== "AbortError") {
              showToast(`Filter update failed: ${err.message}`, "error");
            }
          }
        });
      }

      // 2. Bar Chart (no head(30) truncation for <= 60 areas!)
      const ranked = rows
        .filter((r) => r.metric_val !== null && r.metric_val !== undefined && Number.isFinite(r.metric_val))
        .sort((a, b) => b.metric_val - a.metric_val);

      let barRows = ranked;
      let titleSuffix = "";
      if (ranked.length > 60) {
        if (useYoy) {
          barRows = [...ranked.slice(0, 20), ...ranked.slice(-20)];
          titleSuffix = ` (Top 20 & Bottom 20 of ${ranked.length})`;
        } else {
          barRows = ranked.slice(0, 40);
          titleSuffix = ` (Top 40 of ${ranked.length})`;
        }
      }

      const barCard = document.createElement("div");
      barCard.className = "card";
      const metricLabel = useYoy ? "YoY % Change" : "Median Price";
      barCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">${escapeHtml(
        `${metricLabel} by ${areaLabel} — ${periodDisplay}${titleSuffix}`
      )}</h3><p class="card-subtitle">${escapeHtml(colorLabel)} · Showing ${barRows.length} areas</p></div></div>`;

      if (!barRows.length) {
        const info = document.createElement("div");
        info.className = "notice notice-info";
        info.textContent = `No ${metricLabel} data available for the selected period.`;
        barCard.appendChild(info);
      } else {
        const barEl = document.createElement("div");
        barEl.className = "chart-box chart-tall";
        barCard.appendChild(barEl);

        const barChart = initChart(barEl);
        const dec = currency === "JPY" ? 0 : 1;
        barChart.setOption({
          tooltip: {
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (items) => {
              const idx = items?.[0]?.dataIndex;
              const r = barRows[idx];
              if (!r) return "";
              return tooltipText(r.name, [
                [`Median (${unitLabel})`, formatConvertedPrice(r.display_median, currency, dec)],
                [`Average (${unitLabel})`, formatConvertedPrice(r.display_avg, currency, dec)],
                ["YoY % (TTM)", formatPct(r.yoy_pct)],
                ["Transactions", formatNumber(r.transactions)],
              ]);
            },
          },
          grid: { left: 74, right: 24, top: 30, bottom: barRows.length > 25 ? 110 : 88 },
          dataZoom:
            barRows.length > 25
              ? [
                  { type: "inside" },
                  { type: "slider", height: 20, bottom: 6 },
                ]
              : [],
          xAxis: {
            type: "category",
            data: barRows.map((r) => r.name),
            axisLabel: { rotate: 45, interval: 0, fontSize: 11 },
          },
          yAxis: {
            type: "value",
            axisLabel: {
              formatter: (v) =>
                useYoy ? `${v > 0 ? "+" : ""}${v.toFixed(1)}%` : formatConvertedPrice(v, currency, 0),
            },
          },
          series: [
            {
              type: "bar",
              data: barRows.map((r) => ({
                value: r.metric_val,
                itemStyle: { color: colorForValue(r.metric_val, minVal, maxVal, useYoy) },
              })),
              markLine: useYoy
                ? {
                    silent: true,
                    symbol: "none",
                    lineStyle: { type: "dashed", color: "#64748b" },
                    data: [{ yAxis: 0 }],
                  }
                : undefined,
            },
          ],
        });
      }
      host.appendChild(barCard);

      // 3. Price & Volume Treemap
      if (ranked.length) {
        const treeCard = document.createElement("div");
        treeCard.className = "card";
        treeCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">Price & Volume Treemap</h3><p class="card-subtitle">Box size = transactions · Color = ${escapeHtml(
          colorLabel
        )}</p></div></div>`;
        const treeEl = document.createElement("div");
        treeEl.className = "chart-box chart-tall";
        treeCard.appendChild(treeEl);
        host.appendChild(treeCard);

        const treeChart = initChart(treeEl);
        const dec = currency === "JPY" ? 0 : 1;
        treeChart.setOption({
          tooltip: {
            formatter: (p) => {
              const d = p.data?.raw;
              if (!d) return "";
              return tooltipText(d.name, [
                ["Transactions", formatNumber(d.transactions)],
                [`Median (${unitLabel})`, formatConvertedPrice(d.display_median, currency, dec)],
                ["YoY % (TTM)", formatPct(d.yoy_pct)],
              ]);
            },
          },
          series: [
            {
              type: "treemap",
              roam: false,
              nodeClick: false,
              breadcrumb: { show: false },
              label: { show: true, formatter: "{b}" },
              itemStyle: { borderColor: "#ffffff", borderWidth: 1.5 },
              data: ranked.map((r) => ({
                name: r.name,
                value: r.transactions,
                raw: r,
                itemStyle: { color: colorForValue(r.metric_val, minVal, maxVal, useYoy) },
              })),
            },
          ],
        });
      }

      // 4. Sortable Table & CSV Download
      const tableCard = document.createElement("div");
      tableCard.className = "card";
      const tHead = document.createElement("div");
      tHead.className = "card-header";
      tHead.innerHTML = `<div><h3 class="card-title">Data by ${escapeHtml(areaLabel)}</h3></div>`;
      const csvBtn = document.createElement("button");
      csvBtn.type = "button";
      csvBtn.className = "btn btn-secondary btn-sm";
      csvBtn.textContent = "📥 Download CSV";

      const yoyColLabel = `YoY % (${ttmWindow} vs prior 4Q)`;
      const dec = currency === "JPY" ? 0 : 1;
      const sortedForExport = [...rows].sort((a, b) => {
        const va = a.metric_val ?? -Infinity;
        const vb = b.metric_val ?? -Infinity;
        return vb - va;
      });

      csvBtn.addEventListener("click", () => {
        const periodTag = latestOnly
          ? ttmWindow.replace(/\s+/g, "").replace(/–/g, "_")
          : `${yrRange[0]}-${yrRange[1]}`;
        const scopeTag =
          ui.scope === "national"
            ? "all_japan"
            : ui.scope === "tokyo23"
            ? "tokyo_23_wards"
            : prefName;
        downloadCsv(
          `area_prices_${scopeTag}_${currency}_${periodTag}.csv`,
          [areaLabel, "Transactions", `Median (${unitLabel})`, `Average (${unitLabel})`, yoyColLabel],
          sortedForExport.map((r) => [
            r.name,
            r.transactions,
            r.display_median !== null && r.display_median !== undefined ? r.display_median.toFixed(dec) : "",
            r.display_avg !== null && r.display_avg !== undefined ? r.display_avg.toFixed(dec) : "",
            r.yoy_pct !== null && r.yoy_pct !== undefined ? r.yoy_pct.toFixed(1) : "",
          ])
        );
      });

      const tableHost = document.createElement("div");
      tableCard.appendChild(tHead);
      tableCard.appendChild(tableHost);
      host.appendChild(tableCard);

      createSortableTable({
        container: tableHost,
        columns: [
          { key: "name", label: areaLabel, numeric: false },
          { key: "transactions", label: "Transactions", numeric: true, format: (v) => formatNumber(v) },
          {
            key: "display_median",
            label: `Median (${unitLabel})`,
            numeric: true,
            format: (v) => formatConvertedPrice(v, currency, dec),
          },
          {
            key: "display_avg",
            label: `Average (${unitLabel})`,
            numeric: true,
            format: (v) => formatConvertedPrice(v, currency, dec),
          },
          {
            key: "yoy_pct",
            label: yoyColLabel,
            numeric: true,
            colorize: true,
            format: (v) => formatPct(v, 1),
          },
        ],
        rows: sortedForExport,
        defaultSortKey: useYoy ? "yoy_pct" : "display_median",
        defaultSortDir: "desc",
        toolbarExtra: csvBtn,
      });
    } catch (err) {
      if (err?.name === "AbortError") return;
      host.innerHTML = `<div class="notice notice-error">Failed to load area comparison: ${escapeHtml(err.message)}</div>`;
    }
  }

  return { render };
}
