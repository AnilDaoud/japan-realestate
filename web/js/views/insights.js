import { buildFilterParams, fetchJson } from "../api.js";
import { disposeViewCharts, initChart, tooltipText } from "../components.js";
import {
  convertPrice,
  escapeHtml,
  formatConvertedPrice,
  formatNumber,
  formatPct,
  getCurrencySymbol,
  getUnitLabel,
} from "../format.js";

const INSIGHTS_LIST = [
  { key: "renovation", label: "🔧 Renovation Premium Crossover", locAware: true, note: "Un-renovated units command a premium in newer buildings, while for older buildings (>~17 years) renovated units fetch substantially more." },
  { key: "volume_price", label: "📈 Volume & Price History", locAware: true, note: "Transaction volume roughly doubled in 2021 (MLIT reporting expansion) while unit prices rose steadily post-2019." },
  { key: "depreciation", label: "📉 Condo Depreciation Curve", locAware: true, note: "Condo prices fall rapidly over the first ~30 years, then plateau around a floor value." },
  { key: "structure", label: "🏗️ Structure Type Premium", locAware: true, note: "RC/SRC structures command a persistent premium over wood (W) and light steel (LS)." },
  { key: "seasonality", label: "📅 Quarterly Seasonality", locAware: false, note: "Q1 (Jan–Mar) and Q3 tend to trade slightly above the annual median; Q4 tends to be softer." },
  { key: "auction", label: "⚖️ Auction & Non-Arms-Length Discount", locAware: true, note: "Auction/court and related-party sales transact substantially below arms-length market prices." },
  { key: "land_chars", label: "📐 Land Shape & Road Frontage", locAware: true, note: "Irregular lots and narrow fronting roads (<4m building-code setbacks) trade at deep discounts." },
  { key: "ward_rankings", label: "🏙️ Tokyo Ward Rankings", locAware: false, note: "Minato, Chiyoda, and Shibuya consistently lead Tokyo's ward hierarchy." },
  { key: "big_ticket", label: "💎 Price Bracket Trends", locAware: true, note: "The ¥100M+ segment has expanded substantially while sub-¥10M share has shrunk." },
  { key: "zoning", label: "🏢 Zoning Density Premium", locAware: true, note: "Higher FAR zoning directly expands buildable floor space, driving up land value per m²." },
  { key: "rural_surge", label: "🌊 Post-Pandemic Rural Surge", locAware: false, note: "Year-over-year price shifts across all 47 prefectures from 2016 to present." },
  { key: "city_comparison", label: "🌆 Major Cities Condo Comparison", locAware: false, note: "Median pre-owned condo unit prices across Tokyo, Osaka, Nagoya, Fukuoka, Kyoto, and Sapporo." },
  { key: "tokyo_premium", label: "📊 Tokyo Premium Gap", locAware: false, note: "Tokyo's unit-price premium multiple relative to the rest of Japan." },
  { key: "fx_returns", label: "💱 JPY vs. Foreign Currency Returns", locAware: true, note: "Compares nominal JPY condo appreciation against what a USD, EUR, or GBP investor experienced after yen exchange-rate movements." },
  { key: "property_type", label: "📋 Property Type Comparison", locAware: false, note: "Median price trajectories across condominiums, houses, and residential land in the selected sidebar location." },
];

export function createInsightsView() {
  let cachedKey = null;
  let cachedData = null;

  const ui = {
    selectedKey: "renovation",
    useSidebarLocation: false,
    fxBaseYear: null,
  };

  async function render({ rootEl, state, forceFetch = false }) {
    disposeViewCharts();
    const { filters, display, bootstrap } = state;
    const currency = display.currency;
    const useTsubo = display.useTsubo;
    const fxRates = bootstrap?.fx_rates;
    const yrRange = filters.year_range || [2005, bootstrap?.year_range?.max_year || 2026];
    const maxYear = bootstrap?.year_range?.max_year || yrRange[1];
    const unitLabel = getUnitLabel(currency, useTsubo);
    const sym = getCurrencySymbol(currency);
    const dec = currency === "JPY" ? 0 : 1;

    const meta = INSIGHTS_LIST.find((i) => i.key === ui.selectedKey) || INSIGHTS_LIST[0];

    rootEl.innerHTML = "";

    const ctrlCard = document.createElement("div");
    ctrlCard.className = "card";
    ctrlCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">Market Insights</h3><p class="card-subtitle">15 curated macro &amp; micro research analyses across Japan.</p></div></div>`;
    const ctrlBar = document.createElement("div");
    ctrlBar.className = "controls-bar";

    const selGroup = document.createElement("div");
    selGroup.className = "control-group";
    selGroup.style.flex = "1";
    selGroup.style.minWidth = "260px";
    selGroup.innerHTML = `<span class="control-label">Select Analysis</span>`;
    const sel = document.createElement("select");
    sel.className = "select-input";
    for (const item of INSIGHTS_LIST) {
      const o = document.createElement("option");
      o.value = item.key;
      o.textContent = item.label;
      if (item.key === ui.selectedKey) o.selected = true;
      sel.appendChild(o);
    }
    sel.addEventListener("change", () => {
      ui.selectedKey = sel.value;
      ui.fxBaseYear = null;
      render({ rootEl, state, forceFetch: true });
    });
    selGroup.appendChild(sel);
    ctrlBar.appendChild(selGroup);

    if (meta.locAware) {
      const locLbl = document.createElement("label");
      locLbl.className = "checkbox-label";
      const chk = document.createElement("input");
      chk.type = "checkbox";
      chk.checked = ui.useSidebarLocation;
      chk.addEventListener("change", () => {
        ui.useSidebarLocation = chk.checked;
        render({ rootEl, state, forceFetch: true });
      });
      locLbl.appendChild(chk);
      locLbl.appendChild(
        document.createTextNode(`Limit to sidebar location (${state.prefectureName})`)
      );
      ctrlBar.appendChild(locLbl);
    }

    ctrlCard.appendChild(ctrlBar);
    rootEl.appendChild(ctrlCard);

    const host = document.createElement("div");
    host.className = "view-root";
    host.innerHTML = `<div class="card loading-card">Loading insight...</div>`;
    rootEl.appendChild(host);

    const params = {
      quality_filter: filters.quality_filter || "exclude_critical",
    };
    if (meta.locAware && ui.useSidebarLocation && filters.prefecture_code) {
      params.prefecture_code = filters.prefecture_code;
      if (filters.municipality_codes?.length) {
        params.municipality_codes = filters.municipality_codes.join(",");
      }
    } else if (ui.selectedKey === "property_type") {
      Object.assign(
        params,
        buildFilterParams(filters, {
          exclude: ["districts", "property_types", "structures", "floor_plans", "building_year_range", "price_range", "price_m2_range", "area_range", "no_municipality_data"],
        })
      );
    } else if (ui.selectedKey === "city_comparison") {
      params.year_min = yrRange[0];
      params.year_max = yrRange[1];
    } else if (ui.selectedKey === "rural_surge") {
      params.year_max = maxYear;
    }

    const reqKey = JSON.stringify({ key: ui.selectedKey, params });
    try {
      let data;
      if (!forceFetch && cachedKey === reqKey && cachedData) {
        data = cachedData;
      } else {
        data = await fetchJson(`/dashboard/insights/${ui.selectedKey}`, params, {
          channel: "view-insights",
        });
        cachedKey = reqKey;
        cachedData = data;
      }

      if (!host.isConnected) return;
      host.innerHTML = "";

      const convUnit = (v, year = null) =>
        convertPrice(v, { currency, useTsubo, fxRates, isUnitPrice: true, year });

      const scopeTag =
        ui.selectedKey === "property_type"
          ? `📍 ${state.prefectureName} · ${yrRange[0]}–${yrRange[1]}`
          : ui.selectedKey === "ward_rankings"
          ? "🌐 Tokyo only — pre-owned condos"
          : meta.locAware && ui.useSidebarLocation
          ? `📍 Filtered to ${state.prefectureName}`
          : "🌐 National data";

      renderInsightBody(host, ui.selectedKey, data, {
        scopeTag,
        unitLabel,
        currency,
        sym,
        dec,
        maxYear,
        yrRange,
        convUnit,
        rerenderLocal: () => render({ rootEl, state, forceFetch: false }),
      });

      const footNote = document.createElement("div");
      footNote.className = "notice notice-info";
      footNote.innerHTML = `<strong>What this shows:</strong> ${escapeHtml(
        meta.note
      )} · <a href="https://github.com/AnilDaoud/japan-realestate/issues/new?labels=insights&title=Insights+request%3A+" target="_blank" rel="noopener noreferrer">Suggest a new analysis ↗</a>`;
      host.appendChild(footNote);
    } catch (err) {
      if (err?.name === "AbortError") return;
      host.innerHTML = `<div class="notice notice-error">Failed to load insight: ${escapeHtml(
        err.message
      )}</div>`;
    }
  }

  function renderInsightBody(
    host,
    key,
    data,
    { scopeTag, unitLabel, currency, sym, dec, maxYear, yrRange, convUnit, rerenderLocal }
  ) {
    const rows = data?.rows || [];

    const emptyNotice = () => {
      host.innerHTML = `<div class="notice notice-warn">No data available for this analysis and selection.</div>`;
    };

    if (key === "land_chars") {
      const shapes = data?.land_shape || [];
      const roads = data?.road_width || [];
      if (!shapes.length && !roads.length) return emptyNotice();

      const grid = document.createElement("div");
      grid.className = "grid-2";
      host.appendChild(grid);

      const makeHBar = (title, items, labelField) => {
        const card = document.createElement("div");
        card.className = "card";
        card.innerHTML = `<div class="card-header"><div><h3 class="card-title">${escapeHtml(
          title
        )}</h3><p class="card-subtitle">${escapeHtml(scopeTag)} · ${escapeHtml(unitLabel)}</p></div></div>`;
        if (!items.length) {
          card.innerHTML += `<div class="notice notice-info">No data available.</div>`;
          grid.appendChild(card);
          return;
        }
        const el = document.createElement("div");
        el.className = "chart-box chart-med";
        card.appendChild(el);
        grid.appendChild(card);

        const reversed = [...items].reverse();
        const ch = initChart(el);
        ch.setOption({
          tooltip: {
            trigger: "axis",
            axisPointer: { type: "shadow" },
            formatter: (ps) => {
              const r = reversed[ps?.[0]?.dataIndex ?? 0];
              if (!r) return "";
              return tooltipText(r[labelField], [
                [`Median (${unitLabel})`, formatConvertedPrice(convUnit(r.median_price), currency, dec)],
                ["Transactions", formatNumber(r.n)],
              ]);
            },
          },
          grid: { left: 130, right: 24, top: 16, bottom: 36 },
          xAxis: { type: "value", axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
          yAxis: { type: "category", data: reversed.map((r) => r[labelField]) },
          series: [
            {
              type: "bar",
              itemStyle: { color: "#2563eb" },
              data: reversed.map((r) => convUnit(r.median_price)),
            },
          ],
        });
      };

      makeHBar("Median Price by Land Shape", shapes, "land_shape");
      makeHBar("Median Price by Road Width", roads, "road_band");
      return;
    }

    if (!rows.length) return emptyNotice();

    if (key === "renovation") {
      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Renovation Premium: Does Renovating a Condo Pay Off?</h3><p class="card-subtitle">${escapeHtml(scopeTag)} · Pre-owned condominiums (${escapeHtml(unitLabel)})</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      const ages = Array.from(new Set(rows.map((r) => r.age_bucket))).sort((a, b) => a - b);
      const statuses = Array.from(new Set(rows.map((r) => r.renovation)));
      const map = new Map(rows.map((r) => [`${r.renovation}::${r.age_bucket}`, r]));

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) =>
            tooltipText(
              `Age ${ps?.[0]?.axisValue} yr`,
              (ps || [])
                .filter((p) => p.value != null)
                .map((p) => [p.seriesName, formatConvertedPrice(p.value, currency, dec)])
            ),
        },
        legend: { top: 0 },
        grid: { left: 74, right: 24, top: 40, bottom: 42 },
        xAxis: { type: "category", name: "Building Age (years)", nameLocation: "middle", nameGap: 26, data: ages.map(String) },
        yAxis: { type: "value", name: unitLabel, axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
        series: statuses.map((s) => ({
          name: s,
          type: "line",
          symbolSize: 7,
          connectNulls: true,
          data: ages.map((a) => {
            const r = map.get(`${s}::${a}`);
            return r ? convUnit(r.median_price) : null;
          }),
        })),
      });
      return;
    }

    if (key === "volume_price") {
      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Condo Market: Transaction Volume vs. Median Price</h3><p class="card-subtitle">${escapeHtml(scopeTag)} (${escapeHtml(unitLabel)})</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) => {
            const idx = ps?.[0]?.dataIndex ?? 0;
            const r = rows[idx];
            if (!r) return "";
            return tooltipText(String(r.transaction_year), [
              [`Median (${unitLabel})`, formatConvertedPrice(convUnit(r.median_price, r.transaction_year), currency, dec)],
              ["Condo Transactions", formatNumber(r.condo_count)],
            ]);
          },
        },
        legend: { top: 0 },
        grid: { left: 74, right: 74, top: 44, bottom: 34 },
        xAxis: { type: "category", data: rows.map((r) => String(r.transaction_year)) },
        yAxis: [
          { type: "value", name: unitLabel, axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
          { type: "value", name: "Transactions", splitLine: { show: false } },
        ],
        series: [
          {
            name: "Transaction Count",
            type: "bar",
            yAxisIndex: 1,
            itemStyle: { color: "rgba(148, 197, 248, 0.7)" },
            data: rows.map((r) => r.condo_count),
          },
          {
            name: `Median (${unitLabel})`,
            type: "line",
            yAxisIndex: 0,
            symbolSize: 7,
            lineStyle: { width: 3, color: "#e63946" },
            itemStyle: { color: "#e63946" },
            data: rows.map((r) => convUnit(r.median_price, r.transaction_year)),
          },
        ],
      });
      return;
    }

    if (key === "depreciation") {
      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Pre-owned Condo Price by Building Age</h3><p class="card-subtitle">${escapeHtml(scopeTag)} · 2022–${escapeHtml(maxYear)} transactions (${escapeHtml(unitLabel)})</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) => {
            const r = rows[ps?.[0]?.dataIndex ?? 0];
            if (!r) return "";
            return tooltipText(`Age ${r.building_age} yr`, [
              [`Median (${unitLabel})`, formatConvertedPrice(convUnit(r.median_price), currency, dec)],
              ["Transactions", formatNumber(r.n)],
            ]);
          },
        },
        grid: { left: 74, right: 24, top: 30, bottom: 42 },
        xAxis: { type: "category", name: "Building Age (years)", nameLocation: "middle", nameGap: 26, data: rows.map((r) => String(r.building_age)) },
        yAxis: { type: "value", name: unitLabel, axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
        series: [
          {
            type: "line",
            symbolSize: 6,
            data: rows.map((r) => convUnit(r.median_price)),
            markLine: rows.some((r) => String(r.building_age) === "30")
              ? { silent: true, symbol: "none", data: [{ xAxis: "30", label: { formatter: "30yr plateau" }, lineStyle: { color: "#f59e0b", type: "dashed", width: 2 } }] }
              : undefined,
          },
        ],
      });
      return;
    }

    if (key === "structure") {
      const years = Array.from(new Set(rows.map((r) => r.transaction_year))).sort((a, b) => a - b);
      const groups = Array.from(new Set(rows.map((r) => r.structure_group)));
      const map = new Map(rows.map((r) => [`${r.structure_group}::${r.transaction_year}`, r]));

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">House Prices by Building Structure Over Time</h3><p class="card-subtitle">${escapeHtml(scopeTag)} · Residential land + building (${escapeHtml(unitLabel)})</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) =>
            tooltipText(
              String(ps?.[0]?.axisValue || ""),
              (ps || [])
                .filter((p) => p.value != null)
                .map((p) => [p.seriesName, formatConvertedPrice(p.value, currency, dec)])
            ),
        },
        legend: { top: 0 },
        grid: { left: 74, right: 24, top: 40, bottom: 34 },
        xAxis: { type: "category", data: years.map(String) },
        yAxis: { type: "value", name: unitLabel, axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
        series: groups.map((g) => ({
          name: g,
          type: "line",
          symbolSize: 6,
          connectNulls: true,
          data: years.map((yr) => {
            const r = map.get(`${g}::${yr}`);
            return r ? convUnit(r.median_price, yr) : null;
          }),
        })),
      });
      return;
    }

    if (key === "seasonality") {
      const years = Array.from(new Set(rows.map((r) => r.transaction_year))).sort((a, b) => a - b);
      const qLabels = ["Q1", "Q2", "Q3", "Q4"];
      const map = new Map(rows.map((r) => [`${r.quarter_label}::${r.transaction_year}`, r]));

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Price Seasonality: Each Quarter vs. Annual Median</h3><p class="card-subtitle">${escapeHtml(scopeTag)}</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) =>
            tooltipText(
              String(ps?.[0]?.axisValue || ""),
              (ps || [])
                .filter((p) => p.value != null)
                .map((p) => [p.seriesName, formatPct(p.value, 2)])
            ),
        },
        legend: { top: 0 },
        grid: { left: 64, right: 24, top: 40, bottom: 34 },
        xAxis: { type: "category", data: years.map(String) },
        yAxis: { type: "value", name: "Deviation (%)", axisLabel: { formatter: (v) => `${v}%` } },
        series: qLabels.map((q) => ({
          name: q,
          type: "line",
          symbolSize: 6,
          connectNulls: true,
          data: years.map((yr) => map.get(`${q}::${yr}`)?.pct_deviation ?? null),
          markLine: q === "Q1" ? { silent: true, symbol: "none", data: [{ yAxis: 0, lineStyle: { type: "dashed", color: "#64748b" } }] } : undefined,
        })),
      });
      return;
    }

    if (key === "auction") {
      const propTypes = Array.from(new Set(rows.map((r) => r.property_type_raw)));
      const dealTypes = Array.from(new Set(rows.map((r) => r.deal_type)));
      const map = new Map(rows.map((r) => [`${r.property_type_raw}::${r.deal_type}`, r]));

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Price Discount by Transaction Type</h3><p class="card-subtitle">${escapeHtml(scopeTag)} · ${escapeHtml(unitLabel)}</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          axisPointer: { type: "shadow" },
          formatter: (ps) =>
            tooltipText(
              String(ps?.[0]?.axisValue || ""),
              (ps || [])
                .filter((p) => p.value != null)
                .map((p) => [p.seriesName, formatConvertedPrice(p.value, currency, dec)])
            ),
        },
        legend: { top: 0 },
        grid: { left: 120, right: 24, top: 44, bottom: 36 },
        xAxis: { type: "value", axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
        yAxis: { type: "category", data: dealTypes },
        series: propTypes.map((pt) => ({
          name: pt,
          type: "bar",
          data: dealTypes.map((dt) => {
            const r = map.get(`${pt}::${dt}`);
            return r ? convUnit(r.median_price) : null;
          }),
        })),
      });
      return;
    }

    if (key === "ward_rankings") {
      const latestYr = Math.max(...rows.map((r) => r.transaction_year));
      const top10 = rows
        .filter((r) => r.transaction_year === latestYr)
        .sort((a, b) => b.median_price - a.median_price)
        .slice(0, 10)
        .map((r) => r.ward);
      const years = Array.from(new Set(rows.map((r) => r.transaction_year))).sort((a, b) => a - b);
      const map = new Map(rows.map((r) => [`${r.ward}::${r.transaction_year}`, r]));

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Tokyo Ward Condo Prices: Top 10 Wards (by ${escapeHtml(
        latestYr
      )} median)</h3><p class="card-subtitle">${escapeHtml(scopeTag)} · ${escapeHtml(unitLabel)}</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) =>
            tooltipText(
              String(ps?.[0]?.axisValue || ""),
              (ps || [])
                .filter((p) => p.value != null)
                .map((p) => [p.seriesName, formatConvertedPrice(p.value, currency, dec)])
            ),
        },
        legend: { top: 0, type: "scroll" },
        grid: { left: 74, right: 24, top: 44, bottom: 34 },
        xAxis: { type: "category", data: years.map(String) },
        yAxis: { type: "value", name: unitLabel, axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
        series: top10.map((w) => ({
          name: w,
          type: "line",
          symbolSize: 6,
          connectNulls: true,
          data: years.map((yr) => {
            const r = map.get(`${w}::${yr}`);
            return r ? convUnit(r.median_price, yr) : null;
          }),
        })),
      });
      return;
    }

    if (key === "big_ticket") {
      const years = rows.map((r) => String(r.transaction_year));
      const brackets = [
        { key: "bracket_under_10m_pct", label: "<¥10M", color: "#94a3b8" },
        { key: "bracket_10_50m_pct", label: "¥10–50M", color: "#60a5fa" },
        { key: "bracket_50_100m_pct", label: "¥50–100M", color: "#2563eb" },
        { key: "bracket_over_100m_pct", label: "¥100M+", color: "#dc2626" },
      ];

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Share of Transactions by Price Bracket</h3><p class="card-subtitle">${escapeHtml(scopeTag)}</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          axisPointer: { type: "shadow" },
          formatter: (ps) =>
            tooltipText(
              String(ps?.[0]?.axisValue || ""),
              (ps || []).map((p) => [p.seriesName, `${Number(p.value).toFixed(1)}%`])
            ),
        },
        legend: { top: 0 },
        grid: { left: 56, right: 24, top: 40, bottom: 34 },
        xAxis: { type: "category", data: years },
        yAxis: { type: "value", max: 100, axisLabel: { formatter: "{value}%" } },
        series: brackets.map((b) => ({
          name: b.label,
          type: "bar",
          stack: "pct",
          itemStyle: { color: b.color },
          data: rows.map((r) => r[b.key]),
        })),
      });
      return;
    }

    if (key === "zoning") {
      const reversed = [...rows].reverse();
      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Land Value by Zoning Floor Area Ratio (FAR)</h3><p class="card-subtitle">${escapeHtml(scopeTag)} · Residential land (${escapeHtml(unitLabel)})</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-med";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          axisPointer: { type: "shadow" },
          formatter: (ps) => {
            const r = reversed[ps?.[0]?.dataIndex ?? 0];
            if (!r) return "";
            return tooltipText(r.far_band, [
              [`Median (${unitLabel})`, formatConvertedPrice(convUnit(r.median_price), currency, dec)],
              ["Transactions", formatNumber(r.n)],
            ]);
          },
        },
        grid: { left: 118, right: 24, top: 20, bottom: 36 },
        xAxis: { type: "value", axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
        yAxis: { type: "category", data: reversed.map((r) => r.far_band) },
        series: [{ type: "bar", itemStyle: { color: "#457b9d" }, data: reversed.map((r) => convUnit(r.median_price)) }],
      });
      return;
    }

    if (key === "rural_surge") {
      const valid = rows.filter((r) => r.yoy_pct !== null && r.yoy_pct !== undefined);
      const years = Array.from(new Set(valid.map((r) => r.year))).sort((a, b) => a - b);
      const prefs = Array.from(new Set(valid.map((r) => r.prefecture))).sort();
      const yrIdx = new Map(years.map((y, i) => [y, i]));
      const pIdx = new Map(prefs.map((p, i) => [p, i]));
      const heatData = valid.map((r) => [yrIdx.get(r.year), pIdx.get(r.prefecture), r.yoy_pct]);

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">YoY Median Price Change (%) by Prefecture (2016–${escapeHtml(
        maxYear
      )})</h3><p class="card-subtitle">${escapeHtml(scopeTag)}</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-heatmap";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          position: "top",
          formatter: (p) => {
            const [xi, yi, val] = p.value || [];
            return tooltipText(`${prefs[yi]} · ${years[xi]}`, [["YoY % Change", formatPct(val, 1)]]);
          },
        },
        grid: { left: 112, right: 64, top: 18, bottom: 38 },
        xAxis: { type: "category", data: years.map(String), splitArea: { show: true } },
        yAxis: { type: "category", data: prefs, inverse: true, axisLabel: { fontSize: 10.5 } },
        visualMap: {
          min: -30,
          max: 50,
          calculable: true,
          orient: "vertical",
          right: 10,
          top: "center",
          inRange: { color: ["#2563eb", "#f8fafc", "#dc2626"] },
        },
        series: [{ type: "heatmap", data: heatData }],
      });
      return;
    }

    if (key === "city_comparison") {
      const years = Array.from(new Set(rows.map((r) => r.year))).sort((a, b) => a - b);
      const cities = Array.from(new Set(rows.map((r) => r.city)));
      const map = new Map(rows.map((r) => [`${r.city}::${r.year}`, r]));

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Major Cities Condo Price Trends</h3><p class="card-subtitle">🌐 6-city comparison · ${escapeHtml(yrRange[0])}–${escapeHtml(yrRange[1])} (${escapeHtml(unitLabel)})</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) =>
            tooltipText(
              String(ps?.[0]?.axisValue || ""),
              (ps || [])
                .filter((p) => p.value != null)
                .map((p) => [p.seriesName, formatConvertedPrice(p.value, currency, dec)])
            ),
        },
        legend: { top: 0 },
        grid: { left: 74, right: 24, top: 40, bottom: 34 },
        xAxis: { type: "category", data: years.map(String) },
        yAxis: { type: "value", name: unitLabel, axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
        series: cities.map((c) => ({
          name: c,
          type: "line",
          symbolSize: 6,
          connectNulls: true,
          data: years.map((yr) => {
            const r = map.get(`${c}::${yr}`);
            return r ? convUnit(r.median_price, yr) : null;
          }),
        })),
      });
      return;
    }

    if (key === "tokyo_premium") {
      const seriesRows = (data?.series || []).filter((s) => s.tokyo != null && s.national_ex_tokyo != null);
      if (!seriesRows.length) return emptyNotice();

      const grid = document.createElement("div");
      grid.className = "grid-2";
      host.appendChild(grid);

      const absCard = document.createElement("div");
      absCard.className = "card";
      absCard.innerHTML = `<div class="card-header"><h3 class="card-title">Absolute Prices (${escapeHtml(
        unitLabel
      )})</h3></div>`;
      const absEl = document.createElement("div");
      absEl.className = "chart-box chart-tall";
      absCard.appendChild(absEl);
      grid.appendChild(absCard);

      const ratioCard = document.createElement("div");
      ratioCard.className = "card";
      ratioCard.innerHTML = `<div class="card-header"><h3 class="card-title">Tokyo Premium Ratio (Tokyo / National ex-Tokyo)</h3></div>`;
      const ratioEl = document.createElement("div");
      ratioEl.className = "chart-box chart-tall";
      ratioCard.appendChild(ratioEl);
      grid.appendChild(ratioCard);

      const years = seriesRows.map((s) => String(s.year));
      initChart(absEl).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) =>
            tooltipText(
              String(ps?.[0]?.axisValue || ""),
              (ps || []).map((p) => [p.seriesName, formatConvertedPrice(p.value, currency, dec)])
            ),
        },
        legend: { top: 0 },
        grid: { left: 72, right: 20, top: 40, bottom: 34 },
        xAxis: { type: "category", data: years },
        yAxis: { type: "value", axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
        series: [
          {
            name: "Tokyo",
            type: "line",
            symbolSize: 6,
            lineStyle: { width: 3, color: "#e63946" },
            itemStyle: { color: "#e63946" },
            data: seriesRows.map((s) => convUnit(s.tokyo, s.year)),
          },
          {
            name: "National (ex-Tokyo)",
            type: "line",
            symbolSize: 6,
            lineStyle: { width: 3, color: "#457b9d" },
            itemStyle: { color: "#457b9d" },
            data: seriesRows.map((s) => convUnit(s.national_ex_tokyo, s.year)),
          },
        ],
      });

      initChart(ratioEl).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) => {
            const p = ps?.[0];
            return p ? tooltipText(p.axisValue, [["Premium Ratio", `${Number(p.value).toFixed(2)}x`]]) : "";
          },
        },
        grid: { left: 56, right: 20, top: 34, bottom: 34 },
        xAxis: { type: "category", data: years },
        yAxis: { type: "value", axisLabel: { formatter: (v) => `${v.toFixed(1)}x` } },
        series: [
          {
            type: "line",
            symbolSize: 6,
            lineStyle: { width: 2.5, color: "#1d4ed8" },
            data: seriesRows.map((s) => s.ratio),
            markLine: { silent: true, symbol: "none", data: [{ yAxis: 1.0, label: { formatter: "Parity (1.0x)" }, lineStyle: { type: "dashed", color: "#64748b" } }] },
          },
        ],
      });
      return;
    }

    if (key === "fx_returns") {
      if (rows.length < 2) return emptyNotice();
      const baseChoices = rows.slice(0, -1).map((r) => r.year);
      if (ui.fxBaseYear === null || !baseChoices.includes(ui.fxBaseYear)) {
        ui.fxBaseYear = baseChoices[Math.min(5, Math.max(0, baseChoices.length - 1))];
      }

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Cumulative Condo Price Return by Currency (${escapeHtml(
        ui.fxBaseYear
      )} = 100)</h3><p class="card-subtitle">${escapeHtml(scopeTag)} · Pre-owned condominiums</p></div></div>`;

      const baseRow = document.createElement("div");
      baseRow.className = "controls-bar";
      baseRow.style.marginBottom = "12px";
      const bg = document.createElement("div");
      bg.className = "control-group";
      bg.style.width = "200px";
      bg.innerHTML = `<span class="control-label">Index Base Year (= 100)</span>`;
      const baseSel = document.createElement("select");
      baseSel.className = "select-input";
      for (const yr of baseChoices) {
        const o = document.createElement("option");
        o.value = String(yr);
        o.textContent = String(yr);
        if (yr === ui.fxBaseYear) o.selected = true;
        baseSel.appendChild(o);
      }
      baseSel.addEventListener("change", () => {
        ui.fxBaseYear = Number.parseInt(baseSel.value, 10);
        rerenderLocal();
      });
      bg.appendChild(baseSel);
      baseRow.appendChild(bg);
      card.appendChild(baseRow);

      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      const sub = rows.filter((r) => r.year >= ui.fxBaseYear);
      const base = sub[0];
      const baseUsd = base.median_jpy * base.usd_rate;
      const baseEur = base.median_jpy * base.eur_rate;
      const baseGbp = base.median_jpy * base.gbp_rate;

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) =>
            tooltipText(
              String(ps?.[0]?.axisValue || ""),
              (ps || []).map((p) => [p.seriesName, Number(p.value).toFixed(1)])
            ),
        },
        legend: { top: 0 },
        grid: { left: 64, right: 24, top: 40, bottom: 34 },
        xAxis: { type: "category", data: sub.map((r) => String(r.year)) },
        yAxis: { type: "value", name: `Index (${ui.fxBaseYear} = 100)` },
        series: [
          {
            name: "JPY Index",
            type: "line",
            symbolSize: 6,
            data: sub.map((r) => (r.median_jpy / base.median_jpy) * 100),
            markLine: { silent: true, symbol: "none", data: [{ yAxis: 100, lineStyle: { type: "dashed", color: "#64748b" } }] },
          },
          { name: "USD Index", type: "line", symbolSize: 6, data: sub.map((r) => ((r.median_jpy * r.usd_rate) / baseUsd) * 100) },
          { name: "EUR Index", type: "line", symbolSize: 6, data: sub.map((r) => ((r.median_jpy * r.eur_rate) / baseEur) * 100) },
          { name: "GBP Index", type: "line", symbolSize: 6, data: sub.map((r) => ((r.median_jpy * r.gbp_rate) / baseGbp) * 100) },
        ],
      });
      return;
    }

    if (key === "property_type") {
      const sufficient = data?.sufficient_types || [];
      if (sufficient.length < 2) {
        host.innerHTML = `<div class="notice notice-info">Only ${sufficient.length} property type has ≥3 years of data in the selected location.</div>`;
        return;
      }
      const fRows = rows.filter((r) => sufficient.includes(r.property_type));
      const years = Array.from(new Set(fRows.map((r) => r.year))).sort((a, b) => a - b);
      const map = new Map(fRows.map((r) => [`${r.property_type}::${r.year}`, r]));

      const card = document.createElement("div");
      card.className = "card";
      card.innerHTML = `<div class="card-header"><div><h3 class="card-title">Property Type Trends in Selected Location</h3><p class="card-subtitle">${escapeHtml(scopeTag)} · ${escapeHtml(unitLabel)}</p></div></div>`;
      const el = document.createElement("div");
      el.className = "chart-box chart-tall";
      card.appendChild(el);
      host.appendChild(card);

      initChart(el).setOption({
        tooltip: {
          trigger: "axis",
          formatter: (ps) =>
            tooltipText(
              String(ps?.[0]?.axisValue || ""),
              (ps || [])
                .filter((p) => p.value != null)
                .map((p) => [p.seriesName, formatConvertedPrice(p.value, currency, dec)])
            ),
        },
        legend: { top: 0, type: "scroll" },
        grid: { left: 74, right: 24, top: 44, bottom: 34 },
        xAxis: { type: "category", data: years.map(String) },
        yAxis: { type: "value", name: unitLabel, axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) } },
        series: sufficient.map((pt) => ({
          name: pt,
          type: "line",
          symbolSize: 6,
          connectNulls: true,
          data: years.map((yr) => {
            const r = map.get(`${pt}::${yr}`);
            return r ? convUnit(r.median_price, yr) : null;
          }),
        })),
      });
    }
  }

  return { render };
}
