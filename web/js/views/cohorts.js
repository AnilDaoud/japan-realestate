import { buildFilterParams, fetchJson } from "../api.js";
import {
  createMultiSelect,
  createSegmentedControl,
  createSortableTable,
  disposeViewCharts,
  initChart,
  tooltipText,
} from "../components.js";
import {
  convertPrice,
  escapeHtml,
  formatConvertedPrice,
  formatNumber,
  formatPct,
  getUnitLabel,
} from "../format.js";

const AGE_OPTIONS = ["5", "10", "15", "20", "25", "30", "35", "40", "50"];
const SIZE_OPTIONS = [
  "Compact (≤30m2)",
  "Small (>30-50m2)",
  "Medium (>50-70m2)",
  "Large (>70-100m2)",
  "XL (>100m2)",
];
const PRICE_OPTIONS = [
  "Entry (≤30M¥)",
  "Affordable (>30-50M¥)",
  "Mid-range (>50-80M¥)",
  "Upper (>80-120M¥)",
  "Premium (>120-200M¥)",
  "Luxury (>200M¥)",
];

const COHORT_META = {
  "Building Age": {
    label: "Building Age",
    pickerLabel: "Age Cohorts (years)",
    options: AGE_OPTIONS.map((a) => ({ value: a, label: `${a} years` })),
    defaults: ["10", "20", "30"],
    explain:
      "Each line shows the median price for properties that were X years old (±2 yrs) at the time of sale (e.g., 10yr in 2020 = built 2010; 10yr in 2023 = built 2013).",
  },
  "Property Size": {
    label: "Size",
    pickerLabel: "Size Cohorts",
    options: SIZE_OPTIONS.map((s) => ({ value: s, label: s })),
    defaults: [...SIZE_OPTIONS],
    explain:
      "Compares unit prices across floor/land size bands to reveal premiums or shifts between compact and family-sized units.",
  },
  "Total Price": {
    label: "Price Range",
    pickerLabel: "Price Cohorts",
    options: PRICE_OPTIONS.map((p) => ({ value: p, label: p })),
    defaults: [...PRICE_OPTIONS],
    explain:
      "Compares unit prices across total deal-size brackets to reveal luxury vs. mainstream market divergence.",
  },
};

export function createCohortsView() {
  let cachedKey = null;
  let cachedData = null;

  const ui = {
    minTransactions: 5,
    picksByType: {
      "Building Age": [...COHORT_META["Building Age"].defaults],
      "Property Size": [...COHORT_META["Property Size"].defaults],
      "Total Price": [...COHORT_META["Total Price"].defaults],
    },
  };

  async function render({ rootEl, state, onCohortTypeChange, forceFetch = false }) {
    disposeViewCharts();
    const { filters, display, bootstrap } = state;
    const cohortType = COHORT_META[state.cohortType] ? state.cohortType : "Building Age";
    const meta = COHORT_META[cohortType];
    const currency = display.currency;
    const useTsubo = display.useTsubo;
    const fxRates = bootstrap?.fx_rates;
    const unitLabel = getUnitLabel(currency, useTsubo);
    const dec = currency === "JPY" ? 0 : 1;

    rootEl.innerHTML = "";

    const ctrlCard = document.createElement("div");
    ctrlCard.className = "card";
    ctrlCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">Cohort Analysis</h3><p class="card-subtitle">Compare price trends across market segments over time. Sidebar filters apply before segmentation.</p></div></div>`;

    const ctrlBar = document.createElement("div");
    ctrlBar.className = "controls-bar";

    const typeGroup = document.createElement("div");
    typeGroup.className = "control-group";
    typeGroup.innerHTML = `<span class="control-label">Cohort Type</span>`;
    typeGroup.appendChild(
      createSegmentedControl({
        options: ["Building Age", "Property Size", "Total Price"],
        value: cohortType,
        onChange: (val) => {
          state.cohortType = val;
          onCohortTypeChange?.(val);
          render({ rootEl, state, onCohortTypeChange, forceFetch: true });
        },
      })
    );
    ctrlBar.appendChild(typeGroup);

    const minGroup = document.createElement("div");
    minGroup.className = "control-group";
    minGroup.style.width = "180px";
    minGroup.innerHTML = `<span class="control-label">Min transactions / quarter</span>`;
    const minInp = document.createElement("input");
    minInp.type = "number";
    minInp.className = "num-input";
    minInp.min = "1";
    minInp.max = "20";
    minInp.value = String(ui.minTransactions);
    minInp.addEventListener("change", () => {
      const parsed = Number.parseInt(minInp.value, 10);
      const clamped = Number.isFinite(parsed) ? Math.max(1, Math.min(20, parsed)) : 5;
      minInp.value = String(clamped);
      if (clamped !== ui.minTransactions) {
        ui.minTransactions = clamped;
        render({ rootEl, state, onCohortTypeChange, forceFetch: false });
      }
    });
    minGroup.appendChild(minInp);
    ctrlBar.appendChild(minGroup);

    const pickGroup = document.createElement("div");
    pickGroup.className = "control-group";
    pickGroup.style.flex = "1";
    pickGroup.style.minWidth = "260px";
    pickGroup.innerHTML = `<span class="control-label">${escapeHtml(meta.pickerLabel)}</span>`;
    const ms = createMultiSelect({
      options: meta.options,
      selected: ui.picksByType[cohortType] || [],
      placeholder: `Select ${cohortType.toLowerCase()} cohorts...`,
      onChange: (picked) => {
        ui.picksByType[cohortType] = picked;
        render({ rootEl, state, onCohortTypeChange, forceFetch: true });
      },
    });
    pickGroup.appendChild(ms.el);
    ctrlBar.appendChild(pickGroup);

    ctrlCard.appendChild(ctrlBar);
    rootEl.appendChild(ctrlCard);

    const selectedCohorts = ui.picksByType[cohortType] || [];
    if (!selectedCohorts.length) {
      const info = document.createElement("div");
      info.className = "notice notice-info";
      info.textContent = `Select ${cohortType.toLowerCase()} cohorts above to compare trends.`;
      rootEl.appendChild(info);
      return;
    }

    const host = document.createElement("div");
    host.className = "view-root";
    host.innerHTML = `<div class="card loading-card">Loading cohort trends...</div>`;
    rootEl.appendChild(host);

    const params = {
      ...buildFilterParams(filters),
      cohort_type: cohortType,
      cohorts: selectedCohorts.join(","),
    };
    const reqKey = JSON.stringify(params);

    try {
      let data;
      if (!forceFetch && cachedKey === reqKey && cachedData) {
        data = cachedData;
      } else {
        data = await fetchJson("/dashboard/cohorts", params, { channel: "view-cohorts" });
        cachedKey = reqKey;
        cachedData = data;
      }

      if (!host.isConnected) return;
      host.innerHTML = "";

      const allRows = data?.rows || [];
      if (!allRows.length) {
        host.innerHTML = `<div class="notice notice-warn">No data available for the selected filters and cohorts.</div>`;
        return;
      }

      const filteredRows = allRows.filter((r) => Number(r.count || 0) >= ui.minTransactions);
      if (!filteredRows.length) {
        host.innerHTML = `<div class="notice notice-warn">Not enough data points (min ${ui.minTransactions} tx/quarter). Lower the threshold or expand the year range.</div>`;
        return;
      }

      const addPeriod = (r) => `${r.transaction_year} Q${r.transaction_quarter}`;
      const periods = [];
      const seenP = new Set();
      for (const r of filteredRows) {
        const p = addPeriod(r);
        if (!seenP.has(p)) {
          seenP.add(p);
          periods.push(p);
        }
      }
      const allPeriods = [];
      const seenAllP = new Set();
      for (const r of allRows) {
        const p = addPeriod(r);
        if (!seenAllP.has(p)) {
          seenAllP.add(p);
          allPeriods.push(p);
        }
      }

      const cohortsList = Array.from(new Set(filteredRows.map((r) => r.cohort)));
      const byCohortPeriod = new Map();
      for (const r of filteredRows) {
        byCohortPeriod.set(`${r.cohort}::${addPeriod(r)}`, r);
      }
      const byCohortAllPeriod = new Map();
      for (const r of allRows) {
        byCohortAllPeriod.set(`${r.cohort}::${addPeriod(r)}`, r);
      }

      const zoomCfg =
        periods.length > 18
          ? [{ type: "inside" }, { type: "slider", height: 20, bottom: 6 }]
          : [];

      const buildSeriesChart = (title, fieldKey, dashed) => {
        const card = document.createElement("div");
        card.className = "card";
        card.innerHTML = `<div class="card-header"><h3 class="card-title">${escapeHtml(
          title
        )}</h3></div>`;
        const el = document.createElement("div");
        el.className = dashed ? "chart-box chart-med" : "chart-box chart-tall";
        card.appendChild(el);
        host.appendChild(card);

        const chart = initChart(el);
        chart.setOption({
          tooltip: {
            trigger: "axis",
            formatter: (items) => {
              const p = items?.[0]?.axisValue || "";
              const lines = (items || [])
                .filter((it) => it.value !== null && it.value !== undefined)
                .map((it) => {
                  const row = byCohortPeriod.get(`${it.seriesName}::${p}`);
                  const nTxt = row ? ` (n=${formatNumber(row.count)})` : "";
                  return [it.seriesName, `${formatConvertedPrice(it.value, currency, dec)}${nTxt}`];
                });
              return tooltipText(p, lines);
            },
          },
          legend: { top: 0, type: "scroll" },
          grid: { left: 74, right: 24, top: 42, bottom: periods.length > 18 ? 60 : 34 },
          xAxis: { type: "category", data: periods },
          yAxis: {
            type: "value",
            name: unitLabel,
            axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) },
          },
          dataZoom: zoomCfg,
          series: cohortsList.map((c) => ({
            name: c,
            type: "line",
            showSymbol: periods.length <= 45,
            symbolSize: 5,
            connectNulls: true,
            lineStyle: dashed ? { type: "dashed", width: 2 } : { width: 2.2 },
            data: periods.map((p) => {
              const row = byCohortPeriod.get(`${c}::${p}`);
              if (!row) return null;
              return convertPrice(row[fieldKey], {
                currency,
                useTsubo,
                fxRates,
                isUnitPrice: true,
                year: row.transaction_year,
                quarter: row.transaction_quarter,
              });
            }),
          })),
        });
      };

      // 1. Median Price Chart
      buildSeriesChart(`Median Price (${unitLabel}) by ${meta.label} Cohort`, "median_price", false);

      // 2. Average vs Median Chart
      buildSeriesChart(`Average Price (${unitLabel}) by ${meta.label} Cohort (dashed)`, "avg_price", true);

      // 3. Volume Stacked Bar Chart (uses allRows pre-threshold!)
      const volCard = document.createElement("div");
      volCard.className = "card";
      volCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">Transaction Volume by Cohort (All Data)</h3></div></div>`;
      const volEl = document.createElement("div");
      volEl.className = "chart-box chart-short";
      volCard.appendChild(volEl);
      host.appendChild(volCard);

      const allCohorts = Array.from(new Set(allRows.map((r) => r.cohort)));
      const volChart = initChart(volEl);
      volChart.setOption({
        tooltip: { trigger: "axis" },
        legend: { top: 0, type: "scroll" },
        grid: { left: 64, right: 24, top: 38, bottom: 32 },
        xAxis: { type: "category", data: allPeriods },
        yAxis: { type: "value", name: "Transactions" },
        series: allCohorts.map((c) => ({
          name: c,
          type: "bar",
          stack: "cohort_vol",
          data: allPeriods.map((p) => byCohortAllPeriod.get(`${c}::${p}`)?.count ?? 0),
        })),
      });

      const lowVol = data?.low_volume_cohorts || [];
      if (lowVol.length) {
        const warn = document.createElement("div");
        warn.className = "notice notice-warn";
        warn.innerHTML = `⚠️ Low data volume for: <strong>${escapeHtml(
          lowVol.join(", ")
        )}</strong> (&lt; 50 total transactions). Price trends may be unreliable.`;
        host.appendChild(warn);
      }

      const info = document.createElement("div");
      info.className = "notice notice-info";
      info.innerHTML = `<strong>How to read this chart:</strong> ${escapeHtml(meta.explain)}`;
      host.appendChild(info);

      // 4. Summary table
      const statsMap = new Map();
      for (const r of filteredRows) {
        const m = convertPrice(r.median_price, {
          currency,
          useTsubo,
          fxRates,
          isUnitPrice: true,
          year: r.transaction_year,
          quarter: r.transaction_quarter,
        });
        const a = convertPrice(r.avg_price, {
          currency,
          useTsubo,
          fxRates,
          isUnitPrice: true,
          year: r.transaction_year,
          quarter: r.transaction_quarter,
        });
        const cur = statsMap.get(r.cohort) || { sumMed: 0, sumAvg: 0, nPts: 0, totTx: 0 };
        if (m !== null && a !== null) {
          cur.sumMed += m;
          cur.sumAvg += a;
          cur.nPts += 1;
        }
        cur.totTx += Number(r.count || 0);
        statsMap.set(r.cohort, cur);
      }

      const summaryRows = [];
      for (const [cohort, st] of statsMap.entries()) {
        const avgMed = st.nPts ? st.sumMed / st.nPts : null;
        const avgMean = st.nPts ? st.sumAvg / st.nPts : null;
        const gap = avgMed && avgMean ? ((avgMean - avgMed) / avgMed) * 100 : null;
        summaryRows.push({
          cohort,
          avg_median: avgMed,
          avg_mean: avgMean,
          total_transactions: st.totTx,
          gap_pct: gap,
        });
      }

      const tblCard = document.createElement("div");
      tblCard.className = "card";
      tblCard.innerHTML = `<div class="card-header"><h3 class="card-title">Cohort Summary</h3></div>`;
      const tblHost = document.createElement("div");
      tblCard.appendChild(tblHost);
      host.appendChild(tblCard);

      createSortableTable({
        container: tblHost,
        searchable: false,
        columns: [
          { key: "cohort", label: meta.label },
          { key: "avg_median", label: `Avg Median (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
          { key: "avg_mean", label: `Avg Mean (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
          { key: "total_transactions", label: "Total Transactions", numeric: true, format: (v) => formatNumber(v) },
          { key: "gap_pct", label: "Mean–Median Gap %", numeric: true, colorize: true, format: (v) => formatPct(v, 1) },
        ],
        rows: summaryRows,
        defaultSortKey: "avg_median",
      });
    } catch (err) {
      if (err?.name === "AbortError") return;
      host.innerHTML = `<div class="notice notice-error">Failed to load cohort trends: ${escapeHtml(
        err.message
      )}</div>`;
    }
  }

  return { render };
}
