import { buildFilterParams, fetchJson } from "../api.js";
import { createSegmentedControl, disposeViewCharts, initChart, tooltipText } from "../components.js";
import {
  convertPrice,
  escapeHtml,
  formatConvertedPrice,
  formatNumber,
  getCurrencySymbol,
  getUnitLabel,
} from "../format.js";

function computeRollingAvg(values, win) {
  const out = [];
  for (let i = 0; i < values.length; i += 1) {
    let sum = 0;
    let cnt = 0;
    for (let j = Math.max(0, i - win + 1); j <= i; j += 1) {
      const v = values[j];
      if (v !== null && v !== undefined && Number.isFinite(v)) {
        sum += v;
        cnt += 1;
      }
    }
    out.push(cnt > 0 ? sum / cnt : null);
  }
  return out;
}

function indexTo100(values) {
  const firstValid = values.find((v) => v !== null && v !== undefined && v > 0);
  if (!firstValid) return values;
  return values.map((v) => (v !== null && v !== undefined ? (v / firstValid) * 100 : null));
}

function linearRegression(points) {
  const n = points.length;
  if (n < 10) return null;
  let sx = 0;
  let sy = 0;
  let sxx = 0;
  let sxy = 0;
  let syy = 0;
  for (const [x, y] of points) {
    sx += x;
    sy += y;
    sxx += x * x;
    sxy += x * y;
    syy += y * y;
  }
  const denom = n * sxx - sx * sx;
  if (Math.abs(denom) < 1e-12) return null;
  const slope = (n * sxy - sx * sy) / denom;
  const intercept = (sy - slope * sx) / n;
  const yDenom = Math.sqrt((n * sxx - sx * sx) * (n * syy - sy * sy));
  const r = yDenom > 0 ? (n * sxy - sx * sy) / yDenom : 0;
  return { slope, intercept, r2: r * r };
}

function periodLabel(row, frequency) {
  if (frequency === "Yearly") return String(row.transaction_year);
  return `${row.transaction_year} Q${row.transaction_quarter || 2}`;
}

export function createChartsView() {
  let cachedMode = null;
  let cachedKey = null;
  let cachedData = null;

  const ui = {
    mode: "Time Series",
    frequency: "Quarterly",
    rollingAvg: false,
    index100: false,
    compareWards: true,
    scatterX: "Building Age",
    scatterY: "Unit Price",
  };

  async function render({ rootEl, state, summaryPromise = null, forceFetch = false }) {
    disposeViewCharts();
    const { filters, display, bootstrap } = state;
    const currency = display.currency;
    const useTsubo = display.useTsubo;
    const fxRates = bootstrap?.fx_rates;
    const unitLabel = getUnitLabel(currency, useTsubo);
    const sym = getCurrencySymbol(currency);
    const muniCount = filters.municipality_codes?.length || 0;
    const showCompareWards = muniCount >= 2 && muniCount <= 5;

    rootEl.innerHTML = "";

    // Controls card
    const ctrlCard = document.createElement("div");
    ctrlCard.className = "card";
    const ctrlBar = document.createElement("div");
    ctrlBar.className = "controls-bar";

    const modeGroup = document.createElement("div");
    modeGroup.className = "control-group";
    const modeLbl = document.createElement("span");
    modeLbl.className = "control-label";
    modeLbl.textContent = "Chart Mode";
    modeGroup.appendChild(modeLbl);
    modeGroup.appendChild(
      createSegmentedControl({
        options: ["Time Series", "Histogram", "Scatter (X vs Y)"],
        value: ui.mode,
        onChange: (val) => {
          ui.mode = val;
          render({ rootEl, state, forceFetch: true });
        },
      })
    );
    ctrlBar.appendChild(modeGroup);

    if (ui.mode === "Time Series") {
      const freqGroup = document.createElement("div");
      freqGroup.className = "control-group";
      const fLbl = document.createElement("span");
      fLbl.className = "control-label";
      fLbl.textContent = "Aggregation";
      const fSel = document.createElement("select");
      fSel.className = "select-input";
      for (const optVal of ["Quarterly", "Yearly"]) {
        const o = document.createElement("option");
        o.value = optVal;
        o.textContent = optVal;
        if (ui.frequency === optVal) o.selected = true;
        fSel.appendChild(o);
      }
      fSel.addEventListener("change", () => {
        ui.frequency = fSel.value;
        render({ rootEl, state, forceFetch: true });
      });
      freqGroup.appendChild(fLbl);
      freqGroup.appendChild(fSel);
      ctrlBar.appendChild(freqGroup);

      const rollLbl = document.createElement("label");
      rollLbl.className = "checkbox-label";
      const rollChk = document.createElement("input");
      rollChk.type = "checkbox";
      rollChk.checked = ui.rollingAvg;
      rollChk.addEventListener("change", () => {
        ui.rollingAvg = rollChk.checked;
        render({ rootEl, state, forceFetch: false });
      });
      rollLbl.appendChild(rollChk);
      rollLbl.appendChild(document.createTextNode("4-Period Moving Avg"));
      ctrlBar.appendChild(rollLbl);

      const idxLbl = document.createElement("label");
      idxLbl.className = "checkbox-label";
      const idxChk = document.createElement("input");
      idxChk.type = "checkbox";
      idxChk.checked = ui.index100;
      idxChk.addEventListener("change", () => {
        ui.index100 = idxChk.checked;
        render({ rootEl, state, forceFetch: false });
      });
      idxLbl.appendChild(idxChk);
      idxLbl.appendChild(document.createTextNode("Index (Base = 100)"));
      ctrlBar.appendChild(idxLbl);

      if (showCompareWards) {
        const cwLbl = document.createElement("label");
        cwLbl.className = "checkbox-label";
        const cwChk = document.createElement("input");
        cwChk.type = "checkbox";
        cwChk.checked = ui.compareWards;
        cwChk.addEventListener("change", () => {
          ui.compareWards = cwChk.checked;
          render({ rootEl, state, forceFetch: true });
        });
        cwLbl.appendChild(cwChk);
        cwLbl.appendChild(document.createTextNode(`Compare selected ${muniCount} wards/cities separately`));
        ctrlBar.appendChild(cwLbl);
      }
    } else if (ui.mode === "Scatter (X vs Y)") {
      const xGroup = document.createElement("div");
      xGroup.className = "control-group";
      const xLbl = document.createElement("span");
      xLbl.className = "control-label";
      xLbl.textContent = "X Axis";
      const xSel = document.createElement("select");
      xSel.className = "select-input";
      for (const optVal of ["Building Age", "Area (m²)", "Year Built", "Transaction Year"]) {
        const o = document.createElement("option");
        o.value = optVal;
        o.textContent = optVal;
        if (ui.scatterX === optVal) o.selected = true;
        xSel.appendChild(o);
      }
      xSel.addEventListener("change", () => {
        ui.scatterX = xSel.value;
        render({ rootEl, state, forceFetch: false });
      });
      xGroup.appendChild(xLbl);
      xGroup.appendChild(xSel);
      ctrlBar.appendChild(xGroup);

      const yGroup = document.createElement("div");
      yGroup.className = "control-group";
      const yLbl = document.createElement("span");
      yLbl.className = "control-label";
      yLbl.textContent = "Y Axis";
      const ySel = document.createElement("select");
      ySel.className = "select-input";
      for (const [val, lbl] of [
        ["Unit Price", `Price (${unitLabel})`],
        ["Total Price", `Total Price (${currency})`],
      ]) {
        const o = document.createElement("option");
        o.value = val;
        o.textContent = lbl;
        if (ui.scatterY === val) o.selected = true;
        ySel.appendChild(o);
      }
      ySel.addEventListener("change", () => {
        ui.scatterY = ySel.value;
        render({ rootEl, state, forceFetch: false });
      });
      yGroup.appendChild(yLbl);
      yGroup.appendChild(ySel);
      ctrlBar.appendChild(yGroup);
    }

    ctrlCard.appendChild(ctrlBar);
    rootEl.appendChild(ctrlCard);

    const contentHost = document.createElement("div");
    contentHost.className = "view-root";
    contentHost.innerHTML = `<div class="card loading-card">Loading ${escapeHtml(ui.mode.toLowerCase())}...</div>`;
    rootEl.appendChild(contentHost);

    const baseParams = buildFilterParams(filters);
    const byMuni = ui.mode === "Time Series" && showCompareWards && ui.compareWards;

    let endpoint;
    let params;
    if (ui.mode === "Time Series") {
      endpoint = "/dashboard/charts/trends";
      params = { ...baseParams, frequency: ui.frequency, by_municipality: String(byMuni) };
    } else if (ui.mode === "Histogram") {
      endpoint = "/dashboard/charts/histogram";
      params = { ...baseParams, currency, use_tsubo: String(useTsubo), bins: 50 };
    } else {
      if (state.summaryData == null && summaryPromise) {
        try {
          await summaryPromise;
        } catch {
          // proceed without total_matching if summary failed
        }
        if (!contentHost.isConnected) return;
      }
      endpoint = "/dashboard/charts/scatter";
      params = {
        ...baseParams,
        limit: 5000,
        ...(state.summaryData?.matching_transactions != null
          ? { total_matching: state.summaryData.matching_transactions }
          : {}),
      };
    }

    const reqKey = JSON.stringify({ endpoint, params });
    try {
      let data;
      if (!forceFetch && cachedMode === ui.mode && cachedKey === reqKey && cachedData) {
        data = cachedData;
      } else {
        data = await fetchJson(endpoint, params, { channel: "view-charts" });
        cachedMode = ui.mode;
        cachedKey = reqKey;
        cachedData = data;
      }

      if (!contentHost.isConnected) return;
      contentHost.innerHTML = "";

      if (ui.mode === "Time Series") {
        renderTimeSeries(contentHost, data, { currency, useTsubo, fxRates, unitLabel });
      } else if (ui.mode === "Histogram") {
        renderHistogram(contentHost, data, { currency, unitLabel });
      } else {
        renderScatter(contentHost, data, { currency, useTsubo, fxRates, unitLabel, sym });
      }
    } catch (err) {
      if (err?.name === "AbortError") return;
      contentHost.innerHTML = `<div class="notice notice-error">Failed to load chart data: ${escapeHtml(err.message)}</div>`;
    }
  }

  function renderTimeSeries(host, data, { currency, useTsubo, fxRates, unitLabel }) {
    const rows = data?.rows || [];
    if (!rows.length) {
      host.innerHTML = `<div class="notice notice-warn">No data available for selected filters.</div>`;
      return;
    }

    const frequency = data.frequency || ui.frequency;
    const byMuni = Boolean(data.by_municipality);
    const periods = [];
    const seenPeriods = new Set();
    for (const r of rows) {
      const p = periodLabel(r, frequency);
      if (!seenPeriods.has(p)) {
        seenPeriods.add(p);
        periods.push(p);
      }
    }

    const priceCard = document.createElement("div");
    priceCard.className = "card";
    const priceHeader = document.createElement("div");
    priceHeader.className = "card-header";
    const yTitle = ui.index100 ? "Price Index (Start = 100)" : `Price (${unitLabel})`;
    priceHeader.innerHTML = `<div><h3 class="card-title">${
      byMuni ? `Multi-Area Comparison (${escapeHtml(yTitle)})` : "Historical Price Trends"
    }</h3><p class="card-subtitle">${escapeHtml(frequency)} median unit price${
      ui.rollingAvg ? " · smoothed moving avg" : ""
    }${ui.index100 ? " · indexed to 100" : ""}</p></div>`;
    const priceChartEl = document.createElement("div");
    priceChartEl.className = "chart-box chart-tall";
    priceCard.appendChild(priceHeader);
    priceCard.appendChild(priceChartEl);
    host.appendChild(priceCard);

    const volCard = document.createElement("div");
    volCard.className = "card";
    volCard.innerHTML = `<div class="card-header"><h3 class="card-title">${
      byMuni ? "Transaction Volume by Ward / City" : "Transaction Volume"
    }</h3></div>`;
    const volChartEl = document.createElement("div");
    volChartEl.className = "chart-box chart-short";
    volCard.appendChild(volChartEl);
    host.appendChild(volCard);

    const win = frequency === "Quarterly" ? 4 : 2;
    const zoomConfig =
      periods.length > 18
        ? [
            { type: "inside", start: 0, end: 100 },
            { type: "slider", height: 22, bottom: 8 },
          ]
        : [];

    const priceChart = initChart(priceChartEl);
    const volChart = initChart(volChartEl);

    if (byMuni) {
      const wards = Array.from(new Set(rows.map((r) => r.ward || r.municipality_code || "Area")));
      const byWardPeriod = new Map();
      for (const r of rows) {
        const w = r.ward || r.municipality_code || "Area";
        byWardPeriod.set(`${w}::${periodLabel(r, frequency)}`, r);
      }

      const lineSeries = [];
      const barSeries = [];
      for (const w of wards) {
        let vals = periods.map((p) => {
          const row = byWardPeriod.get(`${w}::${p}`);
          if (!row) return null;
          return convertPrice(row.median_price_m2, {
            currency,
            useTsubo,
            fxRates,
            isUnitPrice: true,
            year: row.transaction_year,
            quarter: row.transaction_quarter,
          });
        });
        if (ui.rollingAvg) vals = computeRollingAvg(vals, win);
        if (ui.index100) vals = indexTo100(vals);
        lineSeries.push({
          name: w,
          type: "line",
          showSymbol: periods.length <= 40,
          symbolSize: 6,
          connectNulls: true,
          data: vals,
        });
        barSeries.push({
          name: w,
          type: "bar",
          stack: "volume",
          data: periods.map((p) => byWardPeriod.get(`${w}::${p}`)?.transaction_count ?? 0),
        });
      }

      priceChart.setOption({
        tooltip: {
          trigger: "axis",
          formatter: (items) => {
            const p = items?.[0]?.axisValue || "";
            const rowsHtml = (items || [])
              .filter((it) => it.value !== null && it.value !== undefined)
              .map((it) => {
                const row = byWardPeriod.get(`${it.seriesName}::${p}`);
                const formatted = ui.index100
                  ? Number(it.value).toFixed(1)
                  : formatConvertedPrice(it.value, currency, currency === "JPY" ? 0 : 1);
                const nStr = row ? ` (n=${formatNumber(row.transaction_count)})` : "";
                return [it.seriesName, `${formatted}${nStr}`];
              });
            return tooltipText(p, rowsHtml);
          },
        },
        legend: { top: 0, type: "scroll" },
        grid: { left: 72, right: 24, top: 44, bottom: periods.length > 18 ? 64 : 36 },
        xAxis: { type: "category", data: periods },
        yAxis: {
          type: "value",
          name: yTitle,
          axisLabel: {
            formatter: (v) =>
              ui.index100 ? v.toFixed(0) : formatConvertedPrice(v, currency, 0),
          },
        },
        dataZoom: zoomConfig,
        series: lineSeries,
      });

      volChart.setOption({
        tooltip: { trigger: "axis" },
        legend: { top: 0, type: "scroll" },
        grid: { left: 64, right: 24, top: 38, bottom: 32 },
        xAxis: { type: "category", data: periods },
        yAxis: { type: "value", name: "Transactions" },
        series: barSeries,
      });
    } else {
      let medVals = rows.map((r) =>
        convertPrice(r.median_price_m2, {
          currency,
          useTsubo,
          fxRates,
          isUnitPrice: true,
          year: r.transaction_year,
          quarter: r.transaction_quarter,
        })
      );
      let avgVals = rows.map((r) =>
        convertPrice(r.avg_price_m2, {
          currency,
          useTsubo,
          fxRates,
          isUnitPrice: true,
          year: r.transaction_year,
          quarter: r.transaction_quarter,
        })
      );
      if (ui.rollingAvg) {
        medVals = computeRollingAvg(medVals, win);
        avgVals = computeRollingAvg(avgVals, win);
      }
      if (ui.index100) {
        medVals = indexTo100(medVals);
        avgVals = indexTo100(avgVals);
      }

      const medName = ui.index100 ? "Median Index" : `Median (${unitLabel})`;
      const avgName = ui.index100 ? "Average Index" : `Average (${unitLabel})`;

      priceChart.setOption({
        tooltip: {
          trigger: "axis",
          formatter: (items) => {
            const p = items?.[0]?.axisValue || "";
            const idx = items?.[0]?.dataIndex ?? 0;
            const nVal = rows[idx]?.transaction_count;
            const list = (items || [])
              .filter((it) => it.value !== null && it.value !== undefined)
              .map((it) => [
                it.seriesName,
                ui.index100
                  ? Number(it.value).toFixed(1)
                  : formatConvertedPrice(it.value, currency, currency === "JPY" ? 0 : 1),
              ]);
            if (nVal !== undefined) list.push(["Transactions", formatNumber(nVal)]);
            return tooltipText(p, list);
          },
        },
        legend: { top: 0 },
        grid: { left: 72, right: 24, top: 44, bottom: periods.length > 18 ? 64 : 36 },
        xAxis: { type: "category", data: periods },
        yAxis: {
          type: "value",
          name: yTitle,
          axisLabel: {
            formatter: (v) =>
              ui.index100 ? v.toFixed(0) : formatConvertedPrice(v, currency, 0),
          },
        },
        dataZoom: zoomConfig,
        series: [
          {
            name: medName,
            type: "line",
            showSymbol: periods.length <= 45,
            symbolSize: 6,
            lineStyle: { width: 2.5, color: "#1d4ed8" },
            itemStyle: { color: "#1d4ed8" },
            data: medVals,
          },
          {
            name: avgName,
            type: "line",
            showSymbol: false,
            lineStyle: { width: 1.7, type: "dashed", color: "#a23b72" },
            itemStyle: { color: "#a23b72" },
            data: avgVals,
          },
        ],
      });

      volChart.setOption({
        tooltip: { trigger: "axis" },
        grid: { left: 64, right: 24, top: 24, bottom: 32 },
        xAxis: { type: "category", data: periods },
        yAxis: { type: "value", name: "Transactions" },
        series: [
          {
            name: "Transactions",
            type: "bar",
            itemStyle: { color: "#60a5fa", borderRadius: [3, 3, 0, 0] },
            data: rows.map((r) => r.transaction_count),
          },
        ],
      });
    }
  }

  function renderHistogram(host, data, { currency, unitLabel }) {
    if (!data || !data.sample_size) {
      host.innerHTML = `<div class="notice notice-warn">No data available for selected filters.</div>`;
      return;
    }

    const metricsGrid = document.createElement("div");
    metricsGrid.className = "kpi-grid";
    const dec = currency === "JPY" ? 0 : 1;
    for (const [label, val] of [
      ["Sample Size", formatNumber(data.sample_size)],
      ["Median", formatConvertedPrice(data.median, currency, dec)],
      ["Mean", formatConvertedPrice(data.mean, currency, dec)],
      ["Std Dev", formatConvertedPrice(data.std, currency, dec)],
    ]) {
      const card = document.createElement("div");
      card.className = "kpi-card";
      card.innerHTML = `<div class="kpi-label">${escapeHtml(label)}</div><div class="kpi-value-row"><span class="kpi-value">${escapeHtml(val)}</span></div>`;
      metricsGrid.appendChild(card);
    }
    host.appendChild(metricsGrid);

    const card = document.createElement("div");
    card.className = "card";
    card.innerHTML = `<div class="card-header"><h3 class="card-title">Distribution of Price (${escapeHtml(
      unitLabel
    )})</h3></div>`;
    const chartEl = document.createElement("div");
    chartEl.className = "chart-box chart-tall";
    card.appendChild(chartEl);
    host.appendChild(card);

    const bins = data.bins || [];
    const labels = bins.map(
      (b) => `${formatConvertedPrice(b.x0, currency, 0)}–${formatConvertedPrice(b.x1, currency, 0)}`
    );
    const chart = initChart(chartEl);
    chart.setOption({
      tooltip: {
        trigger: "axis",
        formatter: (items) => {
          const it = items?.[0];
          if (!it) return "";
          const b = bins[it.dataIndex];
          return tooltipText(
            `${formatConvertedPrice(b.x0, currency, dec)} – ${formatConvertedPrice(b.x1, currency, dec)}`,
            [["Count", formatNumber(b.count)]]
          );
        },
      },
      grid: { left: 64, right: 24, top: 24, bottom: 72 },
      xAxis: {
        type: "category",
        data: labels,
        axisLabel: { rotate: 35, interval: Math.max(0, Math.floor(bins.length / 8) - 1) },
      },
      yAxis: { type: "value", name: "Count" },
      series: [
        {
          type: "bar",
          barWidth: "92%",
          itemStyle: { color: "#2563eb" },
          data: bins.map((b) => b.count),
        },
      ],
    });
  }

  function renderScatter(host, data, { currency, useTsubo, fxRates, unitLabel, sym }) {
    const rawRows = data?.rows || [];
    if (!rawRows.length) {
      host.innerHTML = `<div class="notice notice-warn">No data available for selected filters.</div>`;
      return;
    }

    const xKeyMap = {
      "Building Age": "building_age",
      "Area (m²)": "area_m2",
      "Year Built": "building_year",
      "Transaction Year": "transaction_year",
    };
    const xKey = xKeyMap[ui.scatterX] || "building_age";
    const useUnitY = ui.scatterY === "Unit Price";
    const yLabel = useUnitY ? `Price (${unitLabel})` : `Total Price (${currency})`;

    const byStruct = new Map();
    const allPts = [];

    for (const r of rawRows) {
      const xVal = r[xKey];
      if (xVal === null || xVal === undefined || !Number.isFinite(Number(xVal))) continue;
      const xNum = Number(xVal);
      if (xKey === "building_age" && (xNum < 0 || xNum > 60)) continue;

      const yNum = convertPrice(useUnitY ? r.unit_price : r.trade_price, {
        currency,
        useTsubo: useUnitY && useTsubo,
        fxRates,
        isUnitPrice: useUnitY,
        year: r.transaction_year,
        quarter: r.transaction_quarter,
      });
      if (yNum === null) continue;

      const struct = r.structure || "Other";
      if (!byStruct.has(struct)) byStruct.set(struct, []);
      byStruct.get(struct).push([xNum, yNum]);
      allPts.push([xNum, yNum]);
    }

    if (!allPts.length) {
      host.innerHTML = `<div class="notice notice-warn">No valid data for the selected axes.</div>`;
      return;
    }

    const card = document.createElement("div");
    card.className = "card";
    card.innerHTML = `<div class="card-header"><div><h3 class="card-title">${escapeHtml(
      yLabel
    )} vs ${escapeHtml(ui.scatterX)}</h3><p class="card-subtitle">Sample of ${formatNumber(
      allPts.length
    )} transactions colored by building structure</p></div></div>`;
    const chartEl = document.createElement("div");
    chartEl.className = "chart-box chart-tall";
    card.appendChild(chartEl);
    host.appendChild(card);

    const series = [];
    for (const [struct, pts] of byStruct.entries()) {
      series.push({
        name: struct,
        type: "scatter",
        symbolSize: 6,
        itemStyle: { opacity: 0.42 },
        data: pts,
      });
    }

    const reg = linearRegression(allPts);
    if (reg) {
      let minX = Infinity;
      let maxX = -Infinity;
      for (const [x] of allPts) {
        if (x < minX) minX = x;
        if (x > maxX) maxX = x;
      }
      series.push({
        name: "OLS Trend",
        type: "line",
        showSymbol: false,
        lineStyle: { width: 2, type: "dashed", color: "#0f172a" },
        data: [
          [minX, reg.slope * minX + reg.intercept],
          [maxX, reg.slope * maxX + reg.intercept],
        ],
      });
    }

    const chart = initChart(chartEl);
    chart.setOption({
      tooltip: {
        trigger: "item",
        formatter: (p) => {
          const [xv, yv] = p.value || [];
          return tooltipText(p.seriesName || "Transaction", [
            [ui.scatterX, formatNumber(xv, xKey === "area_m2" ? 1 : 0)],
            [yLabel, formatConvertedPrice(yv, currency, currency === "JPY" ? 0 : 1)],
          ]);
        },
      },
      legend: { top: 0, type: "scroll" },
      grid: { left: 78, right: 24, top: 44, bottom: 48 },
      xAxis: { type: "value", name: ui.scatterX, scale: true },
      yAxis: {
        type: "value",
        name: yLabel,
        axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) },
      },
      series,
    });

    if (reg) {
      const regBox = document.createElement("div");
      regBox.className = "notice notice-info";
      const slopeFormatted = `${reg.slope >= 0 ? "+" : "-"}${sym}${formatNumber(
        Math.abs(reg.slope),
        currency === "JPY" ? 0 : 1
      )}`;
      regBox.innerHTML =
        xKey === "building_age"
          ? `<strong>OLS Regression:</strong> ${escapeHtml(yLabel)} changes by <strong>${escapeHtml(
              slopeFormatted
            )}</strong> per year of building age (R² = ${reg.r2.toFixed(2)})`
          : `<strong>OLS Regression:</strong> slope = <strong>${escapeHtml(
              slopeFormatted
            )}</strong> per ${escapeHtml(ui.scatterX)} unit (R² = ${reg.r2.toFixed(2)})`;
      host.appendChild(regBox);
    }
  }

  return { render };
}
