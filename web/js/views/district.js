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
  getUnitLabel,
} from "../format.js";

function periodLabel(row, frequency) {
  if (frequency === "Yearly") return String(row.transaction_year);
  return `${row.transaction_year} Q${row.transaction_quarter}`;
}

export function createDistrictView() {
  let lastScopeKey = null;
  let cachedRankKey = null;
  let cachedRankData = null;
  let cachedTrendsKey = null;
  let cachedTrendsData = null;

  const ui = {
    frequency: "Quarterly",
    selectedDistricts: [],
  };

  async function render({ rootEl, state, forceFetch = false }) {
    disposeViewCharts();
    const { filters, display, bootstrap } = state;
    const currency = display.currency;
    const useTsubo = display.useTsubo;
    const fxRates = bootstrap?.fx_rates;
    const unitLabel = getUnitLabel(currency, useTsubo);
    const dec = currency === "JPY" ? 0 : 1;

    const scopeKey = `${filters.prefecture_code}::${(filters.municipality_codes || []).join(",")}`;
    const distOpts = (state.districtOptions || []).map((d) => d.district_name);
    const distSet = new Set(distOpts);

    if (lastScopeKey !== scopeKey) {
      lastScopeKey = scopeKey;
      ui.selectedDistricts = (filters.districts || [])
        .filter((d) => !state.hasMunicipalityData || !distSet.size || distSet.has(d))
        .slice(0, 8);
    }

    rootEl.innerHTML = "";

    // Header + Frequency
    const ctrlCard = document.createElement("div");
    ctrlCard.className = "card";
    ctrlCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">District Analysis</h3><p class="card-subtitle">Micro-market price trends and rankings by district / chome. Click a top district or bar to compare (up to 8).</p></div></div>`;
    const ctrlBar = document.createElement("div");
    ctrlBar.className = "controls-bar";
    const freqGroup = document.createElement("div");
    freqGroup.className = "control-group";
    freqGroup.innerHTML = `<span class="control-label">Aggregation</span>`;
    freqGroup.appendChild(
      createSegmentedControl({
        options: ["Quarterly", "Yearly"],
        value: ui.frequency,
        onChange: (val) => {
          ui.frequency = val;
          render({ rootEl, state, forceFetch: true });
        },
      })
    );
    ctrlBar.appendChild(freqGroup);
    ctrlCard.appendChild(ctrlBar);
    rootEl.appendChild(ctrlCard);

    const grid = document.createElement("div");
    grid.className = "grid-district";
    rootEl.appendChild(grid);

    const leftCol = document.createElement("div");
    leftCol.className = "view-root";
    const rightCol = document.createElement("div");
    rightCol.className = "view-root";
    grid.appendChild(leftCol);
    grid.appendChild(rightCol);

    // Left selector card
    const selCard = document.createElement("div");
    selCard.className = "card";
    selCard.innerHTML = `<h4 style="margin:0 0 10px">Select Districts to Compare</h4>`;
    const mergedOpts = [
      ...(state.districtOptions || []).map((d) => ({
        value: d.district_name,
        label: d.district_name,
        meta: d.tx_count != null ? formatNumber(d.tx_count) : null,
      })),
      ...ui.selectedDistricts
        .filter((d) => !distSet.has(d))
        .map((d) => ({ value: d, label: d, meta: null })),
    ];
    if (state.hasMunicipalityData && !filters.municipality_codes?.length) {
      const info = document.createElement("div");
      info.className = "notice notice-info";
      info.textContent = "Select a Ward/City in the sidebar to browse and filter its districts.";
      selCard.appendChild(info);
      if (ui.selectedDistricts.length) {
        const ms = createMultiSelect({
          options: ui.selectedDistricts,
          selected: ui.selectedDistricts,
          maxSelections: 8,
          placeholder: "Selected districts...",
          onChange: (picked) => {
            ui.selectedDistricts = picked;
            render({ rootEl, state, forceFetch: true });
          },
        });
        ms.el.style.marginTop = "10px";
        selCard.appendChild(ms.el);
      }
    } else if (!mergedOpts.length) {
      selCard.innerHTML += `<div class="notice notice-info">No districts available for current location.</div>`;
    } else {
      const ms = createMultiSelect({
        options: mergedOpts,
        selected: ui.selectedDistricts,
        maxSelections: 8,
        placeholder: "Pick up to 8 districts...",
        onChange: (picked) => {
          ui.selectedDistricts = picked;
          render({ rootEl, state, forceFetch: true });
        },
      });
      selCard.appendChild(ms.el);
    }
    leftCol.appendChild(selCard);

    const rankHost = document.createElement("div");
    rankHost.className = "card";
    rankHost.innerHTML = `<div class="loading-state">Loading district rankings...</div>`;
    leftCol.appendChild(rankHost);

    rightCol.innerHTML = `<div class="card loading-card">Loading district view...</div>`;

    const rankParams = {
      ...buildFilterParams(filters, { exclude: ["districts"] }),
      limit: 50,
    };
    const rankKey = JSON.stringify(rankParams);

    const trendsPromise = ui.selectedDistricts.length
      ? (() => {
          const tParams = {
            ...buildFilterParams(filters, { exclude: ["districts"] }),
            districts: ui.selectedDistricts.join(","),
            frequency: ui.frequency,
          };
          const tKey = JSON.stringify(tParams);
          if (!forceFetch && cachedTrendsKey === tKey && cachedTrendsData) {
            return Promise.resolve(cachedTrendsData);
          }
          return fetchJson("/dashboard/districts/trends", tParams, {
            channel: "view-district-trends",
          }).then((res) => {
            cachedTrendsKey = tKey;
            cachedTrendsData = res;
            return res;
          });
        })()
      : Promise.resolve(null);

    const rankPromise =
      !forceFetch && cachedRankKey === rankKey && cachedRankData
        ? Promise.resolve(cachedRankData)
        : fetchJson("/dashboard/districts/rankings", rankParams, {
            channel: "view-district-rank",
          }).then((res) => {
            cachedRankKey = rankKey;
            cachedRankData = res;
            return res;
          });

    function toggleDistrictPick(name) {
      if (!name) return;
      const idx = ui.selectedDistricts.indexOf(name);
      if (idx >= 0) {
        ui.selectedDistricts.splice(idx, 1);
      } else {
        if (ui.selectedDistricts.length >= 8) return;
        ui.selectedDistricts.push(name);
      }
      render({ rootEl, state, forceFetch: true });
    }

    try {
      const [rankData, trendsData] = await Promise.all([rankPromise, trendsPromise]);
      if (!grid.isConnected) return;

      // Render left top-15 rankings list
      const rankRows = (rankData?.rows || []).map((r) => ({
        district_name: r.district_name,
        display_median: convertPrice(r.median_price_m2, {
          currency,
          useTsubo,
          fxRates,
          isUnitPrice: true,
        }),
        transaction_count: Number(r.transaction_count || 0),
      }));

      rankHost.innerHTML = `<div class="card-header"><div><h4 style="margin:0">Top Districts by Price</h4><p class="card-subtitle">Click a row to compare</p></div></div>`;
      if (!rankRows.length) {
        rankHost.innerHTML += `<div class="notice notice-warn">No districts with ≥5 matching transactions.</div>`;
      } else {
        const tbl = document.createElement("table");
        tbl.className = "data-table";
        tbl.innerHTML = `<thead><tr><th>District</th><th class="num">${escapeHtml(
          unitLabel
        )}</th><th class="num">Txns</th></tr></thead>`;
        const tbody = document.createElement("tbody");
        for (const r of rankRows.slice(0, 15)) {
          const tr = document.createElement("tr");
          tr.className = "clickable-row";
          const isPicked = ui.selectedDistricts.includes(r.district_name);
          if (isPicked) tr.style.background = "var(--accent-soft)";
          tr.innerHTML = `<td>${escapeHtml(r.district_name)}${
            isPicked ? " ✓" : ""
          }</td><td class="num">${escapeHtml(
            formatConvertedPrice(r.display_median, currency, dec)
          )}</td><td class="num">${escapeHtml(formatNumber(r.transaction_count))}</td>`;
          tr.addEventListener("click", () => toggleDistrictPick(r.district_name));
          tbody.appendChild(tr);
        }
        tbl.appendChild(tbody);
        const scroll = document.createElement("div");
        scroll.className = "table-scroll";
        scroll.style.maxHeight = "420px";
        scroll.appendChild(tbl);
        rankHost.appendChild(scroll);
      }

      // Render Right Column
      rightCol.innerHTML = "";
      if (ui.selectedDistricts.length) {
        const tRows = trendsData?.rows || [];
        if (!tRows.length) {
          rightCol.innerHTML = `<div class="notice notice-warn">No trend data (min 3 transactions/period) for the selected districts. Try adjusting filters or Yearly aggregation.</div>`;
          return;
        }

        const freq = trendsData?.frequency || ui.frequency;
        const periods = [];
        const seenP = new Set();
        for (const r of tRows) {
          const p = periodLabel(r, freq);
          if (!seenP.has(p)) {
            seenP.add(p);
            periods.push(p);
          }
        }
        const districts = Array.from(new Set(tRows.map((r) => r.district_name)));
        const byDistPeriod = new Map();
        for (const r of tRows) {
          byDistPeriod.set(`${r.district_name}::${periodLabel(r, freq)}`, r);
        }

        // Price Trends Line Chart
        const lineCard = document.createElement("div");
        lineCard.className = "card";
        lineCard.innerHTML = `<div class="card-header"><h3 class="card-title">Price Trends by District (${escapeHtml(
          unitLabel
        )})</h3></div>`;
        const lineEl = document.createElement("div");
        lineEl.className = "chart-box chart-tall";
        lineCard.appendChild(lineEl);
        rightCol.appendChild(lineCard);

        const lineChart = initChart(lineEl);
        lineChart.setOption({
          tooltip: {
            trigger: "axis",
            formatter: (items) => {
              const p = items?.[0]?.axisValue || "";
              const lines = (items || [])
                .filter((it) => it.value !== null && it.value !== undefined)
                .map((it) => {
                  const r = byDistPeriod.get(`${it.seriesName}::${p}`);
                  const nTxt = r ? ` (n=${formatNumber(r.transaction_count)})` : "";
                  return [it.seriesName, `${formatConvertedPrice(it.value, currency, dec)}${nTxt}`];
                });
              return tooltipText(p, lines);
            },
          },
          legend: { top: 0, type: "scroll" },
          grid: { left: 72, right: 24, top: 42, bottom: periods.length > 18 ? 60 : 34 },
          dataZoom:
            periods.length > 18
              ? [{ type: "inside" }, { type: "slider", height: 20, bottom: 6 }]
              : [],
          xAxis: { type: "category", data: periods },
          yAxis: {
            type: "value",
            name: unitLabel,
            axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) },
          },
          series: districts.map((d) => ({
            name: d,
            type: "line",
            connectNulls: true,
            symbolSize: 6,
            data: periods.map((p) => {
              const r = byDistPeriod.get(`${d}::${p}`);
              if (!r) return null;
              return convertPrice(r.median_price_m2, {
                currency,
                useTsubo,
                fxRates,
                isUnitPrice: true,
                year: r.transaction_year,
                quarter: r.transaction_quarter,
              });
            }),
          })),
        });

        // Volume Grouped Bar Chart
        const volCard = document.createElement("div");
        volCard.className = "card";
        volCard.innerHTML = `<div class="card-header"><h3 class="card-title">Transaction Volume by District</h3></div>`;
        const volEl = document.createElement("div");
        volEl.className = "chart-box chart-short";
        volCard.appendChild(volEl);
        rightCol.appendChild(volCard);

        const volChart = initChart(volEl);
        volChart.setOption({
          tooltip: { trigger: "axis" },
          legend: { top: 0, type: "scroll" },
          grid: { left: 64, right: 24, top: 38, bottom: 32 },
          xAxis: { type: "category", data: periods },
          yAxis: { type: "value", name: "Transactions" },
          series: districts.map((d) => ({
            name: d,
            type: "bar",
            data: periods.map((p) => byDistPeriod.get(`${d}::${p}`)?.transaction_count ?? 0),
          })),
        });

        // Summary Statistics Table
        const sumMap = new Map();
        for (const r of tRows) {
          const val = convertPrice(r.median_price_m2, {
            currency,
            useTsubo,
            fxRates,
            isUnitPrice: true,
            year: r.transaction_year,
            quarter: r.transaction_quarter,
          });
          const cur = sumMap.get(r.district_name) || { sum: 0, n: 0, tx: 0 };
          if (val !== null) {
            cur.sum += val;
            cur.n += 1;
          }
          cur.tx += Number(r.transaction_count || 0);
          sumMap.set(r.district_name, cur);
        }
        const sumRows = Array.from(sumMap.entries()).map(([district_name, st]) => ({
          district_name,
          avg_median: st.n ? st.sum / st.n : null,
          total_transactions: st.tx,
        }));

        const sumCard = document.createElement("div");
        sumCard.className = "card";
        sumCard.innerHTML = `<div class="card-header"><h3 class="card-title">Summary Statistics</h3></div>`;
        const sumHost = document.createElement("div");
        sumCard.appendChild(sumHost);
        rightCol.appendChild(sumCard);

        createSortableTable({
          container: sumHost,
          searchable: false,
          columns: [
            { key: "district_name", label: "District" },
            { key: "avg_median", label: `Avg Median (${unitLabel})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
            { key: "total_transactions", label: "Total Transactions", numeric: true, format: (v) => formatNumber(v) },
          ],
          rows: sumRows,
          defaultSortKey: "avg_median",
        });
      } else {
        const info = document.createElement("div");
        info.className = "notice notice-info";
        info.textContent = "👈 Select districts on the left (or click any row or bar below) to inspect price trends.";
        rightCol.appendChild(info);

        const top20 = rankRows.slice(0, 20);
        if (top20.length) {
          const barCard = document.createElement("div");
          barCard.className = "card";
          barCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">Top 20 Districts by Median Price (${escapeHtml(
            unitLabel
          )})</h3><p class="card-subtitle">Click a bar to compare trends</p></div></div>`;
          const barEl = document.createElement("div");
          barEl.className = "chart-box chart-tall";
          barCard.appendChild(barEl);
          rightCol.appendChild(barCard);

          const barChart = initChart(barEl);
          barChart.setOption({
            tooltip: {
              trigger: "axis",
              axisPointer: { type: "shadow" },
              formatter: (items) => {
                const r = top20[items?.[0]?.dataIndex ?? 0];
                if (!r) return "";
                return tooltipText(r.district_name, [
                  [`Median (${unitLabel})`, formatConvertedPrice(r.display_median, currency, dec)],
                  ["Transactions", formatNumber(r.transaction_count)],
                ]);
              },
            },
            grid: { left: 74, right: 20, top: 24, bottom: 96 },
            xAxis: {
              type: "category",
              data: top20.map((r) => r.district_name),
              axisLabel: { rotate: 45, interval: 0, fontSize: 11 },
            },
            yAxis: {
              type: "value",
              axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) },
            },
            series: [
              {
                type: "bar",
                itemStyle: { color: "#1d4ed8", borderRadius: [3, 3, 0, 0] },
                data: top20.map((r) => r.display_median),
              },
            ],
          });

          barChart.on("click", (params) => {
            const clicked = top20[params.dataIndex]?.district_name;
            if (clicked) toggleDistrictPick(clicked);
          });
        }
      }
    } catch (err) {
      if (err?.name === "AbortError") return;
      rankHost.innerHTML = `<div class="notice notice-error">${escapeHtml(err.message)}</div>`;
      rightCol.innerHTML = `<div class="notice notice-error">Failed to load district analysis: ${escapeHtml(
        err.message
      )}</div>`;
    }
  }

  return { render };
}
