import { fetchJson } from "../api.js";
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
  escapeHtml,
  formatConvertedPrice,
  formatNumber,
  formatPct,
  formatPrice,
  getCurrencySymbol,
  getUnitLabel,
} from "../format.js";

const FLOOR_PLAN_OPTIONS = ["", "1K", "1DK", "1LDK", "2K", "2DK", "2LDK", "3K", "3DK", "3LDK", "4LDK+"];

function buildValuationReportHtml(reportData) {
  const esc = escapeHtml;
  const sym = esc(reportData.currencySymbol);
  const unitLbl = esc(reportData.unitLabel);

  const compRows = (reportData.comparables || [])
    .slice(0, 10)
    .map(
      (r) =>
        `<tr><td>${esc(r.period)}</td><td>${esc(r.district)}</td><td>${esc(
          r.area
        )} m²</td><td>${esc(r.age)} yr</td><td>${sym}${esc(r.unitPrice)}</td><td>${sym}${esc(
          r.totalPrice
        )}</td></tr>`
    )
    .join("");

  const listingSection = reportData.listing
    ? `<div class="section"><h2>Listing Analysis</h2><table>
        <tr><th>Listing Price</th><td>${sym}${esc(reportData.listing.price)}</td></tr>
        <tr><th>Listing Unit Price</th><td>${sym}${esc(reportData.listing.unitPrice)} (${unitLbl})</td></tr>
        <tr><th>Difference from Market</th><td>${esc(reportData.listing.diff)} (${esc(
          reportData.listing.diffPct
        )})</td></tr>
        <tr><th>Price Percentile</th><td>${esc(reportData.listing.percentile)}%</td></tr>
      </table></div>`
    : "";

  return `<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8" />
<title>Property Valuation Report</title>
<style>
  body { font-family: Arial, sans-serif; margin: 40px; line-height: 1.6; color: #1e293b; }
  .header { text-align: center; border-bottom: 2px solid #334155; padding-bottom: 16px; margin-bottom: 24px; }
  .header h1 { color: #1d4ed8; margin-bottom: 4px; }
  .section { margin-bottom: 24px; }
  .section h2 { color: #0f172a; border-bottom: 1px solid #cbd5e1; padding-bottom: 4px; }
  table { width: 100%; border-collapse: collapse; margin: 12px 0; }
  th, td { padding: 8px 10px; text-align: left; border-bottom: 1px solid #e2e8f0; }
  th { background: #f8fafc; }
  .highlight { background: #eff6ff; font-weight: bold; }
  .verdict { font-size: 1.2em; padding: 14px; border-radius: 8px; text-align: center; margin: 16px 0; font-weight: bold; }
  .verdict.good { background: #ecfdf5; color: #065f46; }
  .verdict.fair { background: #fffbeb; color: #92400e; }
  .verdict.high { background: #fef2f2; color: #991b1b; }
  .disclaimer { font-size: 0.8em; color: #64748b; margin-top: 28px; }
</style>
</head>
<body>
  <div class="header">
    <h1>🏠 Property Valuation Report</h1>
    <p>Generated on ${esc(new Date().toISOString().slice(0, 16).replace("T", " "))} UTC</p>
  </div>
  <div class="section">
    <h2>Property Details</h2>
    <table>
      <tr><th>Location</th><td>${esc(reportData.location)}</td></tr>
      <tr><th>District</th><td>${esc(reportData.district || "Not specified")}</td></tr>
      <tr><th>Property Type</th><td>${esc(reportData.propertyType)}</td></tr>
      <tr><th>Area</th><td>${esc(reportData.area)} m² (${esc(reportData.areaTsubo)} tsubo)</td></tr>
      <tr><th>Year Built</th><td>${esc(reportData.buildingYear)}</td></tr>
      <tr><th>Building Age</th><td>${esc(reportData.buildingAge)} years</td></tr>
      <tr><th>Layout</th><td>${esc(reportData.floorPlan || "Not specified")}</td></tr>
    </table>
  </div>
  <div class="section">
    <h2>Valuation Summary (IQR Range, Time-Adjusted)</h2>
    <div class="verdict ${esc(reportData.verdictClass)}">${esc(reportData.verdict)}</div>
    <table>
      <tr class="highlight"><th>Estimated Market Value (Median)</th><td>${sym}${esc(reportData.estValue)}</td></tr>
      <tr><th>Low Estimate (p25)</th><td>${sym}${esc(reportData.lowValue)}</td></tr>
      <tr><th>High Estimate (p75)</th><td>${sym}${esc(reportData.highValue)}</td></tr>
      <tr><th>Median Unit Price (${unitLbl})</th><td>${sym}${esc(reportData.medianUnit)}</td></tr>
      <tr><th>Comparable Transactions</th><td>${esc(reportData.comparableCount)}</td></tr>
    </table>
  </div>
  ${listingSection}
  ${
    compRows
      ? `<div class="section"><h2>Recent Comparable Transactions (Top 10)</h2>
         <table><tr><th>Period</th><th>District</th><th>Area</th><th>Age</th><th>Adj Unit (${unitLbl})</th><th>Total Price</th></tr>${compRows}</table></div>`
      : ""
  }
  <p class="disclaimer">Source: MLIT Real Estate Information Library via Japan Real Estate Analytics. For informational purposes only.</p>
</body>
</html>`;
}

export function createValuationView() {
  let lastPref = null;
  let lastMuniLoaded = null;
  let districtChoices = [];

  const ui = {
    mode: "Estimate Value",
    municipalityCode: "",
    districtName: "",
    propertyType: "Pre-owned Condominiums, etc.",
    listingPrice: 50_000_000,
    purchaseYear: 2015,
    purchasePrice: 50_000_000,
    areaM2: 60,
    buildingYear: 2010,
    floorPlan: "",
  };

  let lastResultMode = null;
  let lastResultData = null;
  let lastSubmittedSnapshot = null;

  async function ensureMuniDistricts(muniCode) {
    if (!muniCode) {
      districtChoices = [];
      lastMuniLoaded = "";
      return;
    }
    if (lastMuniLoaded === muniCode) return;
    try {
      const res = await fetchJson(
        "/dashboard/districts",
        { municipality_codes: muniCode },
        { channel: "view-val-districts" }
      );
      districtChoices = (res.districts || []).map((d) => d.district_name);
      lastMuniLoaded = muniCode;
    } catch (err) {
      if (err?.name !== "AbortError") {
        districtChoices = [];
      }
    }
  }

  async function render({ rootEl, state }) {
    disposeViewCharts();
    const { filters, display, bootstrap } = state;
    const prefCode = filters.prefecture_code || "13";
    const prefName = state.prefectureName || "Tokyo";
    const yrMin = bootstrap?.year_range?.min_year || 2005;
    const yrMax = bootstrap?.year_range?.max_year || 2026;
    const maxBuildYr = Math.max(yrMax, new Date().getFullYear());
    const currency = display.currency;
    const useTsubo = display.useTsubo;
    const fxRates = bootstrap?.fx_rates;
    const unitLabel = getUnitLabel(currency, useTsubo);
    const sym = getCurrencySymbol(currency);
    const dec = currency === "JPY" ? 0 : 1;

    rootEl.innerHTML = "";

    if (!state.hasMunicipalityData) {
      rootEl.innerHTML = `<div class="notice notice-info"><strong>${escapeHtml(
        prefName
      )}</strong> has no ward/city breakdown in MLIT data. Select a prefecture with municipalities (e.g. Tokyo, Osaka, Kanagawa) to run property valuations.</div>`;
      return;
    }

    const muniOpts = state.municipalityOptions || [];
    const validMuniSet = new Set(muniOpts.map((m) => m.code));
    if (lastPref !== prefCode || !validMuniSet.has(ui.municipalityCode)) {
      lastPref = prefCode;
      ui.municipalityCode =
        (filters.municipality_codes || []).find((c) => validMuniSet.has(c)) ||
        muniOpts[0]?.code ||
        "";
      ui.districtName = "";
      lastMuniLoaded = null;
    }

    const host = document.createElement("div");
    host.className = "view-root";
    rootEl.appendChild(host);

    await ensureMuniDistricts(ui.municipalityCode);
    if (!host.isConnected) return;
    if (ui.districtName && !districtChoices.includes(ui.districtName)) {
      ui.districtName = "";
    }

    // Mode Bar
    const modeCard = document.createElement("div");
    modeCard.className = "card";
    modeCard.innerHTML = `<div class="card-header"><div><h3 class="card-title">Property Valuation &amp; Depreciation</h3><p class="card-subtitle">Time-adjusted IQR comparables, listing fair-value check, hedonic OLS price drivers, and depreciation tracking.</p></div></div>`;
    modeCard.appendChild(
      createSegmentedControl({
        options: ["Estimate Value", "Check Listing Price", "Track Depreciation"],
        value: ui.mode,
        onChange: (val) => {
          ui.mode = val;
          render({ rootEl, state });
        },
      })
    );
    host.appendChild(modeCard);

    const grid = document.createElement("div");
    grid.className = "grid-2";
    host.appendChild(grid);

    // Left Form Card
    const formCard = document.createElement("div");
    formCard.className = "card";
    formCard.innerHTML = `<h4 style="margin:0 0 12px">Property Details</h4>`;
    const form = document.createElement("form");
    form.className = "form-grid";
    form.noValidate = true;

    // Ward/City
    const muniSel = document.createElement("select");
    muniSel.className = "select-input";
    for (const m of muniOpts) {
      const o = document.createElement("option");
      o.value = m.code;
      o.textContent = m.name;
      if (m.code === ui.municipalityCode) o.selected = true;
      muniSel.appendChild(o);
    }
    muniSel.addEventListener("change", async () => {
      ui.municipalityCode = muniSel.value;
      ui.districtName = "";
      await ensureMuniDistricts(ui.municipalityCode);
      if (formCard.isConnected) render({ rootEl, state });
    });
    const muniField = document.createElement("div");
    muniField.className = "field";
    muniField.innerHTML = `<label class="field-label">Ward / City</label>`;
    muniField.appendChild(muniSel);
    form.appendChild(muniField);

    let distSel = null;
    let propSel = null;
    let fpSel = null;
    let listInp = null;
    let pYrInp = null;
    let pPriceInp = null;

    if (ui.mode !== "Track Depreciation") {
      distSel = document.createElement("select");
      distSel.className = "select-input";
      const blankOpt = document.createElement("option");
      blankOpt.value = "";
      blankOpt.textContent = "(Any district / chome)";
      distSel.appendChild(blankOpt);
      for (const d of districtChoices) {
        const o = document.createElement("option");
        o.value = d;
        o.textContent = d;
        if (d === ui.districtName) o.selected = true;
        distSel.appendChild(o);
      }
      distSel.addEventListener("change", () => {
        ui.districtName = distSel.value;
      });
      const df = document.createElement("div");
      df.className = "field";
      df.innerHTML = `<label class="field-label">District / Chome (optional)</label>`;
      df.appendChild(distSel);
      form.appendChild(df);

      propSel = document.createElement("select");
      propSel.className = "select-input";
      for (const pt of bootstrap?.property_types || []) {
        const o = document.createElement("option");
        o.value = pt;
        o.textContent = pt;
        if (pt === ui.propertyType) o.selected = true;
        propSel.appendChild(o);
      }
      propSel.addEventListener("change", () => {
        ui.propertyType = propSel.value;
      });
      const pf = document.createElement("div");
      pf.className = "field";
      pf.innerHTML = `<label class="field-label">Property Type</label>`;
      pf.appendChild(propSel);
      form.appendChild(pf);
    }

    if (ui.mode === "Check Listing Price") {
      listInp = document.createElement("input");
      listInp.type = "number";
      listInp.className = "num-input";
      listInp.min = "1000000";
      listInp.max = "2000000000";
      listInp.step = "any";
      listInp.value = String(ui.listingPrice);
      listInp.addEventListener("change", () => {
        ui.listingPrice = Number(listInp.value) || 50_000_000;
      });
      const lf = document.createElement("div");
      lf.className = "field";
      lf.innerHTML = `<label class="field-label">Listing Price (¥)</label>`;
      lf.appendChild(listInp);
      form.appendChild(lf);
    }

    if (ui.mode === "Track Depreciation") {
      pYrInp = document.createElement("input");
      pYrInp.type = "number";
      pYrInp.className = "num-input";
      pYrInp.min = String(yrMin);
      pYrInp.max = String(yrMax);
      pYrInp.value = String(Math.max(yrMin, Math.min(yrMax, ui.purchaseYear)));
      pYrInp.addEventListener("change", () => {
        ui.purchaseYear = Number(pYrInp.value) || 2015;
      });
      const pyf = document.createElement("div");
      pyf.className = "field";
      pyf.innerHTML = `<label class="field-label">Year Purchased</label>`;
      pyf.appendChild(pYrInp);
      form.appendChild(pyf);

      pPriceInp = document.createElement("input");
      pPriceInp.type = "number";
      pPriceInp.className = "num-input";
      pPriceInp.min = "1000000";
      pPriceInp.max = "2000000000";
      pPriceInp.step = "any";
      pPriceInp.value = String(ui.purchasePrice);
      pPriceInp.addEventListener("change", () => {
        ui.purchasePrice = Number(pPriceInp.value) || 50_000_000;
      });
      const ppf = document.createElement("div");
      ppf.className = "field";
      ppf.innerHTML = `<label class="field-label">Purchase Price (¥)</label>`;
      ppf.appendChild(pPriceInp);
      form.appendChild(ppf);
    }

    const areaInp = document.createElement("input");
    areaInp.type = "number";
    areaInp.className = "num-input";
    areaInp.min = "10";
    areaInp.max = "500";
    areaInp.step = "any";
    areaInp.value = String(ui.areaM2);
    areaInp.addEventListener("change", () => {
      ui.areaM2 = Number(areaInp.value) || 60;
    });
    const af = document.createElement("div");
    af.className = "field";
    af.innerHTML = `<label class="field-label">Area (m²)</label>`;
    af.appendChild(areaInp);
    form.appendChild(af);

    const byInp = document.createElement("input");
    byInp.type = "number";
    byInp.className = "num-input";
    byInp.min = "1960";
    byInp.max = String(maxBuildYr);
    byInp.step = "1";
    byInp.value = String(Math.min(ui.buildingYear, maxBuildYr));
    byInp.addEventListener("change", () => {
      ui.buildingYear = Number(byInp.value) || 2010;
    });
    const byf = document.createElement("div");
    byf.className = "field";
    byf.innerHTML = `<label class="field-label">Year Built</label>`;
    byf.appendChild(byInp);
    form.appendChild(byf);

    if (ui.mode !== "Track Depreciation") {
      fpSel = document.createElement("select");
      fpSel.className = "select-input";
      for (const fp of FLOOR_PLAN_OPTIONS) {
        const o = document.createElement("option");
        o.value = fp;
        o.textContent = fp || "(Any layout)";
        if (fp === ui.floorPlan) o.selected = true;
        fpSel.appendChild(o);
      }
      fpSel.addEventListener("change", () => {
        ui.floorPlan = fpSel.value;
      });
      const fpf = document.createElement("div");
      fpf.className = "field";
      fpf.innerHTML = `<label class="field-label">Layout (optional)</label>`;
      fpf.appendChild(fpSel);
      form.appendChild(fpf);
    }

    const submitBtn = document.createElement("button");
    submitBtn.type = "submit";
    submitBtn.className = "btn btn-primary";
    submitBtn.textContent =
      ui.mode === "Estimate Value"
        ? "💰 Estimate Value"
        : ui.mode === "Check Listing Price"
        ? "🔍 Check Listing"
        : "📉 Calculate Depreciation";
    form.appendChild(submitBtn);

    formCard.appendChild(form);
    grid.appendChild(formCard);

    // Right Result Card
    const resultCard = document.createElement("div");
    resultCard.className = "card";
    grid.appendChild(resultCard);

    function renderResult() {
      disposeViewCharts();
      const heading =
        ui.mode === "Estimate Value"
          ? "Estimated Value"
          : ui.mode === "Check Listing Price"
          ? "Market Comparison"
          : "Estimated Current Value (Market + Aging)";
      resultCard.innerHTML = `<h4 style="margin:0 0 12px">${escapeHtml(heading)}</h4>`;

      if (!lastResultData || lastResultMode !== ui.mode) {
        const prompt =
          ui.mode === "Estimate Value"
            ? "Enter property details on the left and click Estimate Value."
            : ui.mode === "Check Listing Price"
            ? "Enter listing details on the left and click Check Listing."
            : "Enter your purchase details on the left and click Calculate Depreciation.";
        resultCard.innerHTML += `<div class="notice notice-info">${escapeHtml(prompt)}</div>`;
        return;
      }

      const d = lastResultData;
      const fmtTot = (v) =>
        formatPrice(v, { currency, useTsubo: false, fxRates, isUnitPrice: false });
      const fmtU = (v) =>
        formatPrice(v, { currency, useTsubo, fxRates, isUnitPrice: true });

      if (ui.mode === "Track Depreciation") {
        if (d.insufficient_data) {
          resultCard.innerHTML += `<div class="notice notice-warn">Not enough comparable transactions for ${escapeHtml(
            d.purchase_year
          )} or ${escapeHtml(d.latest_year)}. Try adjusting area or year built.</div>`;
          return;
        }
        const up = Number(d.value_change || 0) >= 0;
        resultCard.innerHTML += `
          <div class="verdict-banner ${up ? "good" : "high"}">
            <div class="verdict-title">${escapeHtml(fmtTot(d.estimated_current_value))}</div>
            <div class="verdict-sub">Net ${up ? "appreciation" : "change"}: ${escapeHtml(
          fmtTot(d.value_change)
        )} (${escapeHtml(formatPct(d.value_change_pct))})</div>
          </div>
          <table class="kv-table">
            <tr><th>Purchase Price (${escapeHtml(d.purchase_year)})</th><td class="num">${escapeHtml(fmtTot(d.purchase_price))}</td></tr>
            <tr><th>Estimated Current Value</th><td class="num"><strong>${escapeHtml(fmtTot(d.estimated_current_value))}</strong></td></tr>
            <tr><th>Net Change</th><td class="num">${escapeHtml(formatPct(d.value_change_pct))}</td></tr>
            <tr><th>Market Appreciation Effect (same-age cohort)</th><td class="num">${escapeHtml(formatPct(d.market_pct))}</td></tr>
            <tr><th>Building Aging Effect (${escapeHtml(d.age_at_purchase)}yr → ${escapeHtml(d.age_now)}yr)</th><td class="num">${escapeHtml(formatPct(d.aging_pct))}</td></tr>
            <tr><th>Cohort ${escapeHtml(unitLabel)} (${escapeHtml(d.purchase_year)})</th><td class="num">${escapeHtml(fmtU(d.purchase_cohort_median_m2))}</td></tr>
            <tr><th>Cohort ${escapeHtml(unitLabel)} (${escapeHtml(d.latest_year)})</th><td class="num">${escapeHtml(fmtU(d.current_cohort_median_m2))}</td></tr>
          </table>
        `;

        const trend = d.trend || [];
        if (trend.length) {
          const chartEl = document.createElement("div");
          chartEl.className = "chart-box chart-med";
          chartEl.style.marginTop = "14px";
          resultCard.appendChild(chartEl);

          const years = trend.map((r) => String(r.transaction_year));
          const vals = trend.map((r) =>
            convertPrice(r.median_price_m2, {
              currency,
              useTsubo,
              fxRates,
              isUnitPrice: true,
              year: r.transaction_year,
            })
          );
          const ch = initChart(chartEl);
          ch.setOption({
            title: { text: `Same-Age Cohort Trend (${unitLabel})`, left: "center", textStyle: { fontSize: 13 } },
            tooltip: { trigger: "axis" },
            grid: { left: 72, right: 20, top: 44, bottom: 32 },
            xAxis: { type: "category", data: years },
            yAxis: {
              type: "value",
              axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) },
            },
            series: [
              {
                type: "line",
                data: vals,
                symbolSize: 7,
                lineStyle: { width: 2.5, color: "#1d4ed8" },
                markLine: {
                  silent: true,
                  symbol: "none",
                  data: [
                    { xAxis: String(d.purchase_year), label: { formatter: "Purchased" }, lineStyle: { color: "#059669", type: "dashed" } },
                    { xAxis: String(d.latest_year), label: { formatter: "Latest" }, lineStyle: { color: "#1d4ed8", type: "dashed" } },
                  ],
                },
              },
            ],
          });
        }
        return;
      }

      // Estimate or Check Listing
      if (d.insufficient_data) {
        resultCard.innerHTML += `<div class="notice notice-warn">Only ${formatNumber(
          d.comparable_count
        )} comparable transactions found (need at least 3). Remove district/layout filters or adjust area.</div>`;
        return;
      }

      if (ui.mode === "Check Listing Price" && d.listing_analysis) {
        const la = d.listing_analysis;
        resultCard.innerHTML += `
          <div class="verdict-banner ${escapeHtml(la.verdict_class || "fair")}">
            <div class="verdict-title">${escapeHtml(la.verdict)}</div>
            <div class="verdict-sub">${escapeHtml(la.verdict_detail)}</div>
          </div>
          <table class="kv-table">
            <tr><th>Listing Price</th><td class="num">${escapeHtml(fmtTot(la.listing_price))}</td></tr>
            <tr><th>Listing (${escapeHtml(unitLabel)})</th><td class="num">${escapeHtml(fmtU(la.listing_unit_price))}</td></tr>
            <tr><th>Market Median (${escapeHtml(unitLabel)})</th><td class="num">${escapeHtml(fmtU(d.unit_price_p50))}</td></tr>
            <tr><th>Fair Value Estimate (p50)</th><td class="num"><strong>${escapeHtml(fmtTot(d.estimated_value))}</strong></td></tr>
            <tr><th>Difference</th><td class="num">${escapeHtml(fmtTot(la.price_diff))} (${escapeHtml(formatPct(la.price_diff_pct))})</td></tr>
            <tr><th>Price Percentile</th><td class="num">${Number(la.percentile).toFixed(0)}%</td></tr>
            <tr><th>Comparables Found</th><td class="num">${formatNumber(d.comparable_count)}</td></tr>
          </table>
        `;
      } else {
        resultCard.innerHTML += `
          <div class="kpi-card" style="margin-bottom:12px">
            <div class="kpi-label">Estimated Market Value (Time-Adjusted p50)</div>
            <div class="kpi-value-row"><span class="kpi-value">${escapeHtml(fmtTot(d.estimated_value))}</span></div>
          </div>
          <table class="kv-table">
            <tr><th>Low Estimate (p25)</th><td class="num">${escapeHtml(fmtTot(d.low_estimate))}</td></tr>
            <tr><th>Median Estimate (p50)</th><td class="num"><strong>${escapeHtml(fmtTot(d.estimated_value))}</strong></td></tr>
            <tr><th>High Estimate (p75)</th><td class="num">${escapeHtml(fmtTot(d.high_estimate))}</td></tr>
            <tr><th>Median (${escapeHtml(unitLabel)})</th><td class="num">${escapeHtml(fmtU(d.unit_price_p50))}</td></tr>
            <tr><th>Comparable Transactions</th><td class="num">${formatNumber(d.comparable_count)}</td></tr>
          </table>
        `;
      }

      // Top 10 Comparables Table
      const comps = (d.comparables || []).map((c) => ({
        period: `${c.transaction_year || ""} Q${c.transaction_quarter || ""}`,
        district: c.district_name || "—",
        area_m2: c.area_m2,
        age: c.building_age,
        adj_unit: convertPrice(c.adj_unit_price, { currency, useTsubo, fxRates, isUnitPrice: true }),
        total: convertPrice(c.trade_price, { currency, fxRates, isUnitPrice: false }),
      }));
      if (comps.length) {
        const compTitle = document.createElement("h4");
        compTitle.style.margin = "16px 0 8px";
        compTitle.textContent = "Recent Comparable Sales (Time-Adjusted, Top 10)";
        resultCard.appendChild(compTitle);
        const compHost = document.createElement("div");
        resultCard.appendChild(compHost);
        createSortableTable({
          container: compHost,
          searchable: false,
          maxHeight: "320px",
          columns: [
            { key: "period", label: "Period" },
            { key: "district", label: "District" },
            { key: "area_m2", label: "Area (m²)", numeric: true, format: (v) => (v != null ? v.toFixed(1) : "N/A") },
            { key: "age", label: "Age (yr)", numeric: true, format: (v) => (v != null ? String(v) : "N/A") },
            { key: "adj_unit", label: `Adj ${unitLabel}`, numeric: true, format: (v) => formatConvertedPrice(v, currency, dec) },
            { key: "total", label: `Total (${currency})`, numeric: true, format: (v) => formatConvertedPrice(v, currency, 0) },
          ],
          rows: comps,
        });
      }

      // Distribution histogram on continuous value axis with exact markLines
      const adjPrices = (d.adj_unit_prices || [])
        .map((v) => convertPrice(v, { currency, useTsubo, fxRates, isUnitPrice: true }))
        .filter((v) => v !== null && Number.isFinite(v));
      if (adjPrices.length >= 3) {
        const minP = Math.min(...adjPrices);
        const maxP = Math.max(...adjPrices);
        const nBins = 20;
        const binData = [];
        if (minP === maxP) {
          binData.push([minP * 0.98, maxP * 1.02, adjPrices.length]);
        } else {
          const step = (maxP - minP) / nBins;
          const counts = new Array(nBins).fill(0);
          for (const v of adjPrices) {
            counts[Math.min(nBins - 1, Math.floor((v - minP) / step))] += 1;
          }
          for (let i = 0; i < nBins; i += 1) {
            binData.push([minP + i * step, minP + (i + 1) * step, counts[i]]);
          }
        }

        const histEl = document.createElement("div");
        histEl.className = "chart-box chart-med";
        histEl.style.marginTop = "14px";
        resultCard.appendChild(histEl);

        const medDisp = convertPrice(d.unit_price_p50, { currency, useTsubo, fxRates, isUnitPrice: true });
        const markLines = [
          {
            xAxis: medDisp,
            label: { formatter: `Median: ${formatConvertedPrice(medDisp, currency, dec)}` },
            lineStyle: { color: "#059669", type: "dashed", width: 2 },
          },
        ];
        if (ui.mode === "Check Listing Price" && d.listing_analysis) {
          const listDisp = convertPrice(d.listing_analysis.listing_unit_price, {
            currency,
            useTsubo,
            fxRates,
            isUnitPrice: true,
          });
          markLines.push({
            xAxis: listDisp,
            label: { formatter: `Listing: ${formatConvertedPrice(listDisp, currency, dec)}` },
            lineStyle: { color: "#dc2626", type: "solid", width: 2.5 },
          });
        }

        const histChart = initChart(histEl);
        histChart.setOption({
          title: { text: `Comparable Unit Price Distribution (${unitLabel})`, left: "center", textStyle: { fontSize: 13 } },
          tooltip: {
            trigger: "item",
            formatter: (p) => {
              const [x0, x1, cnt] = p.value || [];
              return tooltipText(
                `${formatConvertedPrice(x0, currency, dec)} – ${formatConvertedPrice(x1, currency, dec)}`,
                [["Count", formatNumber(cnt)]]
              );
            },
          },
          grid: { left: 52, right: 24, top: 44, bottom: 38 },
          xAxis: {
            type: "value",
            scale: true,
            axisLabel: { formatter: (v) => formatConvertedPrice(v, currency, 0) },
          },
          yAxis: { type: "value", name: "Count" },
          series: [
            {
              type: "custom",
              encode: { x: [0, 1], y: 2 },
              renderItem: (_params, api) => {
                const y0 = api.coord([0, 0])[1];
                const pStart = api.coord([api.value(0), api.value(2)]);
                const pEnd = api.coord([api.value(1), 0]);
                return {
                  type: "rect",
                  shape: {
                    x: pStart[0] + 1,
                    y: pStart[1],
                    width: Math.max(1, pEnd[0] - pStart[0] - 2),
                    height: Math.max(0, y0 - pStart[1]),
                  },
                  style: { fill: "#2563eb" },
                };
              },
              data: binData,
              markLine: { silent: true, symbol: "none", data: markLines },
            },
          ],
        });
      }

      // Hedonic OLS Collapsible
      if (d.hedonic_ols) {
        const ols = d.hedonic_ols;
        const unitScale = convertPrice(1, { currency, useTsubo, fxRates, isUnitPrice: true }) || 1;
        const det = document.createElement("details");
        det.className = "accordion-section";
        det.style.marginTop = "14px";
        det.innerHTML = `<summary>📐 Hedonic Price Drivers (OLS on Comparables) — R² = ${Number(
          ols.r_squared
        ).toFixed(2)} across ${formatNumber(ols.n)} comparables</summary>`;
        const body = document.createElement("div");
        body.className = "accordion-body";
        const rowsHtml = (ols.factors || [])
          .map((f) => {
            const imp = Number(f.impact_jpy_m2) * unitScale;
            const sign = imp >= 0 ? "+" : "-";
            return `<tr><td>${escapeHtml(f.label)}</td><td class="num">${escapeHtml(
              `${sign}${sym}${formatNumber(Math.abs(imp), dec)}`
            )}</td><td class="num">${Number(f.p_value).toFixed(3)}</td></tr>`;
          })
          .join("");
        body.innerHTML = `<table class="kv-table"><thead><tr><th>Factor</th><th class="num">Impact (${escapeHtml(
          unitLabel
        )})</th><th class="num">p-value</th></tr></thead><tbody>${rowsHtml}</tbody></table>`;
        det.appendChild(body);
        resultCard.appendChild(det);
      }

      // Download HTML Report
      const dlBtn = document.createElement("button");
      dlBtn.type = "button";
      dlBtn.className = "btn btn-secondary";
      dlBtn.style.marginTop = "14px";
      dlBtn.textContent = "📄 Download Valuation Report (HTML)";
      dlBtn.addEventListener("click", () => {
        const medUnitNum = convertPrice(d.unit_price_p50, { currency, useTsubo, fxRates, isUnitPrice: true });
        const estNum = convertPrice(d.estimated_value, { currency, fxRates, isUnitPrice: false });
        const lowNum = convertPrice(d.low_estimate, { currency, fxRates, isUnitPrice: false });
        const highNum = convertPrice(d.high_estimate, { currency, fxRates, isUnitPrice: false });
        const la = d.listing_analysis;
        const snap = lastSubmittedSnapshot || {};
        const reportHtml = buildValuationReportHtml({
          location: snap.location || d.municipality_code,
          district: snap.districtName ?? "",
          propertyType: d.property_type,
          area: Number(d.area_m2).toFixed(1),
          areaTsubo: (Number(d.area_m2) / 3.30579).toFixed(1),
          buildingYear: snap.buildingYear ?? ui.buildingYear,
          buildingAge: snap.buildingAge ?? Math.max(0, yrMax - ui.buildingYear),
          floorPlan: snap.floorPlan ?? "",
          currencySymbol: sym,
          unitLabel,
          verdict: la ? la.verdict : "Estimated Market Value",
          verdictClass: la ? la.verdict_class : "fair",
          estValue: formatNumber(estNum, 0),
          lowValue: formatNumber(lowNum, 0),
          highValue: formatNumber(highNum, 0),
          medianUnit: formatNumber(medUnitNum, dec),
          comparableCount: formatNumber(d.comparable_count),
          listing: la
            ? {
                price: formatNumber(convertPrice(la.listing_price, { currency, fxRates, isUnitPrice: false }), 0),
                unitPrice: formatNumber(convertPrice(la.listing_unit_price, { currency, useTsubo, fxRates, isUnitPrice: true }), dec),
                diff: fmtTot(la.price_diff),
                diffPct: formatPct(la.price_diff_pct),
                percentile: Number(la.percentile).toFixed(0),
              }
            : null,
          comparables: comps.map((c) => ({
            period: c.period,
            district: c.district,
            area: c.area_m2 != null ? c.area_m2.toFixed(1) : "N/A",
            age: c.age != null ? String(c.age) : "N/A",
            unitPrice: formatNumber(c.adj_unit, dec),
            totalPrice: formatNumber(c.total, 0),
          })),
        });
        const blob = new Blob([reportHtml], { type: "text/html;charset=utf-8;" });
        const url = URL.createObjectURL(blob);
        const a = document.createElement("a");
        a.href = url;
        a.download = `valuation_report_${d.municipality_code}_${new Date().toISOString().slice(0, 10)}.html`;
        document.body.appendChild(a);
        a.click();
        a.remove();
        setTimeout(() => URL.revokeObjectURL(url), 1000);
      });
      resultCard.appendChild(dlBtn);
    }

    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      const areaVal = Number(areaInp.value);
      const byVal = Number(byInp.value);
      if (!Number.isFinite(areaVal) || areaVal < 10 || areaVal > 500) {
        showToast("Area must be between 10 and 500 m²", "error");
        return;
      }
      if (!Number.isFinite(byVal) || byVal < 1960 || byVal > maxBuildYr) {
        showToast(`Year Built must be between 1960 and ${maxBuildYr}`, "error");
        return;
      }
      if (listInp) {
        const lv = Number(listInp.value);
        if (!Number.isFinite(lv) || lv < 1_000_000 || lv > 2_000_000_000) {
          showToast("Listing Price must be between ¥1,000,000 and ¥2,000,000,000", "error");
          return;
        }
        ui.listingPrice = lv;
      }
      if (pYrInp) {
        const py = Number(pYrInp.value);
        if (!Number.isFinite(py) || py < yrMin || py > yrMax) {
          showToast(`Year Purchased must be between ${yrMin} and ${yrMax}`, "error");
          return;
        }
        ui.purchaseYear = py;
      }
      if (pPriceInp) {
        const pp = Number(pPriceInp.value);
        if (!Number.isFinite(pp) || pp < 1_000_000 || pp > 2_000_000_000) {
          showToast("Purchase Price must be between ¥1,000,000 and ¥2,000,000,000", "error");
          return;
        }
        ui.purchasePrice = pp;
      }

      ui.municipalityCode = muniSel.value;
      ui.areaM2 = areaVal;
      ui.buildingYear = byVal;
      if (distSel) ui.districtName = distSel.value;
      if (propSel) ui.propertyType = propSel.value;
      if (fpSel) ui.floorPlan = fpSel.value;

      if (!ui.municipalityCode) {
        showToast("Please select a Ward / City", "error");
        return;
      }

      const muniMeta = muniOpts.find((m) => m.code === ui.municipalityCode);
      const submittedMode = ui.mode;
      const submittedSnapshot = {
        location: muniMeta?.name || ui.municipalityCode,
        districtName: ui.districtName,
        buildingYear: ui.buildingYear,
        buildingAge: Math.max(0, yrMax - ui.buildingYear),
        floorPlan: ui.floorPlan,
      };

      resultCard.innerHTML = `<div class="loading-state">Calculating valuation...</div>`;

      try {
        let data;
        if (submittedMode === "Track Depreciation") {
          data = await fetchJson(
            "/dashboard/valuation/depreciation",
            {
              municipality_code: ui.municipalityCode,
              area_m2: ui.areaM2,
              building_year: ui.buildingYear,
              purchase_year: ui.purchaseYear,
              purchase_price: ui.purchasePrice,
            },
            { channel: "view-valuation" }
          );
        } else {
          data = await fetchJson(
            "/dashboard/valuation/estimate",
            {
              municipality_code: ui.municipalityCode,
              area_m2: ui.areaM2,
              property_type: ui.propertyType,
              building_year: ui.buildingYear,
              ...(ui.floorPlan ? { floor_plan: ui.floorPlan } : {}),
              ...(ui.districtName ? { district_name: ui.districtName } : {}),
              ...(submittedMode === "Check Listing Price" ? { listing_price: ui.listingPrice } : {}),
            },
            { channel: "view-valuation" }
          );
        }
        if (!resultCard.isConnected) return;
        lastResultMode = submittedMode;
        lastResultData = data;
        lastSubmittedSnapshot = submittedSnapshot;
        renderResult();
      } catch (err) {
        if (err?.name === "AbortError") return;
        resultCard.innerHTML = `<div class="notice notice-error">Valuation failed: ${escapeHtml(
          err.message
        )}</div>`;
      }
    });

    renderResult();
  }

  return { render };
}
