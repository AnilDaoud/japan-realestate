import { buildFilterParams, fetchJson } from "./api.js";
import { disposeViewCharts, showToast } from "./components.js";
import { escapeHtml, formatNumber, formatPct, formatPrice, getUnitLabel } from "./format.js";
import { createSidebarController } from "./sidebar.js";
import { clampRange, encodeShareQuery, parseUrlState, syncUrl, TAB_DEFS } from "./url_state.js";

// View modules are imported lazily, per tab, on first activation (see
// VIEW_LOADERS below): each create*View() pulls in a large chunk of chart and
// table code, and only one tab is visible at a time.

const state = {
  bootstrap: null,
  activeTab: "charts",
  filters: {
    prefecture_code: "13",
    municipality_codes: ["13103"],
    no_municipality_data: false,
    districts: [],
    property_types: ["Pre-owned Condominiums, etc."],
    structures: [],
    floor_plans: [],
    year_range: [2005, 2026],
    building_year_range: null,
    price_range: null,
    price_m2_range: null,
    area_range: null,
    quality_filter: "exclude_critical",
  },
  display: {
    currency: "JPY",
    useTsubo: false,
  },
  prefectureName: "Tokyo",
  hasMunicipalityData: true,
  municipalityOptions: [],
  districtOptions: [],
  cohortType: "Building Age",
  summaryData: null,
};

// tab id -> dynamic import of its module plus the name of its factory. The
// render options a view needs are supplied at render time by renderActiveView.
const VIEW_LOADERS = {
  charts: ['./views/charts.js', 'createChartsView'],
  areas: ['./views/areas.js', 'createAreasView'],
  snapshot: ['./views/snapshot.js', 'createSnapshotView'],
  cohorts: ['./views/cohorts.js', 'createCohortsView'],
  micro: ['./views/district.js', 'createDistrictView'],
  valuation: ['./views/valuation.js', 'createValuationView'],
  insights: ['./views/insights.js', 'createInsightsView'],
  data: ['./views/api_mcp.js', 'createApiMcpView'],
  quality: ['./views/audit.js', 'createAuditView'],
};

const _viewInstances = new Map();
// Incremented at the start of every renderActiveView: any render still awaiting
// a dynamic import or a view render after a tab switch sees a token mismatch and
// aborts instead of painting its now-stale tab.
let _renderGeneration = 0;
let sidebarCtrl = null;

async function getView(tabId) {
  const cached = _viewInstances.get(tabId);
  if (cached) return cached;
  const loader = VIEW_LOADERS[tabId] || VIEW_LOADERS.charts;
  const mod = await import(loader[0]);
  const created = mod[loader[1]]();
  _viewInstances.set(tabId, created);
  return created;
}

function isFilterDrivenTab(tabId) {
  return TAB_DEFS.some((t) => t.id === tabId && t.filterDriven);
}

function renderTabs() {
  const nav = document.getElementById("tab-nav");
  if (!nav) return;
  nav.innerHTML = "";
  for (const tab of TAB_DEFS) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = `tab-btn${tab.id === state.activeTab ? " active" : ""}`;
    btn.textContent = tab.label;
    btn.addEventListener("click", () => {
      if (state.activeTab === tab.id) return;
      state.activeTab = tab.id;
      renderTabs();
      syncUrl(state);
      refreshKpiAndView({ skipSummaryIfCached: true });
    });
    nav.appendChild(btn);
  }
}

function renderKpiStrip() {
  const kpiSec = document.getElementById("kpi-section");
  const kpiGrid = document.getElementById("kpi-strip");
  const badgesEl = document.getElementById("filter-badges");
  if (!kpiSec || !kpiGrid || !badgesEl) return;

  if (!isFilterDrivenTab(state.activeTab)) {
    kpiSec.hidden = true;
    return;
  }
  kpiSec.hidden = false;

  const { currency, useTsubo } = state.display;
  const fxRates = state.bootstrap?.fx_rates;
  const yrRange = state.filters.year_range || [2005, 2026];
  const unitLabel = getUnitLabel(currency, useTsubo);
  const s = state.summaryData;

  if (!s) {
    kpiGrid.innerHTML = `
      <div class="kpi-card"><div class="kpi-label">Matching Transactions</div><div class="kpi-value-row"><span class="kpi-value">—</span></div></div>
      <div class="kpi-card"><div class="kpi-label">Trailing 4Q</div><div class="kpi-value-row"><span class="kpi-value">—</span></div></div>
      <div class="kpi-card"><div class="kpi-label">Period Median (${escapeHtml(yrRange[0])}–${escapeHtml(yrRange[1])})</div><div class="kpi-value-row"><span class="kpi-value">—</span></div></div>
      <div class="kpi-card"><div class="kpi-label">Prefecture</div><div class="kpi-value-row"><span class="kpi-value">${escapeHtml(state.prefectureName)}</span></div></div>
    `;
  } else {
    const ttmPrice = s.ttm_median_price_m2 ?? s.period_median_price_m2;
    const ttmWindow = s.ttm_window || `${yrRange[1]}`;
    const latestYear = s.latest_year ?? yrRange[1];
    const latestQuarter = s.latest_quarter ?? 4;
    const yoy = s.yoy_pct;

    let deltaHtml = "";
    if (yoy !== null && yoy !== undefined && Number.isFinite(Number(yoy))) {
      const cls = yoy > 0 ? "up" : yoy < 0 ? "down" : "flat";
      deltaHtml = `<span class="delta-pill ${cls}">${escapeHtml(formatPct(yoy, 1))} YoY</span>`;
    }

    const ttmFormatted = formatPrice(ttmPrice, {
      currency,
      useTsubo,
      fxRates,
      isUnitPrice: true,
      year: latestYear,
      quarter: latestQuarter,
    });
    const periodFormatted = formatPrice(s.period_median_price_m2, {
      currency,
      useTsubo,
      fxRates,
      isUnitPrice: true,
    });

    kpiGrid.innerHTML = `
      <div class="kpi-card">
        <div class="kpi-label">Matching Transactions</div>
        <div class="kpi-value-row"><span class="kpi-value">${escapeHtml(formatNumber(s.matching_transactions))}</span></div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">
          <span>Trailing 4Q (${escapeHtml(ttmWindow)})</span>
          <span class="help-hint" title="Median (${escapeHtml(unitLabel)}) over trailing 4 quarters vs prior 4 quarters">ⓘ</span>
        </div>
        <div class="kpi-value-row">
          <span class="kpi-value">${escapeHtml(ttmFormatted)}</span>
          ${deltaHtml}
        </div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">
          <span>Period Median (${escapeHtml(yrRange[0])}–${escapeHtml(yrRange[1])})</span>
          <span class="help-hint" title="Median (${escapeHtml(unitLabel)}) over the full selected year range">ⓘ</span>
        </div>
        <div class="kpi-value-row"><span class="kpi-value">${escapeHtml(periodFormatted)}</span></div>
      </div>
      <div class="kpi-card">
        <div class="kpi-label">Prefecture</div>
        <div class="kpi-value-row"><span class="kpi-value">${escapeHtml(state.prefectureName)}</span></div>
      </div>
    `;
  }

  renderFilterBadges(badgesEl);
}

function renderFilterBadges(badgesEl) {
  badgesEl.innerHTML = "";
  const f = state.filters;
  const muniNameMap = new Map((state.municipalityOptions || []).map((m) => [m.code, m.name]));

  const chips = [{ label: `Prefecture: ${state.prefectureName}`, clear: null }];

  if (f.municipality_codes?.length) {
    const names = f.municipality_codes.map((c) => muniNameMap.get(c) || c);
    const preview = names.slice(0, 3).join(", ") + (names.length > 3 ? "…" : "");
    chips.push({
      label: `Areas: ${preview}`,
      clear: async () => {
        f.municipality_codes = [];
        f.districts = [];
        await sidebarCtrl?.refreshDistricts();
      },
    });
  }
  if (f.districts?.length) {
    chips.push({
      label: `Districts: ${f.districts.length}`,
      clear: () => { f.districts = []; },
    });
  }
  if (f.property_types?.length) {
    chips.push({
      label: `Types: ${f.property_types.join(", ")}`,
      clear: () => { f.property_types = []; },
    });
  }
  if (f.structures?.length) {
    chips.push({
      label: `Structure: ${f.structures.join(", ")}`,
      clear: () => { f.structures = []; },
    });
  }
  if (f.floor_plans?.length) {
    chips.push({
      label: `Layout: ${f.floor_plans.join(", ")}`,
      clear: () => { f.floor_plans = []; },
    });
  }
  if (f.area_range) {
    chips.push({
      label: `Area: ${f.area_range[0]}–${f.area_range[1]}m²`,
      clear: () => { f.area_range = null; },
    });
  }
  if (f.price_range) {
    chips.push({
      label: `Price: ¥${f.price_range[0]}–${f.price_range[1]}M`,
      clear: () => { f.price_range = null; },
    });
  }
  if (f.price_m2_range) {
    chips.push({
      label: `Unit: ¥${f.price_m2_range[0]}–${f.price_m2_range[1]}万/m²`,
      clear: () => { f.price_m2_range = null; },
    });
  }
  if (f.building_year_range) {
    chips.push({
      label: `Built: ${f.building_year_range[0]}–${f.building_year_range[1]}`,
      clear: () => { f.building_year_range = null; },
    });
  }
  if (f.quality_filter && f.quality_filter !== "exclude_critical") {
    chips.push({
      label: `Quality: ${f.quality_filter}`,
      clear: () => { f.quality_filter = "exclude_critical"; },
    });
  }

  for (const ch of chips) {
    const span = document.createElement("span");
    span.className = "filter-badge";
    const txt = document.createElement("span");
    txt.textContent = ch.label;
    span.appendChild(txt);
    if (ch.clear) {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.textContent = "×";
      btn.title = "Remove filter";
      btn.addEventListener("click", async () => {
        await ch.clear();
        sidebarCtrl?.render();
        onFiltersChange();
      });
      span.appendChild(btn);
    }
    badgesEl.appendChild(span);
  }
}

async function handleSelectAreaFromMap(sel) {
  const boot = state.bootstrap;
  if (!boot) return false;
  try {
    if (sel.type === "prefecture") {
      const code = sel.code;
      const prefMeta = (boot.prefectures || []).find((p) => p.code === code);
      const muniRes = await fetchJson(
        "/dashboard/municipalities",
        { prefecture_code: code },
        { channel: "sidebar-munis" }
      );
      const hasMuni = Boolean(muniRes.has_municipality_data);
      const muniOpts = muniRes.municipalities || [];
      const nextMunis =
        code === "13" && muniOpts.some((m) => m.code === "13103") ? ["13103"] : [];
      const nextDistrictOpts = sidebarCtrl
        ? await sidebarCtrl.fetchDistrictOptions({
            hasMuni,
            prefectureCode: code,
            municipalityCodes: nextMunis,
            searchTerm: "",
          })
        : [];

      state.filters.prefecture_code = code;
      state.prefectureName = prefMeta?.name || sel.name || code;
      state.hasMunicipalityData = hasMuni;
      state.municipalityOptions = muniOpts;
      state.filters.no_municipality_data = !hasMuni;
      state.filters.municipality_codes = nextMunis;
      state.filters.districts = [];
      state.districtOptions = nextDistrictOpts;

      sidebarCtrl?.render();
      onFiltersChange();
      return true;
    }
    if (sel.type === "municipality") {
      const targetPref = sel.prefectureCode || "13";
      let nextPrefName = state.prefectureName;
      let nextHasMuni = state.hasMunicipalityData;
      let nextMuniOpts = state.municipalityOptions;

      if (state.filters.prefecture_code !== targetPref) {
        const prefMeta = (boot.prefectures || []).find((p) => p.code === targetPref);
        const muniRes = await fetchJson(
          "/dashboard/municipalities",
          { prefecture_code: targetPref },
          { channel: "sidebar-munis" }
        );
        nextPrefName = prefMeta?.name || "Tokyo";
        nextHasMuni = Boolean(muniRes.has_municipality_data);
        nextMuniOpts = muniRes.municipalities || [];
      }

      const nextMunis = [sel.code];
      const nextDistrictOpts = sidebarCtrl
        ? await sidebarCtrl.fetchDistrictOptions({
            hasMuni: nextHasMuni,
            prefectureCode: targetPref,
            municipalityCodes: nextMunis,
            searchTerm: "",
          })
        : [];

      state.filters.prefecture_code = targetPref;
      state.prefectureName = nextPrefName;
      state.hasMunicipalityData = nextHasMuni;
      state.municipalityOptions = nextMuniOpts;
      state.filters.no_municipality_data = !nextHasMuni;
      state.filters.municipality_codes = nextMunis;
      state.filters.districts = [];
      state.districtOptions = nextDistrictOpts;

      sidebarCtrl?.render();
      onFiltersChange();
      return true;
    }
    return false;
  } catch (err) {
    if (err?.name !== "AbortError") {
      showToast(`Failed to filter area: ${err.message}`, "error");
    }
    return false;
  }
}

async function renderActiveView({ forceFetch = false, summaryPromise = null } = {}) {
  const viewRoot = document.getElementById("view-root");
  if (!viewRoot) return;
  // Unknown tab ids fall back to the charts view, matching the tab default.
  const tabId = VIEW_LOADERS[state.activeTab] ? state.activeTab : "charts";
  if (tabId !== state.activeTab) state.activeTab = tabId;

  const token = ++_renderGeneration;
  const isStale = () => token !== _renderGeneration;

  let view;
  try {
    view = await getView(tabId);
  } catch (err) {
    // A failed dynamic import must not wedge the tab: drop any partially cached
    // instance so switching back re-attempts the import.
    if (!isStale()) {
      _viewInstances.delete(tabId);
      showToast(`Failed to load the "${tabId}" view: ${err?.message || err}`, "error");
    }
    return;
  }
  if (isStale()) return;

  try {
    if (tabId === "areas") {
      await view.render({
        rootEl: viewRoot,
        state,
        onSelectArea: handleSelectAreaFromMap,
        forceFetch,
      });
    } else if (tabId === "cohorts") {
      await view.render({
        rootEl: viewRoot,
        state,
        onCohortTypeChange: (val) => {
          state.cohortType = val;
          syncUrl(state);
        },
        forceFetch,
      });
    } else if (tabId === "valuation") {
      await view.render({ rootEl: viewRoot, state });
    } else if (tabId === "charts") {
      await view.render({ rootEl: viewRoot, state, summaryPromise, forceFetch });
    } else {
      await view.render({ rootEl: viewRoot, state, forceFetch });
    }
    // Abort silently if the tab changed while this view was painting.
    if (isStale()) return;
  } catch (err) {
    if (isStale() || err?.name === "AbortError") return;
    _viewInstances.delete(tabId);
    showToast(`Failed to render the "${tabId}" view: ${err?.message || err}`, "error");
  }
}

let _lastSummaryKey = null;

async function refreshKpiAndView({ skipSummaryIfCached = false } = {}) {
  const summaryParams = buildFilterParams(state.filters);
  const summaryKey = JSON.stringify(summaryParams);
  const needSummary =
    isFilterDrivenTab(state.activeTab) && (!skipSummaryIfCached || _lastSummaryKey !== summaryKey);

  if (needSummary) {
    state.summaryData = null;
    _lastSummaryKey = null;
    renderKpiStrip();
    const summaryPromise = fetchJson("/dashboard/summary", summaryParams, {
      channel: "kpi-summary",
    })
      .then((res) => {
        state.summaryData = res;
        _lastSummaryKey = summaryKey;
        renderKpiStrip();
      })
      .catch((err) => {
        if (err?.name !== "AbortError") {
          showToast(`Summary load error: ${err.message}`, "error");
        }
      });

    await Promise.all([summaryPromise, renderActiveView({ forceFetch: true, summaryPromise })]);
  } else {
    renderKpiStrip();
    await renderActiveView({ forceFetch: !skipSummaryIfCached });
  }
}

function onFiltersChange() {
  syncUrl(state);
  refreshKpiAndView({ skipSummaryIfCached: false });
}

function onDisplayChange() {
  syncUrl(state);
  renderKpiStrip();
  renderActiveView({ forceFetch: false });
}

async function resetToDefaults() {
  const boot = state.bootstrap;
  const yrMin = boot.year_range?.min_year || 2005;
  const yrMax = boot.year_range?.max_year || 2026;
  const defs = boot.default_filters || {};

  try {
    const targetPref = defs.prefecture_code || "13";
    const prefMeta = (boot.prefectures || []).find((p) => p.code === targetPref);
    const muniRes = await fetchJson(
      "/dashboard/municipalities",
      { prefecture_code: targetPref },
      { channel: "sidebar-munis" }
    );

    const hasMuni = Boolean(muniRes.has_municipality_data);
    const defaultMunis = [...(defs.municipality_codes || ["13103"])];
    const nextDistrictOpts = sidebarCtrl
      ? await sidebarCtrl.fetchDistrictOptions({
          hasMuni,
          prefectureCode: targetPref,
          municipalityCodes: defaultMunis,
          searchTerm: "",
        })
      : [];

    state.filters = {
      prefecture_code: targetPref,
      municipality_codes: defaultMunis,
      no_municipality_data: !hasMuni,
      districts: [],
      property_types: [...(defs.property_types || [])],
      structures: [],
      floor_plans: [],
      year_range: [yrMin, yrMax],
      building_year_range: null,
      price_range: null,
      price_m2_range: null,
      area_range: null,
      quality_filter: "exclude_critical",
    };
    state.display = { currency: "JPY", useTsubo: false };
    state.prefectureName = prefMeta?.name || "Tokyo";
    state.hasMunicipalityData = hasMuni;
    state.municipalityOptions = muniRes.municipalities || [];
    state.districtOptions = nextDistrictOpts;

    sidebarCtrl?.render();
    syncUrl(state);
    refreshKpiAndView({ skipSummaryIfCached: false });
  } catch (err) {
    if (err?.name !== "AbortError") {
      showToast(`Failed to reset filters: ${err.message}`, "error");
    }
  }
}

function wireChromeEvents() {
  const sidebarEl = document.getElementById("sidebar");
  const backdrop = document.getElementById("sidebar-backdrop");
  const mobileBtn = document.getElementById("mobile-sidebar-toggle");

  function closeDrawer() {
    sidebarEl?.classList.remove("open");
    if (backdrop) backdrop.hidden = true;
    mobileBtn?.setAttribute("aria-expanded", "false");
  }

  mobileBtn?.addEventListener("click", () => {
    const opening = !sidebarEl?.classList.contains("open");
    sidebarEl?.classList.toggle("open", opening);
    if (backdrop) backdrop.hidden = !opening;
    mobileBtn.setAttribute("aria-expanded", opening ? "true" : "false");
  });
  backdrop?.addEventListener("click", closeDrawer);

  // Share View Modal
  const shareBtn = document.getElementById("share-btn");
  const shareModal = document.getElementById("share-modal");
  const shareInput = document.getElementById("share-url-input");
  const shareClose = document.getElementById("share-close-btn");
  const shareCopy = document.getElementById("share-copy-btn");

  shareBtn?.addEventListener("click", () => {
    if (!shareModal || !shareInput) return;
    shareInput.value = `${window.location.origin}${window.location.pathname}${encodeShareQuery(state)}`;
    shareModal.hidden = false;
    shareInput.select();
  });

  shareClose?.addEventListener("click", () => {
    if (shareModal) shareModal.hidden = true;
  });

  shareModal?.addEventListener("click", (e) => {
    if (e.target === shareModal) shareModal.hidden = true;
  });

  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && shareModal && !shareModal.hidden) {
      shareModal.hidden = true;
    }
  });

  shareCopy?.addEventListener("click", async () => {
    if (!shareInput) return;
    try {
      await navigator.clipboard.writeText(shareInput.value);
      showToast("Share URL copied to clipboard", "success");
    } catch {
      shareInput.select();
      document.execCommand("copy");
      showToast("Share URL copied", "success");
    }
  });
}

async function init() {
  wireChromeEvents();

  const viewRoot = document.getElementById("view-root");
  try {
    const boot = await fetchJson("/dashboard/bootstrap");
    state.bootstrap = boot;

    const total = Number(boot.total_records || 0);
    const totalDisp = total >= 1e6 ? `${(total / 1e6).toFixed(1)}M` : `${Math.round(total / 1e3)}K`;
    const latestDisp =
      boot.latest_year && boot.latest_quarter
        ? ` · Latest: ${boot.latest_year} Q${boot.latest_quarter}`
        : "";
    const subEl = document.getElementById("app-subtitle");
    if (subEl) {
      subEl.textContent = `Data source: MLIT Real Estate Information Library · ${totalDisp}+ transactions${latestDisp}`;
    }

    const url = parseUrlState();
    state.activeTab = url.tab;
    state.cohortType = url.cohort || "Building Age";
    state.display.currency = url.cur;
    state.display.useTsubo = url.tsubo;

    const yrMin = boot.year_range?.min_year || 2005;
    const yrMax = boot.year_range?.max_year || 2026;
    const validPrefs = new Set((boot.prefectures || []).map((p) => p.code));

    state.filters.prefecture_code =
      url.pref && validPrefs.has(url.pref)
        ? url.pref
        : boot.default_filters?.prefecture_code || "13";

    const prefMeta = (boot.prefectures || []).find(
      (p) => p.code === state.filters.prefecture_code
    );
    state.prefectureName = prefMeta?.name || state.filters.prefecture_code;

    const muniRes = await fetchJson("/dashboard/municipalities", {
      prefecture_code: state.filters.prefecture_code,
    });
    state.hasMunicipalityData = Boolean(muniRes.has_municipality_data);
    state.municipalityOptions = muniRes.municipalities || [];
    state.filters.no_municipality_data = !state.hasMunicipalityData;

    const validMunis = new Set(state.municipalityOptions.map((m) => m.code));
    if (state.hasMunicipalityData) {
      if (url.hasMuni) {
        state.filters.municipality_codes = (url.muni || []).filter((c) => validMunis.has(c));
      } else if (state.filters.prefecture_code === "13" && validMunis.has("13103")) {
        state.filters.municipality_codes = ["13103"];
      } else {
        state.filters.municipality_codes = [];
      }
    } else {
      state.filters.municipality_codes = [];
    }

    const validProps = new Set(boot.property_types || []);
    if (url.hasProp) {
      state.filters.property_types = (url.prop || []).filter((p) => validProps.has(p));
    } else {
      state.filters.property_types = (boot.default_filters?.property_types || []).filter((p) =>
        validProps.has(p)
      );
    }

    const validStructs = new Set(boot.structures || []);
    const validPlans = new Set(boot.floor_plans || []);
    state.filters.structures = (url.struct || []).filter((s) => validStructs.has(s));
    state.filters.floor_plans = (url.fp || []).filter((p) => validPlans.has(p));
    state.filters.year_range = url.yr ? clampRange(url.yr, yrMin, yrMax) : [yrMin, yrMax];
    state.filters.area_range = url.area ? clampRange(url.area, 0, 500) : null;
    state.filters.price_range = url.price ? clampRange(url.price, 0, 500) : null;
    state.filters.price_m2_range = url.pm2 ? clampRange(url.pm2, 0, 500) : null;

    const bMin = boot.building_year_range?.min_year;
    const bMax = boot.building_year_range?.max_year;
    state.filters.building_year_range =
      url.byr && bMin && bMax ? clampRange(url.byr, bMin, bMax) : null;

    state.filters.quality_filter = url.qual || "exclude_critical";
    state.filters.districts = url.dist || [];

    sidebarCtrl = createSidebarController({
      rootEl: document.getElementById("sidebar-root"),
      state,
      onFiltersChange,
      onDisplayChange,
      onReset: resetToDefaults,
    });

    await sidebarCtrl.refreshDistricts();
    if (state.filters.districts.length) {
      const validDists = new Set(state.districtOptions.map((d) => d.district_name));
      if (state.hasMunicipalityData) {
        state.filters.districts = state.filters.districts.filter((d) => validDists.has(d));
      } else {
        for (const d of state.filters.districts) {
          if (!validDists.has(d)) {
            state.districtOptions.unshift({ district_name: d, tx_count: null });
          }
        }
      }
    }

    renderTabs();
    sidebarCtrl.render();
    await refreshKpiAndView({ skipSummaryIfCached: false });
  } catch (err) {
    if (viewRoot) {
      viewRoot.innerHTML = `<div class="notice notice-error">Failed to initialize dashboard: ${escapeHtml(
        err.message
      )}</div>`;
    }
  }
}

init();
