import { abortChannel, API_BASE, fetchJson } from "./api.js";
import { createMultiSelect, createSegmentedControl, showToast } from "./components.js";
import { CURRENCY_OPTIONS } from "./format.js";

const TOOLTIPS = {
  tsubo: "Tsubo (坪) is a traditional Japanese unit of area. 1 tsubo ≈ 3.31 m² ≈ 35.58 sq ft.",
  ldk: "Japanese floor plan notation: L=Living, D=Dining, K=Kitchen (e.g. 2LDK).",
  chome: "Chome (丁目) is a block-level subdivision within a district.",
  rc: "RC = Reinforced Concrete. SRC = Steel Reinforced Concrete.",
  unitPrice: "Price normalized per m² or per tsubo.",
  buildingAge: "Filter properties by construction year.",
};

function makeField(labelText, { tooltip = null, rightEl = null } = {}) {
  const wrap = document.createElement("div");
  wrap.className = "field";
  const lbl = document.createElement("div");
  lbl.className = "field-label";
  const span = document.createElement("span");
  span.textContent = labelText;
  lbl.appendChild(span);

  if (tooltip) {
    const hint = document.createElement("span");
    hint.className = "help-hint";
    hint.textContent = "ⓘ";
    hint.title = tooltip;
    lbl.appendChild(hint);
  } else if (rightEl) {
    lbl.appendChild(rightEl);
  }

  wrap.appendChild(lbl);
  return wrap;
}

function makeRangeInputs({
  minLimit,
  maxLimit,
  step = 1,
  value,
  placeholderLo,
  placeholderHi,
  resetEmptyToBounds = false,
  onCommit,
}) {
  const pair = document.createElement("div");
  pair.className = "range-pair";

  const loInput = document.createElement("input");
  loInput.type = "number";
  loInput.className = "num-input";
  loInput.min = String(minLimit);
  loInput.max = String(maxLimit);
  loInput.step = String(step);
  loInput.placeholder = String(placeholderLo ?? minLimit);
  loInput.value = value ? String(value[0]) : "";

  const dash = document.createElement("span");
  dash.className = "range-dash";
  dash.textContent = "–";

  const hiInput = document.createElement("input");
  hiInput.type = "number";
  hiInput.className = "num-input";
  hiInput.min = String(minLimit);
  hiInput.max = String(maxLimit);
  hiInput.step = String(step);
  hiInput.placeholder = String(placeholderHi ?? maxLimit);
  hiInput.value = value ? String(value[1]) : "";

  let timer = null;
  let lastCommittedKey = JSON.stringify(value ?? null);

  function readAndClamp(strictClamp) {
    const rawLo = loInput.value.trim();
    const rawHi = hiInput.value.trim();
    if (!rawLo && !rawHi) {
      if (strictClamp && resetEmptyToBounds) {
        loInput.value = String(minLimit);
        hiInput.value = String(maxLimit);
      }
      return null;
    }
    let lo = rawLo ? Number(rawLo) : minLimit;
    let hi = rawHi ? Number(rawHi) : maxLimit;
    if (!Number.isFinite(lo) || !Number.isFinite(hi)) return undefined;

    if (!strictClamp) {
      if (lo < minLimit || hi > maxLimit || lo > hi) return undefined;
    } else {
      lo = Math.max(minLimit, Math.min(maxLimit, lo));
      hi = Math.max(minLimit, Math.min(maxLimit, hi));
      if (lo > hi) [lo, hi] = [hi, lo];
      loInput.value = lo === minLimit && !rawLo && !resetEmptyToBounds ? "" : String(lo);
      hiInput.value = hi === maxLimit && !rawHi && !resetEmptyToBounds ? "" : String(hi);
    }

    if (lo === minLimit && hi === maxLimit) {
      if (strictClamp) {
        loInput.value = resetEmptyToBounds ? String(minLimit) : "";
        hiInput.value = resetEmptyToBounds ? String(maxLimit) : "";
      }
      return null;
    }
    return [lo, hi];
  }

  function schedule(strictClamp) {
    clearTimeout(timer);
    timer = setTimeout(() => {
      const next = readAndClamp(strictClamp);
      if (next === undefined) return;
      const nextKey = JSON.stringify(next);
      if (nextKey === lastCommittedKey) return;
      lastCommittedKey = nextKey;
      onCommit(next);
    }, strictClamp ? 0 : 250);
  }

  loInput.addEventListener("input", () => schedule(false));
  hiInput.addEventListener("input", () => schedule(false));
  loInput.addEventListener("change", () => schedule(true));
  hiInput.addEventListener("change", () => schedule(true));

  pair.appendChild(loInput);
  pair.appendChild(dash);
  pair.appendChild(hiInput);
  return { el: pair, loInput, hiInput };
}

export function createSidebarController({
  rootEl,
  state,
  onFiltersChange,
  onDisplayChange,
  onReset,
}) {
  let districtSearchTimer = null;
  let districtSearchTerm = "";

  async function fetchDistrictOptions({
    hasMuni = state.hasMunicipalityData,
    prefectureCode = state.filters.prefecture_code,
    municipalityCodes = state.filters.municipality_codes,
    searchTerm = districtSearchTerm,
  } = {}) {
    if (hasMuni) {
      if (!municipalityCodes?.length) {
        abortChannel("sidebar-districts");
        return [];
      }
      const res = await fetchJson(
        "/dashboard/districts",
        { municipality_codes: municipalityCodes.join(",") },
        { channel: "sidebar-districts" }
      );
      return res.districts || [];
    }
    if (searchTerm.trim().length >= 2) {
      const res = await fetchJson(
        "/dashboard/districts",
        { prefecture_code: prefectureCode, search: searchTerm.trim() },
        { channel: "sidebar-districts", cache: false }
      );
      return res.districts || [];
    }
    const res = await fetchJson(
      "/dashboard/districts",
      { prefecture_code: prefectureCode },
      { channel: "sidebar-districts" }
    );
    return res.districts || [];
  }

  async function loadDistrictOptionsForState() {
    state.districtOptions = await fetchDistrictOptions();
  }

  function countAdvancedActive() {
    const f = state.filters;
    let count = 0;
    if (f.structures?.length) count += 1;
    if (f.floor_plans?.length) count += 1;
    if (f.area_range) count += 1;
    if (f.price_range) count += 1;
    if (f.price_m2_range) count += 1;
    if (f.building_year_range) count += 1;
    if (f.quality_filter && f.quality_filter !== "exclude_critical") count += 1;
    return count;
  }

  function render() {
    const boot = state.bootstrap;
    if (!boot) return;

    const prevMoreOpen = rootEl.querySelector(".more-filters")?.open ?? countAdvancedActive() > 0;
    rootEl.innerHTML = "";

    // API callout
    const callout = document.createElement("div");
    callout.className = "api-callout";
    const cTitle = document.createElement("div");
    cTitle.className = "api-callout-title";
    cTitle.textContent = "🔌 Public API Available";
    const cLinks = document.createElement("div");
    cLinks.className = "api-callout-links";
    const docLink = document.createElement("a");
    docLink.href = "/japan-realestate/api-docs.html";
    docLink.target = "_blank";
    docLink.rel = "noopener noreferrer";
    docLink.textContent = "📖 API Docs";
    const swaggerLink = document.createElement("a");
    swaggerLink.href = `${API_BASE}/docs`;
    swaggerLink.target = "_blank";
    swaggerLink.rel = "noopener noreferrer";
    swaggerLink.textContent = "🔗 Swagger";
    cLinks.appendChild(docLink);
    cLinks.appendChild(document.createTextNode("•"));
    cLinks.appendChild(swaggerLink);
    callout.appendChild(cTitle);
    callout.appendChild(cLinks);
    rootEl.appendChild(callout);

    // Header + Reset
    const head = document.createElement("div");
    head.className = "sidebar-head";
    const h2 = document.createElement("h2");
    h2.textContent = "📍 Filters";
    const resetBtn = document.createElement("button");
    resetBtn.type = "button";
    resetBtn.className = "btn btn-secondary btn-sm";
    resetBtn.textContent = "🔄 Reset";
    resetBtn.addEventListener("click", () => {
      districtSearchTerm = "";
      onReset();
    });
    head.appendChild(h2);
    head.appendChild(resetBtn);
    rootEl.appendChild(head);

    // Prefecture
    const prefField = makeField("Prefecture");
    const prefSelect = document.createElement("select");
    prefSelect.className = "select-input";
    for (const p of boot.prefectures || []) {
      const opt = document.createElement("option");
      opt.value = p.code;
      opt.textContent = p.name;
      if (p.code === state.filters.prefecture_code) opt.selected = true;
      prefSelect.appendChild(opt);
    }
    prefSelect.addEventListener("change", async () => {
      const prevPref = state.filters.prefecture_code;
      const nextCode = prefSelect.value;
      const prefMeta = (boot.prefectures || []).find((p) => p.code === nextCode);
      try {
        const muniRes = await fetchJson(
          "/dashboard/municipalities",
          { prefecture_code: nextCode },
          { channel: "sidebar-munis" }
        );
        const hasMuni = Boolean(muniRes.has_municipality_data);
        const muniOpts = muniRes.municipalities || [];
        const nextMunis =
          nextCode === "13" && muniOpts.some((m) => m.code === "13103") ? ["13103"] : [];
        const nextDistrictOpts = await fetchDistrictOptions({
          hasMuni,
          prefectureCode: nextCode,
          municipalityCodes: nextMunis,
          searchTerm: "",
        });

        state.filters.prefecture_code = nextCode;
        state.prefectureName = prefMeta?.name || nextCode;
        state.hasMunicipalityData = hasMuni;
        state.municipalityOptions = muniOpts;
        state.filters.no_municipality_data = !hasMuni;
        state.filters.municipality_codes = nextMunis;
        state.filters.districts = [];
        state.districtOptions = nextDistrictOpts;
        districtSearchTerm = "";

        render();
        onFiltersChange();
      } catch (err) {
        if (err?.name !== "AbortError") {
          prefSelect.value = prevPref;
          showToast(`Failed to load prefecture: ${err.message}`, "error");
        }
      }
    });
    prefField.appendChild(prefSelect);
    rootEl.appendChild(prefField);

    // Municipalities or No-Muni District Search
    if (state.hasMunicipalityData) {
      const muniField = makeField("Ward / City");
      const muniOpts = (state.municipalityOptions || []).map((m) => ({
        value: m.code,
        label: m.name,
      }));
      const muniMs = createMultiSelect({
        options: muniOpts,
        selected: state.filters.municipality_codes || [],
        placeholder: `All in ${state.prefectureName}`,
        onChange: async (codes) => {
          const prevCodes = [...(state.filters.municipality_codes || [])];
          try {
            const nextDistrictOpts = await fetchDistrictOptions({
              hasMuni: true,
              prefectureCode: state.filters.prefecture_code,
              municipalityCodes: codes,
            });
            state.filters.municipality_codes = codes;
            state.filters.districts = [];
            state.districtOptions = nextDistrictOpts;
            render();
            onFiltersChange();
          } catch (err) {
            if (err?.name !== "AbortError") {
              muniMs.setValue(prevCodes);
              showToast(`Failed to load districts: ${err.message}`, "error");
            }
          }
        },
      });
      muniField.appendChild(muniMs.el);
      rootEl.appendChild(muniField);

      if (state.filters.municipality_codes?.length && state.districtOptions.length) {
        const distField = makeField("District / Chome", { tooltip: TOOLTIPS.chome });
        const distOpts = state.districtOptions.map((d) => ({
          value: d.district_name,
          label: d.district_name,
          meta: d.tx_count?.toLocaleString(),
        }));
        const distMs = createMultiSelect({
          options: distOpts,
          selected: state.filters.districts || [],
          placeholder: "All districts",
          onChange: (picked) => {
            state.filters.districts = picked;
            onFiltersChange();
          },
        });
        distField.appendChild(distMs.el);
        rootEl.appendChild(distField);
      }
    } else {
      const note = document.createElement("p");
      note.className = "caption";
      note.textContent = "ℹ️ No ward/city breakdown — search districts below";
      rootEl.appendChild(note);

      const searchField = makeField("Search District");
      const searchInp = document.createElement("input");
      searchInp.type = "text";
      searchInp.className = "text-input";
      searchInp.placeholder = "e.g. Niseko, Kutchan, Sapporo";
      searchInp.value = districtSearchTerm;
      searchInp.addEventListener("input", () => {
        districtSearchTerm = searchInp.value;
        clearTimeout(districtSearchTimer);
        districtSearchTimer = setTimeout(async () => {
          try {
            await loadDistrictOptionsForState();
            renderDistrictMulti();
          } catch (err) {
            if (err?.name !== "AbortError") {
              showToast(`District search error: ${err.message}`, "error");
            }
          }
        }, 250);
      });
      searchField.appendChild(searchInp);
      rootEl.appendChild(searchField);

      const distHost = document.createElement("div");
      rootEl.appendChild(distHost);

      function renderDistrictMulti() {
        distHost.innerHTML = "";
        const merged = [...state.districtOptions];
        const seen = new Set(merged.map((d) => d.district_name));
        for (const picked of state.filters.districts || []) {
          if (!seen.has(picked)) {
            merged.unshift({ district_name: picked, tx_count: null });
            seen.add(picked);
          }
        }
        if (!merged.length) {
          const empty = document.createElement("p");
          empty.className = "caption";
          empty.textContent = "No matching districts found";
          distHost.appendChild(empty);
          return;
        }
        const label = districtSearchTerm.trim().length >= 2
          ? "Matching Districts"
          : "District / Area (top 500)";
        const f = makeField(label);
        const ms = createMultiSelect({
          options: merged.map((d) => ({
            value: d.district_name,
            label: d.district_name,
            meta: d.tx_count != null ? d.tx_count.toLocaleString() : null,
          })),
          selected: state.filters.districts || [],
          placeholder: "All districts",
          onChange: (picked) => {
            state.filters.districts = picked;
            onFiltersChange();
          },
        });
        f.appendChild(ms.el);
        distHost.appendChild(f);
      }
      renderDistrictMulti();
    }

    // Property Type
    const propField = makeField("Property Type");
    const propMs = createMultiSelect({
      options: boot.property_types || [],
      selected: state.filters.property_types || [],
      placeholder: "All property types",
      onChange: (picked) => {
        state.filters.property_types = picked;
        onFiltersChange();
      },
    });
    propField.appendChild(propMs.el);
    rootEl.appendChild(propField);

    // Transaction Year range
    const yrMin = boot.year_range?.min_year || 2005;
    const yrMax = boot.year_range?.max_year || 2026;
    if (yrMin < yrMax) {
      const yrField = makeField("Transaction Year");
      const yrPair = makeRangeInputs({
        minLimit: yrMin,
        maxLimit: yrMax,
        step: 1,
        value: state.filters.year_range || [yrMin, yrMax],
        placeholderLo: yrMin,
        placeholderHi: yrMax,
        resetEmptyToBounds: true,
        onCommit: (next) => {
          state.filters.year_range = next || [yrMin, yrMax];
          onFiltersChange();
        },
      });
      yrPair.loInput.value = String((state.filters.year_range || [yrMin, yrMax])[0]);
      yrPair.hiInput.value = String((state.filters.year_range || [yrMin, yrMax])[1]);
      yrField.appendChild(yrPair.el);
      rootEl.appendChild(yrField);
    }

    // Display Options
    const dispHead = document.createElement("h3");
    dispHead.className = "sidebar-section-title";
    dispHead.textContent = "🔄 Display Options";
    rootEl.appendChild(dispHead);

    const unitField = makeField("Price Unit", { tooltip: TOOLTIPS.tsubo });
    unitField.appendChild(
      createSegmentedControl({
        fullWidth: true,
        options: [
          { value: "m2", label: "per m²" },
          { value: "tsubo", label: "per tsubo" },
        ],
        value: state.display.useTsubo ? "tsubo" : "m2",
        onChange: (val) => {
          state.display.useTsubo = val === "tsubo";
          onDisplayChange();
        },
      })
    );
    rootEl.appendChild(unitField);

    const curField = makeField("Currency");
    curField.appendChild(
      createSegmentedControl({
        fullWidth: true,
        options: CURRENCY_OPTIONS,
        value: state.display.currency,
        onChange: (val) => {
          state.display.currency = val;
          render();
          onDisplayChange();
        },
      })
    );
    if (state.display.currency !== "JPY") {
      const rate = boot.fx_rates?.current?.[state.display.currency];
      if (rate) {
        const rateNote = document.createElement("p");
        rateNote.className = "caption tabular";
        rateNote.textContent = `Latest rate: ¥1 = ${state.display.currency} ${Number(rate).toFixed(5)}`;
        curField.appendChild(rateNote);
      }
    }
    rootEl.appendChild(curField);

    // More Filters Collapsible
    const details = document.createElement("details");
    details.className = "more-filters";
    details.open = prevMoreOpen;
    const summary = document.createElement("summary");
    const updateAdvSummary = () => {
      const n = countAdvancedActive();
      summary.textContent = n ? `⚙️ More Filters (${n} active)` : "⚙️ More Filters";
    };
    updateAdvSummary();
    details.appendChild(summary);

    const body = document.createElement("div");
    body.className = "more-filters-body";

    const structField = makeField("Structure (RC, Wood, etc.)", { tooltip: TOOLTIPS.rc });
    structField.appendChild(
      createMultiSelect({
        options: boot.structures || [],
        selected: state.filters.structures || [],
        placeholder: "All structures",
        onChange: (picked) => {
          state.filters.structures = picked;
          updateAdvSummary();
          onFiltersChange();
        },
      }).el
    );
    body.appendChild(structField);

    const fpField = makeField("Layout (1LDK, 2DK, etc.)", { tooltip: TOOLTIPS.ldk });
    fpField.appendChild(
      createMultiSelect({
        options: boot.floor_plans || [],
        selected: state.filters.floor_plans || [],
        placeholder: "All layouts",
        onChange: (picked) => {
          state.filters.floor_plans = picked;
          updateAdvSummary();
          onFiltersChange();
        },
      }).el
    );
    body.appendChild(fpField);

    const areaField = makeField("Area (m²)");
    areaField.appendChild(
      makeRangeInputs({
        minLimit: 0,
        maxLimit: 500,
        step: 10,
        value: state.filters.area_range,
        placeholderLo: 0,
        placeholderHi: 500,
        onCommit: (next) => {
          state.filters.area_range = next;
          updateAdvSummary();
          onFiltersChange();
        },
      }).el
    );
    body.appendChild(areaField);

    const priceField = makeField("Total Price (¥ millions)");
    priceField.appendChild(
      makeRangeInputs({
        minLimit: 0,
        maxLimit: 500,
        step: 5,
        value: state.filters.price_range,
        placeholderLo: 0,
        placeholderHi: 500,
        onCommit: (next) => {
          state.filters.price_range = next;
          updateAdvSummary();
          onFiltersChange();
        },
      }).el
    );
    body.appendChild(priceField);

    const pm2Field = makeField("Price per m² (¥ 万)", { tooltip: TOOLTIPS.unitPrice });
    pm2Field.appendChild(
      makeRangeInputs({
        minLimit: 0,
        maxLimit: 500,
        step: 10,
        value: state.filters.price_m2_range,
        placeholderLo: 0,
        placeholderHi: 500,
        onCommit: (next) => {
          state.filters.price_m2_range = next;
          updateAdvSummary();
          onFiltersChange();
        },
      }).el
    );
    body.appendChild(pm2Field);

    const bYrMin = boot.building_year_range?.min_year;
    const bYrMax = boot.building_year_range?.max_year;
    if (bYrMin && bYrMax && bYrMin < bYrMax) {
      const byrField = makeField("Year Built", { tooltip: TOOLTIPS.buildingAge });
      byrField.appendChild(
        makeRangeInputs({
          minLimit: bYrMin,
          maxLimit: bYrMax,
          step: 1,
          value: state.filters.building_year_range,
          placeholderLo: bYrMin,
          placeholderHi: bYrMax,
          onCommit: (next) => {
            state.filters.building_year_range = next;
            updateAdvSummary();
            onFiltersChange();
          },
        }).el
      );
      body.appendChild(byrField);
    }

    const qField = makeField("Data Quality Mode");
    const qSelect = document.createElement("select");
    qSelect.className = "select-input";
    for (const [val, lbl] of [
      ["exclude_critical", "Exclude Suspicious"],
      ["include_all", "Include All"],
      ["only_suspicious", "View Suspicious Only"],
    ]) {
      const opt = document.createElement("option");
      opt.value = val;
      opt.textContent = lbl;
      if (state.filters.quality_filter === val) opt.selected = true;
      qSelect.appendChild(opt);
    }
    qSelect.addEventListener("change", () => {
      state.filters.quality_filter = qSelect.value;
      updateAdvSummary();
      onFiltersChange();
    });
    qField.appendChild(qSelect);
    body.appendChild(qField);

    details.appendChild(body);
    rootEl.appendChild(details);
  }

  return {
    render,
    refreshDistricts: loadDistrictOptionsForState,
    fetchDistrictOptions,
  };
}
