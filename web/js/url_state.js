import { CURRENCY_OPTIONS } from "./format.js";

export const TAB_DEFS = [
  { id: "charts", label: "📈 Charts", filterDriven: true },
  { id: "areas", label: "🏙️ Area Comparison", filterDriven: true },
  { id: "snapshot", label: "🏘️ Area Snapshot", filterDriven: true },
  { id: "cohorts", label: "📊 Cohorts", filterDriven: true },
  { id: "micro", label: "📍 District", filterDriven: true },
  { id: "valuation", label: "💰 Valuation", filterDriven: false },
  { id: "insights", label: "🔭 Insights", filterDriven: false },
  { id: "data", label: "🔌 API & MCP", filterDriven: false },
  { id: "quality", label: "📊 Data Audit", filterDriven: false },
];

const TAB_ID_SET = new Set(TAB_DEFS.map((t) => t.id));
const MULTI_SEP = "|";

const QUALITY_CODE_TO_VALUE = {
  excl: "exclude_critical",
  all: "include_all",
  susp: "only_suspicious",
};

const QUALITY_VALUE_TO_CODE = {
  exclude_critical: "excl",
  include_all: "all",
  only_suspicious: "susp",
};

function splitMulti(raw) {
  if (!raw) return null;
  const sep = raw.includes(MULTI_SEP) ? MULTI_SEP : ",";
  const items = raw
    .split(sep)
    .map((s) => s.trim())
    .filter(Boolean);
  return items.length ? items : null;
}

function parseIntRange(raw) {
  if (!raw || !raw.includes("-")) return null;
  const [a, b] = raw.split("-", 2);
  const n1 = Number.parseInt(a, 10);
  const n2 = Number.parseInt(b, 10);
  if (!Number.isFinite(n1) || !Number.isFinite(n2)) return null;
  return [Math.min(n1, n2), Math.max(n1, n2)];
}

export function clampRange(bounds, lo, hi) {
  if (!bounds) return null;
  const cLo = Math.max(lo, Math.min(hi, bounds[0]));
  const cHi = Math.max(lo, Math.min(hi, bounds[1]));
  return [Math.min(cLo, cHi), Math.max(cLo, cHi)];
}

export function parseUrlState(search = window.location.search) {
  const sp = new URLSearchParams(search);
  let tab = sp.get("tab") || "charts";
  if (tab === "map") tab = "areas";
  if (!TAB_ID_SET.has(tab)) tab = "charts";

  const propRaw = sp.get("prop");
  let propList = null;
  if (propRaw) {
    if (!propRaw.includes(MULTI_SEP) && propRaw === "Pre-owned Condominiums, etc.") {
      propList = [propRaw];
    } else {
      propList = splitMulti(propRaw);
    }
  }

  let cur = sp.get("cur") || "JPY";
  if (!CURRENCY_OPTIONS.includes(cur)) cur = "JPY";

  const qualCode = sp.get("qual") || "excl";

  return {
    tab,
    pref: sp.get("pref") || null,
    hasMuni: sp.has("muni"),
    muni: splitMulti(sp.get("muni")),
    dist: splitMulti(sp.get("dist")),
    hasProp: sp.has("prop"),
    prop: propList,
    struct: splitMulti(sp.get("struct")),
    fp: splitMulti(sp.get("fp")),
    yr: parseIntRange(sp.get("yr")),
    byr: parseIntRange(sp.get("byr")),
    area: parseIntRange(sp.get("area")),
    price: parseIntRange(sp.get("price")),
    pm2: parseIntRange(sp.get("pm2")),
    qual: QUALITY_CODE_TO_VALUE[qualCode] || "exclude_critical",
    cur,
    tsubo: sp.get("tsubo") === "1",
    cohort: sp.get("cohort") || null,
  };
}

export function encodeShareQuery(state) {
  const sp = new URLSearchParams();
  const f = state.filters;

  sp.set("tab", state.activeTab || "charts");
  if (f.prefecture_code) sp.set("pref", f.prefecture_code);
  sp.set("muni", f.municipality_codes?.length ? f.municipality_codes.join(MULTI_SEP) : "");
  if (f.districts?.length) sp.set("dist", f.districts.join(MULTI_SEP));
  sp.set("prop", f.property_types?.length ? f.property_types.join(MULTI_SEP) : "");
  if (f.structures?.length) sp.set("struct", f.structures.join(MULTI_SEP));
  if (f.floor_plans?.length) sp.set("fp", f.floor_plans.join(MULTI_SEP));
  if (f.year_range) sp.set("yr", `${f.year_range[0]}-${f.year_range[1]}`);
  if (f.building_year_range) sp.set("byr", `${f.building_year_range[0]}-${f.building_year_range[1]}`);
  if (f.area_range) sp.set("area", `${f.area_range[0]}-${f.area_range[1]}`);
  if (f.price_range) sp.set("price", `${f.price_range[0]}-${f.price_range[1]}`);
  if (f.price_m2_range) sp.set("pm2", `${f.price_m2_range[0]}-${f.price_m2_range[1]}`);

  const qCode = QUALITY_VALUE_TO_CODE[f.quality_filter];
  if (qCode && qCode !== "excl") sp.set("qual", qCode);

  if (state.display.currency && state.display.currency !== "JPY") {
    sp.set("cur", state.display.currency);
  }
  if (state.display.useTsubo) {
    sp.set("tsubo", "1");
  }
  if (state.activeTab === "cohorts" && state.cohortType) {
    sp.set("cohort", state.cohortType);
  }

  return `?${sp.toString()}`;
}

export function syncUrl(state) {
  const qs = encodeShareQuery(state);
  const nextUrl = `${window.location.pathname}${qs}`;
  if (`${window.location.pathname}${window.location.search}` !== nextUrl) {
    window.history.replaceState(null, "", nextUrl);
  }
}
