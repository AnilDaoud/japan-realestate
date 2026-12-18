const RESPONSE_CACHE_MAX = 120;
// Entries expire after 10 minutes so data cannot go stale behind an ingest
// without a reload; the byte/entry caps bound memory separately.
const RESPONSE_CACHE_TTL_MS = 10 * 60 * 1000;
const _responseCache = new Map();
const _geoCache = new Map();
const _channels = new Map();

export function detectApiBase() {
  const p = window.location.pathname;
  if (p.startsWith("/japan-realestate/api/v2")) {
    return "/japan-realestate/api";
  }
  if (p.startsWith("/japan-realestate/")) {
    return "/japan-realestate/api";
  }
  return "";
}

export const API_BASE = detectApiBase();

function buildQueryString(params = {}) {
  const sp = new URLSearchParams();
  const keys = Object.keys(params).sort();
  for (const key of keys) {
    const val = params[key];
    if (val === undefined || val === null || val === "") continue;
    sp.set(key, String(val));
  }
  const str = sp.toString();
  return str ? `?${str}` : "";
}

export function abortChannel(channel) {
  const prev = _channels.get(channel);
  if (prev) {
    prev.abort();
    _channels.delete(channel);
  }
}

export async function fetchJson(
  path,
  params = {},
  { channel = null, cache = true } = {}
) {
  const url = `${API_BASE}${path}${buildQueryString(params)}`;

  if (channel) {
    abortChannel(channel);
  }

  if (cache && _responseCache.has(url)) {
    const cached = _responseCache.get(url);
    if (Date.now() - cached.storedAt < RESPONSE_CACHE_TTL_MS) {
      _responseCache.delete(url);
      _responseCache.set(url, cached);
      return cached.data;
    }
    _responseCache.delete(url);
  }

  let signal;
  let controller = null;
  if (channel) {
    controller = new AbortController();
    _channels.set(channel, controller);
    signal = controller.signal;
  }

  try {
    const resp = await fetch(url, { signal, headers: { Accept: "application/json" } });
    if (!resp.ok) {
      let detail = `HTTP ${resp.status}`;
      try {
        const errBody = await resp.json();
        if (errBody?.detail) detail = String(errBody.detail);
      } catch {
        // ignore non-JSON error body
      }
      throw new Error(detail);
    }
    const data = await resp.json();
    if (cache) {
      if (_responseCache.size >= RESPONSE_CACHE_MAX) {
        const oldestKey = _responseCache.keys().next().value;
        _responseCache.delete(oldestKey);
      }
      _responseCache.set(url, { storedAt: Date.now(), data });
    }
    return data;
  } finally {
    if (channel && controller && _channels.get(channel) === controller) {
      _channels.delete(channel);
    }
  }
}

export function buildFilterParams(filters, { exclude = [] } = {}) {
  const skip = new Set(exclude);
  const params = {};

  if (!skip.has("prefecture_code") && filters.prefecture_code) {
    params.prefecture_code = filters.prefecture_code;
  }
  if (!skip.has("municipality_codes")) {
    if (filters.municipality_codes?.length) {
      params.municipality_codes = filters.municipality_codes.join(",");
    } else if (filters.no_municipality_data) {
      params.no_municipality_data = "true";
    }
  }
  if (!skip.has("districts") && filters.districts?.length) {
    params.districts = filters.districts.join(",");
  }
  if (!skip.has("property_types") && filters.property_types?.length) {
    params.property_types = filters.property_types.join(",");
  }
  if (!skip.has("structures") && filters.structures?.length) {
    params.structures = filters.structures.join(",");
  }
  if (!skip.has("floor_plans") && filters.floor_plans?.length) {
    params.floor_plans = filters.floor_plans.join(",");
  }
  if (!skip.has("year_range") && filters.year_range) {
    params.year_min = filters.year_range[0];
    params.year_max = filters.year_range[1];
  }
  if (!skip.has("building_year_range") && filters.building_year_range) {
    params.building_year_min = filters.building_year_range[0];
    params.building_year_max = filters.building_year_range[1];
  }
  if (!skip.has("area_range") && filters.area_range) {
    params.area_min = filters.area_range[0];
    params.area_max = filters.area_range[1];
  }
  if (!skip.has("price_range") && filters.price_range) {
    params.price_min = filters.price_range[0] * 1_000_000;
    params.price_max = filters.price_range[1] * 1_000_000;
  }
  if (!skip.has("price_m2_range") && filters.price_m2_range) {
    params.unit_price_min = filters.price_m2_range[0] * 10_000;
    params.unit_price_max = filters.price_m2_range[1] * 10_000;
  }
  if (!skip.has("quality_filter") && filters.quality_filter) {
    params.quality_filter = filters.quality_filter;
  }
  return params;
}

export async function loadGeoJson(filename) {
  if (_geoCache.has(filename)) {
    return _geoCache.get(filename);
  }
  const resp = await fetch(`./assets/${filename}`);
  if (!resp.ok) {
    throw new Error(`Failed to load map geometry (${filename}): HTTP ${resp.status}`);
  }
  const json = await resp.json();
  _geoCache.set(filename, json);
  return json;
}
