export const TSUBO_TO_M2 = 3.30579;
export const M2_TO_TSUBO = 1 / TSUBO_TO_M2;

export const CURRENCY_OPTIONS = ["JPY", "USD", "EUR", "GBP"];
export const CURRENCY_SYMBOLS = {
  JPY: "¥",
  USD: "$",
  EUR: "€",
  GBP: "£",
};

const HTML_ESCAPE_MAP = {
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;",
  '"': "&quot;",
  "'": "&#39;",
};

export function escapeHtml(value) {
  if (value === null || value === undefined) return "";
  return String(value).replace(/[&<>"']/g, (ch) => HTML_ESCAPE_MAP[ch]);
}

export function getCurrencySymbol(currency = "JPY") {
  return CURRENCY_SYMBOLS[currency] || "¥";
}

export function getUnitLabel(currency = "JPY", useTsubo = false) {
  const unit = useTsubo ? "tsubo" : "m²";
  return currency === "JPY" ? `¥/${unit}` : `${currency}/${unit}`;
}

export function convertPrice(
  jpyValue,
  {
    currency = "JPY",
    useTsubo = false,
    fxRates = null,
    isUnitPrice = true,
    year = null,
    quarter = null,
  } = {}
) {
  if (jpyValue === null || jpyValue === undefined || Number.isNaN(Number(jpyValue))) {
    return null;
  }
  let val = Number(jpyValue);
  if (!Number.isFinite(val)) return null;

  if (currency !== "JPY" && fxRates) {
    let rate = null;
    if (year !== null && year !== undefined) {
      const q = quarter !== null && quarter !== undefined ? Number(quarter) : 2;
      const hist = fxRates.historical?.[currency];
      if (hist) {
        rate = hist[`${Number(year)}-Q${q}`] ?? null;
      }
    }
    if (rate === null || rate === undefined) {
      rate = fxRates.current?.[currency] ?? null;
    }
    if (rate !== null && rate !== undefined) {
      val *= Number(rate);
    }
  }

  if (isUnitPrice && useTsubo) {
    val *= TSUBO_TO_M2;
  }
  return val;
}

export function formatNumber(val, decimals = 0) {
  if (val === null || val === undefined || !Number.isFinite(Number(val))) {
    return "N/A";
  }
  return Number(val).toLocaleString("en-US", {
    minimumFractionDigits: decimals,
    maximumFractionDigits: decimals,
  });
}

export function formatPrice(jpyValue, options = {}) {
  const converted = convertPrice(jpyValue, options);
  if (converted === null) return "N/A";
  const sym = getCurrencySymbol(options.currency || "JPY");
  const decimals = options.decimals ?? (options.currency && options.currency !== "JPY" && converted < 100 ? 1 : 0);
  return `${sym}${formatNumber(converted, decimals)}`;
}

export function formatConvertedPrice(convertedVal, currency = "JPY", decimals = 0) {
  if (convertedVal === null || convertedVal === undefined || !Number.isFinite(Number(convertedVal))) {
    return "N/A";
  }
  const sym = getCurrencySymbol(currency);
  return `${sym}${formatNumber(convertedVal, decimals)}`;
}

export function formatPct(val, decimals = 1, showSign = true) {
  if (val === null || val === undefined || !Number.isFinite(Number(val))) {
    return "N/A";
  }
  const num = Number(val);
  const sign = showSign && num > 0 ? "+" : "";
  return `${sign}${num.toFixed(decimals)}%`;
}

function sanitizeCsvCell(val) {
  if (val === null || val === undefined) return "";
  let text = String(val);
  // Prevent CSV formula execution when opened in Excel/Sheets
  if (/^[=+\-@\t\r]/.test(text) && !/^-\d+(\.\d+)?$/.test(text)) {
    text = `'${text}`;
  }
  if (/[",\r\n]/.test(text)) {
    return `"${text.replace(/"/g, '""')}"`;
  }
  return text;
}

export function downloadCsv(filename, headers, rows) {
  const lines = [headers.map(sanitizeCsvCell).join(",")];
  for (const row of rows) {
    lines.push(row.map(sanitizeCsvCell).join(","));
  }
  const csvContent = "\uFEFF" + lines.join("\r\n");
  const blob = new Blob([csvContent], { type: "text/csv;charset=utf-8;" });
  const url = URL.createObjectURL(blob);
  const link = document.createElement("a");
  link.href = url;
  link.download = filename;
  document.body.appendChild(link);
  link.click();
  link.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
