import { escapeHtml } from "./format.js";

const _activeCharts = [];
let _resizeObserver = null;

function ensureResizeObserver() {
  if (_resizeObserver || typeof ResizeObserver === "undefined") return _resizeObserver;
  _resizeObserver = new ResizeObserver((entries) => {
    for (const entry of entries) {
      for (const item of _activeCharts) {
        if (item.el === entry.target) {
          item.chart.resize();
        }
      }
    }
  });
  return _resizeObserver;
}

export function initChart(el) {
  if (!window.echarts) {
    throw new Error("ECharts library failed to load");
  }
  const existing = window.echarts.getInstanceByDom(el);
  if (existing) {
    existing.dispose();
  }
  const chart = window.echarts.init(el);
  _activeCharts.push({ chart, el });
  const ro = ensureResizeObserver();
  if (ro) ro.observe(el);
  return chart;
}

export function disposeViewCharts() {
  while (_activeCharts.length) {
    const item = _activeCharts.pop();
    if (_resizeObserver && item.el) {
      _resizeObserver.unobserve(item.el);
    }
    try {
      item.chart.dispose();
    } catch {
      // ignore already disposed instance
    }
  }
}

export function showToast(message, type = "info", durationMs = 2600) {
  const root = document.getElementById("toast-root");
  if (!root) return;
  const el = document.createElement("div");
  el.className = `toast ${type}`;
  el.textContent = message;
  root.appendChild(el);
  setTimeout(() => {
    el.remove();
  }, durationMs);
}

export function createSegmentedControl({
  options,
  value,
  fullWidth = false,
  onChange,
}) {
  const wrap = document.createElement("div");
  wrap.className = fullWidth ? "segmented full-width" : "segmented";
  wrap.setAttribute("role", "radiogroup");

  const buttons = [];
  let current = value;

  for (const opt of options) {
    const norm = typeof opt === "string" ? { value: opt, label: opt } : opt;
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = `seg-btn${norm.value === current ? " active" : ""}`;
    btn.textContent = norm.label;
    btn.setAttribute("role", "radio");
    btn.setAttribute("aria-checked", norm.value === current ? "true" : "false");

    btn.addEventListener("click", () => {
      if (norm.value === current) return;
      current = norm.value;
      for (const b of buttons) {
        const active = b.dataset.val === String(current);
        b.classList.toggle("active", active);
        b.setAttribute("aria-checked", active ? "true" : "false");
      }
      onChange?.(current);
    });

    btn.dataset.val = String(norm.value);
    buttons.push(btn);
    wrap.appendChild(btn);
  }

  return wrap;
}

const _openMultiSelects = new Set();
let _docListenerAttached = false;

function ensureMultiSelectDocListener() {
  if (_docListenerAttached) return;
  _docListenerAttached = true;
  document.addEventListener("click", (evt) => {
    for (const ms of Array.from(_openMultiSelects)) {
      if (!ms.wrap.isConnected) {
        _openMultiSelects.delete(ms);
        continue;
      }
      if (!ms.wrap.contains(evt.target)) {
        ms.close();
      }
    }
  });
}

export function createMultiSelect({
  options = [],
  selected = [],
  placeholder = "All",
  maxSelections = null,
  onChange,
}) {
  ensureMultiSelectDocListener();

  const normOptions = options.map((opt) =>
    typeof opt === "string"
      ? { value: opt, label: opt }
      : { value: String(opt.value), label: String(opt.label), meta: opt.meta ?? null }
  );
  const labelMap = new Map(normOptions.map((o) => [o.value, o.label]));
  let selectedList = selected.filter((v) => labelMap.has(String(v))).map(String);

  const wrap = document.createElement("div");
  wrap.className = "ms-wrap";

  const trigger = document.createElement("div");
  trigger.className = "ms-trigger";
  trigger.tabIndex = 0;

  const dropdown = document.createElement("div");
  dropdown.className = "ms-dropdown";
  dropdown.hidden = true;

  const searchInput = document.createElement("input");
  searchInput.type = "text";
  searchInput.className = "ms-search";
  searchInput.placeholder = "Type to filter...";

  const listEl = document.createElement("div");
  listEl.className = "ms-list";

  dropdown.appendChild(searchInput);
  dropdown.appendChild(listEl);
  wrap.appendChild(trigger);
  wrap.appendChild(dropdown);

  let isOpen = false;
  let query = "";

  const api = {
    el: wrap,
    wrap,
    close() {
      isOpen = false;
      dropdown.hidden = true;
      wrap.classList.remove("open");
      _openMultiSelects.delete(api);
    },
    setValue(nextSelected) {
      selectedList = (nextSelected || []).filter((v) => labelMap.has(String(v))).map(String);
      renderChips();
      if (isOpen) renderList();
    },
  };

  function toggleValue(val) {
    const idx = selectedList.indexOf(val);
    if (idx >= 0) {
      selectedList.splice(idx, 1);
    } else {
      if (maxSelections && selectedList.length >= maxSelections) {
        showToast(`Maximum ${maxSelections} selections allowed`, "error", 2000);
        return;
      }
      selectedList.push(val);
    }
    renderChips();
    renderList();
    onChange?.([...selectedList]);
  }

  function renderChips() {
    trigger.innerHTML = "";
    if (!selectedList.length) {
      const ph = document.createElement("span");
      ph.className = "ms-placeholder";
      ph.textContent = placeholder;
      trigger.appendChild(ph);
      return;
    }
    for (const val of selectedList) {
      const chip = document.createElement("span");
      chip.className = "ms-chip";

      const txt = document.createElement("span");
      txt.className = "ms-chip-text";
      txt.textContent = labelMap.get(val) || val;

      const rm = document.createElement("button");
      rm.type = "button";
      rm.className = "ms-chip-remove";
      rm.textContent = "×";
      rm.setAttribute("aria-label", `Remove ${labelMap.get(val) || val}`);
      rm.addEventListener("click", (e) => {
        e.stopPropagation();
        toggleValue(val);
      });

      chip.appendChild(txt);
      chip.appendChild(rm);
      trigger.appendChild(chip);
    }
  }

  function renderList() {
    listEl.innerHTML = "";
    const needle = query.trim().toLowerCase();
    const filtered = needle
      ? normOptions.filter((o) => o.label.toLowerCase().includes(needle))
      : normOptions;

    if (!filtered.length) {
      const empty = document.createElement("div");
      empty.className = "ms-empty";
      empty.textContent = "No matches";
      listEl.appendChild(empty);
      return;
    }

    const capped = filtered.slice(0, 250);
    for (const opt of capped) {
      const btn = document.createElement("button");
      btn.type = "button";
      const active = selectedList.includes(opt.value);
      btn.className = `ms-option${active ? " selected" : ""}`;

      const left = document.createElement("span");
      left.textContent = opt.label;
      btn.appendChild(left);

      if (active) {
        const chk = document.createElement("span");
        chk.textContent = "✓";
        btn.appendChild(chk);
      } else if (opt.meta !== null && opt.meta !== undefined) {
        const meta = document.createElement("span");
        meta.className = "caption";
        meta.textContent = String(opt.meta);
        btn.appendChild(meta);
      }

      btn.addEventListener("click", (e) => {
        e.stopPropagation();
        toggleValue(opt.value);
      });
      listEl.appendChild(btn);
    }
    if (filtered.length > capped.length) {
      const note = document.createElement("div");
      note.className = "ms-empty";
      note.textContent = `Showing first ${capped.length} of ${filtered.length} — type to narrow`;
      listEl.appendChild(note);
    }
  }

  function open() {
    for (const other of Array.from(_openMultiSelects)) {
      if (other !== api) other.close();
    }
    isOpen = true;
    dropdown.hidden = false;
    wrap.classList.add("open");
    _openMultiSelects.add(api);
    renderList();
    searchInput.focus();
  }

  trigger.addEventListener("click", () => {
    if (isOpen) api.close();
    else open();
  });

  trigger.addEventListener("keydown", (e) => {
    if (e.key === "Enter" || e.key === " ") {
      e.preventDefault();
      if (isOpen) api.close();
      else open();
    } else if (e.key === "Escape" && isOpen) {
      api.close();
    }
  });

  searchInput.addEventListener("input", () => {
    query = searchInput.value;
    renderList();
  });

  searchInput.addEventListener("keydown", (e) => {
    if (e.key === "Escape") {
      api.close();
      trigger.focus();
    }
  });

  renderChips();
  return api;
}

export function createSortableTable({
  container,
  columns,
  rows,
  defaultSortKey = null,
  defaultSortDir = "desc",
  searchable = true,
  maxHeight = "420px",
  toolbarExtra = null,
}) {
  container.innerHTML = "";

  let sortKey = defaultSortKey;
  let sortDir = defaultSortDir;
  let searchTerm = "";

  const toolbar = document.createElement("div");
  toolbar.className = "table-toolbar";

  let searchInput = null;
  if (searchable) {
    searchInput = document.createElement("input");
    searchInput.type = "text";
    searchInput.className = "text-input table-search";
    searchInput.placeholder = "Filter table rows...";
    toolbar.appendChild(searchInput);
  } else {
    toolbar.appendChild(document.createElement("span"));
  }

  if (toolbarExtra) {
    toolbar.appendChild(toolbarExtra);
  }
  container.appendChild(toolbar);

  const scrollWrap = document.createElement("div");
  scrollWrap.className = "table-scroll";
  scrollWrap.style.maxHeight = maxHeight;

  const table = document.createElement("table");
  table.className = "data-table";

  const thead = document.createElement("thead");
  const tbody = document.createElement("tbody");
  table.appendChild(thead);
  table.appendChild(tbody);
  scrollWrap.appendChild(table);
  container.appendChild(scrollWrap);

  function renderHeader() {
    thead.innerHTML = "";
    const tr = document.createElement("tr");
    for (const col of columns) {
      const th = document.createElement("th");
      if (col.numeric) th.className = "num";
      const arrow = sortKey === col.key ? (sortDir === "asc" ? " ▲" : " ▼") : "";
      th.textContent = `${col.label}${arrow}`;
      th.addEventListener("click", () => {
        if (sortKey === col.key) {
          sortDir = sortDir === "asc" ? "desc" : "asc";
        } else {
          sortKey = col.key;
          sortDir = col.numeric ? "desc" : "asc";
        }
        renderHeader();
        renderBody();
      });
      tr.appendChild(th);
    }
    thead.appendChild(tr);
  }

  function renderBody() {
    tbody.innerHTML = "";
    const needle = searchTerm.trim().toLowerCase();
    let viewRows = rows;
    if (needle) {
      viewRows = rows.filter((r) =>
        columns.some((c) => {
          const raw = r[c.key];
          return raw !== null && raw !== undefined && String(raw).toLowerCase().includes(needle);
        })
      );
    }
    if (sortKey) {
      viewRows = [...viewRows].sort((a, b) => {
        const va = a[sortKey];
        const vb = b[sortKey];
        if (va === null || va === undefined || Number.isNaN(va)) return 1;
        if (vb === null || vb === undefined || Number.isNaN(vb)) return -1;
        if (typeof va === "number" && typeof vb === "number") {
          return sortDir === "asc" ? va - vb : vb - va;
        }
        const cmp = String(va).localeCompare(String(vb));
        return sortDir === "asc" ? cmp : -cmp;
      });
    }

    if (!viewRows.length) {
      const tr = document.createElement("tr");
      const td = document.createElement("td");
      td.colSpan = columns.length;
      td.style.textAlign = "center";
      td.style.color = "var(--text-muted)";
      td.textContent = "No matching rows";
      tr.appendChild(td);
      tbody.appendChild(tr);
      return;
    }

    for (const r of viewRows) {
      const tr = document.createElement("tr");
      for (const col of columns) {
        const td = document.createElement("td");
        if (col.numeric) td.className = "num";
        const val = r[col.key];
        td.textContent = col.format ? col.format(val, r) : (val ?? "N/A");
        if (col.colorize && typeof val === "number") {
          td.style.color = val > 0 ? "var(--positive)" : val < 0 ? "var(--negative)" : "var(--text-muted)";
          td.style.fontWeight = "600";
        }
        tr.appendChild(td);
      }
      tbody.appendChild(tr);
    }
  }

  if (searchInput) {
    searchInput.addEventListener("input", () => {
      searchTerm = searchInput.value;
      renderBody();
    });
  }

  renderHeader();
  renderBody();
}

export function tooltipText(title, rows) {
  const safeTitle = escapeHtml(title);
  const body = rows
    .map(([k, v]) => `<div><span style="color:#94a3b8">${escapeHtml(k)}:</span> <strong>${escapeHtml(v)}</strong></div>`)
    .join("");
  return `<div style="font-size:12.5px;line-height:1.5"><div style="font-weight:700;margin-bottom:4px">${safeTitle}</div>${body}</div>`;
}
