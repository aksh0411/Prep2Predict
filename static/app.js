(() => {
  "use strict";

  const API_BASE = window.location.protocol.startsWith("http")
    ? window.location.origin
    : "http://127.0.0.1:8000";

  const APP_TOKEN = (() => {
    const meta = document.querySelector('meta[name="dataclean-token"]');
    return meta ? meta.getAttribute("content") || "" : "";
  })();

  const state = {
    datasetId: null,
    filename: "",
    payload: null,
    apiOnline: false,
    missingStrategy: "impute-mean",
    outlierMethod: "iqr",
    caseMode: "lower",
    searchQuery: "",
    filterMode: "all",
    colFilter: "all",
    chartType: "distribution",
    page: 1,
    pageSize: 100,
    totalPages: 1,
    sortCol: null,
    sortDir: "asc",
    currentPageData: null,
    pageRequest: null,
    pageVersion: 0,
    pageReady: false,
    previewVersion: 0,
    searchTimer: null,
    pendingPreviewParams: null,
  };

  const $ = (id) => document.getElementById(id);

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;")
      .replace(/'/g, "&#39;");
  }

  function toast(message, kind = "info") {
    const container = $("toastContainer");
    const el = document.createElement("div");
    el.className = `toast ${kind}`;
    el.textContent = message;
    container.appendChild(el);
    setTimeout(() => {
      el.classList.add("fading");
      setTimeout(() => el.remove(), 220);
    }, 3400);
  }

  function setStatus(online, latencyMs = null) {
    state.apiOnline = online;
    const badge = $("apiStatusBadge");
    const text = $("apiStatusText");
    badge.classList.remove("online", "offline");
    if (online) {
      badge.classList.add("online");
      text.textContent = latencyMs !== null ? `Connected · ${latencyMs} ms` : "Connected";
    } else {
      badge.classList.add("offline");
      text.textContent = "Offline";
    }
  }

  async function apiFetch(path, options = {}) {
    const t0 = performance.now();
    const headers = new Headers(options.headers || {});
    if (APP_TOKEN) headers.set("X-DataClean-Token", APP_TOKEN);
    const reqOpts = { ...options, headers };
    try {
      const res = await fetch(`${API_BASE}${path}`, reqOpts);
      const ms = Math.max(0.1, performance.now() - t0).toFixed(1);
      setStatus(true, ms);
      if (!res.ok) {
        let detail = `HTTP ${res.status}`;
        try {
          const errJson = await res.json();
          detail = Array.isArray(errJson.detail)
            ? errJson.detail.map((issue) => issue.msg || detail).join(" ")
            : errJson.detail || detail;
        } catch (_) {}
        throw new Error(detail);
      }
      return res;
    } catch (err) {
      if (err instanceof TypeError) {
        setStatus(false);
        throw new Error("Backend offline — start FastAPI via run.bat");
      }
      throw err;
    }
  }

  function setLoading(flag) {
    $("mainApp").classList.toggle("loading-state", flag);
  }

  // Import Diagnostics Banner
  function renderImportDiag(profile) {
    const info = profile.import_info || {};
    const banner = $("importDiagBanner");
    const hasWarn = (info.rejects_count || 0) > 0;
    banner.classList.remove("is-hidden");
    banner.classList.toggle("has-warn", hasWarn);

    const rawBadge = $("diagRawBadge");
    const textImport = info.raw_text_mode && /\.csv$/i.test(state.filename);
    rawBadge.textContent = textImport ? "CSV imported as text" :
      info.raw_text_mode && /\.xlsx$/i.test(state.filename) ? "Excel imported as text" : "Typed import";
    rawBadge.className = "sev-tag " + (textImport ? "low" : "neutral");

    $("diagEncodingText").textContent = `Encoding: ${info.encoding_detected || "utf-8"}`;
    $("diagRejectsText").textContent = hasWarn
      ? `· ${Number(info.rejects_count).toLocaleString()} malformed row(s) skipped`
      : "";
    const lzCols = info.leading_zero_columns || [];
    $("diagLeadZeroText").textContent = lzCols.length
      ? `· Leading zeros protected in ${lzCols.slice(0, 3).join(", ")}`
      : "";

    $("viewRejectsBtn").classList.toggle("is-hidden", !hasWarn);
    $("detectTypesBtn").classList.toggle("is-hidden", !(info.castable_count > 0));
    $("encodingSelect").disabled = !info.can_redecode;
    if (info.encoding_requested) {
      $("encodingSelect").value = info.encoding_requested;
    }
    $("restoreOriginalBtn").disabled = !profile.can_restore_original;
  }

  // Metrics Strip
  function renderKPIs(profile) {
    const score = Number(profile.quality_score ?? 0);
    $("kpiQualityScore").textContent = `${score.toFixed(1)}%`;
    const circ = 2 * Math.PI * 19;
    $("qualityRingArc").setAttribute("stroke-dashoffset", (circ * (1 - Math.max(0, Math.min(100, score)) / 100)).toFixed(2));
    $("kpiQualityIssues").textContent = `${profile.issues_found} found · ${profile.issues_resolved} resolved`;

    const delta = Number(profile.score_delta ?? 0);
    const deltaEl = $("kpiQualityDelta");
    deltaEl.textContent = `${delta >= 0 ? "+" : ""}${delta.toFixed(1)}`;
    deltaEl.className = `metric-delta ${delta >= 0 ? "" : "neg"}`;

    const comp = Number(profile.completeness ?? 100);
    $("kpiCompleteness").textContent = `${comp.toFixed(1)}%`;
    $("completenessBar").setAttribute("width", Math.max(0, Math.min(100, comp)).toFixed(1));
    $("kpiMissingCount").textContent = `${Number(profile.missing_cells).toLocaleString()} missing · ${Number(profile.invalid_cells ?? 0).toLocaleString()} invalid`;

    const out = profile.outliers || { total: 0, iqr_count: 0, zscore_count: 0, highlight_enabled: true };
    $("kpiOutlierTotal").textContent = Number(out.total).toLocaleString();
    $("kpiOutlierBreakdown").textContent = `IQR (${out.iqr_count}) · Z-score (${out.zscore_count})`;
    const outStatus = $("kpiOutlierStatus");
    outStatus.classList.remove("text-warn", "text-accent");
    if (out.total > 0) {
      outStatus.textContent = "Review or winsorize numeric extremes";
      outStatus.classList.add("text-warn");
    } else {
      outStatus.textContent = "No outliers flagged";
      outStatus.classList.add("text-accent");
    }

    const hlBtn = $("outlierHighlightBtn");
    hlBtn.textContent = out.highlight_enabled ? "Highlight: On" : "Highlight: Off";
    hlBtn.classList.toggle("active", Boolean(out.highlight_enabled));

    $("kpiDimension").textContent = `${Number(profile.shape.rows).toLocaleString()} × ${profile.shape.cols}`;
    $("kpiMemory").textContent = `Size: ${profile.memory_label}`;
    $("kpiPreviewNote").textContent = `All ${Number(profile.shape.rows).toLocaleString()} rows ready (DuckDB)`;
    $("gridCountBadge").textContent = `${Number(profile.shape.rows).toLocaleString()} rows · ${profile.shape.cols} cols`;

    $("dupCountBtn").textContent = profile.duplicate_rows ?? 0;
    $("searchInput").placeholder = `Search across all ${Number(profile.shape.rows).toLocaleString()} rows…`;
  }

  // Selectors
  function renderDropCounts(profile) {
    const selected = (profile.columns || []).find((col) => col.name === $("dropColSelect").value);
    $("dropNullRowsCount").textContent = selected?.missing_count ?? profile.missing_rows ?? 0;
    $("dropInvalidRowsCount").textContent = selected?.invalid_count ?? profile.invalid_rows ?? 0;
  }

  // Column selectors can have thousands of options. Rebuild only the
  // controls whose names or ordering changed after a transformation.
  const selectorColumns = new WeakMap();
  function renderSelectors(profile) {
    const cols = profile.columns || [];
    const allNames = cols.map((c) => c.name);
    const numCols = profile.numeric_columns || [];
    const textCols = profile.text_columns || [];

    const fill = (id, items, placeholder, label = null) => {
      const el = $(id);
      if (!el) return;
      const previous = selectorColumns.get(el);
      if (!label && previous && previous.length === items.length &&
          items.every((name, i) => previous[i] === name)) return;
      selectorColumns.set(el, items);
      const prev = el.value;
      el.innerHTML = "";
      if (placeholder) {
        const opt = document.createElement("option");
        opt.value = "";
        opt.textContent = placeholder;
        el.appendChild(opt);
      }
      items.forEach((name, i) => {
        const opt = document.createElement("option");
        opt.value = name;
        opt.textContent = label ? label(name, i) : name;
        el.appendChild(opt);
      });
      if (items.includes(prev)) el.value = prev;
    };

    fill("dropColSelect", allNames, "Select a column…");
    renderDropCounts(profile);
    // Counts can change even when the list of column names stays the same.
    fill("missingColSelect", allNames, "All applicable columns", (name, i) => {
      const count = cols[i].missing_count;
      return count == null ? name : `${name} (${count.toLocaleString()} ${count === 1 ? "blank" : "blanks"})`;
    });
    fill("outlierColSelect", numCols, "All numeric columns");
    fill("featureColSelect", allNames, "Auto-select columns");
    fill("textColSelect", textCols, "All text columns");
    fill("conflictKeySelect", allNames, "Key column");
    renderKeyOptions();
    fill("castColSelect", allNames, null);

    if (state.chartType === "boxplot" || state.chartType === "scatter") {
      fill("chartColX", numCols, null);
      fill("chartColY", numCols, null);
      if (numCols.length >= 2 && (!$("chartColY").value || $("chartColY").value === $("chartColX").value)) {
        $("chartColY").value = numCols[1];
      }
    } else {
      fill("chartColX", allNames, null);
      if (!$("chartColX").value && numCols.length > 0) {
        $("chartColX").value = numCols.includes("Revenue") ? "Revenue" : numCols[0];
      }
    }
  }

  function miniHistSvg(bins, displayType) {
    if (!bins || !bins.length) return `<svg class="mini-hist" viewBox="0 0 106 22"></svg>`;
    const maxC = Math.max(...bins.map((b) => b.count), 1);
    const slice = bins.slice(0, 12);
    const gap = 2;
    const bw = Math.max(3, (106 - gap * (slice.length - 1)) / slice.length);
    const fill = displayType === "NUMBER" ? "#0f766e" : displayType === "CATEGORY" ? "#475569" : "#94a3b8";
    const rects = slice.map((b, i) => {
      const h = Math.max(2, Math.round((b.count / maxC) * 20));
      return `<rect x="${(i * (bw + gap)).toFixed(1)}" y="${(21 - h).toFixed(1)}" width="${bw.toFixed(1)}" height="${h}" rx="1" fill="${fill}" opacity="0.72"><title>${escapeHtml(`${b.label}: ${b.count}`)}</title></rect>`;
    }).join("");
    return `<svg class="mini-hist" viewBox="0 0 106 22" preserveAspectRatio="none">${rects}</svg>`;
  }

  function shortTypeLabel(t) {
    if (t === "NUMBER") return "NUM";
    if (t === "CATEGORY") return "CAT";
    if (t === "TEXT") return "TXT";
    if (t === "DATE") return "DATE";
    if (t === "BOOL") return "BOOL";
    return t;
  }

  // Data Grid
  function visibleColumns(profile) {
    const columns = profile.columns || [];
    if (state.colFilter === "numeric") return columns.filter((c) => c.display_type === "NUMBER");
    if (state.colFilter === "categorical") return columns.filter((c) => ["TEXT", "CATEGORY"].includes(c.display_type));
    return columns;
  }

  function renderTable(profile, pageDataOverride = null) {
    const thead = $("tableHead");
    const tbody = $("tableBody");
    const pageData = pageDataOverride || state.currentPageData || profile.preview || { columns: [], rows: [], outlier_cells: {}, invalid_cells: {} };
    state.currentPageData = pageData;

    const outlierMap = pageData.outlier_cells || {};
    const invalidMap = pageData.invalid_cells || {};
    const highlightOn = Boolean(profile.outliers && profile.outliers.highlight_enabled);

    const visibleCols = visibleColumns(profile);

    const rows = pageData.rows || [];
    state.page = Number(pageData.page || 1);
    state.pageSize = Number(pageData.page_size || state.pageSize);
    $("pageSizeSelect").value = String(state.pageSize);
    state.totalPages = Number(pageData.total_pages || 1);

    let thHtml = `<tr><th class="idx-col">#</th>`;
    visibleCols.forEach((col) => {
      const tip = `${col.name} (${col.dtype}) · ${col.unique_count} unique · ${col.missing_count} null · ${col.invalid_count ?? 0} invalid · Click to sort`;
      const arrow = state.sortCol === col.name ? `<span class="sort-arrow">${state.sortDir === "desc" ? "▼" : "▲"}</span>` : "";
      thHtml += `<th class="sortable" data-sort-col="${escapeHtml(col.name)}" title="${escapeHtml(tip)}">
        <div class="col-head">
          <span class="col-name">${escapeHtml(col.name)}${arrow}</span>
          <span class="col-type t-${escapeHtml(col.display_type)}">${shortTypeLabel(col.display_type)}</span>
        </div>
        ${miniHistSvg(col.distribution, col.display_type)}
      </th>`;
    });
    thead.innerHTML = thHtml + `</tr>`;

    thead.querySelectorAll("th.sortable").forEach((th) => {
      th.addEventListener("click", () => {
        const c = th.dataset.sortCol;
        if (state.sortCol === c) state.sortDir = state.sortDir === "asc" ? "desc" : "asc";
        else { state.sortCol = c; state.sortDir = "asc"; }
        loadRowsPage(1);
      });
    });

    if (!rows.length) {
      tbody.innerHTML = `<tr><td class="table-empty" colspan="${visibleCols.length + 1}">No rows match the current search or filter across all ${Number(pageData.total_rows || 0).toLocaleString()} rows.</td></tr>`;
    } else {
      tbody.innerHTML = rows.map((row) => {
        const rKey = String(row.__row_num__);
        const rOut = outlierMap[rKey] || {};
        const rInv = invalidMap[rKey] || {};
        let tds = `<td class="idx-cell">${Number(row.__row_num__).toLocaleString()}</td>`;
        visibleCols.forEach((col) => {
          const raw = row[col.name];
          const isBlank = raw === null || raw === undefined || (typeof raw === "string" && raw.trim() === "");
          if (isBlank) {
            tds += `<td class="cell-null"><span class="null-tag">NULL</span></td>`;
          } else {
            const formatted = escapeHtml(raw);
            const invReason = Object.hasOwn(rInv, col.name) ? rInv[col.name] : null;
            const outFlag = highlightOn && Object.hasOwn(rOut, col.name) ? rOut[col.name] : null;
            if (invReason) {
              tds += `<td class="cell-invalid" title="${escapeHtml(invReason)}">${formatted}<span class="flag-note">${escapeHtml(invReason)}</span></td>`;
            } else if (outFlag) {
              tds += `<td class="cell-outlier" title="IQR: ${outFlag.iqr}, Z: ${outFlag.z_val}">${formatted}<span class="flag-note">Outlier · ${escapeHtml(outFlag.label)}</span></td>`;
            } else {
              tds += `<td>${formatted}</td>`;
            }
          }
        });
        return `<tr>${tds}</tr>`;
      }).join("");
    }

    const startR = Number(pageData.start_row || 0);
    const endR = Number(pageData.end_row || 0);
    const totalM = Number(pageData.total_matching ?? pageData.total_rows ?? 0);
    const totalAll = Number(pageData.total_rows ?? totalM);
    $("tableFooterInfo").textContent = totalM !== totalAll
      ? `Rows ${startR.toLocaleString()}–${endR.toLocaleString()} of ${totalM.toLocaleString()} matching (${totalAll.toLocaleString()} total)`
      : `Rows ${startR.toLocaleString()}–${endR.toLocaleString()} of ${totalAll.toLocaleString()}`;
    $("pageJumpInput").value = state.page;
    $("pageJumpInput").max = state.totalPages;
    $("pageTotalLabel").textContent = `/ ${state.totalPages.toLocaleString()}`;
    $("pageFirstBtn").disabled = state.page <= 1;
    $("pagePrevBtn").disabled = state.page <= 1;
    $("pageNextBtn").disabled = state.page >= state.totalPages;
    $("pageLastBtn").disabled = state.page >= state.totalPages;
  }

  function invalidatePage() {
    state.pageVersion++;
    state.pageRequest?.abort();
    state.pageRequest = null;
    clearTimeout(state.searchTimer);
    state.pageReady = false;
  }

  function rowsUrl(page, forCopy = false) {
    const params = new URLSearchParams({
      page: String(page),
      page_size: String(state.pageSize),
      search: state.searchQuery.trim(),
      filter_mode: state.filterMode,
      sort_dir: state.sortDir,
    });
    if (state.sortCol) params.set("sort_col", state.sortCol);
    if (forCopy) params.set("for_copy", "true");
    return `/api/rows/${encodeURIComponent(state.datasetId)}?${params}`;
  }

  async function loadRowsPage(targetPage = state.page) {
    if (!state.datasetId || !state.payload) return;
    invalidatePage();
    const version = state.pageVersion;
    const p = Math.max(1, Math.min(Number(targetPage) || 1, state.totalPages || 1));
    const controller = new AbortController();
    state.pageRequest = controller;
    try {
      const res = await apiFetch(rowsUrl(p), { signal: controller.signal });
      const pageData = await res.json();
      if (version !== state.pageVersion) return;
      checkRevision(pageData);
      renderTable(state.payload.profile, pageData);
      state.pageReady = true;
      $("tableShell").scrollTop = 0;
    } catch (err) {
      if (version !== state.pageVersion || err.name === "AbortError") return;
      state.currentPageData = null;
      $("tableHead").innerHTML = "";
      $("tableBody").textContent = err.message;
      $("tableFooterInfo").textContent = "";
      toast(err.message, "error");
    } finally {
      if (version === state.pageVersion) state.pageRequest = null;
    }
  }

  function checkRevision(data) {
    if (data.revision != null && state.payload.revision != null && data.revision !== state.payload.revision) {
      throw new Error("This dataset changed. Reload it before continuing.");
    }
  }

  // CSP-safe discrete correlation heatmap classes
  function corrBucketClass(val) {
    if (val === null || val === undefined || Number.isNaN(val)) return "hm-na";
    const v = Number(val);
    if (Math.abs(v) < 0.08) return "hm-zero";
    const step = Math.min(5, Math.max(1, Math.ceil(Math.abs(v) * 5)));
    return v >= 0 ? `hm-pos-${step}` : `hm-neg-${step}`;
  }

  function renderHeatmap(profile) {
    const corr = profile.correlation || { columns: [], matrix: [] };
    const cols = corr.columns || [];
    const matrix = corr.matrix || [];
    const container = $("heatmapContainer");
    if (cols.length < 2) {
      $("corrMetaLabel").textContent = "need ≥ 2 numeric cols";
      container.innerHTML = `<div class="op-note">Load a dataset with at least two numeric columns to compute correlations.</div>`;
      return;
    }
    $("corrMetaLabel").textContent = `${cols.length}×${cols.length}`;
    let html = `<table class="hm-table"><thead><tr><th></th>${cols.map((c) => `<th>${escapeHtml(c)}</th>`).join("")}</tr></thead><tbody>`;
    matrix.forEach((rowVals, rIdx) => {
      html += `<tr><th class="hm-r">${escapeHtml(cols[rIdx])}</th>`;
      rowVals.forEach((val, cIdx) => {
        const cls = corrBucketClass(val);
        const label = val === null ? "—" : val.toFixed(2);
        html += `<td class="hm-c ${cls}" title="${escapeHtml(`${cols[rIdx]} × ${cols[cIdx]}: r = ${label}`)}">${label}</td>`;
      });
      html += `</tr>`;
    });
    container.innerHTML = html + `</tbody></table>`;
  }

  // Charts
  function renderCharts(profile) {
    const stage = $("chartStage");
    const caption = $("chartCaption");
    const row = $("chartSelectorsRow");
    const colXEl = $("chartColX");
    const colYEl = $("chartColY");
    const vsLbl = $("chartVsLabel");

    if (state.chartType === "quality") {
      row.classList.add("is-hidden");
    } else if (state.chartType === "scatter") {
      row.classList.remove("is-hidden");
      colYEl.classList.remove("is-hidden");
      vsLbl.classList.remove("is-hidden");
    } else {
      row.classList.remove("is-hidden");
      colYEl.classList.add("is-hidden");
      vsLbl.classList.add("is-hidden");
    }

    const W = 560, H = 220;
    const cols = profile.columns || [];

    if (state.chartType === "quality") {
      const cq = profile.column_quality || [];
      if (!cq.length) {
        stage.innerHTML = `<div class="op-note text-center">No columns to display.</div>`;
        caption.innerHTML = "";
        return;
      }
      const barH = Math.min(18, Math.max(10, Math.floor((H - 22) / cq.length) - 4));
      const gap = 5;
      const totalH = Math.max(H, 20 + cq.length * (barH + gap));
      const labelW = 110;
      const chartW = W - labelW - 56;
      const rowsSvg = cq.map((c, i) => {
        const y = 12 + i * (barH + gap);
        const w = Math.max(2, (c.completeness_pct / 100) * chartW);
        const fill = c.completeness_pct >= 98 ? "#0f766e" : c.completeness_pct >= 85 ? "#d97706" : "#b91c1c";
        const meta = `${c.name}: ${c.completeness_pct}% complete · ${c.missing_count} null · ${c.invalid_count} invalid · ${c.outlier_count} outliers`;
        return `<g><title>${escapeHtml(meta)}</title>
          <text x="${labelW - 8}" y="${y + barH * 0.72}" text-anchor="end" fill="#4a4a4f" font-size="11">${escapeHtml(c.name.slice(0, 14))}</text>
          <rect x="${labelW}" y="${y}" width="${chartW}" height="${barH}" rx="2.5" fill="#e8e8e2"/>
          <rect x="${labelW}" y="${y}" width="${w.toFixed(1)}" height="${barH}" rx="2.5" fill="${fill}"/>
          <text x="${labelW + chartW + 8}" y="${y + barH * 0.72}" fill="#18181b" font-size="10.5" font-weight="600">${c.completeness_pct}%</text>
        </g>`;
      }).join("");
      stage.innerHTML = `<svg class="chart-svg-tall" viewBox="0 0 ${W} ${totalH}">${rowsSvg}</svg>`;
      caption.innerHTML = `<span>Teal ≥ 98% · Amber 85–97% · Red &lt; 85% completeness</span><span>${cq.length} columns</span>`;
      return;
    }

    const col = cols.find((c) => c.name === colXEl.value) || cols[0];
    if (!col) {
      stage.innerHTML = `<div class="op-note text-center">No column selected.</div>`;
      caption.innerHTML = "";
      return;
    }

    if (state.chartType === "distribution") {
      const bins = col.distribution || [];
      if (!bins.length) {
        stage.innerHTML = `<div class="op-note text-center">No non-null values in '${escapeHtml(col.name)}'.</div>`;
        caption.innerHTML = "";
        return;
      }
      const padL = 40, padR = 14, padT = 16, padB = 46;
      const cw = W - padL - padR, ch = H - padT - padB;
      const maxC = Math.max(...bins.map((b) => b.count), 1);
      const gap = 4;
      const bw = Math.max(8, (cw - gap * (bins.length - 1)) / bins.length);

      const gridSvg = [0, 0.25, 0.5, 0.75, 1].map((t) => {
        const y = padT + ch * (1 - t);
        return `<line x1="${padL}" y1="${y}" x2="${W - padR}" y2="${y}" stroke="#e4e4dc" stroke-dasharray="3 3"/>
                <text x="${padL - 7}" y="${y + 3.5}" text-anchor="end" fill="#71717a" font-size="10">${Math.round(maxC * t)}</text>`;
      }).join("");

      const barColor = col.display_type === "NUMBER" ? "#0f766e" : "#475569";
      const barsSvg = bins.map((b, i) => {
        const h = Math.max(2, (b.count / maxC) * ch);
        const x = padL + i * (bw + gap);
        const y = padT + ch - h;
        const shortLbl = b.label.length > 9 ? b.label.slice(0, 8) + "…" : b.label;
        return `<g><title>${escapeHtml(`${b.label}: ${b.count} rows`)}</title>
          <rect x="${x.toFixed(1)}" y="${y.toFixed(1)}" width="${bw.toFixed(1)}" height="${h.toFixed(1)}" rx="2" fill="${barColor}" opacity="0.86"/>
          <text x="${(x + bw / 2).toFixed(1)}" y="${y - 4}" text-anchor="middle" fill="#4a4a4f" font-size="9">${b.count > 0 ? b.count : ""}</text>
          <text x="${(x + bw / 2).toFixed(1)}" y="${padT + ch + 13}" text-anchor="end" transform="rotate(-24 ${(x + bw / 2).toFixed(1)} ${padT + ch + 13})" fill="#6f6f76" font-size="9">${escapeHtml(shortLbl)}</text>
        </g>`;
      }).join("");

      stage.innerHTML = `<svg viewBox="0 0 ${W} ${H}">${gridSvg}${barsSvg}</svg>`;
      if (col.display_type === "NUMBER" && col.stats && col.stats.min !== undefined) {
        caption.innerHTML = `<span><strong>${escapeHtml(col.name)}</strong> · min ${col.stats.min} · max ${col.stats.max}</span><span>mean ${col.stats.mean} · median ${col.stats.median} · skew ${col.stats.skew ?? 0}</span>`;
      } else {
        caption.innerHTML = `<span><strong>${escapeHtml(col.name)}</strong> · ${col.unique_count} unique</span><span>${col.missing_count} null · ${col.invalid_count ?? 0} invalid</span>`;
      }
      return;
    }

    if (state.chartType === "boxplot") {
      const bp = col.boxplot;
      if (!bp) {
        stage.innerHTML = `<div class="op-note text-center">Choose a numeric column with ≥ 4 values.</div>`;
        caption.innerHTML = "";
        return;
      }
      const padL = 42, padR = 42, cy = H / 2 - 8;
      const range = Math.max(bp.max - bp.min, 1e-6);
      const sx = (v) => padL + ((v - bp.min) / range) * (W - padL - padR);
      const xWl = sx(bp.whisker_low), xQ1 = sx(bp.q1), xMed = sx(bp.median), xQ3 = sx(bp.q3), xWh = sx(bp.whisker_high);
      const outDots = (bp.outliers || []).map((v) =>
        `<circle cx="${sx(v).toFixed(1)}" cy="${cy}" r="4.6" fill="#c2410c" stroke="#fff" stroke-width="1.3"><title>Outlier: ${v}</title></circle>`
      ).join("");
      const ticks = [bp.min, bp.q1, bp.median, bp.q3, bp.max].map((v, i) => {
        const labels = ["Min", "Q1", "Med", "Q3", "Max"];
        const yOff = i % 2 === 0 ? 52 : 68;
        return `<text x="${sx(v).toFixed(1)}" y="${cy + yOff}" text-anchor="middle" fill="#4a4a4f" font-size="10">${labels[i]}: ${Number(v.toFixed(1))}</text>`;
      }).join("");

      stage.innerHTML = `<svg viewBox="0 0 ${W} ${H}">
        <line x1="${padL}" y1="${cy + 34}" x2="${W - padR}" y2="${cy + 34}" stroke="#d4d4cc"/>
        <line x1="${xWl}" y1="${cy}" x2="${xWh}" y2="${cy}" stroke="#52525b" stroke-width="2"/>
        <line x1="${xWl}" y1="${cy - 16}" x2="${xWl}" y2="${cy + 16}" stroke="#334155" stroke-width="2"/>
        <line x1="${xWh}" y1="${cy - 16}" x2="${xWh}" y2="${cy + 16}" stroke="#334155" stroke-width="2"/>
        <rect x="${xQ1}" y="${cy - 26}" width="${Math.max(4, xQ3 - xQ1)}" height="52" rx="3" fill="#ccfbf1" stroke="#0f766e" stroke-width="2"/>
        <line x1="${xMed}" y1="${cy - 26}" x2="${xMed}" y2="${cy + 26}" stroke="#18181b" stroke-width="2.5"/>
        ${outDots}${ticks}
      </svg>`;
      caption.innerHTML = `<span><strong>${escapeHtml(col.name)}</strong> IQR fences: [${bp.low_fence}, ${bp.high_fence}]</span><span class="text-orange">${bp.outliers.length} outlier(s) plotted</span>`;
      return;
    }

    if (state.chartType === "scatter") {
      const xName = colXEl.value;
      const yName = colYEl.value;
      const sample = profile.scatter_sample || [];
      const pts = sample.filter((p) => typeof p[xName] === "number" && typeof p[yName] === "number");
      if (pts.length < 2) {
        stage.innerHTML = `<div class="op-note text-center">Need 2 numeric columns with data for a scatter plot.</div>`;
        caption.innerHTML = "";
        return;
      }
      const padL = 48, padR = 16, padT = 14, padB = 34;
      const cw = W - padL - padR, ch = H - padT - padB;
      const xs = pts.map((p) => p[xName]), ys = pts.map((p) => p[yName]);
      const minX = Math.min(...xs), maxX = Math.max(...xs), minY = Math.min(...ys), maxY = Math.max(...ys);
      const rx = Math.max(maxX - minX, 1e-6), ry = Math.max(maxY - minY, 1e-6);
      const sx = (v) => padL + ((v - minX) / rx) * cw;
      const sy = (v) => padT + ch - ((v - minY) / ry) * ch;

      const mx = xs.reduce((a, b) => a + b, 0) / xs.length;
      const my = ys.reduce((a, b) => a + b, 0) / ys.length;
      const num = xs.reduce((s, x, i) => s + (x - mx) * (ys[i] - my), 0);
      const den = xs.reduce((s, x) => s + (x - mx) ** 2, 0) || 1;
      const slope = num / den, intercept = my - slope * mx;
      const y1 = Math.max(minY, Math.min(maxY, slope * minX + intercept));
      const y2 = Math.max(minY, Math.min(maxY, slope * maxX + intercept));

      const dots = pts.map((p) => {
        const fill = p.__outlier__ ? "#c2410c" : "#0f766e";
        return `<circle cx="${sx(p[xName]).toFixed(1)}" cy="${sy(p[yName]).toFixed(1)}" r="${p.__outlier__ ? 4 : 3}" fill="${fill}" opacity="0.72"><title>${escapeHtml(`${xName}: ${p[xName]}, ${yName}: ${p[yName]}${p.__outlier__ ? " (Outlier)" : ""}`)}</title></circle>`;
      }).join("");

      stage.innerHTML = `<svg viewBox="0 0 ${W} ${H}">
        <line x1="${padL}" y1="${padT}" x2="${padL}" y2="${padT + ch}" stroke="#c8c8be"/>
        <line x1="${padL}" y1="${padT + ch}" x2="${W - padR}" y2="${padT + ch}" stroke="#c8c8be"/>
        <line x1="${sx(minX)}" y1="${sy(y1)}" x2="${sx(maxX)}" y2="${sy(y2)}" stroke="#52525b" stroke-width="1.5" stroke-dasharray="4 4"/>
        ${dots}
        <text x="${padL + cw / 2}" y="${H - 6}" text-anchor="middle" fill="#4a4a4f" font-size="10.5">${escapeHtml(xName)}</text>
        <text x="14" y="${padT + ch / 2}" text-anchor="middle" fill="#4a4a4f" font-size="10.5" transform="rotate(-90 14 ${padT + ch / 2})">${escapeHtml(yName)}</text>
      </svg>`;
      caption.innerHTML = `<span>Teal = normal · Terracotta = outlier · Dashed = OLS line</span><span>${pts.length} sampled rows</span>`;
    }
  }

  function renderAudit(payload) {
    const list = $("auditList");
    const history = payload.history || [];
    list.innerHTML = history.length
      ? history.map((entry, idx) => `<li><strong>${idx + 1}</strong>${escapeHtml(entry)}</li>`).join("")
      : `<li>No changes recorded yet.</li>`;
    list.scrollTop = list.scrollHeight;
    $("undoBtn").disabled = !payload.can_undo;
    $("redoBtn").disabled = !payload.can_redo;
  }

  function renderRecommendations(profile) {
    const sug = profile.suggestions || { summary: "", counts: { total: 0, critical: 0, high: 0 }, items: [] };
    const items = sug.items || [];
    const counts = sug.counts || { total: 0, critical: 0, high: 0 };

    $("recSummaryText").textContent = sug.summary || "Dataset analyzed.";
    $("recCountBadge").textContent = counts.total > 0 ? `${counts.total} open` : "clean";
    $("recCountBadge").className = `sev-tag ${counts.total > 0 ? "neutral" : "low"}`;
    $("recsJumpCount").textContent = counts.total;

    const critEl = $("recCritCount");
    critEl.classList.toggle("is-hidden", !(counts.critical > 0));
    critEl.textContent = `${counts.critical} critical`;

    const highEl = $("recHighCount");
    highEl.classList.toggle("is-hidden", !(counts.high > 0));
    highEl.textContent = `${counts.high} high`;

    const hasSafe = items.some((i) => i.safe_auto);
    $("applyAllSuggestionsBtn").disabled = !hasSafe;
    $("runSafeFixesTopBtn").disabled = !hasSafe;

    const list = $("recommendationsList");
    if (!items.length) {
      list.innerHTML = `<div class="recs-clean">No remaining quality issues detected. Your dataset is ready to export.</div>`;
      return;
    }

    list.innerHTML = items.map((item, idx) => {
      const sev = item.severity;
      return `
        <div class="rec-row sev-${escapeHtml(sev)}">
          <div><span class="sev-tag ${escapeHtml(sev.toLowerCase())}">${escapeHtml(sev)}</span></div>
          <div>
            <div class="rec-main-title">${escapeHtml(item.title)}</div>
            <div class="rec-main-reason">${escapeHtml(item.reason)}</div>
          </div>
          <div><span class="rec-impact">${escapeHtml(item.impact || "Improves quality")}</span></div>
          <div class="rec-actions">
            <button type="button" class="btn btn-dark btn-sm" data-sug-idx="${idx}" data-sug-kind="primary">${escapeHtml(item.primary_label || "Apply")}</button>
            ${item.secondary_label ? `<button type="button" class="btn btn-sm" data-sug-idx="${idx}" data-sug-kind="secondary">${escapeHtml(item.secondary_label)}</button>` : ""}
          </div>
        </div>`;
    }).join("");

    list.querySelectorAll("button[data-sug-idx]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const it = items[Number(btn.dataset.sugIdx)];
        if (!it) return;
        const payload = btn.dataset.sugKind === "secondary" ? it.secondary_payload : it.action_payload;
        if (payload) requestAction(payload);
      });
    });
  }

  // Only user-selected sessions are eligible for tab recovery.
  const recoveryKey = "prep2predict.resume.v1";
  const resumeToggle = $("resumeToggle");
  function savedLink() {
    try {
      const saved = window.sessionStorage?.getItem(recoveryKey);
      return saved && saved !== "ds_demo_orders" ? saved : null;
    }
    catch { return null; }
  }

  function renderRecovery(failed = false) {
    const saved = savedLink();
    resumeToggle.disabled = !state.datasetId;
    resumeToggle.checked = Boolean(saved && saved === state.datasetId);
    const pending = saved && !resumeToggle.checked;
    $("resumeNotice").classList.toggle("is-hidden", !pending);
    if (pending) {
      $("resumeMessage").textContent = failed
        ? "The saved session could not be opened. Its link is unchanged. Reload to retry, or forget it."
        : "Reloading will open the previous session. Enable recovery here to replace its link.";
    }
  }

  function updateRecovery(enable) {
    const saved = savedLink();
    if (enable && saved && saved !== state.datasetId &&
        !window.confirm("Replace the previous recovery link with this session?")) {
      renderRecovery();
      return;
    }
    try {
      if (enable && state.datasetId) window.sessionStorage.setItem(recoveryKey, state.datasetId);
      else window.sessionStorage.removeItem(recoveryKey);
    } catch {
      toast("This browser cannot update tab storage. Download your work before reloading.", "warn");
    }
    renderRecovery();
  }
  resumeToggle.addEventListener("change", () => updateRecovery(resumeToggle.checked));
  $("forgetResume").addEventListener("click", () => updateRecovery(false));

  function applyPayload(payload, resetPage = false) {
    invalidatePage();
    state.previewVersion++;
    state.pendingPreviewParams = null;
    $("previewModal").classList.remove("open");
    if (!state.payload) {
      $("emptyImport").classList.add("is-hidden");
      for (const id of ["datasetMetrics", "datasetWorkbench", "recommendationsSection", "sessionChip"]) {
        $(id).classList.remove("is-hidden");
      }
      $("compareModalBtn").disabled = false;
    }
    state.payload = payload;
    if (state.datasetId !== payload.dataset_id) {
      $("conflictKeySelect").value = "";
      $("extraKeys").innerHTML = "";
      $("keyDetails").open = false;
    }
    state.datasetId = payload.dataset_id;
    renderRecovery();
    state.filename = payload.filename || state.filename;
    if (resetPage) {
      state.page = 1;
      state.sortCol = null;
      state.searchQuery = "";
      state.filterMode = "all";
      state.colFilter = "all";
      $("searchInput").value = "";
      $("filterModeSelect").value = "all";
      $("colFilterSelect").value = "all";
    }
    if (!payload.profile.columns.some((col) => col.name === state.sortCol)) {
      state.sortCol = null;
      state.sortDir = "asc";
    }
    state.currentPageData = null;
    $("crumbFilename").textContent = state.filename;
    $("sessionIdBadge").textContent = state.datasetId;

    renderImportDiag(payload.profile);
    renderKPIs(payload.profile);
    renderSelectors(payload.profile);
    const first = payload.profile.preview;
    if (state.page === 1 && state.pageSize === first.page_size && !state.sortCol &&
        !state.searchQuery.trim() && state.filterMode === "all") {
      renderTable(payload.profile, first);
      state.pageReady = true;
    } else {
      // Never display the unfiltered response underneath active filters.
      $("tableHead").innerHTML = "";
      $("tableBody").innerHTML = "";
      $("tableFooterInfo").textContent = "";
      loadRowsPage(state.page);
    }
    renderHeatmap(payload.profile);
    renderCharts(payload.profile);
    renderAudit(payload);
    renderRecommendations(payload.profile);
  }

  // Backend Calls
  async function loadLocalFilePath(rawPath) {
    const clean = String(rawPath || "").trim();
    if (!clean) return toast("Enter a file path or click Browse…", "warn");
    setLoading(true);
    try {
      const res = await apiFetch("/api/load-path", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ path: clean, encoding: $("encodingSelect").value || "auto", raw_text: true }),
      });
      const payload = await res.json();
      $("localPathModal").classList.remove("open");
      applyPayload(payload, true);
      toast(payload.message || "Loaded file from disk", "success");
    } catch (err) {
      toast(err.message, "error");
    } finally {
      setLoading(false);
    }
  }

  async function pickLocalFileDialog() {
    try {
      const res = await apiFetch("/api/pick-file", { method: "POST" });
      const data = await res.json();
      if (!data.cancelled && data.path) {
        $("localPathInput").value = data.path;
      }
    } catch (err) {
      toast(err.message, "error");
    }
  }

  async function uploadFile(file) {
    if (!file) return;
    const form = new FormData();
    form.append("file", file);
    form.append("encoding", $("encodingSelect").value || "auto");
    form.append("raw_text", "true");
    setLoading(true);
    toast(`Streaming '${file.name}' to DuckDB…`, "info");
    try {
      const res = await apiFetch("/api/upload", { method: "POST", body: form });
      const payload = await res.json();
      applyPayload(payload, true);
      toast(payload.message || `Loaded ${file.name}`, "success");
    } catch (err) {
      toast(err.message, "error");
    } finally {
      setLoading(false);
      $("fileInput").value = "";
    }
  }

  async function redecodeCsv(encoding) {
    if (!state.datasetId) return;
    const previous = state.payload.profile.import_info?.encoding_requested || "auto";
    if (state.payload.can_undo && !window.confirm("Changing encoding reloads the CSV and clears your edits and undo history. Continue?")) {
      $("encodingSelect").value = previous;
      return;
    }
    setLoading(true);
    try {
      const res = await apiFetch(`/api/redecode/${encodeURIComponent(state.datasetId)}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ encoding, expected_revision: state.payload.revision }),
      });
      const payload = await res.json();
      applyPayload(payload, true);
      toast(payload.message, "success");
    } catch (err) {
      $("encodingSelect").value = previous;
      toast(err.message, "error");
    } finally {
      setLoading(false);
    }
  }

  function requestAction(body, forcePreview = false) {
    const act = String(body.action || "").toLowerCase();
    const previewOn = forcePreview || act === "apply-suggestions" || $("previewFirstToggle").checked;
    if (act === "toggle-highlight" || !previewOn) return commitCleanAction(body);
    return openDryRunPreview(body);
  }

  async function openDryRunPreview(body) {
    if (!state.datasetId) return;
    const version = ++state.previewVersion;
    const expected_revision = body.expected_revision ?? state.payload.revision;
    setLoading(true);
    try {
      const res = await apiFetch(`/api/preview/${encodeURIComponent(state.datasetId)}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ...body, expected_revision }),
      });
      const prev = await res.json();
      if (version !== state.previewVersion) return;
      checkRevision(prev);
      state.pendingPreviewParams = { ...body, expected_revision: prev.revision ?? expected_revision };
      renderPreviewModal(prev);
      $("previewModal").classList.add("open");
    } catch (err) {
      toast(err.message, "error");
    } finally {
      setLoading(false);
    }
  }

  function renderPreviewModal(prev) {
    const imp = prev.impacts || {};
    const bodyEl = $("previewModalBody");
    const diffs = prev.diff_rows || [];
    const fWarns = prev.formula_warnings || [];
    const tWarns = prev.type_warnings || [];
    const findings = prev.findings || [];

    let html = `
      <div class="op-note"><strong>${escapeHtml(prev.summary || "Preview")}</strong></div>
      <div class="impact-strip">
        <div class="impact-box"><div class="impact-lbl">Rows after</div><div class="impact-val">${Number(imp.rows_after ?? 0).toLocaleString()}</div></div>
        <div class="impact-box"><div class="impact-lbl">Rows removed</div><div class="impact-val">${Number(imp.rows_removed ?? 0).toLocaleString()}</div></div>
        <div class="impact-box"><div class="impact-lbl">Cols removed</div><div class="impact-val">${Number(imp.cols_removed ?? 0).toLocaleString()}</div></div>
        <div class="impact-box"><div class="impact-lbl">Cells edited</div><div class="impact-val">${Number(imp.cells_modified ?? 0).toLocaleString()}</div></div>
      </div>`;

    if (tWarns.length) {
      html += `<div class="warn-box"><strong>Details &amp; Notices:</strong><br/>${tWarns.map(escapeHtml).join("<br/>")}</div>`;
    }
    if (fWarns.length) {
      html += `<div class="warn-box"><strong>Spreadsheet formula text detected:</strong> Non-numeric text starting with <code>=</code>, <code>+</code>, <code>-</code>, or <code>@</code> exists (e.g. <code>${escapeHtml(fWarns[0].example)}</code> in <em>${escapeHtml(fWarns[0].column)}</em>). Numeric values like <code>-5</code> are safe. Enable "Neutralize text formulas" in Export if opening in Excel.</div>`;
    }
    if (findings.length) {
      html += `<table class="studio-table"><thead><tr><th>Validation Rule</th><th>Mode</th><th>Violations</th></tr></thead><tbody>` +
        findings.map((f) => `<tr><td>${escapeHtml(f.description)}</td><td>${escapeHtml(f.mode)}</td><td>${Number(f.violations).toLocaleString()}</td></tr>`).join("") +
        `</tbody></table>`;
    }

    if (diffs.length) {
      if (diffs.length >= 25) html += '<div class="op-note">Showing up to 25 changed rows. Totals cover the entire dataset.</div>';
      html += `<table class="studio-table"><thead><tr><th>Row #</th><th>Changes (before → after)</th></tr></thead><tbody>` +
        diffs.map((r) => {
          const chHtml = Object.entries(r.changes || {}).map(([col, ch]) =>
            `<div><strong>${escapeHtml(col)}:</strong> <mark class="diff-mark">${escapeHtml(ch.before ?? "NULL")} → ${escapeHtml(ch.after ?? "NULL")}</mark></div>`
          ).join("");
          return `<tr><td class="mono">${Number(r.__row_num__).toLocaleString()}</td><td>${chHtml}</td></tr>`;
        }).join("") +
        `</tbody></table>`;
    } else if (!tWarns.length && !findings.length) {
      html += `<div class="op-note">No individual row cell changes to show (or action has zero impact).</div>`;
    }

    if (imp.rows_after === 0) {
      html = '<div class="warn-box" role="alert">This would remove every row. Adjust the rule or select fewer columns.</div>' + html;
      state.pendingPreviewParams = null;
    }
    bodyEl.innerHTML = html;
    const hasChanges = prev.has_changes !== undefined
      ? Boolean(prev.has_changes)
      : (imp.rows_removed > 0 || imp.cols_removed > 0 || imp.cols_added > 0 || imp.types_changed > 0 || imp.cells_modified > 0 || findings.length > 0);
    const flagOnly = findings.length > 0 && findings.every((finding) => finding.mode === "flag");
    $("confirmApplyPreviewBtn").disabled = imp.rows_after === 0 || (!hasChanges && !flagOnly);
    $("downloadPreviewCsvBtn").disabled = !hasChanges || flagOnly || imp.rows_after === 0;
  }

  async function commitCleanAction(body) {
    if (!state.datasetId) return;
    setLoading(true);
    try {
      const res = await apiFetch(`/api/clean/${encodeURIComponent(state.datasetId)}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ expected_revision: state.payload.revision, ...body }),
      });
      const payload = await res.json();
      applyPayload(payload);
      toast(payload.message || "Transformation applied", "success");
    } catch (err) {
      toast(err.message, "error");
    } finally {
      setLoading(false);
    }
  }

  async function commitSafeSuggestions(revision) {
    if (!state.datasetId) return;
    setLoading(true);
    try {
      const query = revision == null ? "" : `?expected_revision=${encodeURIComponent(revision)}`;
      const res = await apiFetch(`/api/apply-suggestions/${encodeURIComponent(state.datasetId)}${query}`, { method: "POST" });
      const payload = await res.json();
      applyPayload(payload);
      toast(payload.message || "Safe fixes applied", "success");
    } catch (err) {
      toast(err.message, "error");
    } finally {
      setLoading(false);
    }
  }

  async function runUndoRedoRestore(kind) {
    if (!state.datasetId) return;
    setLoading(true);
    try {
      const revision = state.payload.revision;
      const query = revision == null ? "" : `?expected_revision=${encodeURIComponent(revision)}`;
      const res = await apiFetch(`/api/${kind}/${encodeURIComponent(state.datasetId)}${query}`, { method: "POST" });
      const payload = await res.json();
      applyPayload(payload);
      toast(payload.message, "info");
    } catch (err) {
      toast(err.message, "error");
    } finally {
      setLoading(false);
    }
  }

  // Ticket-authenticated streaming download (zero browser RAM buffering!)
  async function exportDataset(format, previewParams = null) {
    if (!state.datasetId) return toast("No dataset loaded.", "warn");
    if (!state.apiOnline) return toast("Backend offline — cannot export.", "error");
    const neutralize = Boolean($("neutralizeFormulasCheck")?.checked);
    if (!neutralize && ["csv", "xlsx"].includes(format) &&
        !window.confirm("Spreadsheet formula protection is off. Only open unprotected data from a trusted source. Continue?")) return;
    const dataset = state.datasetId;
    try {
      const res = await apiFetch(`/api/export-ticket/${encodeURIComponent(state.datasetId)}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          format, neutralize_formulas: neutralize, preview_params: previewParams,
          expected_revision: previewParams?.expected_revision ?? state.payload.revision,
        }),
      });
      const { ticket } = await res.json();
      if (state.datasetId !== dataset) return;
      const a = document.createElement("a");
      a.href = `${API_BASE}/api/export/${encodeURIComponent(state.datasetId)}?format=${encodeURIComponent(format)}&ticket=${encodeURIComponent(ticket)}`;
      a.download = "";
      document.body.appendChild(a);
      a.click();
      a.remove();
      toast(`Requested .${format} export. Check your browser's downloads for completion.`, "info");
    } catch (err) {
      toast(err.message, "error");
    }
  }

  async function copyCurrentCsv() {
    if (!state.pageReady) return toast("Wait for the current page to load.", "warn");
    const cols = visibleColumns(state.payload.profile).map((col) => col.name);
    if (!cols.length || !state.currentPageData.rows.length) return toast("No visible cells to copy.", "warn");
    const version = state.pageVersion;
    const filter = state.colFilter;
    const neutralize = $("neutralizeFormulasCheck").checked;
    try {
      // The grid preview truncates long cells. Request the same page at full precision.
      const res = await apiFetch(rowsUrl(state.page, true));
      const page = await res.json();
      if (version !== state.pageVersion || filter !== state.colFilter || neutralize !== $("neutralizeFormulasCheck").checked) {
        return toast("The page changed. Copy again.", "warn");
      }
      checkRevision(page);
      const rows = page.rows;
      if (rows.length !== state.currentPageData.rows.length ||
          rows.some((row, i) => String(row.__row_num__) !== String(state.currentPageData.rows[i].__row_num__))) {
        return toast("The page changed. Refresh before copying.", "warn");
      }
      const esc = (value) => {
        let s = String(value ?? "");
        const numeric = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:e[+-]?\d+)?$/i.test(s.trim()) && Number.isFinite(Number(s));
        if (neutralize && !numeric && /^\s*[=+@\t\r\n-]/.test(s)) s = "'" + s;
        return /[",\n\r]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s;
      };
      const csv = [cols.map(esc).join(","), ...rows.map((row) => cols.map((col) => esc(row[col])).join(","))].join("\r\n");
      await navigator.clipboard.writeText(csv);
      toast(`Copied ${rows.length} visible page rows as CSV`, "success");
    } catch (err) {
      toast(err.name === "NotAllowedError" ? "Clipboard access denied by browser" : err.message, "warn");
    }
  }

  // Studio Modal Helpers (Skipped rows, Key Conflicts, Column Rules, Validation, Compare, Recipe)
  function openStudioModal(title, bodyHtml, footHtml) {
    $("studioModalTitle").textContent = title;
    $("studioModalBody").innerHTML = bodyHtml;
    $("studioModalFoot").innerHTML = footHtml;
    $("studioModal").classList.add("open");
  }

  function closeStudioModal() {
    $("studioModal").classList.remove("open");
  }

  function openRejectsModal() {
    const info = state.payload?.profile?.import_info;
    const sample = info?.rejects_sample || [];
    const body = sample.length
      ? `<div class="op-note">Showing up to 20 of ${Number(info.rejects_count).toLocaleString()} skipped malformed CSV lines:</div>
         <table class="studio-table"><thead><tr><th>Line</th><th>Error</th><th>Raw line</th></tr></thead><tbody>` +
        sample.map((r) => `<tr><td class="mono">${r.line ?? "—"}</td><td>${escapeHtml(r.error_type)}</td><td class="mono">${escapeHtml(r.csv_line)}</td></tr>`).join("") +
        `</tbody></table>`
      : `<div class="op-note">No malformed rows recorded.</div>`;
    openStudioModal("Skipped malformed CSV rows", body, `<button type="button" class="btn btn-sm" id="studioOkBtn">Close</button>`);
    $("studioOkBtn").addEventListener("click", closeStudioModal);
  }

  function extraKeys() {
    return Array.from($("extraKeys").querySelectorAll("input:checked"), input => input.value);
  }

  function renderKeyOptions() {
    const primary = $("conflictKeySelect").value;
    const selected = new Set(extraKeys());
    const columns = (state.payload?.profile.columns || []).filter(col => col.name !== primary);
    $("keyDetails").classList.toggle("is-hidden", !primary || !columns.length);
    $("extraKeys").innerHTML = primary ? columns.map(({ name }) =>
      '<label><input type="checkbox" value="' + escapeHtml(name) + '"' +
      (selected.has(name) ? ' checked' : '') + '>' + escapeHtml(name) + '</label>'
    ).join("") : "";
  }

  $("conflictKeySelect").addEventListener("change", renderKeyOptions);

  async function openConflictsModal() {
    const primary = $("conflictKeySelect").value;
    const keys = [primary, ...extraKeys()];
    const keyCol = keys.join(" + ");
    const current = state.payload;
    if (!primary) return toast("Select a key column first.", "warn");
    setLoading(true);
    try {
      const res = await apiFetch(`/api/conflicts/${encodeURIComponent(state.datasetId)}`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ key_columns: keys }),
      });
      const data = await res.json();
      if (state.payload !== current) return;
      checkRevision(data);
      if (!data.groups.length) {
        toast(`No conflicting records found for key '${keyCol}'`, "info");
        return;
      }
      const remaining = data.total_conflict_groups - data.groups.length;
      const body = `<div class="op-note">Showing ${data.groups.length} of ${data.total_conflict_groups} conflicting groups for <strong>${escapeHtml(keyCol)}</strong>. Choose a record to keep. Unselected groups stay unchanged.${remaining > 0 ? " Reopen Conflicts after applying to review the remaining groups." : ""}</div>` +
        '<label class="conflict-reason">Reason for the selected records<select id="conflictReason" class="ctrl" aria-describedby="reasonError" required>' +
        '<option value="">Choose a reason</option><option value="verified">Verified against another record</option>' +
        '<option value="complete">More complete information</option><option value="latest">Most recent information</option>' +
        '<option value="source">Preferred source</option></select><span role="alert" id="reasonError"></span></label>' +
        data.groups.map((grp, gIdx) => {
          const cols = (data.columns || []).filter((col, i) => i < 6 || grp.records.some((r) => r[col] !== grp.records[0][col]));
          const rowsHtml = grp.records.map((rec) => {
            const summary = cols.map((c) => `${c}: ${rec[c] ?? "NULL"}`).join(" · ");
            const rowNumber = Number(rec.__row_num__);
            return `<label class="export-check"><input type="radio" name="conf_${gIdx}" value="${rowNumber}"/> <span class="mono">Row ${rowNumber}</span> - ${escapeHtml(summary)}</label>`;
          }).join("");
          return `<div class="conflict-card" data-gkey="${escapeHtml(grp.group_key)}"><div class="conflict-head">${escapeHtml(grp.key_label)} (${grp.count} rows)</div>${rowsHtml}</div>`;
        }).join("");

      openStudioModal(
        "Duplicate Key Conflict Review",
        body,
        `<button type="button" class="btn btn-sm" id="confCancelBtn">Cancel</button>
         <button type="button" class="btn btn-dark btn-sm" id="confApplyBtn">Preview resolution</button>`
      );
      $("confCancelBtn").addEventListener("click", closeStudioModal);
      const reason = $("conflictReason");
      reason.addEventListener("change", () => { $("reasonError").textContent = ""; });
      $("confApplyBtn").addEventListener("click", () => {
        const choices = {};
        const fingerprints = {};
        document.querySelectorAll(".conflict-card").forEach((card, gIdx) => {
          const checked = card.querySelector(`input[name="conf_${gIdx}"]:checked`);
          if (checked) {
            choices[card.dataset.gkey] = Number(checked.value);
            fingerprints[card.dataset.gkey] = data.groups[gIdx].fingerprint;
          }
        });
        if (!Object.keys(choices).length) return toast("Choose at least one record to keep.", "warn");
        if (!reason.value) {
          $("reasonError").textContent = "Choose a reason before previewing the selected records.";
          reason.focus();
          return;
        }
        closeStudioModal();
        if (current !== state.payload) return toast("The dataset changed. Review conflicts again.", "warn");
        requestAction({ action: "resolve-conflicts", key_columns: keys, conflict_reason: reason.value,
          choices, group_fingerprints: fingerprints, expected_revision: data.revision }, true);
      });
    } catch (err) {
      toast(err.message, "error");
    } finally {
      setLoading(false);
    }
  }

  function openColumnRulesModal() {
    const cols = state.payload?.profile?.columns || [];
    if (!cols.length) return;
    const rowsHtml = cols.map((c, idx) => `
      <tr data-col-idx="${idx}" data-col-name="${escapeHtml(c.name)}">
        <td><strong>${escapeHtml(c.name)}</strong><div class="op-note">${escapeHtml(c.display_type)}</div></td>
        <td>
          <select class="ctrl cr-missing">
            <option value="inherit">Inherit</option>
            <option value="mean">Mean</option>
            <option value="median">Median</option>
            <option value="mode">Mode</option>
            <option value="custom">Custom</option>
            <option value="drop">Drop row</option>
          </select>
          <input type="text" class="ctrl cr-custom is-hidden" placeholder="Custom value" />
        </td>
        <td>
          <select class="ctrl cr-case">
            <option value="keep">Keep</option>
            <option value="lower">lower</option>
            <option value="upper">UPPER</option>
            <option value="title">Title</option>
          </select>
        </td>
        <td>
          <label class="export-check"><input type="checkbox" class="cr-trim" /> Trim</label>
          <label class="export-check"><input type="checkbox" class="cr-ph" /> Norm N/A</label>
          <label class="export-check"><input type="checkbox" class="cr-cur" /> Strip $/,</label>
        </td>
        <td>
          <input type="text" class="ctrl cr-find" placeholder="Find" />
          <input type="text" class="ctrl cr-rep" placeholder="Replace" />
          <label class="export-check"><input type="checkbox" class="cr-regex" /> Regex</label>
        </td>
        <td><input type="text" class="ctrl cr-rename" value="${escapeHtml(c.name)}" /></td>
      </tr>`).join("");

    openStudioModal(
      "Per-Column Rules Matrix",
      `<div class="heatmap-scroll"><table class="studio-table"><thead><tr><th>Column</th><th>Missing</th><th>Case</th><th>Text Flags</th><th>Find / Replace</th><th>Rename</th></tr></thead><tbody>${rowsHtml}</tbody></table></div>`,
      `<button type="button" class="btn btn-sm" id="crCancelBtn">Cancel</button>
       <button type="button" class="btn btn-dark btn-sm" id="crPreviewBtn">Preview column rules</button>`
    );

    $("studioModalBody").querySelectorAll(".cr-missing").forEach((sel) => {
      sel.addEventListener("change", () => {
        const inp = sel.parentElement.querySelector(".cr-custom");
        inp.classList.toggle("is-hidden", sel.value !== "custom");
      });
    });
    $("crCancelBtn").addEventListener("click", closeStudioModal);
    $("crPreviewBtn").addEventListener("click", () => {
      const column_rules = Object.create(null);
      $("studioModalBody").querySelectorAll("tr[data-col-name]").forEach((tr) => {
        const name = tr.dataset.colName;
        const missing = tr.querySelector(".cr-missing").value;
        const custom_value = tr.querySelector(".cr-custom").value;
        const kase = tr.querySelector(".cr-case").value;
        const trim = tr.querySelector(".cr-trim").checked;
        const normalize_placeholders = tr.querySelector(".cr-ph").checked;
        const strip_currency = tr.querySelector(".cr-cur").checked;
        const find = tr.querySelector(".cr-find").value;
        const replace = tr.querySelector(".cr-rep").value;
        const regex = tr.querySelector(".cr-regex").checked;
        const rename = tr.querySelector(".cr-rename").value.trim();
        if (missing !== "inherit" || kase !== "keep" || trim || normalize_placeholders || strip_currency || find || (rename && rename !== name)) {
          column_rules[name] = { missing, custom_value, case: kase, trim, normalize_placeholders, strip_currency, find, replace, regex, rename };
        }
      });
      closeStudioModal();
      requestAction({ action: "column-rules", column_rules }, true);
    });
  }

  function openValidationModal() {
    const cols = (state.payload?.profile?.columns || []).map((c) => c.name);
    const opts = cols.map((c) => `<option value="${escapeHtml(c)}">${escapeHtml(c)}</option>`).join("");
    const body = `
      <div class="op-note">Define conditional (<code>IF...THEN</code>) or numeric bounds invariants:</div>
      <div class="param-grid">
        <label class="param-label">Rule type
          <select class="ctrl" id="valKindSel"><option value="bounds">Numeric Bounds</option><option value="requires">Conditional Requires</option></select>
        </label>
        <label class="param-label">On violation
          <select class="ctrl" id="valModeSel"><option value="flag">Flag only</option><option value="drop">Drop violating rows</option><option value="blank">Set target to NULL</option></select>
        </label>
      </div>
      <div id="valBoundsBox" class="param-grid">
        <label class="param-label">Column <select class="ctrl" id="valBoundCol">${opts}</select></label>
        <label class="param-label">Min / Max
          <div class="op-row flex-nowrap">
            <input type="number" class="ctrl" id="valMinInp" placeholder="Min" step="any" />
            <input type="number" class="ctrl" id="valMaxInp" placeholder="Max" step="any" />
          </div>
        </label>
      </div>
      <div id="valReqBox" class="param-grid is-hidden">
        <label class="param-label">IF column <select class="ctrl" id="valWhenCol">${opts}</select></label>
        <label class="param-label">Condition
          <div class="op-row flex-nowrap">
            <select class="ctrl" id="valWhenOp"><option value="nonblank">Is non-blank</option><option value="equals">Equals</option></select>
            <input type="text" class="ctrl" id="valWhenVal" placeholder="Value" />
          </div>
        </label>
        <label class="param-label">THEN required <select class="ctrl" id="valThenCol">${opts}</select></label>
      </div>`;

    openStudioModal(
      "Conditional & Bounds Validation",
      body,
      `<button type="button" class="btn btn-sm" id="valCancelBtn">Cancel</button>
       <button type="button" class="btn btn-dark btn-sm" id="valRunBtn">Preview validation</button>`
    );

    $("valKindSel").addEventListener("change", (e) => {
      const isReq = e.target.value === "requires";
      $("valBoundsBox").classList.toggle("is-hidden", isReq);
      $("valReqBox").classList.toggle("is-hidden", !isReq);
      const mode = $("valModeSel");
      if (isReq && mode.value === "blank") mode.value = "flag";
      mode.querySelector('option[value="blank"]').disabled = isReq;
    });
    $("valCancelBtn").addEventListener("click", closeStudioModal);
    $("valRunBtn").addEventListener("click", () => {
      const kind = $("valKindSel").value;
      const mode = $("valModeSel").value;
      const rule = kind === "bounds"
        ? { kind, mode, col: $("valBoundCol").value, min_val: $("valMinInp").value || null, max_val: $("valMaxInp").value || null }
        : { kind, mode, when_col: $("valWhenCol").value, when_op: $("valWhenOp").value, when_val: $("valWhenVal").value, then_col: $("valThenCol").value };
      closeStudioModal();
      requestAction({ action: "validate-rules", rules: [rule] }, true);
    });
  }

  function openCompareModal() {
    const cols = (state.payload?.profile?.columns || []).map((c) => c.name);
    const body = `
      <div class="op-note">Compare current dataset against a second CSV/Parquet/JSON/XLSX file without modifying either dataset:</div>
      <input type="file" class="ctrl" id="compareFileInput" accept=".csv,.parquet,.json,.jsonl,.ndjson,.xlsx" />
      <label class="param-label">Optional unique key column(s), comma-separated (blank = whole-row comparison)
        <input type="text" class="ctrl mono" id="compareKeysInput" placeholder="e.g. ${escapeHtml(cols[0] || "OrderID")}" />
      </label>
      <div id="compareResultBox"></div>`;

    openStudioModal(
      "Dataset Compare",
      body,
      `<button type="button" class="btn btn-sm" id="cmpCloseBtn">Close</button>
       <button type="button" class="btn btn-dark btn-sm" id="cmpRunBtn">Run comparison</button>`
    );
    $("cmpCloseBtn").addEventListener("click", closeStudioModal);
    $("cmpRunBtn").addEventListener("click", async () => {
      const f = $("compareFileInput").files[0];
      if (!f) return toast("Select a second file to compare.", "warn");
      const form = new FormData();
      form.append("file", f);
      form.append("key_columns", $("compareKeysInput").value.trim());
      setLoading(true);
      try {
        const res = await apiFetch(`/api/compare/${encodeURIComponent(state.datasetId)}`, { method: "POST", body: form });
        const d = await res.json();
        let html = `
          <div class="impact-strip">
            <div class="impact-box"><div class="impact-lbl">Current rows</div><div class="impact-val">${Number(d.rows_current).toLocaleString()}</div></div>
            <div class="impact-box"><div class="impact-lbl">Other rows</div><div class="impact-val">${Number(d.rows_other).toLocaleString()}</div></div>
            <div class="impact-box"><div class="impact-lbl">Only current / other</div><div class="impact-val">${Number(d.only_in_current ?? 0).toLocaleString()} / ${Number(d.only_in_other ?? 0).toLocaleString()}</div></div>
            <div class="impact-box"><div class="impact-lbl">Changed rows</div><div class="impact-val">${Number(d.changed_rows ?? 0).toLocaleString()}</div></div>
          </div>`;
        if ((d.cols_only_current && d.cols_only_current.length) || (d.cols_only_other && d.cols_only_other.length)) {
          html += `<div class="op-note">Schema diffs — only in current: ${escapeHtml((d.cols_only_current || []).join(", ") || "none")} · only in other: ${escapeHtml((d.cols_only_other || []).join(", ") || "none")}</div>`;
        }
        if (d.sample_diffs && d.sample_diffs.length) {
          html += `<table class="studio-table"><thead><tr><th>Key</th><th>Field diffs (current vs other)</th></tr></thead><tbody>` +
            d.sample_diffs.map((sd) => `<tr><td class="mono">${escapeHtml(sd.key)}</td><td>${Object.entries(sd.changes).map(([k, v]) => `<div><strong>${escapeHtml(k)}:</strong> ${escapeHtml(v.current)} vs ${escapeHtml(v.other)}</div>`).join("")}</td></tr>`).join("") +
            `</tbody></table>`;
        }
        $("compareResultBox").innerHTML = html;
      } catch (err) {
        toast(err.message, "error");
      } finally {
        setLoading(false);
      }
    });
  }

  async function openRecipeModal() {
    if (!state.datasetId) return;
    try {
      const res = await apiFetch(`/api/recipe/${encodeURIComponent(state.datasetId)}`);
      const code = await res.text();
      openStudioModal(
        "Python pandas Recipe",
        `<p class="warn-box">This script can include private file names, keys and replacement values. Review it before sharing or running.</p><pre class="recipe-pre" id="recipeCodePre">${escapeHtml(code)}</pre>`,
        `<button type="button" class="btn btn-sm" id="recCloseBtn">Close</button>
         <button type="button" class="btn btn-dark btn-sm" id="recCopyBtn">Copy script</button>`
      );
      $("recCloseBtn").addEventListener("click", closeStudioModal);
      $("recCopyBtn").addEventListener("click", async () => {
        await navigator.clipboard.writeText(code);
        toast("Copied pandas script", "success");
      });
    } catch (err) {
      toast(err.message, "error");
    }
  }

  async function downloadJsonEndpoint(path, filename) {
    try {
      const res = await apiFetch(path);
      const data = await res.json();
      const blob = new Blob([JSON.stringify(data, null, 2)], { type: "application/json" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = filename;
      document.body.appendChild(a);
      a.click();
      a.remove();
      URL.revokeObjectURL(url);
      toast(`Requested ${filename}. Check your browser's downloads for completion.`, "info");
    } catch (err) {
      toast(err.message, "error");
    }
  }

  // Bindings
  document.querySelectorAll(".op-section .op-trigger").forEach((btn) => {
    btn.addEventListener("click", () => btn.closest(".op-section").classList.toggle("collapsed"));
  });

  $("toggleRecsBtn").addEventListener("click", () => {
    const panel = $("recommendationsSection");
    panel.classList.toggle("collapsed");
    $("toggleRecsBtn").textContent = panel.classList.contains("collapsed") ? "Expand" : "Collapse";
  });

  $("applyAllSuggestionsBtn").addEventListener("click", () => requestAction({ action: "apply-suggestions" }));
  $("runSafeFixesTopBtn").addEventListener("click", () => requestAction({ action: "apply-suggestions" }));
  $("jumpChartsBtn").addEventListener("click", () => $("analyticsSection").scrollIntoView({ behavior: "smooth", block: "start" }));
  $("jumpRecsBtn").addEventListener("click", () => {
    $("recommendationsSection").classList.remove("collapsed");
    $("toggleRecsBtn").textContent = "Collapse";
    $("recommendationsSection").scrollIntoView({ behavior: "smooth", block: "start" });
  });

  $("encodingSelect").addEventListener("change", (e) => redecodeCsv(e.target.value));
  $("viewRejectsBtn").addEventListener("click", openRejectsModal);
  $("detectTypesBtn").addEventListener("click", () => requestAction({ action: "detect-types" }, true));
  $("openColRulesBtn").addEventListener("click", openColumnRulesModal);
  $("openValidationBtn").addEventListener("click", openValidationModal);
  $("compareModalBtn").addEventListener("click", openCompareModal);
  $("reviewConflictsBtn").addEventListener("click", openConflictsModal);

  // Drop controls
  $("dropColSelect").addEventListener("change", () => state.payload && renderDropCounts(state.payload.profile));
  $("dropColumnBtn").addEventListener("click", () => {
    const col = $("dropColSelect").value;
    if (!col) return toast("Choose a column to drop.", "warn");
    requestAction({ action: "drop-column", columns: [col] });
  });
  $("cleanSentinelsBtn").addEventListener("click", () => {
    const col = $("dropColSelect").value;
    requestAction({ action: "clean-sentinels", columns: col ? [col] : null });
  });
  $("dropNullRowsBtn").addEventListener("click", () => {
    const col = $("dropColSelect").value;
    requestAction({ action: "drop-null-rows", columns: col ? [col] : null });
  });
  $("dropInvalidRowsBtn").addEventListener("click", () => {
    const col = $("dropColSelect").value;
    requestAction({ action: "drop-invalid-rows", columns: col ? [col] : null, include_nulls: false });
  });
  $("dropHighNullColsBtn").addEventListener("click", () => {
    const thr = Number($("highNullThreshold").value) || 40;
    requestAction({ action: "drop-null-columns", null_threshold: thr });
  });

  // Missing values
  document.querySelectorAll("#missingStrategyGroup .chip-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll("#missingStrategyGroup .chip-btn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      state.missingStrategy = btn.dataset.strategy;
      $("missingSelectedLabel").textContent = `Method: ${btn.textContent}`;
      $("constantValueInput").classList.toggle("is-hidden", state.missingStrategy !== "impute-constant");
      $("applyMissingBtn").textContent = state.missingStrategy === "drop" ? "Drop rows" : "Apply";
    });
  });
  $("applyMissingBtn").addEventListener("click", () => {
    const col = $("missingColSelect").value;
    requestAction({ action: state.missingStrategy, columns: col ? [col] : null, constant_value: $("constantValueInput").value });
  });

  // Outliers
  document.querySelectorAll("#outlierMethodGroup .chip-btn").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll("#outlierMethodGroup .chip-btn").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      state.outlierMethod = btn.dataset.method;
      const isRange = state.outlierMethod === "range";
      $("outlierIqrZParams").classList.toggle("is-hidden", isRange);
      $("outlierRangeParams").classList.toggle("is-hidden", !isRange);
    });
  });
  function outlierParams(act) {
    const col = $("outlierColSelect").value;
    return {
      action: act,
      method: state.outlierMethod,
      columns: col ? [col] : null,
      iqr_factor: Number($("iqrFactorInput").value) || 1.5,
      z_threshold: Number($("zThresholdInput").value) || 3.0,
      range_min: $("rangeMinInput").value !== "" ? Number($("rangeMinInput").value) : null,
      range_max: $("rangeMaxInput").value !== "" ? Number($("rangeMaxInput").value) : null,
    };
  }
  $("outlierHighlightBtn").addEventListener("click", () => commitCleanAction(outlierParams("toggle-highlight")));
  $("outlierRemoveBtn").addEventListener("click", () => requestAction(outlierParams("remove")));
  $("outlierWinsorizeBtn").addEventListener("click", () => requestAction(outlierParams("winsorize")));

  // Scaling & Encoding
  $("oheBtn").addEventListener("click", () => {
    const col = $("featureColSelect").value;
    requestAction({ action: "one-hot-encode", columns: col ? [col] : null });
  });
  $("minmaxBtn").addEventListener("click", () => {
    const col = $("featureColSelect").value;
    requestAction({ action: "minmax", columns: col ? [col] : null });
  });
  $("zscoreScaleBtn").addEventListener("click", () => {
    const col = $("featureColSelect").value;
    requestAction({ action: "zscore", columns: col ? [col] : null });
  });

  // Text
  ["caseLowerBtn", "caseUpperBtn", "caseTitleBtn"].forEach((id) => {
    $(id).addEventListener("click", () => {
      ["caseLowerBtn", "caseUpperBtn", "caseTitleBtn"].forEach((x) => $(x).classList.remove("active"));
      $(id).classList.add("active");
      state.caseMode = $(id).dataset.case;
    });
  });
  $("trimTextBtn").addEventListener("click", () => {
    const col = $("textColSelect").value;
    requestAction({ action: "trim", columns: col ? [col] : null });
  });
  $("caseTextBtn").addEventListener("click", () => {
    const col = $("textColSelect").value;
    requestAction({ action: "case", case_mode: state.caseMode, columns: col ? [col] : null });
  });
  $("regexTextBtn").addEventListener("click", () => {
    const col = $("textColSelect").value;
    requestAction({
      action: "regex",
      regex_pattern: $("regexPatternInput").value.trim() || null,
      regex_replace: $("regexReplaceInput").value || "",
      columns: col ? [col] : null,
    });
  });

  // Dedup & cast
  $("dedupBtn").addEventListener("click", () => requestAction({ action: "deduplicate" }));
  $("castBtn").addEventListener("click", () => {
    const col = $("castColSelect").value;
    if (!col) return toast("Select a column to cast.", "warn");
    requestAction({ action: "cast-type", columns: [col], target_type: $("castTypeSelect").value });
  });
  $("fixNumericTextBtn").addEventListener("click", () => {
    const col = $("castColSelect").value;
    if (!col) return toast("Select a column first.", "warn");
    requestAction({ action: "fix-numeric-text", columns: [col] });
  });

  // Undo / Redo / Restore
  $("undoBtn").addEventListener("click", () => runUndoRedoRestore("undo"));
  $("redoBtn").addEventListener("click", () => runUndoRedoRestore("redo"));
  $("restoreOriginalBtn").addEventListener("click", () => runUndoRedoRestore("restore"));

  // Upload & Drag-drop
  $("uploadTriggerBtn").addEventListener("click", () => $("fileInput").click());
  $("fileInput").addEventListener("change", (e) => uploadFile(e.target.files[0]));
  $("chooseDatasetBtn").addEventListener("click", () => $("fileInput").click());

  for (const dropZone of [$("dropZonePanel"), $("emptyImport")]) {
    ["dragenter", "dragover"].forEach((ev) => dropZone.addEventListener(ev, (e) => { e.preventDefault(); dropZone.classList.add("drag-over"); }));
    ["dragleave", "drop"].forEach((ev) => dropZone.addEventListener(ev, (e) => { e.preventDefault(); dropZone.classList.remove("drag-over"); }));
    dropZone.addEventListener("drop", (e) => {
      const file = e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files[0];
      if (file) uploadFile(file);
    });
  }

  // Pagination
  $("pageFirstBtn").addEventListener("click", () => loadRowsPage(1));
  $("pagePrevBtn").addEventListener("click", () => loadRowsPage(state.page - 1));
  $("pageNextBtn").addEventListener("click", () => loadRowsPage(state.page + 1));
  $("pageLastBtn").addEventListener("click", () => loadRowsPage(state.totalPages));
  $("pageSizeSelect").addEventListener("change", (e) => {
    state.pageSize = Number(e.target.value) || 100;
    loadRowsPage(1);
  });
  $("pageJumpInput").addEventListener("keydown", (e) => {
    if (e.key === "Enter") loadRowsPage(Number(e.target.value) || 1);
  });

  // Local path modal
  const closePathModal = () => $("localPathModal").classList.remove("open");
  $("openPathModalBtn").addEventListener("click", () => {
    $("localPathModal").classList.add("open");
    $("localPathInput").focus();
  });
  $("browseDiskBtn").addEventListener("click", pickLocalFileDialog);
  $("closePathModalBtn").addEventListener("click", closePathModal);
  $("cancelPathBtn").addEventListener("click", closePathModal);
  $("localPathModal").addEventListener("click", (e) => { if (e.target === $("localPathModal")) closePathModal(); });
  $("confirmLoadPathBtn").addEventListener("click", () => loadLocalFilePath($("localPathInput").value));
  $("localPathInput").addEventListener("keydown", (e) => { if (e.key === "Enter") loadLocalFilePath($("localPathInput").value); });

  // Preview modal
  const closePreviewModal = () => { $("previewModal").classList.remove("open"); state.pendingPreviewParams = null; };
  $("closePreviewModalBtn").addEventListener("click", closePreviewModal);
  $("cancelPreviewBtn").addEventListener("click", closePreviewModal);
  $("previewModal").addEventListener("click", (e) => { if (e.target === $("previewModal")) closePreviewModal(); });
  $("confirmApplyPreviewBtn").addEventListener("click", () => {
    const p = state.pendingPreviewParams;
    closePreviewModal();
    if (!p) return;
    if (String(p.action || "").toLowerCase() === "apply-suggestions") return commitSafeSuggestions(p.expected_revision);
    return commitCleanAction(p);
  });
  $("downloadPreviewCsvBtn").addEventListener("click", () => {
    if (state.pendingPreviewParams) return exportDataset("csv", state.pendingPreviewParams);
  });

  // Studio modal
  $("closeStudioModalBtn").addEventListener("click", closeStudioModal);
  $("studioModal").addEventListener("click", (e) => { if (e.target === $("studioModal")) closeStudioModal(); });

  // Search, Row filter, Column filter
  $("searchInput").addEventListener("input", (e) => {
    state.searchQuery = e.target.value;
    invalidatePage();
    state.searchTimer = setTimeout(() => loadRowsPage(1), 260);
  });
  $("filterModeSelect").addEventListener("change", (e) => {
    state.filterMode = e.target.value;
    loadRowsPage(1);
  });
  $("colFilterSelect").addEventListener("change", (e) => {
    state.colFilter = e.target.value;
    if (state.pageReady) renderTable(state.payload.profile);
  });

  // Export dropdown & reproducibility exports
  $("exportMenuBtn").addEventListener("click", (e) => {
    e.stopPropagation();
    $("exportDropdown").classList.toggle("open");
  });
  $("exportDropdown").addEventListener("click", (e) => e.stopPropagation());
  document.querySelectorAll("#exportDropdown button[data-export]").forEach((btn) => {
    btn.addEventListener("click", () => {
      $("exportDropdown").classList.remove("open");
      exportDataset(btn.dataset.export);
    });
  });
  $("exportWorkflowBtn").addEventListener("click", () => {
    $("exportDropdown").classList.remove("open");
    if (!window.confirm("Workflows can contain file names, private keys and custom values. Save a private copy?")) return;
    if (state.datasetId) downloadJsonEndpoint(`/api/workflow/${encodeURIComponent(state.datasetId)}`, `${state.filename}.workflow.json`);
  });
  $("importWorkflowBtn").addEventListener("click", () => {
    $("exportDropdown").classList.remove("open");
    $("workflowFileInput").click();
  });
  $("workflowFileInput").addEventListener("change", async (e) => {
    const f = e.target.files[0];
    if (!f || !state.datasetId) return;
    try {
      const current = state.payload;
      const wf = JSON.parse(await f.text());
      if (current !== state.payload) return toast("The dataset changed. Select the workflow again.", "warn");
      if (!Array.isArray(wf?.steps)) throw new Error("Invalid workflow file.");
      if (!window.confirm(`Apply ${wf.steps.length} workflow steps to ${state.filename}? This can remove rows or columns. Review the file first.`)) return;
      setLoading(true);
      const res = await apiFetch(`/api/workflow/${encodeURIComponent(state.datasetId)}/apply`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ ...wf, expected_revision: current.revision }),
      });
      const payload = await res.json();
      applyPayload(payload);
      toast(payload.message || "Workflow replayed", "success");
    } catch (err) {
      toast(err.message, "error");
    } finally {
      setLoading(false);
      $("workflowFileInput").value = "";
    }
  });
  $("viewRecipeBtn").addEventListener("click", () => {
    $("exportDropdown").classList.remove("open");
    openRecipeModal();
  });
  $("exportAuditBtn").addEventListener("click", () => {
    $("exportDropdown").classList.remove("open");
    if (state.datasetId) downloadJsonEndpoint(`/api/audit/${encodeURIComponent(state.datasetId)}`, "Prep2Predict.audit.json");
  });
  document.addEventListener("click", () => $("exportDropdown").classList.remove("open"));
  $("copyCsvBtn").addEventListener("click", copyCurrentCsv);

  // Chart tabs
  document.querySelectorAll("#chartTabs .seg-tab").forEach((tab) => {
    tab.addEventListener("click", () => {
      document.querySelectorAll("#chartTabs .seg-tab").forEach((t) => t.classList.remove("active"));
      tab.classList.add("active");
      state.chartType = tab.dataset.chart;
      if (state.payload) {
        renderSelectors(state.payload.profile);
        renderCharts(state.payload.profile);
      }
    });
  });
  $("chartColX").addEventListener("change", () => state.payload && renderCharts(state.payload.profile));
  $("chartColY").addEventListener("change", () => state.payload && renderCharts(state.payload.profile));

  // Startup
  (async function init() {
    try {
      await apiFetch("/api/health");
      const saved = savedLink();
      if (saved) {
        try {
          const res = await apiFetch("/api/resume/" + encodeURIComponent(saved));
          const payload = await res.json();
          if (payload.dataset_id !== saved) throw new Error("Session mismatch");
          if (!state.payload) applyPayload(payload, true);
          return;
        } catch {
          renderRecovery(true);
          return;
        }
      }
    } catch (err) {
      setStatus(false);
      $("emptyHint").textContent = "Start the local server with run.bat and refresh this page.";
      $("recommendationsList").innerHTML = `<div class="rec-row"><span class="op-note">Offline mode — run <code class="mono">run.bat</code> and refresh.</span></div>`;
      $("tableBody").innerHTML = `<tr><td class="table-empty">Offline — start the local FastAPI server and refresh this page.</td></tr>`;
      toast(err.message, "error");
    }
  })();
})();
