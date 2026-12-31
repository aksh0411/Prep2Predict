// Exercise the production event handlers against synthetic DOM and HTTP responses.
// Run with node tests/ui-tests.cjs from the Prep2Predict directory.
const { test } = require("node:test");
const assert = require("node:assert/strict");
const vm = require("node:vm");
const fs = require("node:fs");
const path = require("node:path");
const source = fs.readFileSync(path.join(__dirname, "../static/app.js"), "utf8");
const flush = () => new Promise(resolve => setImmediate(resolve));

function page(text = "original", pageSize = 100) {
  return {
    page: 1, page_size: pageSize, total_pages: 1, total_rows: 1,
    columns: ["qty", "notes"], rows: [{ __row_num__: 1, qty: "-5", notes: text }],
  };
}

function payload() {
  return {
    dataset_id: "orders", revision: 7,
    profile: {
      shape: { rows: 1, cols: 2 }, missing_cells: 2, missing_rows: 1,
      columns: [{ name: "qty", display_type: "NUMBER", missing_count: 0 }, { name: "notes", display_type: "TEXT", missing_count: 1 }],
      numeric_columns: ["qty"], text_columns: ["notes"], preview: page(),
      suggestions: { items: [{ severity: "LOW", safe_auto: true }] },
    },
  };
}

async function fixture(live = null, upload = true) {
  const nodes = new Map();
  function element() {
    const events = {};
    const children = [];
    const classes = new Set();
    return {
      value: "", textContent: "", checked: false, children, dataset: {},
      get innerHTML() { return this.html || ""; },
      set innerHTML(value) { this.html = value; children.length = 0; },
      appendChild: child => children.push(child), querySelectorAll: () => [],
      classList: {
        add: name => classes.add(name), remove: name => classes.delete(name),
        toggle: (name, on) => on ? classes.add(name) : classes.delete(name),
        contains: name => classes.has(name),
      },
      setAttribute() {}, focus() {}, click() { if (this.href) ctx.downloadUrl = this.href; }, remove() {},
      addEventListener: (name, callback) => { events[name] = callback; },
      fire: (name = "click", event = {}) => events[name](event),
    };
  }
  function get(id) {
    if (!nodes.has(id)) nodes.set(id, element());
    return nodes.get(id);
  }
  const requests = [];
  let searchTimer;
  const ctx = {
    requests, get, change: (id, value) => {
      get(id).value = value;
      return get(id).fire("change", { target: get(id) });
    },
    search: (value) => {
      get("searchInput").fire("input", { target: { value } });
      return searchTimer();
    },
    response: () => payload(),
  };
  vm.runInNewContext(source, {
    AbortController, Headers, URLSearchParams, FormData, performance,
    setTimeout(fn, ms) { if (ms === 260) searchTimer = fn; },
    clearTimeout() { searchTimer = null; },
    window: { location: new URL(live?.origin || "http://127.0.0.1:8000/"), confirm: () => true },
    document: {
      createElement: element, getElementById: get, querySelectorAll: sel => ctx.cards && sel === ".conflict-card" ? ctx.cards : [],
      querySelector: () => live ? { getAttribute: () => live.token } : null, addEventListener() {}, body: element(),
    },
    navigator: { clipboard: { writeText: async text => { ctx.copied = text; } } },
    fetch: async (url, options) => {
      const req = { url: new URL(url), body: typeof options.body === "string" && JSON.parse(options.body), signal: options.signal };
      requests.push(req);
      if (live) {
        assert.equal(req.url.origin, live.origin);
        return fetch(url, options);
      }
      const body = await ctx.response(req);
      return { ok: true, json: async () => body };
    },
  });
  if (live) return ctx;
  await flush();
  if (!upload) return ctx;
  const file = new File(["qty,notes\n-5,original\n"], "fixture.csv", { type: "text/csv" });
  await get("fileInput").fire("change", { target: { files: [file] } });
  assert.match(get("tableBody").innerHTML, /original/);
  requests.length = 0;
  return ctx;
}

module.exports = { fixture };
if (require.main !== module) return;

test("startup checks connectivity without retrieving a dataset", async () => {
  const { requests, get } = await fixture(null, false);
  assert.deepEqual(requests.map(r => r.url.pathname), ["/api/health"]);
  assert.doesNotMatch(get("tableBody").innerHTML, /original|ORD-/);
  assert.equal(get("emptyImport").classList.contains("is-hidden"), false);
});

test("missing options show blank counts while actions use the original field name", async () => {
  const app = await fixture();
  const select = app.get("missingColSelect");
  assert.deepEqual(select.children.slice(1).map(opt => [opt.value, opt.textContent]),
    [["qty", "qty (0 blanks)"], ["notes", "notes (1 blank)"]]);
  select.value = "notes";
  app.get("previewFirstToggle").checked = true;
  await app.get("applyMissingBtn").fire();
  await flush();
  assert.deepEqual(app.requests[0].body.columns, ["notes"]);
});

test("safe fixes always preview, with the same revision on preview downloads and apply", async () => {
  const app = await fixture();
  const { get, requests } = app;
  app.response = req => {
    if (req.url.pathname.includes("/preview/")) return { has_changes: true, impacts: { rows_after: 1 }, revision: 7, payload: req.body };
    if (req.url.pathname.includes("/export-ticket/")) return { ticket: "test" };
    return payload();
  };
  assert.equal(get("previewFirstToggle").checked, false);
  for (const button of ["runSafeFixesTopBtn", "applyAllSuggestionsBtn"]) {
    await get(button).fire();
    const req = requests.at(-1);
    assert.equal(req.url.pathname, "/api/preview/orders");
    assert.equal(req.body.expected_revision, 7);
    assert.equal(get("downloadPreviewCsvBtn").disabled, false);
    await get("downloadPreviewCsvBtn").fire();
    assert.equal(requests.at(-1).body.preview_params.expected_revision, 7);
    await get("confirmApplyPreviewBtn").fire();
    assert.equal(requests.at(-1).url.pathname, "/api/apply-suggestions/orders");
    assert.equal(requests.at(-1).url.searchParams.get("expected_revision"), "7");
  }
});

test("new searches supersede old replies and active query survives undo", async () => {
  const app = await fixture();
  let finish;
  app.response = req => {
    if (req.url.pathname.includes("/undo/")) return payload();
    if (req.url.searchParams.get("search") === "A") return new Promise(done => { finish = done; });
    return page("AB", 50);
  };
  const old = app.search("A");
  await app.search("AB");
  assert.equal(app.requests[0].signal.aborted, true);
  finish(page("stale"));
  await old;
  assert.match(app.get("tableBody").innerHTML, /AB/);
  await app.get("undoBtn").fire();
  await flush();
  const query = app.requests.at(-1).url.searchParams;
  assert.equal(query.get("search"), "AB");
  assert.equal(query.get("page_size"), "50");
  assert.match(app.get("tableBody").innerHTML, /AB/);
});

test("clipboard follows column visibility, preserves long cells and neutralizes formula text", async () => {
  const app = await fixture();
  const longValue = "=DEMO" + "x".repeat(280) + ',a"\rb';
  app.response = () => page(longValue);
  app.get("neutralizeFormulasCheck").checked = true;
  app.change("colFilterSelect", "numeric");
  await app.get("copyCsvBtn").fire();
  assert.equal(app.requests[0].url.searchParams.get("for_copy"), "true");
  assert.equal(app.copied, "qty\r\n-5");
  app.change("colFilterSelect", "all");
  await app.get("copyCsvBtn").fire();
  assert.equal(app.copied, "qty,notes\r\n-5,\"'" + longValue.replace('"', '""') + '"');
  app.response = () => ({ ...page("confidential"), revision: 8 });
  await app.get("copyCsvBtn").fire();
  assert.doesNotMatch(app.copied, /confidential/);
});

test("counts use affected rows and highlight sends its column, range and thresholds", async () => {
  const app = await fixture();
  const { get } = app;
  assert.equal(get("dropNullRowsCount").textContent, 1);
  get("outlierColSelect").value = "qty";
  get("rangeMinInput").value = "0";
  get("iqrFactorInput").value = "2.5";
  await get("outlierHighlightBtn").fire();
  const body = app.requests.at(-1).body;
  assert.deepEqual(body.columns, ["qty"]);
  assert.equal(body.range_min, 0);
  assert.equal(body.iqr_factor, 2.5);
  assert.equal(body.expected_revision, 7);
});

test("reject stale previews and permit validation findings without cell edits", async () => {
  const app = await fixture();
  app.response = () => ({ revision: 8, has_changes: true });
  await app.get("detectTypesBtn").fire();
  assert.equal(app.get("previewModal").classList.contains("open"), false);
  app.response = () => ({ revision: 7, has_changes: false, findings: [{ mode: "flag", violations: 1 }] });
  app.get("openValidationBtn").fire();
  app.get("valRunBtn").fire();
  await flush();
  assert.equal(app.get("confirmApplyPreviewBtn").disabled, false);
  assert.equal(app.get("downloadPreviewCsvBtn").disabled, true);
  app.response = () => payload();
  await app.get("confirmApplyPreviewBtn").fire();
  assert.equal(app.requests.at(-1).body.expected_revision, 7);
});

test("review shows the differing fields and never preselects a conflict winner", async () => {
  const app = await fixture();
  app.response = () => ({
    revision: 7, total_conflict_groups: 41,
    columns: ["id", "a", "b", "c", "d", "e", "amount"],
    groups: [{ group_key: '["A"]', key_label: "A", count: 2,
      records: [{ __row_num__: 1, amount: "12" }, { __row_num__: 2, amount: "999" }] }],
  });
  app.get("conflictKeySelect").value = "id";
  await app.get("reviewConflictsBtn").fire();
  const html = app.get("studioModalBody").innerHTML;
  assert.match(html, /1 of 41/);
  assert.match(html, /amount: 999/);
  assert.doesNotMatch(html, /checked/);
  app.get("confApplyBtn").fire();
  assert.equal(app.requests.length, 1);
});

test("empty results disable both apply and preview download", async () => {
  const app = await fixture();
  app.get("previewFirstToggle").checked = true;
  app.response = () => ({ revision: 7, impacts: { rows_after: 0, rows_removed: 1 }, has_changes: true });
  await app.get("dedupBtn").fire();
  assert.equal(app.get("confirmApplyPreviewBtn").disabled, true);
  assert.equal(app.get("downloadPreviewCsvBtn").disabled, true);
  assert.match(app.get("previewModalBody").innerHTML, /remove every row/);
});

test("compound keys require a recorded reason before preview", async () => {
  const review = await fixture();
  review.response = () => ({
    revision:7, total_conflict_groups:1, columns:["qty","notes"],
    groups:[{group_key:'["1","x"]', fingerprint:"review-hash", count:2, records:[{__row_num__:1},{__row_num__:2}]}],
  });
  review.get("conflictKeySelect").value = "qty";
  review.get("extraKeys").querySelectorAll = () => [{value:"notes"}];
  await review.get("reviewConflictsBtn").fire();
  assert.deepEqual(review.requests[0].body.key_columns, ["qty","notes"]);
  review.cards = [{dataset:{gkey:'["1","x"]'},querySelector:()=>({value:"2"})}];
  review.get("confApplyBtn").fire();
  assert.equal(review.requests.length,1);
  assert.match(review.get("reasonError").textContent,/reason/);
  review.get("conflictReason").value = "verified";
  review.get("confApplyBtn").fire();
  await flush();
  assert.equal(review.requests[1].body.conflict_reason, "verified");
  assert.equal(review.requests[1].body.group_fingerprints['["1","x"]'], "review-hash");
  assert.deepEqual(review.requests[1].body.key_columns, ["qty","notes"]);
});
