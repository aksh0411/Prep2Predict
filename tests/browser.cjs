// Run "node tests/browser.cjs" with Node 22+, Chrome and the app's Python packages.
// Starts only loopback listeners, with a separate temporary Chrome profile and database.
"use strict";
const { spawn } = require("node:child_process");
const { once } = require("node:events");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { setTimeout: delay } = require("node:timers/promises");
const root = path.resolve(__dirname, "..");
const temp = fs.mkdtempSync(path.join(os.tmpdir(), "dcs-smoke-"));
const env = { ...process.env, TEMP: temp, TMP: temp, TMPDIR: temp };
const children = [];
const launch = (exe, args) => {
  const child = spawn(exe, args, { cwd: root, env, windowsHide: true });
  children.push(child);
  return child;
};

function waitForOutput(child, stream, pattern) {
  return new Promise((resolve, reject) => {
    let log = "";
    const timeout = setTimeout(() => done(new Error("Startup timed out. " + log.slice(-500))), 60000);
    const done = (err, output) => {
      clearTimeout(timeout);
      child.off("error", done);
      child.off("exit", onExit);
      stream.off("data", onData);
      if (err) reject(err); else resolve(output);
    };
    const onExit = code => done(new Error(`${path.basename(child.spawnfile)} startup failed (${code}). ${log.slice(-1000)}`));
    const onData = data => {
      log += data;
      const match = log.match(pattern);
      if (match) done(null, match[1]);
    };
    child.once("exit", onExit);
    child.once("error", done);
    stream.on("data", onData);
  });
}

// Evaluated only in this test's own clean, synthetic browser tab.
async function exercise() {
  const get = id => document.getElementById(id);
  const warnings = () => get("toastContainer").textContent.slice(-500);
  const check = (ok, name) => { if (!ok) throw new Error(name + " " + warnings()); };
  const wait = async (predicate, name) => {
    const end = performance.now() + 20000;
    while (!predicate()) {
      check(performance.now() < end, "Timed out waiting for " + name);
      await new Promise(resolve => setTimeout(resolve, 50));
    }
  };
  const preview = () => get("previewModal").classList.contains("open");
  const count = () => get("tableBody").querySelectorAll("tr").length;
  const ready = () => !get("mainApp").classList.contains("loading-state");
  const rows = n => ready() && get("kpiDimension").textContent === n + " × 3" && count() === n;
  const click = id => {
    check(get(id) && !get(id).disabled, "Disabled or missing " + id);
    get(id).click();
  };

  await wait(() => get("mainApp") && ready() && get("apiStatusBadge").classList.contains("online"), "empty startup");
  check(get("emptyImport").getClientRects().length && get("crumbFilename").textContent === "No dataset" &&
    !get("sessionChip").getClientRects().length && !get("sessionIdBadge").textContent && !get("tableBody").querySelector("tr td:nth-child(2)"), "Unexpected initial dataset");
  check(!get("uploadTriggerBtn").disabled && !get("openPathModalBtn").disabled, "Import unavailable");
  check(get("runSafeFixesTopBtn").disabled && get("compareModalBtn").disabled, "Actions enabled before import");
  check(!performance.getEntriesByType("resource").some(r => new URL(r.name).pathname === "/api/sample"), "Sample requested");
  const csv = "id,city,amount\n001,Delhi,10\n001,Delhi,10\n002,,20\n002,Mumbai,25\n003,Goa,30\n";
  const transfer = new DataTransfer();
  transfer.items.add(new File([csv], "synthetic.csv", { type: "text/csv" }));
  get("fileInput").files = transfer.files;
  get("fileInput").dispatchEvent(new Event("change"));
  await wait(() => rows(5), "raw CSV upload");
  check(!get("emptyImport").getClientRects().length, "Import prompt remained visible");
  check(get("tableBody").textContent.includes("001"), "Leading zeros lost");
  check(get("dropNullRowsCount").textContent === "1", "Missing rows counter");
  const columnLabel = name => [...get("missingColSelect").options].find(opt => opt.value === name)?.textContent;
  check(columnLabel("id") === "id (0 blanks)" && columnLabel("city") === "city (1 blank)", "Missing column counts");
  if (window.innerWidth > 640) {
    const bar = document.querySelector(".topbar-right");
    const right = bar.getBoundingClientRect().right;
    const lines = [];
    for (const el of bar.children) {
      const box = el.getBoundingClientRect();
      if (!box.width) continue;
      const center = box.y + box.height / 2;
      if (!lines.length || Math.abs(lines.at(-1).center - center) > 2) lines.push({center});
      lines.at(-1).right = box.right;
    }
    check(lines.length && lines.every(line => Math.abs(line.right - right) < 2), "Header controls not right aligned");
  }

  get("previewFirstToggle").checked = false;
  click("runSafeFixesTopBtn");
  await wait(preview, "safe preview with toggle off");
  check(rows(5), "Preview mutated data");
  check(!get("downloadPreviewCsvBtn").disabled, "Batch preview download unavailable");
  click("cancelPreviewBtn");
  get("previewFirstToggle").checked = true;

  click("dedupBtn");
  await wait(preview, "dedup preview");
  check(get("previewModalBody").querySelector(".impact-val").textContent === "4", "Wrong dedup preview count");
  click("confirmApplyPreviewBtn");
  await wait(() => rows(4), "dedup commit");
  click("undoBtn");
  await wait(() => rows(5), "undo");
  click("redoBtn");
  await wait(() => rows(4), "redo");

  get("conflictKeySelect").value = "id";
  click("reviewConflictsBtn");
  await wait(() => document.querySelector(".conflict-card"), "conflict groups");
  check(!document.querySelector(".conflict-card input:checked"), "Default conflict winner");
  click("confApplyBtn");
  check(!preview(), "Unreviewed conflicts accepted");
  document.querySelectorAll(".conflict-card input")[1].click();
  click("confApplyBtn");
  check(!preview() && get("reasonError").textContent.includes("reason"), "Missing reason accepted");
  get("conflictReason").value = "verified";
  click("confApplyBtn");
  await wait(preview, "explicit resolution preview");
  click("confirmApplyPreviewBtn");
  await wait(() => rows(3), "conflict commit");
  check(get("tableBody").textContent.includes("Mumbai"), "Wrong survivor");
  check(columnLabel("city") === "city (0 blanks)", "Stale missing count after conflict resolution");
  click("restoreOriginalBtn");
  await wait(() => rows(5), "restore original");
  check(columnLabel("city") === "city (1 blank)", "Stale missing count after restore");

  get("searchInput").value = "Delhi";
  get("searchInput").dispatchEvent(new Event("input"));
  await wait(() => count() === 2, "filtered rows");
  click("dedupBtn");
  await wait(preview, "filtered dedup preview");
  click("confirmApplyPreviewBtn");
  await wait(() => ready() && count() === 1 && get("tableBody").textContent.includes("Delhi"), "retained filter");
  return "PASS empty startup, CSV upload, blank counts, header, raw IDs, safe preview, dedup, undo/redo, explicit conflicts, restore, filtered commit";
}

// Browserless integration mode exercises real event handlers against a real
// server while replacing only the DOM and clipboard with in-memory controls.
async function httpSmoke(origin) {
  const assert = require("node:assert/strict");
  const { fixture } = require("./ui-tests.cjs");
  const html = await (await fetch(origin)).text();
  const token = html.match(/name="dataclean-token" content="([^"]+)"/)?.[1];
  assert.ok(token, "Missing token");
  const app = await fixture({ origin, token });
  const { get } = app;
  const wait = async (predicate, name) => {
    const end = Date.now() + 30000;
    while (!predicate()) {
      const errors = get("toastContainer").children.filter(c => c.className === "toast error");
      assert.equal(errors.length, 0, errors.at(-1)?.textContent || "UI error");
      assert.ok(Date.now() < end, "Timeout waiting for " + name);
      await delay(50);
    }
  };
  await wait(() => get("apiStatusBadge").classList.contains("online"), "empty startup");
  assert.deepEqual(app.requests.map(r => r.url.pathname), ["/api/health"]);
  const csv = "id,city,amount\n001,Delhi,10\n001,Delhi,10\n002,,20\n002,Mumbai,25\n003,Goa,30\n";
  const file = new File([csv], "synthetic.csv", { type: "text/csv" });
  get("fileInput").fire("change", { target: { files: [file] } });
  const rows = n => get("kpiDimension").textContent === n + " × 3";
  await wait(() => rows(5), "synthetic upload");
  assert.equal(Number(get("dropNullRowsCount").textContent), 1);
  assert.match(get("tableBody").innerHTML, /001/);
  const cityLabel = () => get("missingColSelect").children.find(opt => opt.value === "city")?.textContent;
  assert.equal(cityLabel(), "city (1 blank)");
  const preview = () => get("previewModal").classList.contains("open");
  const download = async () => {
    await get("downloadPreviewCsvBtn").fire();
    const url = new URL(app.downloadUrl);
    assert.equal(url.origin, origin);
    const res = await fetch(url);
    assert.equal(res.status, 200);
    return (await res.text()).trim().replaceAll("\r\n", "\n");
  };
  await get("runSafeFixesTopBtn").fire();
  assert.ok(preview() && rows(5));
  const expected = "id,city,amount\n001,Delhi,10\n002,,20\n002,Mumbai,25\n003,Goa,30";
  assert.equal(await download(), expected);
  await get("confirmApplyPreviewBtn").fire();
  assert.ok(rows(4));
  await get("copyCsvBtn").fire();
  assert.equal(app.copied.replaceAll("\r\n", "\n"), expected);
  await get("undoBtn").fire();
  assert.ok(rows(5));
  await get("redoBtn").fire();
  assert.ok(rows(4));
  get("conflictKeySelect").value = "id";
  await get("reviewConflictsBtn").fire();
  const modal = get("studioModalBody").innerHTML;
  assert.match(modal, /Mumbai/);
  assert.doesNotMatch(modal, /checked/);
  app.cards = [{ dataset: { gkey: '["002"]' }, querySelector: () => ({ value: "4" }) }];
  get("conflictReason").value = "verified";
  get("confApplyBtn").fire();
  await wait(preview, "manual conflict preview");
  await get("confirmApplyPreviewBtn").fire();
  assert.ok(rows(3));
  assert.match(get("tableBody").innerHTML, /Mumbai/);
  assert.equal(cityLabel(), "city (0 blanks)");
  await get("restoreOriginalBtn").fire();
  assert.ok(rows(5));
  assert.equal(cityLabel(), "city (1 blank)");
  await app.search("Delhi");
  get("previewFirstToggle").checked = true;
  await get("dedupBtn").fire();
  assert.equal(await download(), expected);
  await get("confirmApplyPreviewBtn").fire();
  await wait(() => rows(4) && get("tableBody").innerHTML.includes("Delhi"), "filtered commit");
  assert.doesNotMatch(get("tableBody").innerHTML, /Mumbai/);
  console.log("PASS real HTTP + mock DOM: upload, safe preview/export/apply, full copy, undo/redo, explicit conflict, restore, filtered commit");
}

async function run() {
  const chrome = process.env.CHROME_PATH || [process.env.ProgramFiles, process.env["ProgramFiles(x86)"], process.env.LOCALAPPDATA]
    .filter(Boolean).map(dir => path.join(dir, "Google/Chrome/Application/chrome.exe")).find(file => fs.existsSync(file));
  const server = launch(process.env.PYTHON || "python", [
    "-B", "-m", "uvicorn", "backend.main:app", "--host", "127.0.0.1", "--port", "0", "--no-access-log",
  ]);
  const origin = await waitForOutput(server, server.stderr, /Uvicorn running on (http:\/\/127\.0\.0\.1:\d+)\s/);
  if (process.argv.includes("--http-only")) return httpSmoke(origin);
  // Prefer Playwright's pipe transport where installed. Retain the
  // dependency-free browser path and the HTTP-only test mode.
  let playwright;
  try { playwright = require.resolve("playwright-core"); }
  catch (err) { if (err.code !== "MODULE_NOT_FOUND") throw err; }
  if (playwright) {
    const browser = await require(playwright).chromium.launch(
      process.env.CHROME_PATH ? { executablePath: chrome } : { channel: "chrome" }
    );
    try {
      const page = await browser.newPage();
      const errors = [];
      page.on("pageerror", error => errors.push(error.message));
      await page.goto(origin);
      console.log(await page.evaluate(exercise));
      await page.check("#resumeToggle");
      await page.reload();
      await page.waitForFunction(() => document.getElementById("resumeToggle").checked &&
        document.getElementById("kpiDimension").textContent === "4 × 3");
      const saved = await page.evaluate(() => sessionStorage.getItem("prep2predict.resume.v1"));
      await page.route("**/api/resume/*", route => route.fulfill({status:404, json:{detail:"Expired"}}));
      await page.reload();
      await page.waitForSelector("#resumeNotice", {state:"visible"});
      await page.waitForSelector("#emptyImport", {state:"visible"});
      if (await page.evaluate(() => sessionStorage.getItem("prep2predict.resume.v1")) !== saved ||
          await page.isChecked("#resumeToggle")) throw new Error("Failed recovery replaced saved ID");
      await page.unroute("**/api/resume/*");
      await page.reload();
      await page.waitForFunction(() => document.getElementById("resumeToggle").checked);
      await page.uncheck("#resumeToggle");
      await page.reload();
      await page.waitForFunction(() => document.getElementById("apiStatusBadge").classList.contains("online") &&
        document.getElementById("runSafeFixesTopBtn").disabled &&
        document.getElementById("crumbFilename").textContent === "No dataset");
      if (errors.length) throw new Error(errors.join(" | "));
      console.log("PASS opt-in reload recovery and opt-out");
    } finally {
      await browser.close();
    }
    return;
  }
  if (!chrome) throw new Error("Set CHROME_PATH to the local Chrome executable.");
  const browser = launch(chrome, [
    "--headless=new", "--no-first-run", "--no-default-browser-check", "--disable-extensions",
    "--disable-background-networking", "--disable-component-update", "--disable-sync", "--disable-gpu",
    "--host-resolver-rules=MAP * ~NOTFOUND, EXCLUDE 127.0.0.1", "--remote-debugging-port=0",
    "--user-data-dir=" + path.join(temp, "chrome"), origin,
  ]);
  const port = await waitForOutput(browser, browser.stderr, /DevTools listening on ws:\/\/127\.0\.0\.1:(\d+)\//);
  const debug = "http://127.0.0.1:" + port;
  let tab;
  for (let i = 0; !tab && i < 200; i++) {
    const tabs = await (await fetch(debug + "/json/list")).json();
    tab = tabs.find(t => t.type === "page" && t.url === origin + "/");
    if (!tab) await delay(100);
  }
  if (!tab || !tab.webSocketDebuggerUrl.startsWith("ws://127.0.0.1:" + port + "/")) {
    throw new Error("Local synthetic test tab was not available.");
  }
  const socket = new WebSocket(tab.webSocketDebuggerUrl);
  try {
    await once(socket, "open", { signal: AbortSignal.timeout(10000) });
    // A target can exist before the initial navigation commits.
    for (let attempt = 0; attempt < 100; attempt++) {
      socket.send(JSON.stringify({ id: 3, method: "Runtime.evaluate", params: {
        expression: 'document.readyState === "complete" && !!document.getElementById("mainApp")',
        returnByValue: true,
      } }));
      const [event] = await once(socket, "message", { signal: AbortSignal.timeout(10000) });
      if (JSON.parse(event.data).result?.result?.value) break;
      if (attempt === 99) throw new Error("App navigation timed out");
      await delay(100);
    }
    socket.send(JSON.stringify({ id: 1, method: "Runtime.evaluate", params: {
      expression: "(" + exercise.toString() + ")()", awaitPromise: true, returnByValue: true,
    } }));
    const [message] = await once(socket, "message", { signal: AbortSignal.timeout(120000) });
    const response = JSON.parse(message.data);
    if (response.error || response.result.exceptionDetails) {
      throw new Error(response.error?.message || response.result.exceptionDetails.exception?.description || "Browser test failed");
    }
    console.log(response.result.result.value);
  } finally {
    if (socket.readyState === WebSocket.OPEN) socket.send(JSON.stringify({ id: 2, method: "Browser.close" }));
    socket.close();
    await delay(500);
  }
}

run().catch(error => { console.error(error); process.exitCode = 1; }).finally(async () => {
  for (const child of children.reverse()) {
    if (child.pid && child.exitCode == null && !child.signalCode) {
      const stopped = once(child, "exit", { signal: AbortSignal.timeout(10000) });
      child.kill();
      await stopped;
    }
  }
  // Remove only our own, freshly allocated direct child of the temp directory.
  if (path.dirname(path.resolve(temp)) !== path.resolve(os.tmpdir()) || !path.basename(temp).startsWith("dcs-smoke-")) {
    throw new Error("Unexpected smoke-test directory");
  }
  fs.rmSync(temp, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
});
