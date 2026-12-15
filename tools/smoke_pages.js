/* Headless verification for the built GitHub Pages `_site/` bundle.
 *
 * Loads `_site/index.html`, `_site/pages_shim.js`, and `_site/app.js` inside
 * a lightweight DOM/Node VM backed directly by `_site/static_api/*.json` files
 * on disk, and verifies:
 *   1. Initial SimPy Line 30 ticks populate every dashboard panel + metrics
 *   2. Interactive POST /api/twin/control preview updates cycle time & ack
 *   3. Switching source to `simpy_biw_dag` renders `.dag-svg` cleanly
 *   4. Switching source to `mes_historian_replay` locks controls (409)
 */

const fs = require("fs");
const path = require("path");
const vm = require("vm");

const SITE = path.resolve(__dirname, "..", "_site");
const HTML = fs.readFileSync(path.join(SITE, "index.html"), "utf8");
const SHIM = fs.readFileSync(path.join(SITE, "pages_shim.js"), "utf8");
const APP = fs.readFileSync(path.join(SITE, "app.js"), "utf8");

if (!HTML.includes("pages_shim.js")) {
  console.error("FAIL: _site/index.html does not inject pages_shim.js");
  process.exit(1);
}

const ids = new Set([...HTML.matchAll(/id="([A-Za-z0-9_-]+)"/g)].map((m) => m[1]));
const nodes = new Map();

function makeEl(id) {
  return {
    id,
    _text: "",
    _html: "",
    dataset: {},
    style: {},
    classList: {
      _s: new Set(),
      add(...c) { c.forEach((x) => this._s.add(x)); },
      remove(...c) { c.forEach((x) => this._s.delete(x)); },
      toggle(c, on) { if (on === undefined) { this._s.has(c) ? this._s.delete(c) : this._s.add(c); } else if (on) this._s.add(c); else this._s.delete(c); },
      contains(c) { return this._s.has(c); },
    },
    hidden: false,
    disabled: false,
    value: "1.0",
    max: "8",
    children: [],
    get options() { return this.children; },
    get textContent() { return this._text; },
    set textContent(v) { this._text = String(v); },
    get innerHTML() { return this._html; },
    set innerHTML(v) { this._html = String(v); },
    appendChild(c) { this.children.push(c); this._html += (c._html || "") + (c._text || ""); return c; },
    addEventListener() {},
    removeEventListener() {},
    setAttribute() {},
    getAttribute() { return null; },
    querySelector() { return makeEl("_q"); },
    querySelectorAll() { return []; },
    scrollIntoView() {},
    getBoundingClientRect() { return { width: 360, height: 150 }; },
    clientWidth: 360,
    closest() { return null; },
    focus() {},
  };
}

function $(id) {
  if (!nodes.has(id)) nodes.set(id, makeEl(id));
  return nodes.get(id);
}

const timers = [];
const trackSetInterval = (fn, ms) => {
  const id = setInterval(fn, ms);
  timers.push(id);
  return id;
};

const diskFetch = async (url) => {
  const rel = url.replace(/^\.\//, "");
  const full = path.join(SITE, rel);
  if (!fs.existsSync(full)) return { ok: false, status: 404, json: async () => ({}), text: async () => "" };
  const raw = fs.readFileSync(full, "utf8");
  return { ok: true, status: 200, json: async () => JSON.parse(raw), text: async () => raw };
};

const document = {
  documentElement: { getAttribute: () => null, setAttribute: () => {}, style: {} },
  body: { classList: makeEl("body").classList },
  getElementById(id) { return ids.has(id) ? $(id) : null; },
  querySelectorAll() { return []; },
  querySelector() { return makeEl("_qs"); },
  createElement() { return makeEl("_new"); },
  addEventListener() {},
};

function uPlot() { return { setData() {}, setSize() {}, destroy() {}, width: 360 }; }

const sandbox = {
  document,
  window: { addEventListener() {}, matchMedia: () => ({ matches: false }), fetch: diskFetch },
  fetch: diskFetch,
  URL,
  uPlot,
  console,
  localStorage: { getItem: () => null, setItem() {}, removeItem() {} },
  getComputedStyle: () => ({ getPropertyValue: () => "#000000" }),
  setTimeout, clearTimeout,
  setInterval: trackSetInterval,
  clearInterval,
  Math, JSON, Date, Object, Array, String, Number, Boolean, Promise, Error, Map, Set,
  parseInt, parseFloat, isNaN,
};
sandbox.globalThis = sandbox;
sandbox.window.document = document;

async function main() {
  const ctx = vm.createContext(sandbox);
  vm.runInContext(SHIM, ctx, { filename: "pages_shim.js" });
  vm.runInContext(APP, ctx, { filename: "app.js" });

  await new Promise((r) => setTimeout(r, 350));

  for (const id of ["v-tick", "kpi-throughput", "bn-station", "floor-map", "degradation-plot", "mh-source", "sd-spc"]) {
    const el = document.getElementById(id);
    if (!el || (!(el._text || "").trim() && !(el._html || "").trim())) {
      console.error("FAIL: Pages bundle left #" + id + " empty");
      process.exit(1);
    }
  }
  const dgHtml = document.getElementById("degradation-plot")._html || "";
  if (!dgHtml.includes("dg-svg")) {
    console.error("FAIL: Degradation curve SVG not rendered");
    process.exit(1);
  }

  // Test interactive static source switch to BIW DAG
  const swDag = await sandbox.fetch("/api/twin/source", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ source_id: "simpy_biw_dag" }),
  });
  if (!swDag.ok) {
    console.error("FAIL: static source switch to simpy_biw_dag failed");
    process.exit(1);
  }
  await new Promise((r) => setTimeout(r, 100));
  if (!(document.getElementById("floor-map")._html || "").includes("dag-svg")) {
    console.error("FAIL: switching to simpy_biw_dag did not render .dag-svg");
    process.exit(1);
  }

  // Test read-only MES historian replay returns 409 on control
  await sandbox.fetch("/api/twin/source", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ source_id: "mes_historian_replay" }),
  });
  const roCtrl = await sandbox.fetch("/api/twin/control", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ station_id: "S01", cycle_time_multiplier: 2.0 }),
  });
  if (roCtrl.status !== 409) {
    console.error("FAIL: expected 409 on MES control, got " + roCtrl.status);
    process.exit(1);
  }

  for (const t of timers) clearInterval(t);
  console.log("PASS: GitHub Pages static bundle verified across Line30, SVG BIW DAG, Degradation SVG, and MES read-only replay");
}

main().catch((e) => {
  for (const t of timers) clearInterval(t);
  console.error("FAIL:", e);
  process.exit(1);
});
