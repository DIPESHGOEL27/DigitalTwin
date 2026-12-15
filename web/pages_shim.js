/* GitHub Pages static-mode adapter for LineTwin.
 *
 * Injected ONLY into the static `_site/` build by `tools/build_pages.py` before `app.js`.
 * Never loaded when running the live Python/FastAPI server locally.
 *
 * Replays authentic pre-recorded Snapshots, RunMeta, Model B metrics, degradation curve,
 * SPC charts, sensor placement, and genealogy traces exported directly from Python
 * Engine & MESEventLogSource runs, and marks interactive perturbation previews honestly.
 */

(function () {
  const CACHE = new Map();
  let activeSourceId = "simpy_line30";
  let sourceData = null;
  let frameIdx = 0;
  let seqCounter = 0;
  let clientMultipliers = {};
  const openStreams = new Set();

  async function loadJson(relPath) {
    if (CACHE.has(relPath)) return CACHE.get(relPath);
    const resp = await nativeFetch(relPath);
    if (!resp.ok) throw new Error(`Failed to load static API asset: ${relPath} (${resp.status})`);
    const data = await resp.json();
    CACHE.set(relPath, data);
    return data;
  }

  const rawNativeFetch = (window.fetch || globalThis.fetch).bind(globalThis);
  const nativeFetch = rawNativeFetch;
  const readyPromise = (async () => {
    await Promise.all([
      loadJson("./static_api/economics_config.json"),
      loadJson("./static_api/risk_threshold.json"),
      loadJson("./static_api/model_metrics.json"),
      loadJson("./static_api/degradation_curve.json"),
      loadJson("./static_api/sources.json"),
      loadJson("./static_api/source_simpy_line30.json"),
    ]);
    sourceData = CACHE.get("./static_api/source_simpy_line30.json");
  })();

  function jsonResponse(obj, status = 200) {
    return {
      ok: status >= 200 && status < 300,
      status,
      async json() {
        return JSON.parse(JSON.stringify(obj));
      },
      async text() {
        return JSON.stringify(obj);
      },
    };
  }

  function cloneWithPreview(baseSnap) {
    const snap = JSON.parse(JSON.stringify(baseSnap));
    seqCounter += 1;
    snap.seq = seqCounter;

    const entries = Object.entries(clientMultipliers).filter(([, m]) => Math.abs(m - 1.0) > 0.05);
    if (!entries.length) return snap;

    const idIndex = new Map(snap.stations.map((s, idx) => [s.station_id, idx]));
    for (const [sid, mult] of entries) {
      const idx = idIndex.get(sid);
      if (idx === undefined) continue;
      const st = snap.stations[idx];
      if (st.cycle_time_s && typeof st.cycle_time_s.value === "number") {
        st.cycle_time_s.value = +(st.cycle_time_s.value * mult).toFixed(2);
      }
      if (mult > 1.2) {
        st.queue_depth = Math.min(st.buffer_capacity, st.queue_depth + Math.round((mult - 1.0) * 2));
        if (st.defect_risk && typeof st.defect_risk.value === "number") {
          st.defect_risk.value = Math.min(0.95, +(st.defect_risk.value * Math.min(4.0, mult)).toFixed(4));
        }
        if (idx > 0 && mult >= 1.6) {
          const prev = snap.stations[idx - 1];
          prev.queue_depth = prev.buffer_capacity;
          prev.state = "blocked";
        }
        if (idx + 1 < snap.stations.length && mult >= 1.6) {
          snap.stations[idx + 1].state = "starved";
        }
      }
    }
    const maxEntry = entries.reduce((best, cur) => (cur[1] > best[1] ? cur : best), ["", 1.0]);
    if (maxEntry[1] >= 1.8 && snap.bottleneck) {
      snap.bottleneck = {
        ...snap.bottleneck,
        station_id: maxEntry[0],
        confidence: "provisional",
        explanation: `${maxEntry[0]} -- static preview perturbation (${maxEntry[1].toFixed(1)}x multiplier).`,
      };
    }
    return snap;
  }

  function currentSnapshot() {
    if (!sourceData || !sourceData.snapshots.length) return null;
    const raw = sourceData.snapshots[frameIdx % sourceData.snapshots.length];
    return cloneWithPreview(raw);
  }

  function advanceAndEmitAll() {
    if (!sourceData || !sourceData.snapshots.length) return;
    frameIdx = (frameIdx + 1) % sourceData.snapshots.length;
    const snap = currentSnapshot();
    for (const es of openStreams) {
      if (es.readyState === 1) es._emit("snapshot", snap);
    }
  }

  async function switchStaticSource(sourceId) {
    const file = `./static_api/source_${sourceId}.json`;
    sourceData = await loadJson(file);
    activeSourceId = sourceId;
    frameIdx = 0;
    clientMultipliers = {};
    const meta = sourceData.run_meta;
    const snap = currentSnapshot();
    for (const es of openStreams) {
      if (es.readyState === 1) {
        es._emit("run_meta", meta);
        if (snap) es._emit("snapshot", snap);
      }
    }
    const sourcesResp = CACHE.get("./static_api/sources.json");
    const info = sourcesResp.sources.find((s) => s.source_id === sourceId);
    return { active_source_id: activeSourceId, source: info };
  }

  class StaticEventSource {
    constructor(url) {
      this.url = url;
      this.listeners = {};
      this.readyState = 0;
      this.onopen = null;
      this.onerror = null;
      this._timer = null;
      openStreams.add(this);

      readyPromise
        .then(() => {
          if (this.readyState === 2) return;
          this.readyState = 1;
          if (typeof this.onopen === "function") this.onopen({ type: "open" });
          this._emit("open", {});
          if (sourceData) {
            this._emit("run_meta", sourceData.run_meta);
            const snap = currentSnapshot();
            if (snap) this._emit("snapshot", snap);
          }
          this._timer = setInterval(advanceAndEmitAll, 200);
        })
        .catch(() => {
          this.readyState = 2;
          if (typeof this.onerror === "function") this.onerror({ type: "error" });
        });
    }

    addEventListener(type, fn) {
      (this.listeners[type] ||= []).push(fn);
    }

    close() {
      this.readyState = 2;
      if (this._timer) {
        clearInterval(this._timer);
        this._timer = null;
      }
      openStreams.delete(this);
    }

    _emit(type, payload) {
      const ev = { type, data: JSON.stringify(payload) };
      for (const fn of this.listeners[type] || []) fn(ev);
    }
  }
  StaticEventSource.CONNECTING = 0;
  StaticEventSource.OPEN = 1;
  StaticEventSource.CLOSED = 2;

  window.EventSource = StaticEventSource;
  if (typeof globalThis !== "undefined") globalThis.EventSource = StaticEventSource;

  const wrappedFetch = async function (input, init) {
    const rawUrl = typeof input === "string" ? input : input.url;
    if (!rawUrl.startsWith("/api/twin/") && rawUrl !== "/healthz") {
      return nativeFetch(input, init);
    }

    await readyPromise;
    const method = (init && init.method ? init.method : "GET").toUpperCase();
    const u = new URL(rawUrl, "http://local.static");
    const path = u.pathname;

    if (path === "/healthz") return jsonResponse({ status: "ok" });
    if (path === "/api/twin/economics_config") return jsonResponse(CACHE.get("./static_api/economics_config.json"));
    if (path === "/api/twin/risk_threshold") return jsonResponse(CACHE.get("./static_api/risk_threshold.json"));
    if (path === "/api/twin/model_metrics") return jsonResponse(CACHE.get("./static_api/model_metrics.json"));
    if (path === "/api/twin/degradation_curve") return jsonResponse(CACHE.get("./static_api/degradation_curve.json"));

    if (path === "/api/twin/sources") {
      const s = CACHE.get("./static_api/sources.json");
      return jsonResponse({ active_source_id: activeSourceId, sources: s.sources });
    }

    if (path === "/api/twin/source" && method === "POST") {
      const req = JSON.parse(init.body || "{}");
      try {
        const res = await switchStaticSource(req.source_id);
        return jsonResponse(res);
      } catch (err) {
        return jsonResponse({ detail: String(err) }, 404);
      }
    }

    if (path === "/api/twin/state") {
      const snap = currentSnapshot();
      return snap ? jsonResponse(snap) : jsonResponse({ detail: "not ready" }, 503);
    }

    if (path === "/api/twin/control" && method === "POST") {
      const supports = sourceData && sourceData.run_meta && sourceData.run_meta.source_info
        ? sourceData.run_meta.source_info.supports_control
        : false;
      if (!supports) {
        return jsonResponse(
          { detail: "active telemetry source is read-only and does not accept control" },
          409
        );
      }
      const cmd = JSON.parse(init.body || "{}");
      clientMultipliers[cmd.station_id] = cmd.cycle_time_multiplier;
      const snap = currentSnapshot();
      for (const es of openStreams) {
        if (es.readyState === 1 && snap) es._emit("snapshot", snap);
      }
      return jsonResponse({
        accepted: true,
        station_id: cmd.station_id,
        cycle_time_multiplier: cmd.cycle_time_multiplier,
        applied_at_tick: (snap ? snap.tick : 0) + 1,
        note: "Static GitHub Pages client-side preview (run Python backend locally for full SimPy solver).",
      });
    }

    if (path === "/api/twin/restart" && method === "POST") {
      const prevRun = sourceData && sourceData.run_meta ? sourceData.run_meta.run_id : "static";
      frameIdx = 0;
      clientMultipliers = {};
      const snap = currentSnapshot();
      for (const es of openStreams) {
        if (es.readyState === 1 && sourceData) {
          es._emit("run_meta", sourceData.run_meta);
          if (snap) es._emit("snapshot", snap);
        }
      }
      return jsonResponse({ accepted: true, previous_run_id: prevRun });
    }

    if (path === "/api/twin/sensor_placement") {
      const budget = String(parseInt(u.searchParams.get("budget") || "3", 10));
      const placements = sourceData.sensor_placement_by_budget || {};
      const dark = sourceData.dark_stations || [];
      const fallback = placements[String(Math.min(dark.length, parseInt(budget, 10)))] || [];
      return jsonResponse({
        dark_stations: dark,
        recommended_next: placements[budget] || fallback,
        budget: parseInt(budget, 10),
      });
    }

    if (path === "/api/twin/genealogy/candidates") {
      const limit = parseInt(u.searchParams.get("limit") || "10", 10);
      return jsonResponse({ candidates: (sourceData.genealogy_candidates || []).slice(0, limit) });
    }

    if (path.startsWith("/api/twin/genealogy/")) {
      const uid = path.split("/").pop();
      const trace = (sourceData.genealogy_traces || {})[uid];
      return trace ? jsonResponse(trace) : jsonResponse({ detail: `unknown unit_id: ${uid}` }, 404);
    }

    if (path === "/api/twin/spc") {
      return jsonResponse({ stations: sourceData.spc_summaries || {} });
    }

    if (path.startsWith("/api/twin/spc/")) {
      const sid = path.split("/").pop();
      const detail = (sourceData.spc_details || {})[sid];
      return detail ? jsonResponse(detail) : jsonResponse({ detail: `unknown station ${sid}` }, 404);
    }

    return jsonResponse({ detail: `unhandled static route ${path}` }, 404);
  };
  window.fetch = wrappedFetch;
  if (typeof globalThis !== "undefined") globalThis.fetch = wrappedFetch;
})();
