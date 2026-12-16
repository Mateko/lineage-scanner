"""Interactive, single-file HTML report (graph + inventory + flows + diagnostics)."""

from __future__ import annotations

import html
import json
from dataclasses import asdict
from typing import Any, Final

from lineage_scanner import HOMEPAGE
from lineage_scanner.domain.graph import LineageGraph
from lineage_scanner.exporters.base import KIND_COLORS, ExportContext, Exporter, inventory

_CYTOSCAPE: Final = "https://unpkg.com/cytoscape@3.30.2/dist/cytoscape.min.js"


class HtmlExporter(Exporter):
    name = "html"
    extension = "html"
    description = "Interactive report: lineage graph, impact analysis, searchable inventory"

    def render(self, graph: LineageGraph, context: ExportContext) -> str:
        payload = json.dumps(self._payload(graph, context), ensure_ascii=False)
        payload = payload.replace("</", "<\\/").replace("<!--", "<\\!--")
        title = html.escape(f"Data lineage - {context.project or context.root}")
        return (
            _TEMPLATE.replace("__TITLE__", title)
            .replace("__CYTOSCAPE__", _CYTOSCAPE)
            .replace("__COLORS__", json.dumps({k.value: v for k, v in KIND_COLORS.items()}))
            .replace("__DATA__", payload)
        )

    @staticmethod
    def _payload(graph: LineageGraph, context: ExportContext) -> dict[str, Any]:
        accesses: dict[str, list[dict[str, Any]]] = {}
        for access in graph.accesses:
            accesses.setdefault(access.dataset.id, []).append(
                {
                    "mode": access.mode.value,
                    "location": str(access.location),
                    "detector": access.detector,
                    "confidence": round(access.confidence, 2),
                    "evidence": access.evidence,
                }
            )
        return {
            "meta": {
                "project": context.project,
                "root": context.root,
                "generated": context.generated_at,
                "version": context.version,
                "homepage": HOMEPAGE,
            },
            "stats": asdict(graph.stats()),
            "datasets": [
                {
                    "id": row.dataset.id,
                    "kind": row.dataset.kind.value,
                    "namespace": row.dataset.namespace,
                    "name": row.dataset.name,
                    "modes": list(row.modes),
                    "files": list(row.files),
                    "first": row.first_location,
                    "confidence": row.max_confidence,
                    "upstream": row.upstream,
                    "downstream": row.downstream,
                    "vendor": row.vendor,
                    "accesses": accesses.get(row.dataset.id, [])[:50],
                }
                for row in inventory(graph)
            ],
            "flows": [
                {
                    "source": f.source.id,
                    "target": f.target.id,
                    "job": f.job.name,
                    "location": str(f.location),
                    "detector": f.detector,
                    "confidence": round(f.confidence, 2),
                    "columns": [[c.target_column, c.source_column, c.transformation.value] for c in f.columns],
                }
                for f in graph.flows
            ],
            "diagnostics": [
                {"location": str(d.location), "message": d.message, "severity": d.severity.value}
                for d in graph.diagnostics[:500]
            ],
        }


_TEMPLATE: Final = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>__TITLE__</title>
<style>
  :root { --bg:#f7f7f8; --panel:#ffffff; --text:#1d1d1f; --muted:#6e6e73; --line:#e3e3e8; --accent:#2f6fde; }
  @media (prefers-color-scheme: dark) {
    :root { --bg:#151517; --panel:#1f1f22; --text:#ececf0; --muted:#9a9aa2; --line:#323238; --accent:#6ea0ff; }
  }
  * { box-sizing: border-box; }
  body { margin:0; font:14px/1.45 -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
         background:var(--bg); color:var(--text); }
  header { padding:20px 28px 8px; }
  h1 { margin:0 0 4px; font-size:20px; font-weight:650; }
  .meta { color:var(--muted); font-size:12px; }
  .stats { display:flex; flex-wrap:wrap; gap:10px; padding:12px 28px; }
  .stat { background:var(--panel); border:1px solid var(--line); border-radius:10px; padding:10px 14px; min-width:120px; }
  .stat b { display:block; font-size:20px; font-variant-numeric:tabular-nums; }
  .stat span { color:var(--muted); font-size:12px; }
  nav { display:flex; gap:4px; padding:0 28px; border-bottom:1px solid var(--line); }
  nav button { background:none; border:0; border-bottom:2px solid transparent; padding:10px 12px; color:var(--muted);
               font:inherit; cursor:pointer; }
  nav button.active { color:var(--text); border-color:var(--accent); }
  main { padding:16px 28px 28px; }
  .tab { display:none; } .tab.active { display:block; }
  .toolbar { display:flex; gap:8px; margin-bottom:10px; align-items:center; flex-wrap:wrap; }
  input[type=search], select { background:var(--panel); color:var(--text); border:1px solid var(--line);
               border-radius:8px; padding:7px 10px; font:inherit; min-width:260px; }
  #graphwrap { display:grid; grid-template-columns: 1fr 360px; gap:12px; height:72vh; }
  #cy { background:var(--panel); border:1px solid var(--line); border-radius:12px; }
  #details { background:var(--panel); border:1px solid var(--line); border-radius:12px; padding:14px; overflow:auto; }
  #details h3 { margin:0 0 6px; font-size:14px; word-break:break-all; }
  .pill { display:inline-block; border-radius:999px; padding:1px 8px; font-size:11px; color:#fff; margin-right:4px; }
  table { width:100%; border-collapse:collapse; background:var(--panel); border:1px solid var(--line);
          border-radius:12px; overflow:hidden; }
  th, td { text-align:left; padding:7px 10px; border-bottom:1px solid var(--line); vertical-align:top; }
  th { color:var(--muted); font-weight:600; font-size:12px; cursor:pointer; user-select:none; }
  td code { font-size:12px; word-break:break-all; }
  .num { text-align:right; font-variant-numeric:tabular-nums; }
  .muted { color:var(--muted); }
  .legend { display:flex; gap:10px; flex-wrap:wrap; font-size:12px; color:var(--muted); }
  .legend i { display:inline-block; width:10px; height:10px; border-radius:3px; margin-right:4px; vertical-align:-1px; }
  ul.compact { padding-left:18px; margin:4px 0 10px; } ul.compact li { word-break:break-all; }
  .empty { color:var(--muted); padding:30px; text-align:center; }
</style>
</head>
<body>
<header><h1 id="title"></h1><div class="meta" id="meta"></div></header>
<section class="stats" id="stats"></section>
<nav>
  <button class="active" data-tab="graph">Lineage graph</button>
  <button data-tab="inventory">Data sources</button>
  <button data-tab="flows">Flows</button>
  <button data-tab="diagnostics">Diagnostics</button>
</nav>
<main>
  <section class="tab active" id="tab-graph">
    <div class="toolbar">
      <input type="search" id="graphsearch" placeholder="Highlight dataset...">
      <div class="legend" id="legend"></div>
    </div>
    <div id="graphwrap"><div id="cy"></div><aside id="details"><p class="muted">Click a dataset to see where it is
      used, what feeds it and what it feeds (impact analysis).</p></aside></div>
  </section>
  <section class="tab" id="tab-inventory">
    <div class="toolbar"><input type="search" id="invsearch" placeholder="Filter data sources...">
      <select id="kindfilter"><option value="">All kinds</option></select></div>
    <table id="invtable"><thead><tr><th>Dataset</th><th>Kind</th><th>Modes</th><th>First seen</th>
      <th class="num">Up</th><th class="num">Down</th><th class="num">Conf.</th></tr></thead><tbody></tbody></table>
  </section>
  <section class="tab" id="tab-flows">
    <div class="toolbar"><input type="search" id="flowsearch" placeholder="Filter flows..."></div>
    <table id="flowtable"><thead><tr><th>Source</th><th>Target</th><th>Via</th><th>Columns</th>
      <th class="num">Conf.</th></tr></thead><tbody></tbody></table>
  </section>
  <section class="tab" id="tab-diagnostics">
    <table id="diagtable"><thead><tr><th>Location</th><th>Severity</th><th>Message</th></tr></thead><tbody></tbody></table>
  </section>
</main>
<script>const DATA = __DATA__; const COLORS = __COLORS__;</script>
<script src="__CYTOSCAPE__"></script>
<script>
(() => {
  const $ = (s) => document.querySelector(s);
  const el = (tag, text, cls) => { const e = document.createElement(tag); if (text !== undefined) e.textContent = text;
    if (cls) e.className = cls; return e; };
  const byId = Object.fromEntries(DATA.datasets.map(d => [d.id, d]));
  $("#title").textContent = "Data lineage - " + (DATA.meta.project || DATA.meta.root);
  const home = el("a", "Entitix");
  home.href = DATA.meta.homepage;
  $("#meta").append(`Generated ${DATA.meta.generated} by lineage-scanner ${DATA.meta.version} from `, home,
    ` - ${DATA.meta.root}`);
  const s = DATA.stats;
  [["Files", s.files], ["Datasets", s.datasets], ["Accesses", s.accesses], ["Flows", s.flows],
   ["Column mappings", s.column_mappings], ["Diagnostics", s.diagnostics]].forEach(([label, value]) => {
    const card = el("div", undefined, "stat"); card.append(el("b", value), el("span", label)); $("#stats").append(card);
  });
  document.querySelectorAll("nav button").forEach(btn => btn.addEventListener("click", () => {
    document.querySelectorAll("nav button, .tab").forEach(x => x.classList.remove("active"));
    btn.classList.add("active"); $("#tab-" + btn.dataset.tab).classList.add("active");
    if (btn.dataset.tab === "graph" && window.cy) window.cy.resize();
  }));
  Object.entries(COLORS).forEach(([kind, color]) => {
    const item = el("span"); const swatch = el("i"); swatch.style.background = color;
    item.append(swatch, document.createTextNode(kind)); $("#legend").append(item);
    const opt = el("option", kind); opt.value = kind; $("#kindfilter").append(opt);
  });

  const outgoing = {}, incoming = {};
  DATA.flows.forEach(f => { (outgoing[f.source] ||= []).push(f); (incoming[f.target] ||= []).push(f); });
  const walk = (start, index, key) => { const seen = new Set(); const queue = [start];
    while (queue.length) { const cur = queue.shift(); (index[cur] || []).forEach(f => { const next = f[key];
      if (!seen.has(next) && next !== start) { seen.add(next); queue.push(next); } }); }
    return [...seen]; };

  function showDetails(id) {
    const d = byId[id]; const box = $("#details"); box.replaceChildren();
    if (!d) return;
    box.append(el("h3", d.id));
    const pill = el("span", d.kind, "pill"); pill.style.background = COLORS[d.kind] || "#999"; box.append(pill);
    d.modes.forEach(m => box.append(el("span", m, "muted")), box.append(document.createTextNode(" ")));
    const section = (title, items, render) => { box.append(el("h4", `${title} (${items.length})`));
      const ul = el("ul", undefined, "compact"); items.slice(0, 60).forEach(i => ul.append(render(i))); box.append(ul); };
    section("Upstream", walk(id, incoming, "source"), x => el("li", x));
    section("Downstream (impact)", walk(id, outgoing, "target"), x => el("li", x));
    section("Accesses", d.accesses, a => el("li", `${a.mode} - ${a.location} - ${a.detector} (${a.confidence})`));
    const cols = (incoming[id] || []).flatMap(f => f.columns.map(c => `${c[0] || "(all rows)"} <- ${f.source}.${c[1]} [${c[2]}]`));
    if (cols.length) section("Column lineage", cols, x => el("li", x));
  }

  function renderTable(selector, rows, cells) {
    const body = $(selector + " tbody"); body.replaceChildren();
    if (!rows.length) { const tr = el("tr"); const td = el("td", "Nothing to show", "empty"); td.colSpan = 8;
      tr.append(td); body.append(tr); return; }
    rows.slice(0, 2000).forEach(row => { const tr = el("tr"); cells(row).forEach(c => tr.append(c)); body.append(tr); });
  }
  const codeCell = (text) => { const td = el("td"); td.append(el("code", text)); return td; };
  const numCell = (value) => el("td", value, "num");

  function renderInventory() {
    const q = $("#invsearch").value.toLowerCase(); const kind = $("#kindfilter").value;
    const rows = DATA.datasets.filter(d => (!kind || d.kind === kind) &&
      (d.id.toLowerCase().includes(q) || d.files.join(" ").toLowerCase().includes(q)));
    renderTable("#invtable", rows, d => [codeCell(d.id), el("td", d.kind), el("td", d.modes.join(", ")),
      el("td", d.first, "muted"), numCell(d.upstream), numCell(d.downstream), numCell(d.confidence)]);
  }
  function renderFlows() {
    const q = $("#flowsearch").value.toLowerCase();
    const rows = DATA.flows.filter(f => (f.source + f.target + f.location).toLowerCase().includes(q));
    renderTable("#flowtable", rows, f => [codeCell(f.source), codeCell(f.target), el("td", f.location, "muted"),
      el("td", f.columns.map(c => `${c[0] || "*"}<-${c[1]}${c[0] ? "" : " (" + c[2] + ")"}`).join(", ")), numCell(f.confidence)]);
  }
  renderTable("#diagtable", DATA.diagnostics, d => [el("td", d.location), el("td", d.severity), el("td", d.message)]);
  $("#invsearch").addEventListener("input", renderInventory); $("#kindfilter").addEventListener("change", renderInventory);
  $("#flowsearch").addEventListener("input", renderFlows);
  renderInventory(); renderFlows();

  if (typeof cytoscape === "undefined") {
    $("#cy").replaceChildren(el("p", "Graph library could not be loaded (offline?). Tables still work.", "empty"));
    return;
  }
  const lineageIds = new Set(DATA.flows.flatMap(f => [f.source, f.target]));
  const nodes = DATA.datasets.filter(d => lineageIds.has(d.id)).map(d => ({ data: { id: d.id,
    label: d.name.length > 40 ? "..." + d.name.slice(-38) : d.name, kind: d.kind } }));
  const edges = DATA.flows.map((f, i) => ({ data: { id: "e" + i, source: f.source, target: f.target,
    weak: f.confidence < 0.6 ? 1 : 0 } }));
  if (!nodes.length) { $("#cy").replaceChildren(el("p", "No lineage flows detected.", "empty")); return; }
  const text = getComputedStyle(document.body).getPropertyValue("--text").trim() || "#222";
  window.cy = cytoscape({ container: $("#cy"), elements: [...nodes, ...edges], wheelSensitivity: 0.25,
    layout: { name: "breadthfirst", directed: true, spacingFactor: 1.15, padding: 20 },
    style: [
      { selector: "node", style: { "background-color": n => COLORS[n.data("kind")] || "#999", label: "data(label)",
        color: text, "font-size": 9, "text-valign": "bottom", "text-margin-y": 4, width: 18, height: 18 } },
      { selector: "edge", style: { width: 1.4, "curve-style": "bezier", "target-arrow-shape": "triangle",
        "line-color": "#9aa0aa", "target-arrow-color": "#9aa0aa" } },
      { selector: "edge[weak = 1]", style: { "line-style": "dashed", opacity: 0.6 } },
      { selector: ".faded", style: { opacity: 0.12 } },
      { selector: ".hit", style: { "border-width": 3, "border-color": "#ffbf00" } },
    ] });
  window.cy.on("tap", "node", (evt) => {
    const id = evt.target.id(); showDetails(id);
    const keep = new Set([id, ...walk(id, incoming, "source"), ...walk(id, outgoing, "target")]);
    window.cy.elements().removeClass("faded");
    window.cy.nodes().filter(n => !keep.has(n.id())).addClass("faded");
    window.cy.edges().filter(e => !(keep.has(e.source().id()) && keep.has(e.target().id()))).addClass("faded");
  });
  window.cy.on("tap", (evt) => { if (evt.target === window.cy) window.cy.elements().removeClass("faded"); });
  $("#graphsearch").addEventListener("input", (e) => { const q = e.target.value.toLowerCase();
    window.cy.nodes().removeClass("hit"); if (!q) return;
    const hits = window.cy.nodes().filter(n => n.id().toLowerCase().includes(q)); hits.addClass("hit");
    if (hits.length) window.cy.animate({ fit: { eles: hits, padding: 80 } }, { duration: 300 }); });
})();
</script>
</body>
</html>
"""
