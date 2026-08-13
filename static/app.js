const POLL_MS = 500;
const COLORS = {
  pending: "var(--pending)",
  running: "var(--running)",
  success: "var(--success)",
  failed: "var(--failed)",
  skipped: "var(--skipped)",
  timed_out: "var(--timed_out)",
};

const svg = document.getElementById("graph");
const summaryEl = document.getElementById("summary");
const nameEl = document.getElementById("dag-name");
const panel = document.getElementById("task-panel");
const detailsEl = document.getElementById("task-details");

function ensureDefs() {
  if (svg.querySelector("defs")) return;
  const defs = document.createElementNS("http://www.w3.org/2000/svg", "defs");
  defs.innerHTML = `
    <marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5"
            markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0,0 L10,5 L0,10 z" fill="#3a4150" />
    </marker>`;
  svg.appendChild(defs);
}

function computePositions(layers, tasks) {
  const positions = {};
  const layerW = 220;
  const nodeH = 64;
  const nodeGapY = 20;
  const marginX = 60;
  const marginY = 30;

  layers.forEach((layer, li) => {
    layer.forEach((name, ni) => {
      positions[name] = {
        x: marginX + li * layerW,
        y: marginY + ni * (nodeH + nodeGapY),
        w: 170,
        h: nodeH,
      };
    });
  });
  return positions;
}

function el(tag, attrs, text) {
  const e = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [k, v] of Object.entries(attrs || {})) e.setAttribute(k, v);
  if (text !== undefined) e.textContent = text;
  return e;
}

function render(state) {
  nameEl.textContent = `DAG: ${state.name}`;

  const tasks = state.tasks || {};
  const counts = {};
  for (const t of Object.values(tasks)) counts[t.status] = (counts[t.status] || 0) + 1;
  summaryEl.innerHTML = Object.entries(counts)
    .map(([status, n]) => `<span style="color:${COLORS[status] || "#fff"}">${status}: ${n}</span>`)
    .join("");

  svg.innerHTML = "";
  ensureDefs();

  if (!state.layers) {
    svg.appendChild(el("text", { x: 20, y: 30, fill: "#e0393e" }, "DAG has a cycle or is invalid — cannot lay out."));
    return;
  }

  const positions = computePositions(state.layers, tasks);
  const maxY = Math.max(60, ...Object.values(positions).map(p => p.y + p.h + 40));
  const maxX = Math.max(400, ...Object.values(positions).map(p => p.x + p.w + 40));
  svg.setAttribute("height", maxY);
  svg.setAttribute("viewBox", `0 0 ${maxX} ${maxY}`);

  // edges first (so nodes draw on top)
  for (const [name, t] of Object.entries(tasks)) {
    const to = positions[name];
    if (!to) continue;
    for (const dep of t.depends_on || []) {
      const from = positions[dep];
      if (!from) continue;
      const x1 = from.x + from.w, y1 = from.y + from.h / 2;
      const x2 = to.x, y2 = to.y + to.h / 2;
      const mx = (x1 + x2) / 2;
      const path = `M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}`;
      svg.appendChild(el("path", { d: path, class: "edge" }));
    }
  }

  // nodes
  for (const [name, t] of Object.entries(tasks)) {
    const p = positions[name];
    if (!p) continue;
    const g = el("g", { transform: `translate(${p.x},${p.y})`, "data-task": name });
    g.style.cursor = "pointer";

    const color = COLORS[t.status] || "#666";
    const rect = el("rect", {
      class: "node-box", width: p.w, height: p.h, rx: 8,
      fill: "#1a1f27", stroke: color,
    });
    if (t.status === "running") rect.style.filter = "drop-shadow(0 0 6px " + color + ")";
    g.appendChild(rect);

    g.appendChild(el("text", { class: "node-label", x: 10, y: 22 }, name));
    g.appendChild(el("text", { class: "node-sub", x: 10, y: 40 }, t.status));
    let sub2 = t.attempts > 1 ? `attempt ${t.attempts}` : "";
    if (t.duration != null) sub2 += (sub2 ? " · " : "") + `${t.duration.toFixed(2)}s`;
    g.appendChild(el("text", { class: "node-sub", x: 10, y: 54 }, sub2));

    g.addEventListener("click", () => showDetails(name, t));
    svg.appendChild(g);
  }
}

function showDetails(name, t) {
  panel.classList.add("open");
  detailsEl.innerHTML = `
    <div class="row"><span class="k">name:</span> ${name}</div>
    <div class="row"><span class="k">status:</span> ${t.status}</div>
    <div class="row"><span class="k">depends_on:</span> ${(t.depends_on || []).join(", ") || "(none)"}</div>
    <div class="row"><span class="k">attempts:</span> ${t.attempts} / ${t.retries + 1}</div>
    <div class="row"><span class="k">timeout:</span> ${t.timeout ?? "none"}</div>
    <div class="row"><span class="k">duration:</span> ${t.duration != null ? t.duration.toFixed(3) + "s" : "-"}</div>
    ${t.error ? `<div class="row"><span class="k">error:</span></div><pre>${escapeHtml(t.error)}</pre>` : ""}
  `;
}

function escapeHtml(s) {
  return s.replace(/[&<>]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" }[c]));
}

async function poll() {
  try {
    const res = await fetch("/api/state");
    const state = await res.json();
    render(state);
  } catch (e) {
    // server may be mid-restart; just retry on next tick
  } finally {
    setTimeout(poll, POLL_MS);
  }
}

poll();
