// Live dashboard client: connects to the API WebSocket and renders flagged transactions
// as they arrive. Vanilla JS, no build step.
//
// Two message kinds arrive on the same socket:
//   - a flag         (full transaction record)        -> add a row
//   - {type:"explanation", id, explanation}  -> fill that row's AI cell

const rowsEl = document.getElementById("rows");
const countEl = document.getElementById("count");
const dot = document.getElementById("dot");
const statusText = document.getElementById("status-text");
const emptyEl = document.getElementById("empty");

let count = 0;
const MAX_ROWS = 100; // keep the DOM bounded — this is a live tail, not a history view

function fmtAmount(a, c) {
  return (c ? c + " " : "") + Number(a).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
}

// Colour the score by severity so the eye jumps to the worst offenders.
function scoreClass(s) {
  return s >= 80 ? "sev-high" : s >= 50 ? "sev-med" : "sev-low";
}

function escapeHtml(s) {
  return String(s == null ? "" : s).replace(/[&<>"]/g, (m) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[m]));
}

function addRow(d) {
  emptyEl.style.display = "none";
  const tr = document.createElement("tr");
  tr.dataset.id = d.id; // so an async explanation can find this row later
  const t = d.ts ? new Date(d.ts).toLocaleTimeString() : "";
  // Each fired rule is a badge; hovering shows the human reason + magnitude.
  const rules = (d.rules || [])
    .map((r) => `<span class="badge" title="${escapeHtml(r.reason)}">${escapeHtml(r.name)}</span>`)
    .join(" ");
  const ml = d.ml_score == null ? "—" : Math.round(d.ml_score);
  // The AI explanation may already be present (recent-history rows); otherwise show a
  // pending placeholder that an "explanation" message fills in. The rules badges to its
  // left are the always-available fallback if no explanation ever arrives.
  const explain = d.explanation
    ? `<span>${escapeHtml(d.explanation)}</span>`
    : `<span class="muted">…</span>`;
  tr.innerHTML =
    `<td>${t}</td>` +
    `<td>${escapeHtml(d.user_id)}</td>` +
    `<td class="amt">${fmtAmount(d.amount, d.currency)}</td>` +
    `<td>${escapeHtml(d.merchant)}</td>` +
    `<td>${escapeHtml(d.merchant_category)}</td>` +
    `<td><span class="score ${scoreClass(d.score)}">${d.score}</span></td>` +
    `<td>${ml}</td>` +
    `<td>${rules}</td>` +
    `<td class="explain">${explain}</td>`;
  rowsEl.prepend(tr);
  while (rowsEl.children.length > MAX_ROWS) rowsEl.removeChild(rowsEl.lastChild);
  count++;
  countEl.textContent = count;
}

function setExplanation(id, text) {
  const tr = rowsEl.querySelector(`tr[data-id="${CSS.escape(String(id))}"]`);
  if (!tr) return; // row may have scrolled past MAX_ROWS — harmless
  const cell = tr.querySelector("td.explain");
  if (cell) cell.innerHTML = `<span>${escapeHtml(text)}</span>`;
}

// Connect with auto-reconnect, so the dashboard survives an API restart.
function connect() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  const ws = new WebSocket(`${proto}://${location.host}/ws/flagged`);
  ws.onopen = () => { dot.className = "dot on"; statusText.textContent = "connected"; };
  ws.onmessage = (e) => {
    let m;
    try { m = JSON.parse(e.data); } catch (_) { return; }
    if (m.type === "explanation") setExplanation(m.id, m.explanation);
    else addRow(m);
  };
  ws.onclose = () => {
    dot.className = "dot off";
    statusText.textContent = "disconnected — retrying…";
    setTimeout(connect, 2000);
  };
  ws.onerror = () => ws.close();
}

connect();
