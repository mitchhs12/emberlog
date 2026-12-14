"use strict";

const $ = (id) => document.getElementById(id);
const paths = {
  grid: "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
  logs: "M4 5h16M4 10h12M4 15h16M4 20h9",
  network: "M9 3h6v5H9zM3 16h6v5H3zM15 16h6v5h-6zM12 8v4M6 16v-4h12v4",
  replay: "M4 10a8.5 8.5 0 1 1 1.5 7M4 4v6h6M11 9l5 3-5 3z",
  sun: "M17 12a5 5 0 1 1-10 0 5 5 0 0 1 10 0ZM12 2v2M12 20v2M4.9 4.9l1.4 1.4M17.7 17.7l1.4 1.4M2 12h2M20 12h2M4.9 19.1l1.4-1.4M17.7 6.3l1.4-1.4",
  moon: "M21 14a9 9 0 0 1-11-11A9 9 0 1 0 21 14Z",
  clock: "M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0ZM12 7v5l3 2",
  pause: "M8 5v14M16 5v14",
  play: "M6 4l13 8-13 8z",
  refresh: "M20 10a8 8 0 0 0-14-3L3 10m0-6v6h6M4 14a8 8 0 0 0 14 3l3-3m0 6v-6h-6",
  close: "M5 5l14 14M5 19 19 5",
  down: "M6 9l6 6 6-6",
  right: "M9 6l6 6-6 6",
  arrow: "M4 12h15M13 6l6 6-6 6",
  search: "M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0ZM15 15l6 6",
  stack: "m2 7 10-5 10 5-10 5zM2 12l10 5 10-5M2 17l10 5 10-5",
  pulse: "M2 12h5l3-9 4 18 3-9h5",
  drive: "M3 13h18v7H3zM3 13l3-9h12l3 9M7 16.5h.1M11 16.5h.1",
  speed: "M3 17a10 10 0 1 1 18 0H3ZM12 13l4-5M6 11h.1M12 6h.1M18 11h.1",
  server: "M3 4h18v6H3zM3 14h18v6H3zM7 7h.1M7 17h.1",
  shield: "M12 2L4 5v6c0 5 4 9 8 11 4-2 8-6 8-11V5zM8 12l3 3 5-6",
};
const svgIcon = (name) =>
  '<svg aria-hidden="true" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><path d="' +
  paths[name] +
  '"/></svg>';
const icon = (name) => "<i>" + svgIcon(name) + "</i>";
const esc = (input) =>
  String(input).replace(
    /[&<>"']/g,
    (ch) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[ch])
  );
const fmt = (n) => (n == null ? "—" : n.toLocaleString("en-US"));
const ms = (n) => (n == null ? "—" : (n / 1000).toFixed(n < 10000 ? 2 : 1));
const sum = (rows, k) => rows.reduce((s, row) => s + row[k], 0);
const time = (epoch) => new Date(epoch).toLocaleTimeString("en-GB", { hour12: false });
const bytes = (n) => {
  const unit = Math.min(4, Math.floor(Math.log2(Math.max(1, n)) / 10));
  return [Number((n / 1024 ** unit).toFixed(unit ? 2 : 0)), ["B", "KiB", "MiB", "GiB", "TiB"][unit]];
};
const duration = (s) =>
  s < 60
    ? s + "s"
    : s < 3600
    ? Math.floor(s / 60) + "m " + (s % 60) + "s"
    : Math.floor(s / 3600) + "h " + Math.floor((s % 3600) / 60) + "m";
const fact = (title, value) =>
  '<div class="infoRow"><span>' + esc(title) + "</span><b>" + esc(value) + "</b></div>";
const bar = (n, max, color = "var(--orange)") =>
  '<div class="bar"><span style="--barcolor:' +
  color +
  ";width:" +
  (100 * n) / Math.max(max, 1) +
  '%"></span></div>';
const color = ["var(--orange)", "var(--blue)", "var(--purple)", "var(--green)"];
const series = { records: color[0], p50: color[3], p95: color[1], p99: color[2] };
const visible = new Set(["p50", "p95", "p99"]);
const pages = {
  overview: "Broker overview",
  logs: "Log stream",
  replication: "Replication",
  recovery: "Recovery replay",
};
let page,
  data,
  paused = false,
  busy = false,
  fetched = 0,
  online = false,
  rows = [],
  filtered = [];
let pending = [],
  stream,
  logKey = "",
  logWarning = "",
  rowTimer,
  requestId = 0;
let replay,
  phase = 0,
  autoPlay;

document.querySelectorAll("[data-icon]").forEach((el) => (el.innerHTML = svgIcon(el.dataset.icon)));
function theme(light) {
  document.documentElement.classList.toggle("light", light);
  $("theme").innerHTML = icon(light ? "moon" : "sun");
}
try {
  theme(localStorage.getItem("ember-theme") === "light");
} catch {
  theme(false);
}
$("theme").onclick = () => {
  const light = !document.documentElement.classList.contains("light");
  theme(light);
  try {
    localStorage.setItem("ember-theme", light ? "light" : "dark");
  } catch {
    /* Private browser */
  }
};

function spark(values, accent, key) {
  const valid = values.filter((n) => n != null);
  if (valid.length < 2) return "";
  const low = Math.min(...valid),
    high = Math.max(...valid);
  const y = (n) => (high === low ? 20 : 33 - (29 * (n - low)) / (high - low));
  const pts = values.map((v, i) => [(100 * i) / (values.length - 1), v == null ? 33 : y(v)]);
  const d = "M" + pts.map((a) => a.join(",")).join("L");
  return (
    '<svg class="spark" aria-hidden="true" viewBox="0 0 100 38" preserveAspectRatio="none"><defs><linearGradient id="mini' +
    key +
    '" x2="0" y2="1"><stop stop-color="' +
    accent +
    '" stop-opacity=".2"/><stop offset="1" stop-color="' +
    accent +
    '" stop-opacity="0"/></linearGradient></defs><path d="' +
    d +
    'V38H0Z" fill="url(#mini' +
    key +
    ')"/><path d="' +
    d +
    '" fill="none" stroke="' +
    accent +
    '" stroke-width="1.55" stroke-linejoin="round" vector-effect="non-scaling-stroke"/></svg>'
  );
}
function metric(name, title, value, unit, hint, idx, graph = "") {
  return (
    '<div class="metric" style="--accent:' +
    color[idx] +
    '"><div class="metricLabel">' +
    icon(name) +
    esc(title) +
    '</div><div class="measure">' +
    esc(value) +
    "<span>" +
    esc(unit) +
    '</span></div><div class="small">' +
    esc(hint) +
    "</div>" +
    graph +
    "</div>"
  );
}
function renderSummary() {
  const points = data.history.slice(-30),
    last = points.at(-1),
    parts = data.partitions;
  const [size, unit] = bytes(sum(parts, "bytes"));
  const healthy = parts.filter((p) => p.healthy).length;
  const history = points.map((p) => p.records);
  $("summary").innerHTML =
    metric(
      "pulse",
      "Ingestion rate",
      fmt(last?.records),
      "rec/s",
      "Last full second",
      0,
      spark(history, color[0], "rate")
    ) +
    metric(
      "speed",
      "P99 latency",
      ms(last?.p99),
      "ms",
      last?.requests ? fmt(last.requests) + " successful requests" : "No recent appends",
      2,
      spark(
        points.map((p) => p.p99),
        color[2],
        "p99"
      )
    ) +
    metric(
      "stack",
      "Stored records",
      fmt(sum(parts, "offset")),
      "",
      healthy + " of " + parts.length + " partitions healthy",
      1
    ) +
    metric("drive", "WAL footprint", size, unit, fmt(sum(parts, "segments")) + " segments on this node", 3);
}
function graph(el, samples, keys) {
  const w = el.clientWidth,
    h = el.clientHeight;
  if (w < 80) return;
  const history = Math.max(10, samples.length);
  const divisor = keys[0] === "records" ? 1 : 1000;
  const valid = samples.flatMap((s) => keys.map((k) => s[k])).filter((v) => v != null);
  const max = Math.max(0, ...valid) / divisor;
  const rough = (max || 4) / 4;
  const mag = 10 ** Math.floor(Math.log10(rough));
  const tick = ([1, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10].find((n) => n * mag >= rough) || 10) * mag;
  const ceiling = tick * 4;
  const short = (n) =>
    n >= 1e6
      ? Number((n / 1e6).toFixed(2)) + "M"
      : n >= 1e3
      ? Number((n / 1e3).toFixed(2)) + "k"
      : Number(n.toPrecision(3));
  const l = 45,
    r = w - 20,
    b = h - 28,
    t = 10;
  const x = (i) => r - ((samples.length - 1 - i) * (r - l)) / (history - 1);
  const y = (v) => b - (v / divisor / ceiling) * (b - t);
  let shapes = "";
  for (let i = 0; i <= 4; i++) {
    const py = t + ((b - t) * i) / 4;
    shapes +=
      '<path class="grid" d="M' +
      l +
      " " +
      py +
      "H" +
      r +
      '"/><text x="' +
      (l - 9) +
      '" y="' +
      (py + 4) +
      '" text-anchor="end">' +
      short(tick * (4 - i)) +
      "</text>";
  }
  const steps = w < 400 ? 3 : 5;
  for (let i = 0; i <= steps; i++) {
    const px = l + (i * (r - l)) / steps;
    const ago = Math.round(((steps - i) * (history - 1)) / steps);
    shapes +=
      '<text x="' +
      px +
      '" y="' +
      (h - 6) +
      '" text-anchor="' +
      (i === 0 ? "start" : i === steps ? "end" : "middle") +
      '">' +
      (ago ? time(fetched - ago * 1000) : "Now") +
      "</text>";
  }
  for (const key of keys) {
    let group = [];
    const paint = () => {
      if (!group.length) return;
      const c = series[key],
        d = "M" + group.map((p) => p.join(",")).join("L");
      const [tx, ty] = group.at(-1);
      if (key === "records") {
        shapes +=
          '<defs><linearGradient id="rateFill" x2="0" y2="1"><stop stop-color="' +
          c +
          '" stop-opacity=".3"/><stop offset="1" stop-color="' +
          c +
          '" stop-opacity=".012"/></linearGradient></defs><path d="' +
          d +
          "V" +
          b +
          "H" +
          group[0][0] +
          'Z" fill="url(#rateFill)"/>';
      }
      shapes +=
        '<path d="' +
        d +
        '" fill="none" stroke="' +
        c +
        '" stroke-width="2" stroke-linejoin="round" stroke-linecap="round"/>';
      if (tx === r || group.length === 1)
        shapes += '<circle cx="' + tx + '" cy="' + ty + '" r="3" fill="' + c + '"/>';
      group = [];
    };
    samples.forEach((s, i) => {
      if (s[key] != null) group.push([x(i), y(s[key])]);
      else paint();
    });
    paint();
  }
  el.innerHTML =
    '<svg width="' +
    w +
    '" height="' +
    h +
    '" aria-hidden="true">' +
    shapes +
    '</svg><div class="guide" hidden></div><div class="tip" hidden></div>' +
    (!valid.length || max === 0 ? '<div class="chartEmpty">Waiting for acknowledged writes</div>' : "");
  const tip = el.querySelector(".tip"),
    guide = el.querySelector(".guide");
  const hide = () => (tip.hidden = guide.hidden = true);
  function show(e) {
    const px = e.clientX - el.getBoundingClientRect().left;
    const i = Math.round(((px - r) * (history - 1)) / (r - l)) + samples.length - 1;
    const s = samples[i];
    if (!s) return hide();
    tip.innerHTML =
      esc(time(fetched - 1000 * (samples.length - 1 - i))) +
      keys
        .map(
          (k) =>
            '<div style="color:' +
            series[k] +
            '">' +
            (k === "records" ? fmt(s.records) + " rec/s" : k.toUpperCase() + "  " + ms(s[k]) + " ms") +
            "</div>"
        )
        .join("");
    guide.style.left = x(i) + "px";
    tip.hidden = guide.hidden = false;
    tip.style.left =
      (x(i) + tip.offsetWidth + 12 > w ? Math.max(0, x(i) - tip.offsetWidth - 10) : x(i) + 10) + "px";
  }
  el.onpointermove = show;
  el.onpointerleave = hide;
}
function charts() {
  if (!data || page !== "overview") return;
  const samples = data.history.slice(-Number($("range").value));
  $("rateLegend").textContent =
    "Peak " + (samples.length ? fmt(Math.max(...samples.map((p) => p.records))) : "—") + " rec/s";
  graph($("rate"), samples, ["records"]);
  graph(
    $("latency"),
    samples,
    ["p50", "p95", "p99"].filter((k) => visible.has(k))
  );
}
$("legend").innerHTML = ["p50", "p95", "p99"]
  .map(
    (k) =>
      '<button data-series="' +
      k +
      '" aria-pressed="true"><em style="--series:' +
      series[k] +
      '"></em>' +
      k.toUpperCase() +
      "</button>"
  )
  .join("");
$("legend").onclick = (e) => {
  const btn = e.target.closest("button");
  if (!btn) return;
  const k = btn.dataset.series;
  if (visible.has(k) && visible.size > 1) visible.delete(k);
  else visible.add(k);
  btn.setAttribute("aria-pressed", String(visible.has(k)));
  charts();
};
$("range").onchange = charts;
new ResizeObserver(charts).observe($("rate"));

function renderParts() {
  const parts = data.partitions,
    max = Math.max(...parts.map((p) => p.bytes));
  $("segmentCount").textContent = fmt(sum(parts, "segments")) + " segments";
  $("parts").innerHTML = parts
    .map(
      (p) =>
        '<tr tabindex="0" data-open="part" data-id="' +
        p.id +
        '">' +
        '<td><div class="cell"><span class="dot ' +
        (p.healthy ? "good" : "bad") +
        '"></span><span class="mono">P' +
        String(p.id).padStart(2, "0") +
        "</span></div></td>" +
        '<td class="mono">' +
        fmt(p.offset) +
        '</td><td><div class="cell"><span class="mono size">' +
        bytes(p.bytes).join(" ") +
        "</span>" +
        bar(p.bytes, max) +
        "</div></td>" +
        '<td class="mono">' +
        fmt(p.segments) +
        '</td><td><i class="chev">' +
        svgIcon("right") +
        "</i></td></tr>"
    )
    .join("");
}
function nodeTable(c, full) {
  return (
    '<div class="tablewrap"><table class="nodeTable"><thead><tr><th>Node</th>' +
    (full ? "<th>Peer address</th><th>Last reply</th>" : "") +
    "<th>Role</th><th>Matched</th><th>Lag</th></tr></thead><tbody>" +
    c.peers
      .map((p) => {
        const role = p.id === c.leader ? "Leader" : c.learners.includes(p.id) ? "Learner" : "Follower";
        const remoteLeader = c.id === c.leader && p.id !== c.id;
        const late = remoteLeader && p.contact_ms != null && p.contact_ms > 1200;
        const contact = !remoteLeader || p.contact_ms == null ? "—" : fmt(p.contact_ms) + " ms";
        const lag = late ? "Stale" : p.lag == null ? "—" : p.lag ? fmt(p.lag) : "0";
        return (
          '<tr><td><span class="nodeName">' +
          icon("server") +
          "Node " +
          p.id +
          (p.id === c.id ? "<small>local</small>" : "") +
          "</span></td>" +
          (full
            ? '<td class="mono">' +
              esc(p.address) +
              '</td><td class="mono ' +
              (late ? "warn" : "") +
              '">' +
              contact +
              "</td>"
            : "") +
          '<td><span class="tag ' +
          role.toLowerCase() +
          '">' +
          role +
          '</span></td><td class="mono">' +
          fmt(p.matched) +
          '</td><td class="mono ' +
          (late ? "warn" : p.lag == null ? "" : p.lag === 0 ? "good" : "warn") +
          '">' +
          lag +
          "</td></tr>"
        );
      })
      .join("") +
    "</tbody></table></div>"
  );
}
function nodePanels() {
  const c = data.cluster;
  if (!c) {
    $("nodePanel").innerHTML =
      '<div class="panelhead"><h2>Broker health</h2><span class="caption">Single node</span></div>' +
      fact(
        "Healthy partitions",
        data.partitions.filter((p) => p.healthy).length + " / " + data.partitions.length
      ) +
      fact("Queued commands", fmt(sum(data.partitions, "queue"))) +
      fact("Append failures · last minute", fmt(sum(data.history.slice(-60), "failures"))) +
      fact("Uptime", duration(data.uptime));
    $("replication").innerHTML =
      '<div class="panel"><div class="empty">This broker is running in single-node mode. Start a Raft group to view voter status, lag and snapshot progress.</div></div>';
    return;
  }
  const isLeader = c.id === c.leader;
  const recent = c.quorum_age_ms != null && c.quorum_age_ms < 1200;
  const info = !c.healthy
    ? ["bad", "Core unavailable"]
    : !isLeader
    ? ["", c.leader ? "Leader observed" : "Election in progress"]
    : recent
    ? ["good", "Recent quorum contact"]
    : ["warn", "Quorum unconfirmed"];
  $("nodePanel").innerHTML =
    '<div class="panelhead"><h2>Replication</h2><a class="link" href="#replication">View details ' +
    icon("arrow") +
    "</a></div>" +
    nodeTable(c, false) +
    '<div class="nodeFoot"><span class="status ' +
    info[0] +
    '">' +
    info[1] +
    '</span><span class="caption">Term ' +
    c.term +
    " &nbsp;·&nbsp; " +
    c.voters.length +
    " voters</span></div>";
  if (page !== "replication") return;
  const age = c.quorum_age_ms == null ? "—" : fmt(c.quorum_age_ms) + " ms";
  const last = fmt(c.last_log);
  $("replication").innerHTML =
    '<div class="summary panel">' +
    metric("network", "Voters", c.voters.length, "", c.learners.length + " learners", 0) +
    metric("shield", "Leader", c.leader ? "Node " + c.leader : "—", "", "Term " + c.term, 3) +
    metric("stack", "Last applied", fmt(c.last_applied), "", "Last log " + last, 1) +
    metric(
      "clock",
      "Quorum contact",
      age,
      "",
      isLeader ? "Time since majority ack" : "Leader reports this value",
      2
    ) +
    "</div>" +
    '<article class="panel"><div class="panelhead"><h2>Cluster members</h2><span class="status ' +
    info[0] +
    '">' +
    info[1] +
    "</span></div>" +
    nodeTable(c, true) +
    '<p class="note" style="margin-top:15px">Lag is measured in log entries. Remote progress is only available on the leader. Stale means no RPC reply for over 1.2 seconds.</p></article>' +
    '<div class="pair"><article class="panel"><div class="panelhead"><h2>Journal</h2></div>' +
    fact("Latest snapshot", fmt(c.snapshot)) +
    fact("Purged through", fmt(c.purged)) +
    fact("Retained entries", c.last_log == null ? "—" : fmt(c.last_log - (c.purged ?? -1))) +
    "</article>" +
    '<article class="panel"><div class="panelhead"><h2>Configuration</h2></div>' +
    fact("Peer transport", c.tls ? "Mutual TLS" : "Loopback HTTP") +
    fact("Membership", c.joint ? "Joint consensus" : "Stable") +
    fact("Voter sets", c.configurations.map((v) => v.join(", ")).join(" → ")) +
    "</article></div>";
}

function render() {
  if (!data || page === "recovery") return;
  const c = data.cluster;
  const identity = c ? "Node " + c.id + " · " + c.role : "Single node";
  $("identity").innerHTML =
    icon("server") +
    esc(identity) +
    '<span class="sep"></span>' +
    esc(location.host) +
    '<span class="sep"></span>Up ' +
    duration(data.uptime);
  $("foot").textContent =
    "EmberLog v" + data.version + "  ·  " + (c ? "Quorum" : "Local sync") + "  ·  Server-side latency";
  $("updated").textContent = "Last update " + time(fetched);
  if (page === "overview") {
    renderSummary();
    charts();
    renderParts();
  }
  if (page !== "logs") nodePanels();
  if ($("partition").options.length !== data.partitions.length + 1) {
    $("partition").innerHTML =
      '<option value="">All partitions</option>' +
      data.partitions
        .map((p) => '<option value="' + p.id + '">P' + String(p.id).padStart(2, "0") + "</option>")
        .join("");
  }
  renderRows();
}

// Preserve the full nanosecond timestamps when decoding the native JSON API.
const parseRowData = (raw) =>
  JSON.parse(raw.replace(/("(?:timestamp_ns|ingested_at_ns|offset)"\s*:\s*)(-?\d+)/g, '$1"$2"'));
const clockLabel = (row) => {
  const stamp = new Date(Number(BigInt(row.timestamp_ns) / 1000000n));
  return time(stamp) + "." + String(stamp.getMilliseconds()).padStart(3, "0");
};
const logLevel = (row) => (row.labels.level || row.labels.severity || "").toUpperCase();
const logName = (row) =>
  row.labels.service || row.labels.app || row.labels.job || Object.values(row.labels)[0] || "—";
function renderRows() {
  if (!["logs", "overview"].includes(page)) return;
  const full = page === "logs";
  const needle = $("search").value.trim().toLowerCase();
  const level = $("level").value;
  const part = $("partition").value;
  filtered = full
    ? rows.filter(
        (r) =>
          (!part || String(r.partition) === part) &&
          (!level || logLevel(r) === level) &&
          (!needle ||
            r.line.toLowerCase().includes(needle) ||
            Object.entries(r.labels).some((a) => a.join("=").toLowerCase().includes(needle)))
      )
    : rows.slice(0, 6);
  $("logInfo").hidden = !full;
  const channel = paused
    ? "Paused"
    : stream?.readyState === 1
    ? "Live tail · newest arrivals first"
    : "Recent records · event time";
  $("logInfo").textContent =
    channel +
    " · " +
    fmt(filtered.length) +
    " of " +
    fmt(rows.length) +
    " visible" +
    (logWarning ? " · " + logWarning : "");
  if (!filtered.length) {
    $("logRows").innerHTML =
      '<div class="empty">' +
      esc(
        logWarning ||
          (rows.length ? "No records match these filters." : "No committed records in this view yet.")
      ) +
      "</div>";
    return;
  }
  $("logRows").innerHTML =
    '<table class="logtable"><thead><tr><th>Time · local</th><th>Level</th><th>Service</th><th>Part.</th><th>Message</th></tr></thead><tbody>' +
    filtered
      .map((r, i) => {
        const level = logLevel(r);
        const css = ["WARN", "INFO", "ERROR", "DEBUG"].includes(level) ? level.toLowerCase() : "";
        return (
          '<tr data-open="log" data-id="' +
          i +
          '" tabindex="0"><td>' +
          clockLabel(r) +
          '</td><td><span class="level ' +
          css +
          '">' +
          esc(level || "—") +
          "</span></td><td>" +
          esc(logName(r)) +
          "</td><td>P" +
          String(r.partition).padStart(2, "0") +
          "</td><td>" +
          esc(r.line.slice(0, 512)) +
          "</td></tr>"
        );
      })
      .join("") +
    "</tbody></table>";
}
function mergeRows(incoming) {
  const seen = new Set();
  rows = incoming
    .concat(rows)
    .filter((r) => {
      const key = r.partition + ":" + r.offset;
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    })
    .slice(0, 200);
}
function stopTail() {
  stream?.close();
  stream = null;
  pending = [];
  clearTimeout(rowTimer);
  rowTimer = null;
  requestId++;
}
function liveTail() {
  if (stream || paused || page !== "logs") return;
  stream = new EventSource("/v1/tail");
  stream.addEventListener("record", (e) => {
    pending.push(parseRowData(e.data));
    if (pending.length > 200) pending.splice(0, pending.length - 200);
    if (!rowTimer)
      rowTimer = setTimeout(() => {
        rowTimer = null;
        mergeRows(pending.reverse());
        pending = [];
        renderRows();
      }, 250);
  });
  stream.addEventListener("lagged", (e) => {
    logWarning = "Tail skipped " + JSON.parse(e.data).skipped + " events";
    logKey = "";
  });
  stream.onerror = () => {
    stopTail();
    logWarning = "Tail reconnecting";
    logKey = "";
  };
  stream.onopen = () => {
    logWarning = "";
    logKey = "";
  };
}
async function logs(force) {
  if (page !== "logs" && page !== "overview") return;
  if (data.cluster && data.cluster.leader !== data.cluster.id) {
    stopTail();
    logWarning = "Open the leader’s dashboard for quorum-checked logs.";
    rows = [];
    logKey = "";
    renderRows();
    return;
  }
  liveTail();
  const key = page + ":" + data.partitions.map((p) => p.offset).join(",");
  if (!force && (logKey === key || (stream && logKey))) return;
  const ticket = ++requestId;
  try {
    const limit = page === "logs" ? 100 : 6;
    const reply = await fetch("/v1/records?direction=backward&limit=" + limit, {
      cache: "no-store",
      signal: AbortSignal.timeout(5000),
    });
    if (!reply.ok) throw Error("No data read · HTTP " + reply.status);
    const batch = parseRowData(await reply.text()).records;
    if (ticket !== requestId) return;
    if (stream) mergeRows(batch);
    else rows = batch;
    logKey = key;
    logWarning = "";
  } catch (e) {
    if (ticket !== requestId) return;
    rows = [];
    logKey = "";
    logWarning = e.message;
  }
  renderRows();
}
for (const id of ["search", "level", "partition"]) $(id).oninput = renderRows;
$("clearFilters").onclick = () => {
  for (const id of ["search", "level", "partition"]) $(id).value = "";
  renderRows();
};
function detail(el) {
  const i = Number(el.dataset.id);
  let body = "";
  if (el.dataset.open === "part") {
    const part = data.partitions.find((p) => p.id === i);
    $("detailTitle").textContent = "Partition " + String(i).padStart(2, "0");
    body =
      fact("Next offset", fmt(part.offset)) +
      fact("Committed WAL", bytes(part.bytes).join(" ")) +
      fact("Segment count", fmt(part.segments)) +
      (part.queue != null ? fact("Queued commands", part.queue) : "") +
      '<div style="margin:18px 20px 0"><h3>Segment sizes</h3><p class="caption">Latest ' +
      part.recent_bytes.length +
      " segments · active segment in orange</p></div>";
    const max = Math.max(...part.recent_bytes);
    body +=
      '<div class="segmentGrid">' +
      part.recent_bytes
        .map(
          (n, i) =>
            "<div>#" +
            fmt(part.segments - part.recent_bytes.length + i + 1) +
            bar(n, max, i === part.recent_bytes.length - 1 ? color[0] : color[1]) +
            bytes(n).join(" ") +
            "</div>"
        )
        .join("") +
      "</div>";
  } else {
    const r = filtered[i];
    if (!r) return;
    $("detailTitle").textContent = "Record · P" + String(r.partition).padStart(2, "0") + " / " + r.offset;
    body =
      "<pre>" +
      esc(r.line) +
      "</pre>" +
      fact("Event time · ns", r.timestamp_ns) +
      fact("Ingested · ns", r.ingested_at_ns) +
      Object.entries(r.labels)
        .map(([k, v]) => fact(k, v))
        .join("");
  }
  $("detailContent").innerHTML = body;
  $("detail").showModal();
}
document.addEventListener("click", (e) => {
  const tr = e.target.closest("[data-open]");
  if (tr) detail(tr);
});
document.addEventListener("keydown", (e) => {
  if (e.target.dataset.open && (e.key === "Enter" || e.key === " ")) {
    e.preventDefault();
    detail(e.target);
  }
});
$("close").onclick = () => $("detail").close();

function stopReplay() {
  clearInterval(autoPlay);
  autoPlay = null;
}
function showReplay() {
  if (page !== "recovery" || !replay) return;
  const old = replay.leader_before,
    next = replay.leader_after_failover;
  const nodes = [1, 2, 3];
  const steps = [
    [
      "Group online",
      "Node " +
        old +
        " acknowledges the first 32 records in term " +
        replay.term_before +
        ". All four partitions receive writes.",
      old,
      [],
    ],
    [
      "Leader stopped",
      "The test sends SIGKILL to node " + old + ". The remaining two voters can elect a replacement.",
      null,
      [old],
    ],
    [
      "Majority restored service",
      "Node " +
        next +
        " wins term " +
        replay.term_after_failover +
        ", reads the original records and acknowledges 32 more.",
      next,
      [old],
    ],
    [
      "Quorum lost",
      "With only node " +
        next +
        " running, the write returns " +
        replay.minority_write +
        " and the read returns " +
        replay.minority_read +
        ". The published offsets stay fixed.",
      null,
      nodes.filter((id) => id !== next),
    ],
    [
      "Replicas catch up",
      "After quorum returns, the client writes the final batch. All voters agree on next offsets " +
        replay.caught_up_offsets.join(" / ") +
        ".",
      null,
      [],
    ],
    [
      "Full restart verified",
      "After all processes restart, the client verifies " +
        replay.verified_after_restart +
        " of " +
        replay.acknowledged_records +
        " acknowledged records. Payloads, timestamps and partition offsets match.",
      null,
      [],
    ],
  ];
  const [title, description, leader, down] = steps[phase];
  $("recovery").innerHTML =
    '<div class="panel"><div class="panelhead"><h2>Leader loss and recovery</h2><span class="tag">Recorded run · 3 voters</span></div><div class="replayNodes">' +
    nodes
      .map((id) => {
        const off = down.includes(id),
          lead = leader === id;
        return (
          '<div class="replayNode ' +
          (off ? "off" : lead ? "lead" : "") +
          '">' +
          icon("server") +
          "<h3>Node " +
          id +
          '</h3><span class="tag">' +
          (off
            ? "Offline"
            : lead
            ? "Leader"
            : phase === 3
            ? "Isolated"
            : phase === 1
            ? "Electing"
            : "Voter") +
          "</span></div>"
        );
      })
      .join("") +
    '</div><div class="step">' +
    steps
      .map(
        (s, i) =>
          '<button data-phase="' +
          i +
          '" class="' +
          (phase === i ? "current" : "") +
          '" aria-label="' +
          esc(s[0]) +
          '">' +
          (i + 1) +
          "</button>"
      )
      .join("") +
    '</div><div id="story" aria-live="polite"><h2>' +
    esc(title) +
    "</h2><p>" +
    esc(description) +
    '</p></div><div class="step"><button id="previous" ' +
    (phase ? "" : "disabled") +
    '>Previous</button><button class="primary" id="play">' +
    icon(autoPlay ? "pause" : "play") +
    (autoPlay ? "Pause" : "Play") +
    '</button><button id="next">' +
    (phase === steps.length - 1 ? "Restart" : "Next") +
    '</button></div></div><div class="panelhead"><p class="caption">Stepping through this recording never sends commands to your broker.</p><a class="link" href="/dashboard/replay.json" target="_blank" rel="noopener">Run data ' +
    icon("arrow") +
    "</a></div>";
  const move = (i) => {
    stopReplay();
    phase = i;
    showReplay();
  };
  $("previous").onclick = () => move(Math.max(0, phase - 1));
  $("next").onclick = () => move((phase + 1) % steps.length);
  $("recovery")
    .querySelectorAll("[data-phase]")
    .forEach((btn) => (btn.onclick = () => move(Number(btn.dataset.phase))));
  $("play").onclick = () => {
    if (autoPlay) stopReplay();
    else {
      if (phase === steps.length - 1) phase = 0;
      autoPlay = setInterval(() => {
        if (++phase === steps.length - 1) stopReplay();
        showReplay();
      }, 3000);
    }
    showReplay();
  };
}
async function navigate() {
  const key = location.hash.slice(1);
  page = Object.hasOwn(pages, key) ? key : "overview";
  stopTail();
  stopReplay();
  logKey = "";
  $("title").textContent = pages[page];
  document.querySelectorAll("nav a").forEach((a) => {
    if (a.dataset.page === page) a.setAttribute("aria-current", "page");
    else a.removeAttribute("aria-current");
  });
  for (const id of Object.keys(pages))
    $(id).hidden = page !== id && !(id === "logs" && page === "overview");
  $("filters").hidden = page !== "logs";
  $("logTitle").textContent = page === "logs" ? "Committed records" : "Recent logs";
  $("allLogs").hidden = page === "logs";
  $("tools").hidden = page === "recovery";
  $("rangeField").hidden = page !== "overview";
  $("banner").hidden = true;
  window.scrollTo(0, 0);
  if (page === "recovery") {
    $("identity").textContent = "Recorded failure demonstration";
    $("foot").textContent = "EmberLog · Archived evidence";
    $("updated").textContent = "";
    $("connection").textContent = "Replay";
    $("connection").className = "status";
    try {
      const response = await fetch("/dashboard/replay.json");
      replay = (await response.json()).runs[0];
      showReplay();
    } catch {
      $("recovery").textContent = "The recorded run is unavailable.";
    }
    return;
  }
  render();
  renderConnection();
  refresh(true);
}
function renderConnection() {
  if (page === "recovery") return;
  $("connection").textContent = paused ? "Paused" : online ? "Live" : data ? "Disconnected" : "Connecting";
  $("connection").className = "status " + (paused ? "warn" : online ? "good" : data ? "bad" : "");
}
async function refresh(force = false) {
  if (busy || page === "recovery" || (!force && (paused || document.hidden))) return;
  busy = true;
  try {
    const reply = await fetch("/dashboard/data", { cache: "no-store", signal: AbortSignal.timeout(4500) });
    if (!reply.ok) throw Error("Status unavailable");
    const fresh = await reply.json();
    if (page === "recovery" || (paused && !force)) return;
    if (data && fresh.uptime < data.uptime) {
      stopTail();
      logKey = "";
      rows = [];
    }
    data = fresh;
    fetched = Date.now();
    online = true;
    const unhealthy = data.partitions.some((p) => !p.healthy) || data.cluster?.healthy === false;
    $("banner").hidden = !unhealthy;
    $("banner").textContent = unhealthy ? "This node reports a storage or replication error." : "";
    render();
    await logs(force);
  } catch {
    if (page === "recovery") return;
    online = false;
    $("banner").hidden = false;
    $("banner").textContent =
      "Cannot reach the broker. " +
      (data ? "Showing the last successful sample. " : "") +
      "Retrying automatically.";
  } finally {
    busy = false;
    renderConnection();
  }
}
$("pause").onclick = () => {
  paused = !paused;
  $("pause").innerHTML = icon(paused ? "play" : "pause") + (paused ? "Resume" : "Pause");
  if (paused) {
    stopTail();
    renderRows();
  } else refresh(true);
  renderConnection();
};
$("refresh").onclick = () => refresh(true);
window.addEventListener("hashchange", navigate);
document.addEventListener("visibilitychange", () => {
  if (document.hidden) stopTail();
  else refresh();
});
navigate();
setInterval(() => refresh(), 1000);
