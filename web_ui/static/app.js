const $ = (id) => document.getElementById(id);
const $$ = (selector) => Array.from(document.querySelectorAll(selector));

const state = {
  dashboard: null,
  watchlistCodes: [],
  stockNames: {},
};

const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({
  "&": "&amp;",
  "<": "&lt;",
  ">": "&gt;",
  "\"": "&quot;",
  "'": "&#39;",
}[ch]));

async function api(path, options = {}) {
  const url = path.startsWith("http") ? path : `${window.location.protocol}//${window.location.host}${path}`;
  const headers = {"Content-Type": "application/json", ...(options.headers || {})};
  const res = await fetch(url, {...options, headers});
  const text = await res.text();
  let data;
  try {
    data = text ? JSON.parse(text) : {};
  } catch {
    data = {raw: text};
  }
  if (!res.ok) {
    throw new Error(`${res.status} ${JSON.stringify(data)}`);
  }
  return data;
}

function setText(id, value) {
  const el = $(id);
  if (el) el.textContent = value ?? "--";
}

function normalizeCode(value) {
  const match = String(value ?? "").match(/\d{6}/);
  return match ? match[0] : "";
}

function uniqueCodes(values) {
  const seen = new Set();
  const codes = [];
  values.forEach((value) => {
    const code = normalizeCode(value);
    if (code && !seen.has(code)) {
      seen.add(code);
      codes.push(code);
    }
  });
  return codes;
}

function stockName(code, fallback = "") {
  return String(fallback || state.stockNames?.[code] || "").trim();
}

function stockLabel(code, fallback = "") {
  const safeCode = String(code ?? "").trim();
  if (!safeCode) return "--";
  const name = stockName(safeCode, fallback);
  return name ? `${safeCode} ${name}` : safeCode;
}

function formatNumber(value, digits = 0) {
  const num = Number(value);
  if (!Number.isFinite(num)) return "--";
  return new Intl.NumberFormat("zh-CN", {maximumFractionDigits: digits}).format(num);
}

function formatPercent(value, digits = 2) {
  const num = Number(value);
  if (!Number.isFinite(num)) return "--";
  return `${num.toFixed(digits)}%`;
}

function formatWeight(value) {
  const num = Number(value);
  if (!Number.isFinite(num)) return "--";
  return `${(num * 100).toFixed(2)}%`;
}

function formatMoney(value) {
  const num = Number(value);
  if (!Number.isFinite(num)) return "--";
  if (Math.abs(num) >= 100000000) return `${(num / 100000000).toFixed(2)} 亿`;
  if (Math.abs(num) >= 10000) return `${(num / 10000).toFixed(2)} 万`;
  return formatNumber(num, 2);
}

function metric(label, value, hint = "", tone = "") {
  return `<div class="metric ${esc(tone)}"><span>${esc(label)}</span><strong>${esc(value ?? "--")}</strong><small>${esc(hint ?? "")}</small></div>`;
}

function fact(label, value) {
  return `<div class="fact-row"><span>${esc(label)}</span><strong>${esc(value ?? "--")}</strong></div>`;
}

function tag(value, tone = "") {
  return `<span class="tag ${esc(tone)}">${esc(value ?? "--")}</span>`;
}

function renderTable(id, headers, rows, emptyText = "No records.") {
  const table = $(id);
  if (!table) return;
  const head = `<thead><tr>${headers.map((header) => `<th>${esc(header)}</th>`).join("")}</tr></thead>`;
  const bodyRows = rows.length
    ? rows.map((row) => `<tr>${row.map((cell) => `<td>${cell}</td>`).join("")}</tr>`).join("")
    : `<tr><td colspan="${headers.length}">${esc(emptyText)}</td></tr>`;
  table.innerHTML = `${head}<tbody>${bodyRows}</tbody>`;
}

function connection(ok, text) {
  const el = $("connectionStatus");
  if (!el) return;
  el.classList.remove("warn", "bad", "neutral");
  if (!ok) el.classList.add("bad");
  el.textContent = text;
}

function signalTone(signal) {
  if (!signal) return "neutral";
  if (String(signal).includes("EXIT") || String(signal).includes("WARNING")) return "warn";
  if (String(signal).includes("BUY") || String(signal).includes("HOLD")) return "good";
  return "info";
}

function renderDashboard(data) {
  state.dashboard = data;
  state.stockNames = {...(state.stockNames || {}), ...(data.stock_names || {})};
  connection(true, "Live");
  setText("lastRefresh", data.generated_at || new Date().toLocaleString("zh-CN"));
  renderAnalysis(data);
  renderPortfolio(data);
  renderReports(data);
  renderIntraday(data);
  renderHerd(data);
  renderOps(data);
  renderWatchlist();
}

function renderAnalysis(data) {
  const rank = data.mq_rank || {};
  const candidates = Array.isArray(rank.buy_candidates) ? rank.buy_candidates : [];
  const first = candidates[0] || {};
  const portfolio = data.mq_portfolio || {};
  const report = data.report_context || {};
  const latestEveningStock = report.latest?.evening_stock;
  const herd = data.quant_herd || {};

  $("analysisMetrics").innerHTML = [
    metric("MQ Candidates", candidates.length, `${rank.pre_filter_count ?? "--"} pre-filter / ${rank.total_pool ?? "--"} total`, "info"),
    metric("Top Candidate", first.code ? stockLabel(first.code, first.name) : "--", first.weight_tier || "no tier", "good"),
    metric("Sim Positions", portfolio.intended_positions_count ?? "--", `updated ${portfolio.last_updated || "--"}`, "info"),
    metric("Quant Herd", herd.signal || "--", herd.generated_at || "--", signalTone(herd.signal)),
  ].join("");

  setText("mqRankMeta", `${rank.cycle_id || "--"} · ${rank.timestamp || "--"}`);
  setText("mqComment", rank.portfolio_comment || "No portfolio comment.");

  renderTable("mqCandidateTable", ["Rank", "Code", "Name", "Tier", "Reason"], candidates.map((item) => {
    const code = esc(item.code);
    return [
      esc(item.rank ?? "--"),
      `<span class="code-cell">${code}</span>`,
      `<span class="name-cell">${esc(stockName(item.code, item.name) || "--")}</span>`,
      tag(item.weight_tier || "--", item.weight_tier === "heavy" ? "good" : "info"),
      `<span class="reason-cell">${esc(item.reason || "")}</span>`,
    ];
  }), "No MQ candidates.");

  if (latestEveningStock) {
    setText("headerSubtitle", `${latestEveningStock.report_name || "Latest report"} · ${latestEveningStock.trade_date || ""}`);
  }
}

function renderPortfolio(data) {
  const mq = data.mq_portfolio || {};
  const positions = Object.entries(mq.intended_positions || {});
  setText("mqPortfolioMeta", `updated ${mq.last_updated || "--"}`);
  const rows = [
    fact("Last reconcile", mq.last_reconcile),
    fact("Intended positions", mq.intended_positions_count),
    fact("Exit cooldown", mq.exit_cooldown_count),
  ];
  if (positions.length) {
    rows.push(`<div class="table-wrap"><table><thead><tr><th>Code</th><th>Weight</th><th>Phase</th><th>Confidence</th><th>Entry</th></tr></thead><tbody>${positions.map(([code, item]) => `<tr><td class="code-cell">${esc(stockLabel(code, item.name))}</td><td>${esc(formatWeight(item.target_weight))}</td><td>${esc(item.phase || "--")}</td><td>${esc(item.confidence ?? "--")}</td><td>${esc(item.entry_date || "--")}</td></tr>`).join("")}</tbody></table></div>`);
  } else {
    rows.push(fact("Positions", "No intended positions."));
  }
  if (Array.isArray(mq.stale_orders) && mq.stale_orders.length) {
    rows.push(fact("Stale orders", `${mq.stale_orders.length} item(s)`));
  }
  $("portfolioBody").innerHTML = rows.join("");
}

function renderReports(data) {
  const report = data.report_context || {};
  const evening = data.evening_review || {};
  const latest = report.latest || {};
  setText("reportMeta", report.updated_at || evening.updated_at || "--");
  const concepts = Array.isArray(evening.concepts) ? evening.concepts.slice(0, 6) : [];
  $("reportBody").innerHTML = [
    fact("Evening stock report", latest.evening_stock ? `${latest.evening_stock.trade_date || "--"} · ${latest.evening_stock.report_name || "--"} · ${latest.evening_stock.status || "--"}` : "--"),
    fact("Watchlist report", latest.watchlist ? `${latest.watchlist.trade_date || "--"} · ${latest.watchlist.report_name || "--"} · ${latest.watchlist.status || "--"}` : "--"),
    fact("Market breadth", evening.date ? `涨 ${formatNumber(evening.advancers)} / 跌 ${formatNumber(evening.decliners)} · 涨停 ${formatNumber(evening.limit_up)} / 跌停 ${formatNumber(evening.limit_down)}` : "--"),
    fact("Turnover", formatMoney(evening.turnover_total)),
    concepts.length ? `<div class="table-wrap"><table><thead><tr><th>Concept</th><th>Change</th><th>Top gainers</th></tr></thead><tbody>${concepts.map((concept) => {
      const gainers = (concept.top_gainers || []).slice(0, 4).map((x) => `${x.code || ""} ${x.name || ""} ${formatPercent(x.change_pct, 2)}`).join(" / ");
      return `<tr><td>${esc(concept.name)}</td><td>${esc(formatPercent(concept.change_pct, 2))}</td><td>${esc(gainers)}</td></tr>`;
    }).join("")}</tbody></table></div>` : fact("Concepts", "No concept snapshot."),
  ].join("");
}

function renderIntraday(data) {
  const intraday = data.intraday || {};
  const rows = Array.isArray(intraday.latest) ? intraday.latest : [];
  setText("intradayMeta", `${intraday.count || 0} records`);
  renderTable("intradayTable", ["Time", "Code", "Name", "Decision", "Reason"], rows.map((item) => [
    esc(item.timestamp || "--"),
    `<span class="code-cell">${esc(item.code || "--")}</span>`,
    esc(item.name || stockName(item.code) || "--"),
    tag(item.simulated_decision || "--", "info"),
    esc(item.llm_reason || ""),
  ]), "No intraday simulation records.");
}

function renderHerd(data) {
  const herd = data.quant_herd || {};
  const uniqueness = herd.uniqueness || {};
  const candidates = Array.isArray(herd.layer2_candidates) ? herd.layer2_candidates : [];
  const tone = signalTone(herd.signal);
  const banner = $("herdBanner");
  banner.classList.remove("ok", "bad");
  if (tone === "good") banner.classList.add("ok");
  if (tone === "bad") banner.classList.add("bad");

  setText("herdSignal", herd.signal || "--");
  setText("herdGenerated", herd.generated_at || "--");
  setText("herdSignalId", herd.signal_id || "--");
  setText("herdCandidateMeta", `${candidates.length} candidates · date ${herd.date || "--"}`);
  setText("herdArchive", herd.archive_path || herd.source?.path || "--");

  $("herdMetrics").innerHTML = [
    metric("Holding", (herd.holding || []).join(", ") || "--", "Quant Herd current holding"),
    metric("Uniqueness", uniqueness.status || "--", `ratio ${uniqueness.ratio ?? "--"} · top ${uniqueness.top1 || "--"}`, uniqueness.status === "chaos" ? "warn" : "info"),
    metric("Layer-2", candidates.length, "current candidate count", "info"),
    metric("Notify", herd.notify_status || "--", herd.source?.mtime || "", herd.ok ? "good" : "bad"),
  ].join("");

  renderTable("herdCandidateTable", ["Code", "Name", "Score", "Price", "Turnover", "Turnover rate", "Pattern"], candidates.map((item) => [
    `<span class="code-cell">${esc(item.code || "--")}</span>`,
    esc(item.name || stockName(item.code) || "--"),
    esc(item.score ?? "--"),
    esc(item.latest_price ?? "--"),
    esc(formatMoney(Number(item.turnover_amount) * 100000000)),
    esc(formatPercent(item.turnover_rate, 2)),
    tag(item.price_pattern || "--", "info"),
  ]), "No Quant Herd layer-2 candidates.");
}

function renderOps(data) {
  const ops = data.ops_metrics || {};
  const payload = ops.data || {};
  const counters = payload.counters || {};
  const timers = payload.timers || {};
  setText("opsMeta", payload.updated_at || ops.meta?.mtime || "--");
  const counterRows = Object.entries(counters).slice(0, 8).map(([key, value]) => fact(key, value));
  const timerRows = Object.entries(timers).slice(0, 6).map(([key, value]) => fact(key, `count=${value.count ?? "--"} max=${formatNumber(value.max_ms, 0)}ms`));
  $("opsBody").innerHTML = [
    fact("Last fusion", payload.last_success?.["fusion.run"] || "--"),
    fact("Last bot", payload.last_success?.["bot.run"] || "--"),
    ...counterRows,
    ...timerRows,
  ].join("");
}

function renderWatchlist() {
  const codes = state.watchlistCodes || [];
  setText("watchlistMeta", `${codes.length} codes`);
  const input = $("watchlistInput");
  if (input && document.activeElement !== input) {
    input.value = codes.map((code) => {
      const name = stockName(code);
      return name ? `${code} ${name}` : code;
    }).join("\n");
  }
  renderTable("watchlistTable", ["#", "Code", "Name", "Action"], codes.map((code, index) => [
    esc(index + 1),
    `<span class="code-cell">${esc(code)}</span>`,
    esc(stockName(code) || "--"),
    `<button class="ghost-button" type="button" data-remove-code="${esc(code)}">Remove</button>`,
  ]), "No watchlist codes.");
  $$("[data-remove-code]").forEach((button) => {
    button.addEventListener("click", () => {
      state.watchlistCodes = state.watchlistCodes.filter((code) => code !== button.dataset.removeCode);
      setText("watchlistResult", "Preview changed. Save to persist.");
      renderWatchlist();
    });
  });
}

async function loadDashboard() {
  setText("connectionStatus", "Loading");
  try {
    const data = await api("/api/dashboard");
    renderDashboard(data);
  } catch (err) {
    connection(false, "Error");
    setText("lastRefresh", `Load failed: ${err.message}`);
  }
}

async function loadWatchlist() {
  const data = await api("/api/watchlist");
  state.stockNames = {...(state.stockNames || {}), ...(data.stock_names || {})};
  state.watchlistCodes = Array.isArray(data.codes) ? data.codes.map(String) : [];
  setText("watchlistMeta", `${state.watchlistCodes.length} codes · ${data.meta?.mtime || "--"}`);
  setText("watchlistResult", "");
  renderWatchlist();
}

async function saveWatchlist() {
  const button = $("saveWatchlist");
  button.disabled = true;
  setText("watchlistResult", "Saving...");
  try {
    const data = await api("/api/watchlist", {
      method: "POST",
      body: JSON.stringify({codes: state.watchlistCodes}),
    });
    setText("watchlistResult", `Saved ${data.count} codes · audit=${data.audit_status || "--"}`);
    await loadWatchlist();
  } catch (err) {
    setText("watchlistResult", `Save failed: ${err.message}`);
  } finally {
    button.disabled = false;
  }
}

function applyWatchlistText() {
  state.watchlistCodes = uniqueCodes(($("watchlistInput").value.match(/\d{6}/g) || []));
  setText("watchlistResult", "Preview changed. Save to persist.");
  renderWatchlist();
}

function addWatchCode() {
  const code = normalizeCode($("quickCode").value);
  if (!code) {
    setText("watchlistResult", "Enter a 6-digit code.");
    return;
  }
  if (!state.watchlistCodes.includes(code)) {
    state.watchlistCodes = [...state.watchlistCodes, code];
  }
  $("quickCode").value = "";
  setText("watchlistResult", "Preview changed. Save to persist.");
  renderWatchlist();
}

async function showDetail(name) {
  activateTab("system");
  setText("detailMeta", `${name} loading...`);
  setText("detailViewer", "Loading...");
  try {
    const data = await api(`/api/details/${encodeURIComponent(name)}`);
    setText("detailMeta", `${name} · ${data.meta?.mtime || ""}`);
    $("detailViewer").textContent = JSON.stringify(data, null, 2);
    $("detailViewer").scrollIntoView({behavior: "smooth", block: "center"});
  } catch (err) {
    setText("detailMeta", `${name} failed`);
    setText("detailViewer", err.message);
  }
}

async function loadLogList() {
  try {
    const data = await api("/api/logs");
    const taskLogs = Array.isArray(data.task_runs) ? data.task_runs : [];
    $("taskLogSelect").innerHTML = taskLogs.length
      ? taskLogs.map((item) => `<option value="${esc(item.name)}">${esc(item.name)} · ${esc(item.mtime || "")}</option>`).join("")
      : `<option value="">No task log</option>`;
    setText("logMeta", `audit=${data.audit?.mtime || data.audit?.status || "--"} · task logs=${taskLogs.length}`);
  } catch (err) {
    setText("logMeta", `Log list failed: ${err.message}`);
  }
}

async function loadSelectedLog() {
  const source = $("logSource").value;
  const params = new URLSearchParams({lines: $("logLines").value || "300"});
  if (source === "task_run") params.set("name", $("taskLogSelect").value || "");
  setText("logViewer", "Loading...");
  try {
    const data = await api(`/api/logs/${source}?${params}`);
    setText("logMeta", `${source} · lines=${data.lines ?? "--"} · ok=${data.ok ?? true}`);
    $("logViewer").textContent = data.text || "";
  } catch (err) {
    setText("logViewer", `Load failed: ${err.message}`);
  }
}

async function runTask(task, button) {
  button.disabled = true;
  $("taskResult").textContent = `${task} running...`;
  try {
    const data = await api("/api/tasks/run", {
      method: "POST",
      body: JSON.stringify({task}),
    });
    $("taskResult").textContent = JSON.stringify(data, null, 2);
    await loadDashboard();
    await loadLogList();
  } catch (err) {
    $("taskResult").textContent = `Task failed: ${err.message}`;
  } finally {
    button.disabled = false;
  }
}

function activateTab(name) {
  $$("[data-tab-target]").forEach((button) => {
    button.classList.toggle("active", button.dataset.tabTarget === name);
  });
  $$(".tab-page").forEach((page) => {
    page.classList.toggle("active", page.id === `page-${name}`);
  });
}

function setupEvents() {
  $$("[data-tab-target]").forEach((button) => {
    button.addEventListener("click", () => activateTab(button.dataset.tabTarget));
  });
  $$("[data-detail-button]").forEach((button) => {
    button.addEventListener("click", () => showDetail(button.dataset.detailButton));
  });
  $$("[data-task]").forEach((button) => {
    button.addEventListener("click", () => runTask(button.dataset.task, button));
  });

  $("refreshAll").addEventListener("click", async () => {
    await loadDashboard();
    await loadWatchlist();
    await loadLogList();
  });
  $("reloadWatchlist").addEventListener("click", () => loadWatchlist().catch((err) => setText("watchlistResult", `Load failed: ${err.message}`)));
  $("saveWatchlist").addEventListener("click", saveWatchlist);
  $("addWatchCode").addEventListener("click", addWatchCode);
  $("quickCode").addEventListener("keydown", (event) => {
    if (event.key === "Enter") addWatchCode();
  });
  $("applyWatchlistText").addEventListener("click", applyWatchlistText);

  $("clearDetail").addEventListener("click", () => {
    setText("detailMeta", "Click a JSON button above.");
    setText("detailViewer", "No detail loaded.");
  });
  $("refreshLogs").addEventListener("click", loadLogList);
  $("loadLog").addEventListener("click", loadSelectedLog);
  $("logSource").addEventListener("change", () => {
    $("taskLogSelect").disabled = $("logSource").value !== "task_run";
  });
  $("toggleWrap").addEventListener("click", () => $("logViewer").classList.toggle("nowrap"));
  $("copyLog").addEventListener("click", async () => {
    try {
      await navigator.clipboard.writeText($("logViewer").textContent || "");
      setText("logActionResult", "Copied.");
    } catch {
      setText("logActionResult", "Copy unavailable in this browser context.");
    }
  });
}

document.addEventListener("DOMContentLoaded", () => {
  setupEvents();
  loadDashboard();
  loadWatchlist().catch((err) => setText("watchlistResult", `Load failed: ${err.message}`));
  loadLogList();
  window.setInterval(loadDashboard, 30000);
});
