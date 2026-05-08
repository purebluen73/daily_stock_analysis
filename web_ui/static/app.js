const $ = (id) => document.getElementById(id);
const esc = (value) => String(value ?? "").replace(/[&<>"']/g, (ch) => ({"&":"&amp;","<":"&lt;",">":"&gt;","\"":"&quot;","'":"&#39;"}[ch]));

function kv(label, value, cls = "") {
  return `<div class="kv"><span>${esc(label)}</span><span class="value ${cls}">${esc(value ?? "—")}</span></div>`;
}

function item(title, body) {
  return `<div class="item"><strong>${esc(title)}</strong><div class="muted">${esc(body ?? "")}</div></div>`;
}

async function api(path, options = {}) {
  const url = path.startsWith("http") ? path : `${window.location.protocol}//${window.location.host}${path}`;
  const res = await fetch(url, {headers: {"Content-Type": "application/json"}, ...options});
  const text = await res.text();
  let data;
  try { data = text ? JSON.parse(text) : {}; } catch { data = {raw: text}; }
  if (!res.ok) throw new Error(`${res.status} ${JSON.stringify(data)}`);
  return data;
}

function renderDecision(data) {
  const rank = data.mq_rank || {};
  const first = (rank.buy_candidates || [])[0] || {};
  $("decisionMeta").textContent = rank.timestamp || "—";
  $("decisionBody").innerHTML = [
    kv("周期", rank.cycle_id),
    kv("候选池", `${rank.pre_filter_count ?? "—"} / ${rank.total_pool ?? "—"}`),
    kv("第一候选", first.code ? `${first.code} · ${first.weight_tier || ""}` : "—"),
    kv("组合观点", rank.portfolio_comment),
    `<div class="list">${(rank.buy_candidates || []).slice(0, 6).map(x => item(`${x.rank || ""} ${x.code || ""} ${x.weight_tier || ""}`, x.reason)).join("")}</div>`
  ].join("");
}

function renderMq(data) {
  const mq = data.mq_portfolio || {};
  $("mqMeta").textContent = mq.last_updated || "—";
  const positions = Object.entries(mq.intended_positions || {}).map(([code, v]) => item(code, `weight=${v.target_weight ?? "—"} phase=${v.phase ?? "—"} confidence=${v.confidence ?? "—"}`)).join("");
  $("mqBody").innerHTML = [
    kv("最后更新", mq.last_updated),
    kv("最后对账", mq.last_reconcile),
    kv("计划持仓", mq.intended_positions_count),
    kv("冷却数量", mq.exit_cooldown_count),
    positions || `<span class="muted">暂无计划持仓</span>`
  ].join("");
}

function renderHerd(data) {
  const h = data.quant_herd || {};
  const u = h.uniqueness || {};
  $("herdMeta").textContent = h.generated_at || "—";
  $("herdBody").innerHTML = [
    kv("信号", h.signal, h.signal === "EXIT_WARNING" ? "warn" : ""),
    kv("日期", h.date),
    kv("Signal ID", h.signal_id),
    kv("唯一性", u.status ? `${u.status} ${u.ratio ?? ""}` : "—"),
    kv("持有", (h.holding || []).join(", ") || "—"),
    `<div class="list">${(h.layer2_candidates || []).slice(0, 5).map(x => item(`${x.code || ""} ${x.name || ""} score=${x.score ?? "—"}`, `turnover=${x.turnover_amount ?? "—"} pct=${x.change_pct ?? "—"}% pattern=${x.price_pattern ?? "—"}`)).join("")}</div>`
  ].join("");
}

async function loadWatchlist() {
  const data = await api("/api/watchlist");
  $("watchlistInput").value = (data.codes || []).join("\n");
  $("watchlistMeta").textContent = `${(data.codes || []).length} codes · ${data.meta?.mtime || ""}`;
}

async function saveWatchlist() {
  const codes = $("watchlistInput").value.split(/\s+/).map(x => x.trim()).filter(Boolean);
  $("saveWatchlist").disabled = true;
  $("watchlistResult").textContent = "保存中";
  try {
    const data = await api("/api/watchlist", {method: "POST", body: JSON.stringify({codes})});
    $("watchlistResult").textContent = `已保存 ${data.count} 个，audit=${data.audit_status}`;
    await loadWatchlist();
  } catch (err) {
    $("watchlistResult").textContent = `失败：${err.message}`;
  } finally {
    $("saveWatchlist").disabled = false;
  }
}

function renderReports(data) {
  const r = data.report_context || {};
  const e = data.evening_review || {};
  $("reportsMeta").textContent = r.updated_at || e.updated_at || "—";
  const latest = r.latest || {};
  $("reportsBody").innerHTML = [
    kv("Report Context", r.updated_at),
    kv("Email Report", latest.email ? `${latest.email.trade_date} · ${latest.email.report_name}` : "—"),
    kv("Watchlist Report", latest.watchlist ? `${latest.watchlist.trade_date} · ${latest.watchlist.report_name}` : "—"),
    kv("Evening", e.date ? `${e.date} · 涨=${e.advancers ?? "—"} 跌=${e.decliners ?? "—"}` : "—"),
    `<div class="list">${(e.concepts || []).slice(0, 6).map(x => item(x.name, `change=${x.change_pct ?? "—"}% source=${x.source || ""}`)).join("")}</div>`
  ].join("");
}

function renderIntraday(data) {
  const intraday = data.intraday || {};
  $("intradayMeta").textContent = `${intraday.count || 0} records`;
  const rows = intraday.latest || [];
  $("intradayTable").innerHTML = `<thead><tr><th>时间</th><th>代码</th><th>名称</th><th>决策</th><th>理由</th></tr></thead><tbody>${rows.map(x => `<tr><td>${esc(x.timestamp)}</td><td>${esc(x.code)}</td><td>${esc(x.name)}</td><td>${esc(x.simulated_decision)}</td><td>${esc(x.llm_reason)}</td></tr>`).join("")}</tbody>`;
}

async function loadDashboard() {
  try {
    const data = await api("/api/dashboard");
    $("freshness").textContent = data.generated_at || "已连接";
    renderDecision(data);
    renderMq(data);
    renderHerd(data);
    renderReports(data);
    renderIntraday(data);
  } catch (err) {
    $("freshness").textContent = `加载失败 ${err.message}`;
  }
}

async function runTask(task, button) {
  button.disabled = true;
  $("taskResult").textContent = `${task} running...`;
  try {
    const data = await api("/api/tasks/run", {method: "POST", body: JSON.stringify({task})});
    $("taskResult").textContent = JSON.stringify(data, null, 2);
    await loadDashboard();
  } catch (err) {
    $("taskResult").textContent = `失败：${err.message}`;
  } finally {
    button.disabled = false;
  }
}

$("saveWatchlist").addEventListener("click", saveWatchlist);
document.querySelectorAll("[data-task]").forEach(btn => btn.addEventListener("click", () => runTask(btn.dataset.task, btn)));

loadDashboard();
loadWatchlist().catch(err => { $("watchlistResult").textContent = `加载失败：${err.message}`; });
setInterval(loadDashboard, 30000);
