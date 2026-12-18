// Token 记账本 — 面板逻辑 v1.7.2
// 七个视图：概览 / 用量趋势 / 偷偷用的 / 两个加起来 / 上下文载入 / 运行流水(三栏：会话→运行卡片→走势) / 存储状态

const $ = (s) => document.querySelector(s);

const VIEW_TITLES = {
  overview: "概览",
  usage: "聊天消耗",
  shadow: "后台消耗",
  total: "全部总账",
  ctx: "上下文载入",
  history: "运行流水",
  storage: "存储状态",
};

const SHADOW_TTL = 30000; // 偷偷用的要读主库，30 秒内不重复拉

const state = {
  rows: [],
  storage: null,
  history: null,
  usage: null,
  shadow: null,
  shadowAt: 0,
  trend: null, // 三张走势卡的数据（记账本 / 偷偷用的 / 两个加起来）
  trendAt: 0,
  expanded: new Set(),
  view: "overview",
  selectedDate: null,
  histFilter: "all", // all | group | private | unknown
  histExpanded: new Set(),
  histExpandAll: false,
  histSession: null,
  trendDays: 14, // 用量趋势图展示的天数：7 / 14 / 30
  trendMode: "line", // 趋势图形态：line 平滑曲线 / stack 堆叠构成
  usageScope: "all", // 排行口径：all 全部 / today 今天
  costMode: "token", // 排行展示口径：token / cost（费用视角）
};

// 本地偏好（单价 / 视图口径）尽快回填：必须在首次 load() 之前生效，
// 否则第一次拉排行榜会拿旧口径排序，5 秒后才自我纠正
Object.assign(state, {
  shadowScope: "all",
  hideUnknownModel: false,
  priceIn: Number(lsGet("ci.p.in") || 0),
  priceCache: Number(lsGet("ci.p.cache") || 0),
  priceOut: Number(lsGet("ci.p.out") || 0),
  costMode: lsGet("ci.costmode") === "cost" ? "cost" : "token",
  sessQuery: "",
  sessType: "all",
  sessSort: "recent",
  histSessQuery: "",
});

// ---------- bridge ----------

let bridge = null;

async function ensureBridge(timeout = 10000) {
  const start = Date.now();
  while (Date.now() - start < timeout) {
    const b = window.AstrBotPluginView || window.AstrBotPluginPage;
    if (b) {
      if (typeof b.ready === "function") {
        try {
          await b.ready();
        } catch {
          /* 上下文不可用不影响 API 调用 */
        }
      }
      bridge = b;
      return b;
    }
    await new Promise((r) => setTimeout(r, 120));
  }
  throw new Error("页面桥接未注入：请从 AstrBot 的插件页打开本页");
}

async function call(method, endpoint, payload = {}) {
  if (!bridge) await ensureBridge();
  return method === "GET" ? bridge.apiGet(endpoint, payload) : bridge.apiPost(endpoint, payload);
}

// 兼容两种返回：bridge 自动解包 data 后的业务值，或 {status, data} 原始响应。
// 出错响应（{status:"error"}，没有 data）返回 fallback，别把错误对象当业务数据往下传
function unwrap(res, fallback) {
  if (res === null || res === undefined) return fallback;
  if (Array.isArray(res)) return res;
  if (typeof res === "object") {
    if (res.data !== undefined && res.data !== null) return res.data;
    if (res.status === "error") return fallback;
  }
  return res;
}

// ---------- 格式化与转义 ----------

function fmt(n) {
  if (n === null || n === undefined || Number.isNaN(Number(n))) return "—";
  return Math.round(Number(n)).toLocaleString();
}

function fmtCompact(n) {
  if (n === null || n === undefined || Number.isNaN(Number(n))) return "—";
  const v = Number(n);
  const abs = Math.abs(v);
  if (abs >= 1e8) return `${(v / 1e8).toFixed(2)} 亿`;
  if (abs >= 1e4) return `${(v / 1e4).toFixed(abs >= 1e6 ? 1 : 2)} 万`;
  return Math.round(v).toLocaleString();
}

function numSpan(n, compact = true) {
  if (n === null || n === undefined || Number.isNaN(Number(n))) return "—";
  const exact = fmt(n);
  const shown = compact ? fmtCompact(n) : exact;
  return `<span title="精确值：${escapeAttr(exact)}">${escapeHtml(shown)}</span>`;
}

function fmtBytes(n) {
  if (!n) return "0 B";
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(2)} MB`;
}

function pct(x) {
  return `${(x * 100).toFixed(1)}%`;
}

// ---------- 费用换算（单价在「全部总账」页填，元 / 百万 token） ----------

function lsGet(key) {
  try {
    return localStorage.getItem(key);
  } catch {
    return null; // 隐私模式下拿不到就当没存
  }
}

function lsSet(key, val) {
  try {
    localStorage.setItem(key, val);
  } catch {
    /* 隐私模式下忽略 */
  }
}

function hasPrices() {
  return state.priceIn > 0 || state.priceCache > 0 || state.priceOut > 0;
}

// 费用视角真能生效：开关打开且填了单价。没填单价时按费用排会全是 0、退化成原顺序，
// 所以显示与排序都退回 token 口径，只把「缺单价」这件事在按钮上说清楚
function costActive() {
  return state.costMode === "cost" && hasPrices();
}

// 未命中×输入价 + 命中×缓存价 + 输出×输出价（与后端 _row_cost 同口径）
function moneyOf(cached, uncached, out) {
  return (
    ((Number(uncached) || 0) * state.priceIn +
      (Number(cached) || 0) * state.priceCache +
      (Number(out) || 0) * state.priceOut) /
    1e6
  );
}

// 一行聚合（含 prompt/cached/completion）的费用：没报缓存拆分时按全部未命中保守计价
function costOf(row) {
  const r = row || {};
  const p = Math.max(0, Number(r.prompt_tokens) || 0);
  const c = Math.min(Math.max(0, Number(r.cached_tokens) || 0), p);
  return moneyOf(c, p - c, Number(r.completion_tokens) || 0);
}

function fmtMoney(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  return `¥${Number(v).toLocaleString("zh-CN", { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;
}

function moneySpan(v) {
  if (v === null || v === undefined || Number.isNaN(Number(v))) return "—";
  const exact = fmtMoney(v);
  return `<span title="精确值：${escapeAttr(exact)}">${escapeHtml(exact)}</span>`;
}

// 实体用拼接生成，避免源码里的实体序列被模板层提前解码
const ENT = {
  "&": "&" + "#38;",
  "<": "&" + "#60;",
  ">": "&" + "#62;",
  '"': "&" + "#34;",
  "'": "&" + "#39;",
};

function escapeHtml(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ENT[c]);
}
function escapeAttr(s) {
  return escapeHtml(s).replace(/`/g, "&" + "#96;");
}

// ---------- 提示条 & 对话框 ----------

let toastTimer = null;

function showToast(text) {
  const el = $("#toast");
  el.textContent = text;
  el.hidden = false;
  requestAnimationFrame(() => el.classList.add("show"));
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => {
    el.classList.remove("show");
    setTimeout(() => {
      el.hidden = true;
    }, 320);
  }, 2200);
}

function setupDialog() {
  const backdrop = $("#confirm-backdrop");
  const open = () => {
    backdrop.hidden = false;
  };
  const close = () => {
    backdrop.hidden = true;
  };
  $("#clear").addEventListener("click", open);
  $("#confirm-cancel").addEventListener("click", close);
  backdrop.addEventListener("click", (e) => {
    if (e.target === backdrop) close();
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && !backdrop.hidden) close();
  });
  $("#confirm-ok").addEventListener("click", async () => {
    close();
    try {
      await call("POST", "clear");
      state.expanded.clear();
      await load();
      showToast("已清空记录与统计");
    } catch (e) {
      showToast(e && e.message ? e.message : "清空失败");
    }
  });
}

// ---------- 皮肤切换（自动 / 亮 / 暗） ----------

function setupSkin() {
  const btn = $("#btn-skin");
  const order = ["auto", "light", "dark"];
  const names = { auto: "自动", light: "亮", dark: "暗" };
  const apply = (mode) => {
    document.documentElement.dataset.ciSkin = mode;
    try {
      localStorage.setItem("ci.skin", mode);
    } catch {
      /* 隐私模式下忽略 */
    }
    btn.title = `外观：${names[mode]}`;
  };
  btn.addEventListener("click", () => {
    const cur = document.documentElement.dataset.ciSkin || "auto";
    apply(order[(order.indexOf(cur) + 1) % order.length]);
  });
  apply(document.documentElement.dataset.ciSkin || "auto");
}

// ---------- 数据加载 ----------

// 5 秒轮询 + 手动刷新可能同时在飞：只认最后一次发起的请求，旧响应直接丢掉，
// 否则慢的那次会把新数据盖回旧数据
let loadSeq = 0;

async function load() {
  const seq = ++loadSeq;
  try {
    // 流水接口只在打开流水页时拉取（按天返回，体积不小，不白拉）
    // usage 带上单价与排序口径：费用视角下服务端按费用重排（截断口径才和显示一致）
    const usageParams = {
      price_in: state.priceIn || 0,
      price_cache: state.priceCache || 0,
      price_out: state.priceOut || 0,
      sort: costActive() ? "cost" : "tokens",
    };
    const calls = [call("GET", "records"), call("GET", "storage"), call("GET", "usage", usageParams)];
    let iHistory = -1;
    let iShadow = -1;
    if (state.view === "history") {
      const params = {};
      if (state.selectedDate) params.date = state.selectedDate;
      if (state.histFilter !== "all") params.chat_type = state.histFilter;
      iHistory = calls.push(call("GET", "history", params)) - 1;
    }
    // 偷偷用的要读主库：只在这一页拉，且 30 秒内复用上一次结果
    if ((state.view === "shadow" || state.view === "total") && Date.now() - state.shadowAt > SHADOW_TTL) {
      iShadow = calls.push(call("GET", "shadow").catch(() => null)) - 1;
    }
    // 偷偷用的页和「两个加起来」页的走势卡要读主库，同样 30 秒复用；
    // 31 天口径保证「本月账单」不会被窗口截掉（自然月最长 31 天）
    let iTrend = -1;
    if (TREND_KINDS_BY_VIEW[state.view] && Date.now() - state.trendAt > SHADOW_TTL) {
      iTrend = calls.push(call("GET", "trend", { days: 31 }).catch(() => null)) - 1;
    }
    const results = await Promise.all(calls);
    if (seq !== loadSeq) return;
    const rows = unwrap(results[0], []);
    state.rows = Array.isArray(rows) ? rows : [];
    state.storage = unwrap(results[1], null);
    state.usage = unwrap(results[2], null);
    if (iHistory >= 0) state.history = unwrap(results[iHistory], null);
    if (iShadow >= 0) {
      const res = results[iShadow];
      if (res !== null) {
        state.shadow = unwrap(res, null);
        state.shadowAt = Date.now();
      }
    }
    if (iTrend >= 0) {
      const res = results[iTrend];
      if (res !== null) {
        state.trend = unwrap(res, null);
        state.trendAt = Date.now();
      }
    }
    renderAll();
    // 流水读不出来时明说，别让页面显示成「0 条」
    const histErr =
      (state.storage && state.storage.history_error) ||
      (state.usage && state.usage.error) ||
      (state.history && state.history.error) ||
      "";
    if (histErr) setStatus(`读不到流水：${histErr}`);
    else setStatus(`${new Date().toLocaleTimeString()} 已同步`);
  } catch (e) {
    if (seq !== loadSeq) return;
    setStatus(e && e.message ? e.message : "读取失败");
  }
}

function setStatus(text) {
  $("#status").textContent = text;
}

// ---------- 渲染：缓存圆环 + 指标块 ----------

function aggregate(rows) {
  let promptSum = 0;
  let completionSum = 0;
  let cachedSum = 0;
  let uncachedSum = 0;
  let maxPrompt = 0;
  let cacheSessions = 0;
  for (const r of Array.isArray(rows) ? rows : []) {
    const a = r.actual || {};
    if (typeof a.prompt_tokens === "number") {
      promptSum += a.prompt_tokens;
      maxPrompt = Math.max(maxPrompt, a.prompt_tokens);
    }
    if (typeof a.completion_tokens === "number") completionSum += a.completion_tokens;
    const c = r.cache;
    if (c && (typeof c.cached_tokens === "number" || typeof c.uncached_tokens === "number")) {
      cacheSessions += 1;
      if (typeof c.cached_tokens === "number") cachedSum += c.cached_tokens;
      if (typeof c.uncached_tokens === "number") uncachedSum += c.uncached_tokens;
    }
  }
  const cacheTotal = cachedSum + uncachedSum;
  return {
    sessions: rows.length,
    promptSum,
    completionSum,
    cachedSum,
    uncachedSum,
    maxPrompt,
    cacheSessions,
    hitRate: cacheTotal > 0 ? cachedSum / cacheTotal : null,
  };
}

const RING_C = 2 * Math.PI * 52; // 周长，与 CSS stroke-dasharray 对齐

function renderRing() {
  const agg = aggregate(state.rows);
  const fill = $("#ring-fill");
  const value = $("#ring-value");
  const sub = $("#ring-sub");
  if (agg.hitRate === null) {
    fill.style.strokeDashoffset = String(RING_C);
    value.textContent = "—";
    sub.textContent = agg.cacheSessions ? "无有效数据" : "等待数据";
    fill.classList.remove("bad");
  } else {
    fill.style.strokeDashoffset = String(RING_C * (1 - agg.hitRate));
    value.textContent = pct(agg.hitRate);
    sub.textContent = "平均命中率";
    fill.classList.toggle("bad", agg.hitRate < 0.5);
  }
  $("#agg-cached").innerHTML = agg.cacheSessions ? numSpan(agg.cachedSum) : "—";
  $("#agg-uncached").innerHTML = agg.cacheSessions ? numSpan(agg.uncachedSum) : "—";
  $("#agg-cache-sessions").textContent = agg.cacheSessions ? `${agg.cacheSessions} / ${agg.sessions}` : "—";
}

function tile(label, value, hint, cls = "", badge = "") {
  return `<div class="tile kpi-card">
    <div class="kpi-head">
      <span class="label">${escapeHtml(label)}</span>
      ${badge ? `<span class="kpi-badge ${cls}">${escapeHtml(badge)}</span>` : ""}
    </div>
    <div class="value ${cls}">${value}</div>
    ${hint ? `<div class="hint">${escapeHtml(hint)}</div>` : ""}
  </div>`;
}

function renderTiles() {
  const agg = aggregate(state.rows);
  const avgPerSession = agg.sessions ? Math.round((agg.promptSum + agg.completionSum) / agg.sessions) : 0;
  $("#tiles").innerHTML =
    tile("最近一轮输入合计", numSpan(agg.promptSum), "活跃会话最近一轮送进模型的上下文", "", "输入") +
    tile("最近一轮输出合计", numSpan(agg.completionSum), "模型最近一轮生成的回复总量", "", "输出") +
    tile("单轮最大上下文", numSpan(agg.maxPrompt), "当前单会话最高 prompt 峰值", agg.maxPrompt > 64000 ? "miss" : "", "峰值") +
    tile("单会话平均消耗", numSpan(avgPerSession), `共 ${fmt(agg.sessions)} 个已记录会话`, "hit", "均值");
  $("#session-badge").textContent = `${agg.sessions} 会话`;
  $("#row-count").textContent = String(agg.sessions);
}

// ---------- 渲染：存储状态 ----------

function hourChartHtml(hours) {
  const max = Math.max(1, ...hours);
  const bars = hours
    .map(
      (n, h) =>
        `<div class="hbar-col" title="${escapeAttr(`${h}:00–${h}:59 · ${n} 次运行`)}"><div class="hbar" style="height:${Math.max(2, (n / max) * 100).toFixed(1)}%"></div></div>`,
    )
    .join("");
  // 刻度单独一行，按同样的 24 列排布，才能和柱子逐列对齐
  const ticks = hours
    .map((_, h) => `<span class="hour-tick">${h % 6 === 0 ? h : ""}</span>`)
    .join("");
  return `<div class="hour-bars">${bars}</div><div class="hour-axis">${ticks}</div>`;
}

function renderStorageTiles() {
  const s = state.storage || {};
  $("#storage-stats").innerHTML =
    tile("当前记录", fmt(s.count ?? state.rows.length), `上限 ${fmt(s.max_records ?? "—")} 个会话`) +
    tile(
      "累计丢弃",
      fmt(s.dropped_total ?? 0),
      "超出上限被挤掉的会话数",
      Number(s.dropped_total) ? "miss" : "",
    ) +
    tile("记录文件", fmtBytes(s.file_bytes ?? 0), "records.json") +
    tile("最近保存", escapeHtml(s.saved_at || "—"), s.write_mode === "debounced_atomic" ? "1.5s 防抖原子落盘" : "每次请求落盘");

  // 记录格式对比区的动态数字
  const set = (id, v) => {
    const el = $(id);
    if (el) el.textContent = v;
  };
  set("#stat-fresh", s.fresh_count !== undefined ? fmt(s.fresh_count) : "—");
  set("#stat-legacy", s.legacy_count !== undefined ? fmt(s.legacy_count) : "—");
  set("#stat-avg", s.record_bytes_avg ? fmtBytes(s.record_bytes_avg) : "—");
  set("#stat-maxrec", s.record_bytes_max ? fmtBytes(s.record_bytes_max) : "—");
  set("#stat-proj", s.projected_max_bytes ? fmtBytes(s.projected_max_bytes) : "—");
}

// ---------- 渲染：用量趋势（独立页） ----------

function usageDateStr(offsetDays = 0) {
  const pad = (n) => String(n).padStart(2, "0");
  const d = new Date(Date.now() - offsetDays * 86400000);
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

// 把流水按自然日补成连续序列（没运行的那天补 0），走势图才不会跳日
function trendSeries(days, n) {
  const byDate = new Map((days || []).map((d) => [d.date, d]));
  const out = [];
  for (let i = n - 1; i >= 0; i -= 1) {
    const date = usageDateStr(i);
    const row = byDate.get(date) || null;
    const prompt = Number(row && row.prompt_tokens) || 0;
    const comp = Number(row && row.completion_tokens) || 0;
    const cached = Math.min(Number(row && row.cached_tokens) || 0, prompt);
    const uncached = row ? Math.max(prompt - cached, 0) : 0;
    const cacheRuns = Number(row && row.cache_runs) || 0;
    const ledgerPart = Number(row && row.ledger_tokens) || 0;
    const hiddenPart = Number(row && row.hidden_tokens) || 0;
    out.push({
      date,
      prompt,
      comp,
      cached,
      uncached,
      ledgerPart,
      hiddenPart,
      runs: Number(row && row.runs) || 0,
      total: prompt + comp,
      rate: cacheRuns > 0 && prompt > 0 ? cached / prompt : null,
    });
  }
  return out;
}

function niceMax(v) {
  if (!(v > 0)) return 1;
  const exp = Math.floor(Math.log10(v));
  const base = 10 ** exp;
  const n = v / base;
  const ladder = [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10];
  const step = ladder.find((s) => n <= s + 1e-9) ?? 10;
  return step * base;
}

function axisLabel(n) {
  if (n >= 1e8) return `${(n / 1e8).toFixed(1)}亿`;
  if (n >= 1e4) {
    const w = n / 1e4;
    return `${w % 1 === 0 ? w : w.toFixed(1)}万`;
  }
  if (n >= 1e3) {
    const k = n / 1e3;
    return `${k % 1 === 0 ? k : k.toFixed(1)}k`;
  }
  return String(Math.round(n));
}

// 平滑折线：Catmull-Rom 转三次贝塞尔
function smoothPath(pts) {
  if (!pts.length) return "";
  if (pts.length === 1) return `M${pts[0].x.toFixed(2)},${pts[0].y.toFixed(2)}`;
  let d = `M${pts[0].x.toFixed(2)},${pts[0].y.toFixed(2)}`;
  const T = 0.18;
  for (let i = 0; i < pts.length - 1; i += 1) {
    const p0 = pts[i - 1] || pts[i];
    const p1 = pts[i];
    const p2 = pts[i + 1];
    const p3 = pts[i + 2] || p2;
    const c1x = p1.x + (p2.x - p0.x) * T;
    const c1y = p1.y + (p2.y - p0.y) * T;
    const c2x = p2.x - (p3.x - p1.x) * T;
    const c2y = p2.y - (p3.y - p1.y) * T;
    d += ` C${c1x.toFixed(2)},${c1y.toFixed(2)} ${c2x.toFixed(2)},${c2y.toFixed(2)} ${p2.x.toFixed(2)},${p2.y.toFixed(2)}`;
  }
  return d;
}

const TREND_KINDS_BY_VIEW = { usage: ["ledger"], shadow: ["hidden"], total: ["total"] };

const TREND_EMPTY = {
  ledger: "还没有运行流水，让机器人跑几轮就有了。",
  hidden: "这段时间没有偷偷用的调用。",
  total: "还没有运行流水，让机器人跑几轮就有了。",
};

function trendRows(kind) {
  const t = state.trend;
  if (kind === "ledger") return (t && t.ledger) || (state.usage && state.usage.days) || [];
  if (kind === "hidden") return (t && t.hidden) || [];
  const byDate = new Map();
  const addRows = (rows, sourceKey) => {
    (rows || []).forEach((r) => {
      const cur = byDate.get(r.date) || {
        date: r.date,
        prompt_tokens: 0,
        completion_tokens: 0,
        cached_tokens: 0,
        uncached_tokens: 0,
        ledger_tokens: 0,
        hidden_tokens: 0,
        runs: 0,
        cache_runs: 0,
      };
      ["prompt_tokens", "completion_tokens", "cached_tokens", "uncached_tokens", "runs", "cache_runs"].forEach(
        (k) => {
          cur[k] += Number(r[k]) || 0;
        },
      );
      const rowTotal = (Number(r.prompt_tokens) || 0) + (Number(r.completion_tokens) || 0);
      cur[sourceKey] += rowTotal;
      byDate.set(r.date, cur);
    });
  };
  addRows((t && t.ledger) || [], "ledger_tokens");
  addRows((t && t.hidden) || [], "hidden_tokens");
  return [...byDate.values()];
}

function renderTrend(kind) {
  const card = document.querySelector(`[data-trend="${kind}"]`);
  if (!card) return;
  const plot = card.querySelector("[data-trend-plot]");
  const tip = card.querySelector("[data-trend-tip]");
  if (!plot || !tip) return;

  const rangeLabel = card.querySelector("[data-trend-label]");
  const series = trendSeries(trendRows(kind), state.trendDays);
  const seriesCost = series.reduce((s, d) => s + moneyOf(d.cached, d.uncached, d.comp), 0);
  const activeDays = series.filter((d) => d.total > 0);
  const avgVal = activeDays.length ? activeDays.reduce((s, d) => s + d.total, 0) / activeDays.length : 0;

  if (rangeLabel) {
    rangeLabel.textContent = series.length
      ? `${series[0].date} → ${series[series.length - 1].date} · 日均 ${fmtCompact(avgVal)}${
          hasPrices() ? ` · 区间费用 ${fmtMoney(seriesCost)}` : ""
        }`
      : "—";
  }

  const dbDown = kind !== "ledger" && state.trend && state.trend.available === false;
  const maxTotal = Math.max(0, ...series.map((d) => d.total));
  const legend = card.querySelector("[data-trend-legend]");
  const isStack = state.trendMode === "stack";

  if (legend) {
    if (!isStack) {
      legend.innerHTML = `<span><i class="lg-line"></i>Token 总消耗</span>
        <span><i class="lg-avg"></i>日均参考线 (${fmtCompact(avgVal)})</span>
        <span class="hint">移动鼠标查看明细</span>`;
    } else if (kind === "total") {
      legend.innerHTML = `<span><i class="sw sw-hit"></i>聊天消耗</span>
        <span><i class="sw sw-miss"></i>后台消耗（插件/中间轮）</span>
        <span class="hint">堆叠柱直观对比两类消耗占比</span>`;
    } else {
      legend.innerHTML = `<span><i class="sw sw-hit"></i>输入（命中缓存）</span>
        <span><i class="sw sw-miss"></i>输入（未命中）</span>
        <span><i class="sw sw-comp"></i>输出 token</span>`;
    }
  }

  if (dbDown || !series.length || maxTotal <= 0) {
    plot.innerHTML = `<div class="empty">${
      dbDown ? `读不到 AstrBot 主库：${escapeHtml(state.trend.reason || "未知原因")}` : TREND_EMPTY[kind]
    }</div>`;
    tip.hidden = true;
    return;
  }

  const W = Math.max(360, plot.clientWidth || 720);
  const H = 268;
  const pad = { l: 58, r: 22, t: 22, b: 30 };
  const iw = W - pad.l - pad.r;
  const ih = H - pad.t - pad.b;
  const yMax = niceMax(maxTotal * 1.12);

  const xAt = (i) => pad.l + (series.length === 1 ? iw / 2 : (iw * i) / (series.length - 1));
  const yAt = (v) => pad.t + ih - (v / yMax) * ih;
  const baseY = (pad.t + ih).toFixed(2);

  const gridCount = 4;
  const grid = [];
  for (let g = 0; g <= gridCount; g += 1) {
    const v = (yMax / gridCount) * g;
    const y = yAt(v);
    grid.push(
      `<line class="t-grid" x1="${pad.l}" y1="${y.toFixed(2)}" x2="${(W - pad.r).toFixed(2)}" y2="${y.toFixed(2)}"/>` +
        `<text class="t-ytick" x="${pad.l - 10}" y="${(y + 3.5).toFixed(2)}" text-anchor="end">${axisLabel(v)}</text>`,
    );
  }

  const avgY = yAt(avgVal);
  const avgLine =
    avgVal > 0
      ? `<line class="t-avg-line" x1="${pad.l}" y1="${avgY.toFixed(2)}" x2="${(W - pad.r).toFixed(2)}" y2="${avgY.toFixed(2)}"/>` +
        `<text class="t-avg-tag" x="${(W - pad.r - 4).toFixed(2)}" y="${(avgY - 5).toFixed(2)}" text-anchor="end">日均 ${axisLabel(avgVal)}</text>`
      : "";

  const pts = series.map((d, i) => ({ x: xAt(i), y: yAt(d.total) }));
  let mainLayer = "";

  if (!isStack) {
    const line = `<path class="t-line" d="${smoothPath(pts)}"/>`;
    const area = `<path class="t-area" d="${smoothPath(pts)} L${pts[pts.length - 1].x.toFixed(2)},${baseY} L${pts[0].x.toFixed(2)},${baseY} Z" fill="url(#t-fill-${kind})"/>`;
    const dots = pts
      .map(
        (p, i) =>
          `<circle class="t-dot" data-i="${i}" cx="${p.x.toFixed(2)}" cy="${p.y.toFixed(2)}" r="${series.length > 20 ? 2.4 : 3.2}"/>`,
      )
      .join("");
    mainLayer = `${area}${line}${dots}`;
  } else {
    const barW = Math.max(6, Math.min(24, (iw / Math.max(series.length, 1)) * 0.56));
    mainLayer = series
      .map((d, i) => {
        if (d.total <= 0) return "";
        const cx = xAt(i) - barW / 2;
        if (kind === "total") {
          const hLed = (d.ledgerPart / yMax) * ih;
          const hHid = (d.hiddenPart / yMax) * ih;
          const yLed = pad.t + ih - hLed;
          const yHid = yLed - hHid;
          return (
            `<rect class="bar-seg-hit" x="${cx.toFixed(2)}" y="${yLed.toFixed(2)}" width="${barW.toFixed(2)}" height="${Math.max(0, hLed).toFixed(2)}" rx="2"/>` +
            `<rect class="bar-seg-miss" x="${cx.toFixed(2)}" y="${yHid.toFixed(2)}" width="${barW.toFixed(2)}" height="${Math.max(0, hHid).toFixed(2)}" rx="2"/>`
          );
        } else {
          const hHit = (d.cached / yMax) * ih;
          const hMiss = (d.uncached / yMax) * ih;
          const hComp = (d.comp / yMax) * ih;
          const yHit = pad.t + ih - hHit;
          const yMiss = yHit - hMiss;
          const yComp = yMiss - hComp;
          return (
            `<rect class="bar-seg-hit" x="${cx.toFixed(2)}" y="${yHit.toFixed(2)}" width="${barW.toFixed(2)}" height="${Math.max(0, hHit).toFixed(2)}"/>` +
            `<rect class="bar-seg-miss" x="${cx.toFixed(2)}" y="${yMiss.toFixed(2)}" width="${barW.toFixed(2)}" height="${Math.max(0, hMiss).toFixed(2)}"/>` +
            `<rect class="bar-seg-comp" x="${cx.toFixed(2)}" y="${yComp.toFixed(2)}" width="${barW.toFixed(2)}" height="${Math.max(0, hComp).toFixed(2)}" rx="2"/>`
          );
        }
      })
      .join("");
  }

  let peakIdx = 0;
  series.forEach((d, idx) => {
    if (d.total > series[peakIdx].total) peakIdx = idx;
  });
  const peakPt = pts[peakIdx];
  const peakVal = series[peakIdx].total;
  const peakAnchor = peakIdx > series.length * 0.8 ? "end" : peakIdx < series.length * 0.2 ? "start" : "middle";
  const peakBadge =
    peakVal > 0
      ? `<circle class="t-peak-ring" cx="${peakPt.x.toFixed(2)}" cy="${peakPt.y.toFixed(2)}" r="6"/>` +
        `<text class="t-peak-label" x="${peakPt.x.toFixed(2)}" y="${Math.max(13, peakPt.y - 10).toFixed(2)}" text-anchor="${peakAnchor}">峰值 ${axisLabel(peakVal)}</text>`
      : "";

  const labelStep = Math.max(1, Math.ceil(series.length / 7));
  const xlabels = series
    .map((d, i) =>
      i % labelStep === 0 || i === series.length - 1
        ? `<text class="t-xtick" x="${xAt(i).toFixed(2)}" y="${H - 10}" text-anchor="middle">${escapeHtml(dayLabel(d.date))}</text>`
        : "",
    )
    .join("");

  plot.innerHTML = `<svg class="trend-svg" viewBox="0 0 ${W} ${H}" width="100%" height="${H}" role="img" aria-label="最近 ${series.length} 天 token 消耗走势">
    <defs>
      <linearGradient id="t-fill-${kind}" x1="0" y1="0" x2="0" y2="1">
        <stop offset="0%" stop-color="var(--series)" stop-opacity="0.28"/>
        <stop offset="100%" stop-color="var(--series)" stop-opacity="0"/>
      </linearGradient>
    </defs>
    ${grid.join("")}
    ${avgLine}
    ${mainLayer}
    ${peakBadge}
    <line class="t-guide" id="t-guide-${kind}" x1="0" y1="${pad.t}" x2="0" y2="${pad.t + ih}" visibility="hidden"/>
    <circle class="t-focus" id="t-focus-${kind}" cx="0" cy="0" r="5" visibility="hidden"/>
    <rect class="t-hit" x="${pad.l}" y="${pad.t}" width="${iw}" height="${ih}" fill="transparent"/>
    ${xlabels}
  </svg>`;

  const svg = plot.querySelector("svg");
  const guide = plot.querySelector(`#t-guide-${kind}`);
  const focus = plot.querySelector(`#t-focus-${kind}`);
  const geom = { pad, iw, ih, W, H };

  const showAt = (clientX, clientY) => {
    const box = svg.getBoundingClientRect();
    const scale = geom.W / box.width;
    const x = (clientX - box.left) * scale;
    let i = 0;
    if (series.length > 1) {
      i = Math.round(((x - geom.pad.l) / geom.iw) * (series.length - 1));
      i = Math.min(series.length - 1, Math.max(0, i));
    }
    const d = series[i];
    const p = pts[i];
    guide.setAttribute("x1", p.x.toFixed(2));
    guide.setAttribute("x2", p.x.toFixed(2));
    guide.setAttribute("visibility", "visible");
    focus.setAttribute("cx", p.x.toFixed(2));
    focus.setAttribute("cy", p.y.toFixed(2));
    focus.setAttribute("visibility", "visible");

    tip.hidden = false;
    if (kind === "total") {
      const hidRatio = d.total > 0 ? pct(d.hiddenPart / d.total) : "0.0%";
      tip.innerHTML = `<div class="tip-date">${escapeHtml(d.date)}</div>
        <div class="tip-row tip-total"><span>全部总账</span><b>${fmtCompact(d.total)} (${fmt(d.total)})</b></div>
        <div class="tip-row"><i class="sw sw-hit"></i><span>输入（命中缓存）</span><b>${fmtCompact(d.cached)}</b></div>
        <div class="tip-row"><i class="sw sw-miss"></i><span>输入（未命中缓存）</span><b>${fmtCompact(d.uncached)}</b></div>
        <div class="tip-row"><span>缓存命中率</span><b>${d.rate === null ? "—" : `${(d.rate * 100).toFixed(1)}%`}</b></div>
        <div class="tip-row"><i class="sw sw-comp"></i><span>输出</span><b>${fmtCompact(d.comp)}</b></div>
        <div class="tip-row"><span>聊天消耗 / 后台消耗</span><b>${fmtCompact(d.ledgerPart)} / ${fmtCompact(d.hiddenPart)}</b></div>
        ${
          hasPrices()
            ? `<div class="tip-row"><span>预估费用</span><b>${fmtMoney(moneyOf(d.cached, d.uncached, d.comp))}</b></div>`
            : ""
        }
        <div class="tip-foot">后台占比 ${hidRatio}${d.rate === null ? " · 这天没报缓存数据" : ""}</div>`;
    } else {
      tip.innerHTML = `<div class="tip-date">${escapeHtml(d.date)}</div>
        <div class="tip-row tip-total"><span>Token 总消耗</span><b>${fmtCompact(d.total)} (${fmt(d.total)})</b></div>
        <div class="tip-row"><i class="sw sw-hit"></i><span>输入（命中缓存）</span><b>${fmtCompact(d.cached)}</b></div>
        <div class="tip-row"><i class="sw sw-miss"></i><span>输入（未命中缓存）</span><b>${fmtCompact(d.uncached)}</b></div>
        <div class="tip-row"><span>缓存命中率</span><b>${d.rate === null ? "—" : `${(d.rate * 100).toFixed(1)}%`}</b></div>
        <div class="tip-row"><i class="sw sw-comp"></i><span>输出</span><b>${fmtCompact(d.comp)}</b></div>
        ${
          hasPrices()
            ? `<div class="tip-row"><span>预估费用</span><b>${fmtMoney(moneyOf(d.cached, d.uncached, d.comp))}</b></div>`
            : ""
        }
        <div class="tip-foot">${fmt(d.runs)} 次运行${d.rate === null ? " · 这天没报缓存数据" : ""}</div>`;
    }

    const wrapBox = tip.parentElement.getBoundingClientRect();
    const tipW = tip.offsetWidth || 220;
    const tipH = tip.offsetHeight || 140;
    const localX = clientX - wrapBox.left;
    const left = localX + 16 + tipW > wrapBox.width ? localX - tipW - 16 : localX + 16;
    tip.style.left = `${Math.max(4, Math.min(left, wrapBox.width - tipW - 4))}px`;
    const localY = Number.isFinite(clientY)
      ? Math.max(4, Math.min(clientY - wrapBox.top - 20, wrapBox.height - tipH - 6))
      : 8;
    tip.style.top = `${localY}px`;
  };

  const hide = () => {
    tip.hidden = true;
    guide.setAttribute("visibility", "hidden");
    focus.setAttribute("visibility", "hidden");
  };

  svg.addEventListener("mousemove", (e) => showAt(e.clientX, e.clientY));
  svg.addEventListener("mouseleave", hide);
  svg.addEventListener("touchstart", (e) => {
    if (e.touches[0]) showAt(e.touches[0].clientX, e.touches[0].clientY);
  });
  svg.addEventListener("touchmove", (e) => {
    if (e.touches[0]) showAt(e.touches[0].clientX, e.touches[0].clientY);
  });
  svg.addEventListener("touchend", hide);
}

function renderTrends() {
  document.querySelectorAll("[data-trend-range] button.chip").forEach((b) => {
    b.classList.toggle("active", Number(b.dataset.days) === state.trendDays);
  });
  document.querySelectorAll("[data-trend-mode] button.chip").forEach((b) => {
    b.classList.toggle("active", b.dataset.mode === state.trendMode);
  });
  (TREND_KINDS_BY_VIEW[state.view] || []).forEach((kind) => renderTrend(kind));
  renderTrendExtras();
}

// 「两个加起来」卡片顶部 KPI + 底部明细
function renderTrendExtras() {
  const totalBox = $("#total-trend-extra");
  const totalTiles = $("#total-tiles");
  if (!totalBox && !totalTiles) return;

  const t = state.trend;
  if (!t || t.available === false) {
    const msg = t && t.reason ? `读不到 AstrBot 主库：${t.reason}` : "正在读取…";
    if (totalTiles) totalTiles.innerHTML = "";
    if (totalBox) totalBox.innerHTML = `<p class="extra-note">${escapeHtml(msg)}</p>`;
    return;
  }

  const today = t.today || {};
  const hid = today.hidden || {};
  const led = today.ledger || {};
  const ledToday = (Number(led.prompt_tokens) || 0) + (Number(led.completion_tokens) || 0);
  const hidToday = (Number(hid.prompt_tokens) || 0) + (Number(hid.completion_tokens) || 0);
  const allToday = ledToday + hidToday;

  const ledWeek = trendSeries(t.ledger || [], 7).reduce((s, d) => s + d.total, 0);
  const hidWeek = trendSeries(t.hidden || [], 7).reduce((s, d) => s + d.total, 0);
  const allWeek = ledWeek + hidWeek;

  const led30 = trendSeries(t.ledger || [], 30).reduce((s, d) => s + d.total, 0);
  const hid30 = trendSeries(t.hidden || [], 30).reduce((s, d) => s + d.total, 0);
  const all30 = led30 + hid30;
  const hiddenShare = all30 > 0 ? pct(hid30 / all30) : "0.0%";

  if (totalTiles) {
    totalTiles.innerHTML =
      tile("今日全量总消耗", numSpan(allToday), `明面 ${fmtCompact(ledToday)} + 后台 ${fmtCompact(hidToday)}`, "", "今天") +
      tile("近 7 天全量合计", numSpan(allWeek), `明面 ${fmtCompact(ledWeek)} + 后台 ${fmtCompact(hidWeek)}`, "", "7 日") +
      tile("近 30 天全量合计", numSpan(all30), "近一个月真实 API 账单总消耗", "hit", "30 日") +
      tile("后台偷跑总占比", hiddenShare, "近 30 天未进对话记账本的比例", hid30 > led30 ? "miss" : "", "占比");
  }

  const notes = t.notes || {};
  const unrecorded = Number(notes.unrecorded_tokens) || 0;
  const unrecordedCalls = Number(notes.unrecorded_calls) || 0;

  const line = (label, a, b) => `<div class="sum-line">
      <span class="sum-k">${label}</span>
      <span class="sum-item">记账本记到的 <b>${numSpan(a)}</b></span>
      <span class="sum-op">+</span>
      <span class="sum-item">偷偷用的 <b>${numSpan(b)}</b></span>
      <span class="sum-op">=</span>
      <span class="sum-total"><b>${numSpan(a + b)}</b></span>
    </div>`;

  if (totalBox) {
    totalBox.innerHTML = `${line("今天", ledToday, hidToday)}
      ${line("近 7 天", ledWeek, hidWeek)}
      <p class="extra-note">${
        unrecorded
          ? `早于记账本最早一条流水（${escapeHtml(t.first_record_at || "—")}）的 ${fmt(unrecordedCalls)} 次调用、${fmtCompact(unrecorded)} token 没算进来：那时候记账本还没开始记。`
          : "记账本从最早一条流水起就都在记，没有漏掉的时间段。"
      }</p>`;
  }
}

function setupTrendRange() {
  document.querySelectorAll("[data-trend-range]").forEach((bar) => {
    bar.addEventListener("click", (e) => {
      const chip = e.target.closest("button.chip");
      if (!chip) return;
      const days = Number(chip.dataset.days);
      if (!Number.isFinite(days) || days === state.trendDays) return;
      state.trendDays = days;
      renderTrends();
    });
  });
  document.querySelectorAll("[data-trend-mode]").forEach((bar) => {
    bar.addEventListener("click", (e) => {
      const chip = e.target.closest("button.chip");
      if (!chip) return;
      const mode = chip.dataset.mode;
      if (!mode || mode === state.trendMode) return;
      state.trendMode = mode;
      renderTrends();
    });
  });
}

// 三张排行卡共用一个「全部 / 今天」状态：点哪张卡的开关，三张一起切
function setupRankScope() {
  document.querySelectorAll("[data-rank-scope]").forEach((bar) => {
    bar.addEventListener("click", (e) => {
      const chip = e.target.closest("button.chip");
      if (!chip) return;
      const scope = chip.dataset.scope;
      if (!scope || scope === state.usageScope) return;
      state.usageScope = scope;
      renderUsage();
    });
  });
}

function rankRows(rows, labelFn, valueFn, fmtFn) {
  const valueOf = valueFn || ((r) => (Number(r.prompt_tokens) || 0) + (Number(r.completion_tokens) || 0));
  const fmtVal = fmtFn || numSpan;
  const max = Math.max(1, ...rows.map((r) => valueOf(r)));
  return rows
    .map((r, i) => {
      const v = valueOf(r);
      const rank = i + 1;
      // 前三名给金银铜色，其余用中性灰，一眼能看出头部
      const rankCls = rank <= 3 ? ` rank-top rank-${rank}` : "";
      const titleVal = fmtFn ? fmtMoney(v) : `${fmt(v)} token`;
      return `<div class="rank-row${rankCls}" title="${escapeAttr(`${labelFn(r, true)} · ${titleVal}`)}">
        <span class="rank-no">${rank}</span>
        <span class="rank-label">${labelFn(r)}</span>
        <span class="bar"><i style="width:${((v / max) * 100).toFixed(1)}%"></i></span>
        <span class="n">${fmtVal(v)}</span>
      </div>`;
    })
    .join("");
}

// 排行榜：渲染成可滚动列表，并把「显示 N / 共 M」写进卡片头
function setRankList(listSel, countSel, rows, total, labelFn, unit, valueFn, fmtFn) {
  const box = $(listSel);
  const cnt = $(countSel);
  if (!box) return;
  const all = Array.isArray(rows) ? rows : [];
  if (!all.length) {
    box.innerHTML = '<div class="empty">暂无数据</div>';
    if (cnt) cnt.textContent = "—";
    return;
  }
  box.innerHTML = `<div class="rank-scroll">${rankRows(all, labelFn, valueFn, fmtFn)}</div>`;
  if (cnt) {
    const shown = all.length;
    const realTotal = Number(total) || shown;
    cnt.textContent = realTotal > shown ? `显示前 ${fmt(shown)} / 共 ${fmt(realTotal)} ${unit}` : `共 ${fmt(realTotal)} ${unit}`;
  }
  bindRankScroll(box);
}

// 给排行榜加个「还能往下滚」的提示：滚到底就把渐变收掉
function bindRankScroll(box) {
  const sc = box.querySelector(".rank-scroll");
  if (!sc) return;
  // 渐变画在卡片上（.rank-card::after），所以状态类也要挂在卡片上
  const card = box.closest(".rank-card") || box;
  const sync = () => {
    const more = sc.scrollHeight - sc.clientHeight - sc.scrollTop > 4;
    card.classList.toggle("has-more", more);
  };
  sc.addEventListener("scroll", sync, { passive: true });
  // 列表变短/窗口变化后要重新判断
  if (typeof ResizeObserver === "function") {
    if (!sc.__ro) {
      sc.__ro = new ResizeObserver(sync);
      sc.__ro.observe(sc);
    }
  }
  requestAnimationFrame(sync);
}

function renderUsage() {
  const u = state.usage;
  const days = (u && u.days) || [];
  const totals = (u && u.totals) || {};

  const todayRow = days.find((d) => d.date === usageDateStr(0)) || null;
  // 「近 7 天」按自然日算：没运行的那天算 0，不能拿「最近 7 个有记录的日子」冒充
  const weekSum = trendSeries(days, 7).reduce((s, d) => s + d.total, 0);
  // 日均只按真实日期算，「未知日期」那批没有日期，不能进分母
  const dated = days.filter((d) => /^\d{4}-\d{2}-\d{2}$/.test(String(d.date || "")));
  const avgPrompt = dated.length
    ? Math.round(dated.reduce((s, d) => s + (Number(d.prompt_tokens) || 0), 0) / dated.length)
    : 0;
  const estNote = totals.estimated_runs ? `其中 ${fmt(totals.estimated_runs)} 条按估算计` : "全部为实际用量";
  // 费用视角：单价填了才在指标里带出 ¥，没填不硬塞 0.00 骗人
  const costOn = state.costMode === "cost";
  const costEff = costActive();
  const costSuffix = (cost) => (hasPrices() ? ` · ≈ ${fmtMoney(cost)}` : "");
  const todayCostIn = todayRow ? moneyOf(todayRow.cached_tokens, todayRow.uncached_tokens, 0) : 0;
  const todayCostOut = todayRow ? moneyOf(0, 0, todayRow.completion_tokens) : 0;
  const weekCost = trendSeries(days, 7).reduce(
    (s, d) => s + moneyOf(d.cached, d.uncached, d.comp),
    0,
  );
  const avgCostIn = dated.length
    ? dated.reduce((s, d) => s + moneyOf(d.cached_tokens, d.uncached_tokens, 0), 0) / dated.length
    : 0;

  $("#usage-tiles").innerHTML =
    tile(
      "今日输入 token",
      numSpan(todayRow ? todayRow.prompt_tokens : 0),
      `今天送进模型的输入 token${costSuffix(todayCostIn)}`,
      "",
      "今日输入",
    ) +
    tile(
      "今日输出 token",
      numSpan(todayRow ? todayRow.completion_tokens : 0),
      `今天生成的 token${costSuffix(todayCostOut)}`,
      "",
      "今日输出",
    ) +
    tile(
      "近 7 天合计",
      numSpan(weekSum),
      `最近 7 个自然日输入 + 输出${costSuffix(weekCost)}`,
      "",
      "7 日累计",
    ) +
    tile(
      "日均输入 token",
      numSpan(avgPrompt),
      `${estNote}${costSuffix(avgCostIn)}`,
      avgPrompt ? "hit" : "",
      "日均",
    );

  const scope = state.usageScope;
  const todayBlock = (u && u.today) || null;
  const sessions = scope === "today" ? (todayBlock && todayBlock.top_sessions) || [] : (u && u.top_sessions) || [];
  const sessTotal = scope === "today" ? todayBlock && todayBlock.session_total : u && u.session_total;
  const sessLabel = (r, plain) => {
    const label = String(r.session_label || r.umo || "—").replace(/^群\s*/, "");
    if (plain) return label;
    const tag =
      r.chat_type === "group"
        ? '<span class="tag tag-group" title="群聊">群</span>'
        : r.chat_type === "private"
          ? '<span class="tag tag-private" title="私聊">私</span>'
          : '<span class="tag" title="未知类型">?</span>';
    // 群会话的 session_label 本身就是「群 638303104」，前面再加「群」标会重复
    return `${tag}<span class="rank-name">${escapeHtml(label)}</span>`;
  };
  setRankList(
    "#usage-top-sessions",
    "#usage-sess-count",
    sessions,
    sessTotal,
    sessLabel,
    "个会话",
    costEff ? costOf : undefined,
    costEff ? moneySpan : undefined,
  );

  const users = scope === "today" ? (todayBlock && todayBlock.top_users) || [] : (u && u.top_users) || [];
  const userTotal = scope === "today" ? todayBlock && todayBlock.user_total : u && u.user_total;
  const userLabel = (r, plain) => {
    // 同一个人改过昵称只留最近一次；流水里没记到昵称的，只显示号码尾号，完整号码放悬停
    const id = String(r.user_id || "").trim();
    const name = String(r.user || "").trim();
    const named = !!name && name !== id && !/^\d+$/.test(name);
    const shown = named ? name : /^\d+$/.test(id) ? `用户 ${id.slice(-4)}` : id || "未知用户";
    const full = named && id ? `${name} · ${id}` : shown;
    return plain ? full : `<span class="rank-name" title="${escapeAttr(full)}">${escapeHtml(shown)}</span>`;
  };
  setRankList(
    "#usage-top-users",
    "#usage-user-count",
    users,
    userTotal,
    userLabel,
    "个用户",
    costEff ? costOf : undefined,
    costEff ? moneySpan : undefined,
  );

  const models = scope === "today" ? (todayBlock && todayBlock.top_models) || [] : (u && u.top_models) || [];
  const modelTotal = scope === "today" ? todayBlock && todayBlock.model_total : u && u.model_total;
  const modelLabel = (r, plain) => {
    const full = String(r.model || "—");
    const short = shortModelName(full);
    const runs = Number(r.runs) || 0;
    const durRuns = Number(r.duration_runs) || 0;
    const avg = durRuns ? (Number(r.duration_sum) / durRuns / 1000).toFixed(1) : "";
    const extra = `${fmt(runs)} 次运行${avg ? ` · 平均 ${avg} 秒` : ""}`;
    if (plain) return `${short} · ${extra}`;
    const sub = `<span class="rank-sub">${escapeHtml(extra)}</span>`;
    return `<span class="rank-name" title="${escapeAttr(full)}">${escapeHtml(short)}</span>${sub}`;
  };
  setRankList(
    "#usage-top-models",
    "#usage-model-count",
    models,
    modelTotal,
    modelLabel,
    "个模型",
    costEff ? costOf : undefined,
    costEff ? moneySpan : undefined,
  );
  const modelNote = $("#usage-model-note");
  if (modelNote) {
    // 老流水没有模型名字段：说清楚这批为什么没模型名，免得以为模型没花钱
    const unknown = Number(u && u.unknown_model_runs) || 0;
    modelNote.textContent = unknown
      ? `有 ${fmt(unknown)} 次运行是旧版本记的，没记模型名`
      : "";
  }

  // 三张卡的「全部 / 今天」开关是同一个状态，一起高亮
  document.querySelectorAll("[data-rank-scope] button.chip").forEach((b) => {
    b.classList.toggle("active", b.dataset.scope === scope);
  });

  // 费用视角开关高亮：单价没填时按钮亮着但榜单按 token 排，必须让人一眼看出没生效
  const costBtn = $("#toggle-cost-mode");
  if (costBtn) {
    const missing = costOn && !hasPrices();
    costBtn.classList.toggle("active", costEff);
    costBtn.classList.toggle("warn", missing);
    costBtn.textContent = missing ? "¥ 费用视角（缺单价）" : costOn ? "¥ 费用视角（开）" : "¥ 费用视角";
    costBtn.title = missing
      ? "还没在「全部总账」页填单价，现在仍按 token 排序；填好单价后自动生效"
      : costEff
        ? "当前按费用排序，再点一下回到按 token 排序"
        : "排行榜按费用排序，行内金额用「全部总账」页填的单价换算";
  }

  // 僵尸工具：注入了工具定义却一次都没被调用（跟着「全部 / 今天」口径走）
  const zombies = scope === "today" ? (todayBlock && todayBlock.zombie_tools) || [] : (u && u.zombie_tools) || [];
  const zombieTotal = scope === "today" ? todayBlock && todayBlock.zombie_total : u && u.zombie_total;
  const zombieWaste = scope === "today" ? todayBlock && todayBlock.zombie_waste_tokens : u && u.zombie_waste_tokens;
  const zombieLabel = (r, plain) => {
    const name = String(r.name || "—");
    const src = String(r.source || "");
    const waste = Number(r.waste_tokens) || 0;
    const carried = Number(r.carried_runs) || 0;
    const extra = `携带 ${fmt(carried)} 轮 · 浪费 ${fmt(waste)} token${
      hasPrices() ? ` ≈ ${fmtMoney(moneyOf(0, waste, 0))}` : ""
    }`;
    if (plain) return `${name}${src ? ` (${src})` : ""} · ${extra}`;
    return `<span class="rank-name" title="${escapeAttr(`${name} · ${extra}`)}">${escapeHtml(name)}</span>${
      src ? `<span class="tool-rank-src">${escapeHtml(src)}</span>` : ""
    }<span class="rank-sub">${escapeHtml(extra)}</span>`;
  };
  const zombieBox = $("#usage-top-zombies");
  if (zombieBox && !zombies.length) {
    zombieBox.innerHTML = '<div class="empty">这段时间注入的工具都被调用过，没有僵尸定义。</div>';
    const zc = $("#usage-zombie-count");
    if (zc) zc.textContent = "一个都没有";
  } else {
    setRankList(
      "#usage-top-zombies",
      "#usage-zombie-count",
      zombies,
      zombieTotal,
      zombieLabel,
      "个工具",
      (r) => Number(r.waste_tokens) || 0,
    );
    const zc = $("#usage-zombie-count");
    if (zc && zombies.length) {
      zc.textContent = `共 ${fmt(zombieTotal)} 个 · 白占 ${fmt(zombieWaste)} token`;
    }
  }
}

// 主库里的来源是「作者/插件目录」：只留目录名并去掉 astrbot_plugin_ 前缀，完整名字放 title
function shortPluginName(name) {
  const tail = String(name || "").split("/").pop().trim();
  const short = tail.replace(/^astrbot_plugin_/i, "");
  return short || tail || "—";
}

// 模型名可能是本地 GGUF 全路径：能用文件名就用文件名，太长就退到所在文件夹名
function shortModelName(name) {
  const full = String(name || "").trim();
  if (!/[\\/]/.test(full)) return full || "—";
  const parts = full.split(/[\\/]/).filter(Boolean);
  const file = (parts.pop() || "").replace(/\.gguf$/i, "");
  if (file && file.length <= 24) return file;
  const dir = parts.pop();
  if (dir && dir.length <= 32) return dir;
  return file || dir || full;
}

// ---------- 渲染：偷偷用的页 ----------

function renderShadow() {
  const totalEl = $("#shadow-total");
  if (!totalEl) return;
  const setText = (sel, text) => {
    const el = $(sel);
    if (el) el.textContent = text;
  };
  const bar = $("#shadow-split-bar");
  const legend = $("#shadow-split-legend");
  const shadowTiles = $("#shadow-tiles");

  const s = state.shadow;
  const noteEl = $("#shadow-note");
  const setNote = (html) => {
    if (noteEl) noteEl.innerHTML = html;
  };
  if (!s || !s.available) {
    const msg = !s ? "正在读取 AstrBot 总账…" : s.reason || "读不到 AstrBot 总账";
    if (shadowTiles) shadowTiles.innerHTML = "";
    setText("#shadow-total", "—");
    setText("#shadow-today", "—");
    if (bar) bar.innerHTML = "";
    if (legend) legend.innerHTML = `<div class="empty">${escapeHtml(msg)}</div>`;
    setNote("");
    const body = $("#shadow-rows");
    if (body) body.innerHTML = "";
    return;
  }

  const t = s.totals || {};
  const d = s.today || {};
  const pluginTok = Number(t.plugin_tokens) || 0;
  const loopTok = Math.max(Number(t.toolloop_tokens) || 0, 0);
  const hiddenTotal = Number(t.hidden_tokens) || 0;
  const dbTotal = Number(t.db_tokens) || 0;
  const hiddenRate = dbTotal > 0 ? pct(hiddenTotal / dbTotal) : "0.0%";

  if (shadowTiles) {
    shadowTiles.innerHTML =
      tile(`近 ${fmt(s.days)} 天偷偷用的`, numSpan(hiddenTotal), `占 AstrBot 总账 ${hiddenRate}`, "miss", "后台总计") +
      tile("今日偷偷用的", numSpan(d.hidden_tokens), "今天未进对话记账本的消耗", "", "今日") +
      tile("插件后台唤醒", numSpan(pluginTok), `共 ${fmt(t.plugin_calls)} 次插件独立请求`, "", "插件调") +
      tile("工具循环中间轮", numSpan(loopTok), "多步工具调用漏记的中间轮次", "hit", "中间轮");
  }

  setText("#shadow-total-label", `近 ${fmt(s.days)} 天偷偷用的`);
  totalEl.innerHTML = numSpan(hiddenTotal);
  const todayEl = $("#shadow-today");
  if (todayEl) todayEl.innerHTML = numSpan(d.hidden_tokens);

  // 两句容易被算错的话摆在大数字下面：失败请求不算次数，没流水的日子不算偷偷用的
  const notes = [];
  if (Number(t.failed_calls) > 0) {
    notes.push(`AstrBot 总账里成功 ${fmt(t.db_calls)} 次，另有 ${fmt(t.failed_calls)} 次失败或中断（不产生 token，不计入次数）`);
  }
  if (Number(t.unrecorded_tokens) > 0) {
    const from = s.first_record_at ? `${s.first_record_at} 之前` : "最早一条流水之前";
    notes.push(`${from}没有流水记录，那 ${fmt(t.unrecorded_tokens)} token 记账本没可能记到，不算偷偷用的`);
  }
  if (Number(t.toolloop_raw) < 0) {
    // 差值算成负数说明两边对不上（记账本记的比 AstrBot 总账里的对话还多），直说而不是假装是 0
    notes.push(
      `「工具循环中间轮」这次算不出来：记账本记的对话比 AstrBot 总账里的对话还多 ${fmt(Math.abs(Number(t.toolloop_raw)))} token，两边对不上，按 0 算`,
    );
  }
  setNote(notes.map((n) => `<div>${escapeHtml(n)}</div>`).join(""));

  // 三类来源：每类只在图例里出现一次，不另外再摆一张卡
  const parts = [
    {
      key: "plugin",
      name: "插件自己调的",
      tokens: Number(t.plugin_tokens) || 0,
      extra: `${fmt(t.plugin_calls)} 次请求`,
    },
    {
      key: "loop",
      name: "工具循环中间轮",
      tokens: Math.max(Number(t.toolloop_tokens) || 0, 0),
      extra: "记账本漏记的",
    },
    {
      key: "nosession",
      name: "查不到是谁的后台调用",
      tokens: Number(t.nosession_tokens) || 0,
      extra: `${fmt(t.nosession_calls)} 次请求`,
    },
  ];
  const sum = parts.reduce((acc, p) => acc + p.tokens, 0) || 1;

  if (bar) {
    bar.innerHTML = parts
      .filter((p) => p.tokens > 0)
      .map(
        (p) =>
          `<i class="seg seg-${p.key}" style="width:${((p.tokens / sum) * 100).toFixed(2)}%" title="${escapeAttr(`${p.name} · ${fmt(p.tokens)} token`)}"></i>`,
      )
      .join("");
  }
  if (legend) {
    legend.innerHTML = parts
      .map(
        (p) => `<div class="split-item">
        <i class="dot seg-${p.key}"></i>
        <span class="split-name">${escapeHtml(p.name)}</span>
        <span class="split-extra">${escapeHtml(p.extra)}</span>
        <b class="split-num">${numSpan(p.tokens)}</b>
        <span class="split-pct">${((p.tokens / sum) * 100).toFixed(1)}%</span>
      </div>`,
      )
      .join("");
  }

  // 排行只列插件：无会话那类已经在图例里，不再重复
  // 名字优先用插件页里的显示名（后端从 metadata.yaml 读到 display），没有才退回目录名
  const srcLabel = (r, plain) => {
    const full = String(r.source || "—");
    const short = r.display || shortPluginName(full);
    if (plain) return `${short} · ${fmt(r.calls)} 次请求`;
    return `<span class="rank-name" title="${escapeAttr(full)}">${escapeHtml(short)}</span>`;
  };
  const modelLabel = (r, plain) => {
    const full = String(r.model || "—");
    const short = shortModelName(full);
    if (plain) return `${short} · ${fmt(r.calls)} 次请求`;
    return `<span class="rank-name" title="${escapeAttr(full)}">${escapeHtml(short)}</span>`;
  };
  const byTokens = (r) => Number(r.tokens) || 0;
  const pluginSources = (s.by_source || []).filter((r) => r.kind === "plugin");
  setRankList("#shadow-by-source", "#shadow-src-count", pluginSources, pluginSources.length, srcLabel, "个插件", byTokens);
  setRankList("#shadow-by-model", "#shadow-model-count", s.by_model, s.model_total, modelLabel, "个模型", byTokens);

  const rows = s.day_rows || [];
  const noRecordDays = rows.filter((r) => r.recorded === false).length;
  setText(
    "#shadow-day-sub",
    `${s.since || ""} 起 · 共 ${fmt(rows.length)} 天${noRecordDays ? `，其中 ${fmt(noRecordDays)} 天没有流水记录` : ""}`,
  );
  const tbody = $("#shadow-rows");
  if (!tbody) return;
  tbody.innerHTML = rows.length
    ? rows
        .map(
          (r) => `<tr class="record">
      <td class="time${r.date === d.date ? " is-today" : ""}" title="${escapeAttr(r.date)}">${escapeHtml(dayLabel(r.date))}</td>
      <td class="num">${numSpan(r.db_tokens)}</td>
      <td class="num">${numSpan(r.inspector_tokens)}</td>
      <td class="num">${
        r.recorded === false
          ? `<span class="time" title="${escapeAttr(`这天的 ${fmt(r.unrecorded_tokens)} token 发生在最早一条流水之前，记账本没可能记到`)}">未记录</span>`
          : numSpan(r.hidden_tokens)
      }</td>
    </tr>`,
        )
        .join("")
    : `<tr><td colspan="4"><div class="empty">这段时间 AstrBot 总账里还没有调用记录。</div></td></tr>`;
}


// ---------- 渲染：会话表 ----------

function cacheCell(cache) {
  const has =
    cache &&
    (cache.cached_tokens !== null || cache.uncached_tokens !== null) &&
    (cache.cached_tokens !== undefined || cache.uncached_tokens !== undefined);
  if (!has) return '<span class="time">—</span>';
  const cached = Number(cache.cached_tokens) || 0;
  const uncached = Number(cache.uncached_tokens) || 0;
  const total = cached + uncached;
  const hitPct = total > 0 ? (cached / total) * 100 : 0;
  // 命中率文字按语义着色：过半绿色（省到），不过半琥珀色（没省到）
  const rateCls = hitPct >= 50 ? "hit-part" : "miss-part";
  return `<div class="cache-cell">
    <div class="cache-bar" title="命中 ${fmt(cached)} / 未命中 ${fmt(uncached)}">
      <i class="hit" style="width:${hitPct.toFixed(1)}%"></i>
      <i class="miss" style="width:${(100 - hitPct).toFixed(1)}%"></i>
    </div>
    <div class="cache-text"><span class="${rateCls}">${hitPct.toFixed(1)}%</span></div>
  </div>`;
}

// 显示时按工具名前缀纠正来源：历史记录里固化的 source 可能是旧版误判的"其他插件"，
// 这里只对笼统的"其他插件"重新判定，已正确标注的尊重记录原值。
function toolSourceLabel(t) {
  const name = String(t.name || "");
  const src = String(t.source || "");
  if (src && src !== "其他插件") return src;
  if (name.startsWith("congling_")) return "从绫开始";
  return src || "其他插件";
}

function detailHtml(r) {
  const est = r.estimate || {};
  const actual = r.actual || {};
  const cache = r.cache || {};
  const ctx = r.ctx_load || {};
  const tools = r.tools || [];
  const calledTools = Array.isArray(r.called_tools) ? r.called_tools : [];
  const calledSet = new Set(calledTools);
  const llmRounds = Number(r.llm_rounds) || 1;
  const toolRounds = Number(r.tool_rounds) || 0;

  const sections = [
    ["系统/人设", est.system],
    ["历史消息", est.history],
    ["临时注入", est.extra],
    ["当前消息", est.prompt],
    ...(Number(est.media) > 0 ? [[`图片视觉 (${Number(est.image_count) || 1}张)`, est.media]] : []),
    ["工具定义", est.tools],
  ];
  const maxSeg = Math.max(1, ...sections.map(([, v]) => Number(v) || 0));
  const segRows = sections
    .map(([k, v]) => {
      const n = Number(v) || 0;
      return `<div class="seg-row"><span class="k">${escapeHtml(k)}</span><span class="bar"><i style="width:${Math.max(2, (n / maxSeg) * 100).toFixed(1)}%"></i></span><span class="n">${fmt(n)}</span></div>`;
    })
    .join("");

  const estTotal = Number(est.total) || sections.reduce((sum, [, v]) => sum + (Number(v) || 0), 0);
  const actPrompt = Number(actual.prompt_tokens) || 0;
  // 估算只在首轮请求时采一次（工具中间轮不触发 on_llm_request），别让它看起来像整链累计
  const chainEstSuffix =
    llmRounds > 1 ? ` · 整条链共 ${fmt(llmRounds)} 轮调用，估算只统计首轮请求` : "";
  const estLine = actPrompt
    ? `估算合计 ${fmt(estTotal)} · 实际输入 ${fmt(actPrompt)} · 估算占实际 ${((estTotal / actPrompt) * 100).toFixed(0)}%${chainEstSuffix}`
    : `估算合计 ${fmt(estTotal)}（本轮模型没返回实际用量）`;

  const hitRate = cache.hit_rate !== null && cache.hit_rate !== undefined ? pct(cache.hit_rate) : "—";
  const roundsLine =
    llmRounds > 1 || toolRounds > 0
      ? `<div class="kv"><span class="k">调用轮次</span><span class="v hit">${fmt(llmRounds)} 轮模型调用（含 ${fmt(toolRounds)} 次工具调用）</span></div>`
      : "";
  const actualKv = `
    <div class="kv"><span class="k">输入 token</span><span class="v">${fmt(actual.prompt_tokens)}</span></div>
    <div class="kv"><span class="k">输出</span><span class="v">${fmt(actual.completion_tokens)}</span></div>
    <div class="kv"><span class="k">缓存命中</span><span class="v hit">${fmt(cache.cached_tokens)}</span></div>
    <div class="kv"><span class="k">未命中</span><span class="v miss">${fmt(cache.uncached_tokens)}</span></div>
    <div class="kv"><span class="k">命中率</span><span class="v">${hitRate}</span></div>
    ${
      hasPrices()
        ? `<div class="kv"><span class="k">预估费用</span><span class="v">${fmtMoney(
            costOf({
              prompt_tokens: actual.prompt_tokens,
              cached_tokens: cache.cached_tokens,
              completion_tokens: actual.completion_tokens,
            }),
          )}</span></div>`
        : ""
    }
    <div class="kv"><span class="k">耗时</span><span class="v">${r.duration_ms ? (r.duration_ms / 1000).toFixed(2) + " s" : "—"}</span></div>
    ${roundsLine}`;

  const ctxKv = `
    <div class="kv"><span class="k">存储历史</span><span class="v">${fmt(ctx.stored_messages)} 条 · ${fmt(ctx.stored_tokens)} token</span></div>
    <div class="kv"><span class="k">本轮载入</span><span class="v">${fmt(ctx.loaded_messages)} 条 · ${fmt(ctx.loaded_tokens)} token</span></div>
    <div class="kv"><span class="k">未载入</span><span class="v">${fmt(ctx.unloaded_messages)} 条 · ${fmt(ctx.unloaded_tokens)} token</span></div>
    <div class="kv"><span class="k">历史字符</span><span class="v">${fmt(r.history_chars)}</span></div>`;

  const chainBanner = calledTools.length
    ? `<div class="tool-chain-banner">⚡ 本轮触发工具调用（${fmt(toolRounds || calledTools.length)} 次）：<b>${calledTools.map(escapeHtml).join(" → ")}</b></div>`
    : "";

  const maxTool = Math.max(1, ...tools.map((t) => Number(t.tokens) || 0));
  const toolRows = tools.length
    ? tools
        .map((t) => {
          const isCalled = calledSet.has(String(t.name || ""));
          const w = Math.max(2, ((Number(t.tokens) || 0) / maxTool) * 100).toFixed(1);
          const badge = isCalled ? '<span class="tool-called-badge">⚡ 已调用</span>' : "";
          return `<div class="tool-row${isCalled ? " is-called" : ""}">
            <span class="tool-name" title="${escapeAttr(t.name)}">${escapeHtml(t.name)}${badge}</span>
            <span class="tool-source">${escapeHtml(toolSourceLabel(t))}</span>
            <span class="bar"><i style="width:${w}%"></i></span>
            <span class="n">${fmt(t.tokens)}</span>
          </div>`;
        })
        .join("")
    : '<div class="empty">本轮请求没有携带工具定义。</div>';

  return `<div class="detail-box">
    ${chainBanner}
    <div class="detail-grid">
      <div>
        <div class="detail-title">估算分段</div>
        ${segRows}
        <div class="seg-total">${escapeHtml(estLine)}</div>
      </div>
      <div>
        <div class="detail-title">实际用量</div>
        ${actualKv}
      </div>
      <div>
        <div class="detail-title">上下文载入</div>
        ${ctxKv}
      </div>
    </div>
    <div class="tools">
      <div class="detail-title">工具定义 · ${tools.length} 个${calledTools.length ? `（本轮已触发 ${calledTools.length} 个）` : ""}<span class="detail-title-tip">高亮项为本轮实际调用的工具，其余为仅注入定义</span></div>
      ${toolRows}
    </div>
  </div>`;
}

function renderSessions() {
  const tbody = $("#rows");
  if (!state.rows.length) {
    tbody.innerHTML = `<tr><td colspan="8"><div class="empty">
      <div class="empty-title">还没有记录</div>
      让机器人在任意会话里回一条消息，这里就会出现它的 token 足迹。
    </div></td></tr>`;
    return;
  }

  const html = [];
  for (const r of state.rows) {
    const actual = r.actual || {};
    html.push(`<tr class="record">
      <td><div class="session-name">${chatTypeTag(r)}${escapeHtml(r.session_label || r.display || r.umo)}</div><div class="umo">${escapeHtml(r.umo || "")}</div></td>
      <td><span class="tag">${escapeHtml(r.platform || "—")}</span></td>
      <td class="time">${escapeHtml(r.updated_at || "")}</td>
      <td class="num">${numSpan(actual.prompt_tokens)}</td>
      <td class="num">${numSpan(actual.completion_tokens)}</td>
      <td class="num">${r.duration_ms ? (r.duration_ms / 1000).toFixed(2) + " s" : "—"}</td>
      <td>${cacheCell(r.cache)}</td>
      <td class="cell-action"><button class="link" data-umo="${escapeAttr(r.umo)}">${state.expanded.has(r.umo) ? "收起" : "详情"}</button></td>
    </tr>`);
    if (state.expanded.has(r.umo)) {
      html.push(`<tr class="detail"><td colspan="8">${detailHtml(r)}</td></tr>`);
    }
  }
  tbody.innerHTML = html.join("");

  tbody.querySelectorAll("button.link").forEach((btn) => {
    btn.addEventListener("click", () => {
      const umo = btn.dataset.umo;
      if (state.expanded.has(umo)) state.expanded.delete(umo);
      else state.expanded.add(umo);
      renderSessions();
    });
  });
}

// ---------- 渲染：上下文载入 ----------

function renderCtx() {
  const tbody = $("#ctx-rows");
  const rows = state.rows.filter((r) => r.ctx_load);
  if (!rows.length) {
    tbody.innerHTML = `<tr><td colspan="6"><div class="empty">
      <div class="empty-title">还没有载入记录</div>
      让机器人回一条消息后这里会出现「存储历史 vs 本轮载入」的对比。
    </div></td></tr>`;
    return;
  }

  const html = rows.map((r) => {
    const c = r.ctx_load;
    const stored = Number(c.stored_tokens) || 0;
    const loaded = Number(c.loaded_tokens) || 0;
    const unloaded = Number(c.unloaded_tokens) || 0;
    const base = Math.max(stored, loaded + unloaded, 1);
    const loadedPct = ((loaded / base) * 100).toFixed(1);
    const unloadedPct = ((unloaded / base) * 100).toFixed(1);
    const ratio = base > 0 ? loaded / base : 0;
    return `<tr class="record">
      <td><div class="session-name">${chatTypeTag(r)}${escapeHtml(r.session_label || r.display || r.umo)}</div><div class="umo">${escapeHtml(r.umo || "")}</div></td>
      <td class="num">${fmt(c.stored_messages)} 条<div class="time">${numSpan(c.stored_tokens)} token</div></td>
      <td class="num">${fmt(c.loaded_messages)} 条<div class="time">${numSpan(c.loaded_tokens)} token</div></td>
      <td class="num">${fmt(c.unloaded_messages)} 条<div class="time">${numSpan(c.unloaded_tokens)} token</div></td>
      <td class="load-cell">
        <div class="load-bar" title="载入 ${fmt(c.loaded_tokens)} / 未载入 ${fmt(c.unloaded_tokens)} token">
          <i class="loaded" style="width:${loadedPct}%"></i>
          <i class="unloaded" style="width:${unloadedPct}%"></i>
        </div>
        <div class="load-legend">载入 ${pct(ratio)}</div>
      </td>
      <td class="time">${escapeHtml(r.updated_at || "")}</td>
    </tr>`;
  });
  tbody.innerHTML = html.join("");
}

// ---------- 运行流水：日期工具 ----------

function dayLabel(date) {
  const pad = (n) => String(n).padStart(2, "0");
  const fmtD = (d) => `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
  const now = new Date();
  const today = fmtD(now);
  const yesterday = fmtD(new Date(now.getTime() - 86400000));
  if (date === today) return "今天";
  if (date === yesterday) return "昨天";
  // 跨年时带年份，避免“12-31”分不清哪年
  return date.slice(0, 4) === String(now.getFullYear()) ? date.slice(5) : date;
}

function historyProjection(h) {
  const avg = (h && h.entry_bytes_avg) || 960;
  const days = (h && h.days) || [];
  if (days.length >= 2) {
    // 有多个自然日时，直接按天均值外推
    const total = days.reduce((s, d) => s + (Number(d.count) || 0), 0);
    const perDay = Math.round(total / days.length);
    return { perDay, bytes: perDay * avg };
  }
  // 单天样本：用条目时间跨度外推（跨度不足 15 分钟不猜）
  const entries = (h && h.entries) || [];
  const times = entries
    .map((e) => Date.parse(String(e.updated_at || "").replace(" ", "T")))
    .filter((t) => !Number.isNaN(t));
  if (times.length < 2) return null;
  const spanH = (Math.max(...times) - Math.min(...times)) / 3600000;
  if (spanH < 0.25) return null;
  const perDay = Math.round(((times.length - 1) / spanH) * 24);
  return { perDay, bytes: perDay * avg };
}

// ---------- 运行流水：三栏下钻（会话 → 运行卡片 → 走势/统计） ----------

function chatTypeTag(r) {
  const t = r.chat_type || "unknown";
  if (t === "group") return '<span class="tag tag-group">群</span>';
  if (t === "private") return '<span class="tag tag-private">私</span>';
  return "";
}

function historyDayCounts(h) {
  const days = (h && h.days) || [];
  const d = days.find((x) => x.date === (h && h.selected));
  return {
    all: d ? d.count || 0 : 0,
    group: d ? d.group_count || 0 : 0,
    private: d ? d.private_count || 0 : 0,
    unknown: d ? d.unknown_count || 0 : 0,
  };
}

function groupHistory(entries, sessionCounts) {
  // 按会话（umo）聚成一块，块内每行是单次运行（带用户）
  // sessionCounts 是后端给的「这一天该会话的真实条数」，避免被明细上限截断后显示偏小
  const counts = sessionCounts || {};
  const map = new Map();
  for (const r of entries) {
    const umo = r.umo || "";
    let g = map.get(umo);
    if (!g) {
      g = {
        umo,
        chatType: r.chat_type || "unknown",
        label: r.session_label || r.display || umo,
        platform: r.platform || "",
        promptSum: 0,
        completionSum: 0,
        durationSum: 0,
        durationN: 0,
        users: new Map(),
        rows: [],
        lastAt: "",
      };
      map.set(umo, g);
    }
    const a = r.actual || {};
    if (typeof a.prompt_tokens === "number") g.promptSum += a.prompt_tokens;
    if (typeof a.completion_tokens === "number") g.completionSum += a.completion_tokens;
    if (r.duration_ms) {
      g.durationSum += Number(r.duration_ms) || 0;
      g.durationN += 1;
    }
    const user = r.sender_name || r.display || r.sender_id || "未知用户";
    g.users.set(user, (g.users.get(user) || 0) + 1);
    g.rows.push(r);
    if ((r.updated_at || "") > g.lastAt) g.lastAt = r.updated_at || "";
  }
  return [...map.values()]
    .map((g) => ({ ...g, totalCount: Number(counts[g.umo]) || g.rows.length }))
    .sort((x, y) => String(y.lastAt).localeCompare(String(x.lastAt)));
}

function sessTimeLabel(ts) {
  if (!ts) return "—";
  const date = String(ts).slice(0, 10);
  const hm = String(ts).slice(11, 16);
  return `${dayLabel(date)} ${hm}`;
}

function histSessionItemHtml(g) {
  const t = g.chatType;
  const initial = t === "group" ? "群" : t === "private" ? "私" : "?";
  const cls = t === "group" ? "av-group" : t === "private" ? "av-private" : "av-unknown";
  // totalCount 是这一天的真实条数；rows.length 只是本次返回的明细条数（可能被上限截断）
  const realCount = Number.isFinite(g.totalCount) ? g.totalCount : g.rows.length;
  const partial = realCount > g.rows.length;
  return `<button class="sess-item${g.umo === state.histSession ? " active" : ""}" type="button" data-umo="${escapeAttr(g.umo)}" title="${escapeAttr(g.umo)}">
    <span class="sess-av ${cls}" aria-hidden="true">${initial}</span>
    <span class="sess-body">
      <span class="sess-name">${escapeHtml(g.label)}</span>
      <span class="sess-meta">${fmt(realCount)} 条${partial ? `（明细 ${fmt(g.rows.length)}）` : ""} · ${escapeHtml(sessTimeLabel(g.lastAt))}</span>
    </span>
    <span class="sess-chev" aria-hidden="true">›</span>
  </button>`;
}

function histRunCardHtml(r) {
  const a = r.actual || {};
  const c = r.cache || {};
  const prompt = Number(a.prompt_tokens) || 0;
  const hit = Math.min(Number(c.cached_tokens) || 0, prompt);
  const hitPct = prompt > 0 ? (hit / prompt) * 100 : 0;
  const t = r.chat_type || "unknown";
  const tag =
    t === "group"
      ? '<span class="tag tag-group">群聊</span>'
      : t === "private"
        ? '<span class="tag tag-private">私聊</span>'
        : '<span class="tag">其他</span>';
  const calledTools = Array.isArray(r.called_tools) ? r.called_tools : [];
  const toolRounds = Number(r.tool_rounds) || 0;
  const llmRounds = Number(r.llm_rounds) || 1;
  // 多轮工具链：1.7.1 及以前的流水 llm_rounds 恒为 1/缺失，这里只显示真的多轮
  const roundBadge =
    llmRounds > 1
      ? `<span class="tag tag-tool" title="这条链一共调了 ${fmt(llmRounds)} 轮模型">🔁 ${fmt(llmRounds)} 轮</span>`
      : "";
  const toolBadge =
    toolRounds > 0 || calledTools.length > 0
      ? `<span class="tag tag-tool" title="${escapeAttr(calledTools.join(", "))}">🔧 ${fmt(toolRounds || calledTools.length)} 次工具</span>`
      : "";
  const toolLine = calledTools.length
    ? `<div class="hitem-tools">触发工具：${calledTools.map((n) => `<code>${escapeHtml(n)}</code>`).join("")}</div>`
    : "";
  // 模型没报缓存数据时不要画命中条：画出来会被误读成「0% 命中」
  const hasCache =
    (c.cached_tokens !== null && c.cached_tokens !== undefined) ||
    (c.uncached_tokens !== null && c.uncached_tokens !== undefined);
  const hitBar = hasCache
    ? `<div class="hitbar" title="命中 ${fmt(hit)} / 未命中 ${fmt(Math.max(prompt - hit, 0))}">
      <i class="a" style="width:${hitPct.toFixed(1)}%"></i><i class="b" style="width:${(100 - hitPct).toFixed(1)}%"></i>
    </div>`
    : `<div class="hitbar empty-hitbar" title="这轮模型没报缓存数据"><i class="b" style="width:100%"></i></div>`;
  return `<div class="hitem ${t === "group" ? "" : t === "private" ? "p" : "u"}">
    <div class="row1">${tag}${roundBadge}${toolBadge}<span class="user">${escapeHtml(r.sender_name || r.display || r.sender_id || "—")}</span><span class="time">${escapeHtml(r.updated_at || "")}</span></div>
    <div class="nums">
      <span>输入 token <b>${numSpan(a.prompt_tokens)}</b></span>
      <span>输出 token <b>${numSpan(a.completion_tokens)}</b></span>
      <span class="g">缓存命中 <b>${numSpan(c.cached_tokens)}</b></span>
      ${
        hasPrices()
          ? `<span>预估费用 <b>${fmtMoney(
              costOf({
                prompt_tokens: a.prompt_tokens,
                cached_tokens: c.cached_tokens,
                completion_tokens: a.completion_tokens,
              }),
            )}</b></span>`
          : ""
      }
      <span>耗时 <b>${r.duration_ms ? (r.duration_ms / 1000).toFixed(1) + " s" : "—"}</b></span>
    </div>
    ${toolLine}
    ${hitBar}
  </div>`;
}

function renderHistoryFilters(h) {
  const counts = historyDayCounts(h);
  const map = { all: counts.all, group: counts.group, private: counts.private, unknown: counts.unknown };
  document.querySelectorAll("#hist-filters button.chip").forEach((b) => {
    const type = b.dataset.type;
    const n = b.querySelector(".n");
    if (n) n.textContent = map[type] ? fmt(map[type]) : "";
    b.classList.toggle("active", type === state.histFilter);
  });
}

// 选中日期/会话一变就会重新拉：只认最后一次，旧响应回来晚了直接丢
let histTrendSeq = 0;
// 同一会话同一天 10 秒内不重复拉：5 秒轮询会反复触发这里，数据没变就别来回打接口
const histTrendLast = { key: "", at: 0 };

async function loadHistTrend(umo) {
  // 该会话最近 14 天的 token 走势 + 当天汇总 + 当天活跃时段
  // 走势固定看最近 14 天（趋势）；汇总与活跃时段只看当前选中的那一天，跟日期按钮一致
  const seq = ++histTrendSeq;
  const fill = (id, v) => {
    const el = $(id);
    if (el) el.textContent = v;
  };
  const selDate = (state.history && state.history.selected) || usageDateStr(0);
  if (!umo) {
    histTrendLast.key = "";
    histTrendLast.at = 0;
    $("#hist-trend").innerHTML = '<div class="empty">选一个会话</div>';
    $("#hour-chart").innerHTML = '<div class="empty">选一个会话</div>';
    fill("#hist-trend-from", "—");
    fill("#hist-today-prompt", "—");
    fill("#hist-today-comp", "—");
    fill("#hist-hit-rate", "—");
    return;
  }
  const cacheKey = `${umo}|${selDate}`;
  const nowMs = Date.now();
  if (histTrendLast.key === cacheKey && nowMs - histTrendLast.at < 10000) return;
  try {
    const res = await call("GET", "usage", { umo });
    if (seq !== histTrendSeq) return;
    const u = unwrap(res, null) || {};
    // 按自然日补零成连续 14 天：没运行的那天占位留白，柱距才对得上日期
    const series = trendSeries(u.days || [], 14);
    const max = Math.max(1, ...series.map((d) => d.prompt));
    $("#hist-trend").innerHTML = series
      .map((d) => {
        const h = d.prompt > 0 ? Math.max(2, (d.prompt / max) * 100) : 2;
        const tip =
          d.prompt > 0
            ? `${d.date} · 输入 ${fmt(d.prompt)} token · ${fmt(d.runs)} 次运行`
            : `${d.date} · 没有运行`;
        return `<i class="${d.prompt > 0 ? "" : "zero"}" style="height:${h.toFixed(1)}%" title="${escapeAttr(tip)}"></i>`;
      })
      .join("");
    fill("#hist-trend-from", series.length ? String(series[0].date).slice(5) : "—");

    // 汇总取选中那一天；选中日期在 14 天走势之外时显示「—」，
    // 不能显示 0 —— 那会被误读成「那天没花钱」
    const inRange = series.some((d) => d.date === selDate);
    const picked = series.find((d) => d.date === selDate) || null;
    const dayName = dayLabel(selDate);
    const dashHint = "这天不在最近 14 天走势范围内，走势图只画近 14 天";
    fill("#hist-today-prompt", picked ? fmt(picked.prompt) : "—");
    fill("#hist-today-comp", picked ? fmt(picked.comp) : "—");
    fill("#hist-hit-rate", picked && picked.prompt > 0 ? pct(picked.cached / picked.prompt) : "—");
    fill("#hist-today-label", `${dayName} 输入 token`);
    fill("#hist-today-comp-label", `${dayName} 输出 token`);
    if (!inRange) $("#hist-trend").title = dashHint;
    else $("#hist-trend").removeAttribute("title");

    // 活跃时段：该会话 + 选中日期（后端两个过滤条件同时生效）
    const hourRes = await call("GET", "usage", { umo, date: selDate });
    if (seq !== histTrendSeq) return;
    const hu = unwrap(hourRes, null) || {};
    const hours = Array.isArray(hu.hours) ? hu.hours : [];
    const hourSum = hours.reduce((s, n) => s + (Number(n) || 0), 0);
    $("#hour-chart").innerHTML = hourSum
      ? hourChartHtml(hours)
      : `<div class="empty">${escapeHtml(selDate)} 这天该会话没有运行</div>`;
    const hourSub = $("#hour-chart-sub");
    if (hourSub) {
      hourSub.textContent = hourSum ? `${selDate.slice(5)} · ${fmt(hourSum)} 次` : `${selDate.slice(5)} · 无`;
      hourSub.title = `${selDate} · 该会话 ${fmt(hourSum)} 次运行`;
    }
    // 只有两次请求都成功渲染后才记缓存，失败不会被当成"刚拉过"
    histTrendLast.key = cacheKey;
    histTrendLast.at = Date.now();
  } catch (e) {
    if (seq !== histTrendSeq) return;
    histTrendLast.key = "";
    histTrendLast.at = 0;
    $("#hist-trend").innerHTML = `<div class="empty">走势读取失败：${escapeHtml(e && e.message ? e.message : "未知错误")}</div>`;
  }
}

function renderHistory() {
  const h = state.history;
  const entries = (h && h.entries) || [];
  const days = (h && h.days) || [];
  const proj = historyProjection(h);

  // 保留天数输入框（正在编辑时不覆盖）
  const keepInput = $("#keep-days");
  if (keepInput && document.activeElement !== keepInput && h && h.keep_days !== undefined) {
    keepInput.value = String(h.keep_days);
  }

  // 日期切换：最近 14 天用按钮，更早的收进按月分组的下拉框
  const chips = $("#date-chips");
  const more = $("#date-more");
  const CHIP_LIMIT = 14;
  if (!days.length) {
    chips.innerHTML = "";
    more.innerHTML = "";
    more.hidden = true;
  } else {
    chips.innerHTML = days
      .slice(0, CHIP_LIMIT)
      .map(
        (d) =>
          `<button class="chip${d.date === h.selected ? " active" : ""}" data-date="${escapeAttr(d.date)}" type="button" title="${escapeAttr(d.date)}">${dayLabel(d.date)} · ${fmt(d.count)} 条</button>`,
      )
      .join("");
    chips.querySelectorAll("button.chip").forEach((b) =>
      b.addEventListener("click", () => {
        state.selectedDate = b.dataset.date;
        state.histSession = null;
        load();
      }),
    );

    const byMonth = new Map();
    for (const d of days) {
      const m = d.date.slice(0, 7);
      if (!byMonth.has(m)) byMonth.set(m, []);
      byMonth.get(m).push(d);
    }
    const opts = ['<option value="">选择日期…</option>'];
    for (const [m, list] of byMonth) {
      opts.push(`<optgroup label="${escapeAttr(m)}">`);
      for (const d of list) {
        opts.push(
          `<option value="${escapeAttr(d.date)}"${d.date === h.selected ? " selected" : ""}>${escapeHtml(d.date.slice(5))} · ${fmt(d.count)} 条</option>`,
        );
      }
      opts.push("</optgroup>");
    }
    if (document.activeElement !== more) {
      const nextHtml = opts.join("");
      if (more.innerHTML !== nextHtml) more.innerHTML = nextHtml;
    }
    more.hidden = days.length <= CHIP_LIMIT;
    more.onchange = () => {
      if (more.value) {
        state.selectedDate = more.value;
        state.histSession = null;
        load();
      }
    };
  }

  renderHistoryFilters(h);

  // 三栏：会话列表 → 运行卡片 → 走势/统计
  const groups = groupHistory(entries, h && h.session_counts);
  const listEl = $("#hist-sess-list");
  $("#hist-sess-count").textContent = groups.length ? `${fmt(groups.length)} 个 · 点选看流水` : "—";

  if (!groups.length) {
    listEl.innerHTML = `<div class="empty">${days.length ? "这一天没有流水" : "还没有流水"}</div>`;
    $("#hist-runs").innerHTML = `<div class="empty">${days.length ? "换个日期或分类按钮看看别的。" : "每次模型运行完成后这里会记一条；保留天数设 0 则不记录。"}</div>`;
    $("#hist-detail-sub").textContent = "—";
    loadHistTrend(null);
    return;
  }

  if (!state.histSession || !groups.some((g) => g.umo === state.histSession)) {
    state.histSession = groups[0].umo;
  }
  const current = groups.find((g) => g.umo === state.histSession) || groups[0];

  listEl.innerHTML = groups.map(histSessionItemHtml).join("");
  listEl.querySelectorAll("button.sess-item").forEach((b) => {
    b.addEventListener("click", () => {
      state.histSession = b.dataset.umo;
      renderHistory();
    });
  });

  const shown = current.rows.length;
  const total = Number.isFinite(current.totalCount) ? current.totalCount : shown;
  const truncNote = total > shown ? `（仅显示最近 ${fmt(shown)} 条）` : "";
  $("#hist-detail-sub").textContent = `${current.label} · ${fmt(total)} 条${truncNote} · 按时间倒序 · 框内滚动`;
  $("#hist-runs").innerHTML = current.rows.map(histRunCardHtml).join("");

  // 右栏统计：分类条数与筛选按钮上的数字重复，这里只留文件与条数
  const set = (id, v) => {
    const el = $(id);
    if (el) el.textContent = v;
  };
  set("#hist-total", fmt(h ? h.total : 0));
  set("#hist-bytes", fmtBytes(h ? h.history_bytes : 0));
  set("#hist-avg", h && h.entry_bytes_avg ? fmtBytes(h.entry_bytes_avg) : "—");
  set("#hist-proj", proj ? `${fmt(proj.perDay)} 条 / ${fmtBytes(proj.bytes)}` : "—");

  // 走势与活跃时段都由 loadHistTrend 按该会话取数，避免先画一版全局数据再被覆盖
  loadHistTrend(current.umo);
}

function setupHistFilters() {
  $("#hist-filters").addEventListener("click", (e) => {
    const chip = e.target.closest("button.chip");
    if (chip) {
      state.histFilter = chip.dataset.type || "all";
      state.histSession = null;
      renderHistoryFilters(state.history);
      load();
    }
  });
}

function setupKeepSave() {
  $("#keep-save").addEventListener("click", async () => {
    const days = Math.round(Number($("#keep-days").value));
    if (!Number.isFinite(days) || days < 0 || days > 365) {
      showToast("天数需在 0~365 之间");
      return;
    }
    try {
      await call("POST", "settings", { keep_days: days });
      showToast(days === 0 ? "已保存：不再记录流水" : `已保存：保留最近 ${days} 天`);
      await load();
    } catch (e) {
      showToast(e && e.message ? e.message : "保存失败");
    }
  });
}

// 导出当前选中那天的流水：后端拼 CSV 文本，这里直接存成文件
function setupHistExport() {
  const btn = $("#hist-export");
  if (!btn) return;
  btn.addEventListener("click", async () => {
    btn.disabled = true;
    try {
      const params = {};
      const date = state.selectedDate || (state.history && state.history.selected) || "";
      if (date) params.date = date;
      if (state.histFilter !== "all") params.chat_type = state.histFilter;
      const res = await call("GET", "export", params);
      const data = unwrap(res, null) || {};
      if (!data.csv) {
        showToast("这天没有流水可导出");
        return;
      }
      const blob = new Blob([data.csv], { type: "text/csv;charset=utf-8" });
      const url = URL.createObjectURL(blob);
      const a = document.createElement("a");
      a.href = url;
      a.download = data.filename || "token记账本.csv";
      document.body.appendChild(a);
      a.click();
      a.remove();
      setTimeout(() => URL.revokeObjectURL(url), 3000);
      showToast(`已导出 ${fmt(data.count)} 条`);
    } catch (e) {
      showToast(e && e.message ? e.message : "导出失败");
    } finally {
      btn.disabled = false;
    }
  });
}

// ---------- 总渲染 & 交互 ----------

function renderAll() {
  // 各渲染器互相隔离：一个出错不把整页刷新链路带培（错误进 console 与 __ciRenderErrors 供排查）
  const safe = (fn) => {
    try {
      fn();
    } catch (e) {
      window.__ciRenderErrors = window.__ciRenderErrors || [];
      window.__ciRenderErrors.push(String((e && e.stack) || e));
      console.error("[token-ledger] 渲染失败:", e);
    }
  };
  safe(renderRing);
  safe(renderTiles);
  safe(renderUsage);
  safe(renderShadow);
  safe(renderTrends);
  safe(renderSessions);
  safe(renderCtx);
  // 流水页只在看得见时才重画（它还会顺手拉会话走势图，隐藏时拉了也白拉）
  if (state.view === "history") safe(renderHistory);
  safe(renderStorageTiles);
}
function setupNav() {
  const items = document.querySelectorAll(".nav-item");
  items.forEach((item) => {
    item.addEventListener("click", () => {
      const view = item.dataset.view;
      state.view = view;
      items.forEach((t) => t.classList.toggle("active", t === item));
      document.querySelectorAll(".view").forEach((p) => {
        p.classList.toggle("active", p.id === `panel-${view}`);
      });
      $("#view-title").textContent = VIEW_TITLES[view] || view;
      // 折线图按容器宽度算坐标：切到有走势卡的页时容器才量得到宽度
      if (TREND_KINDS_BY_VIEW[view]) requestAnimationFrame(renderTrends);
      load();
    });
  });
}

setupNav();
setupSkin();
setupDialog();
setupKeepSave();
setupHistExport();
setupHistFilters();
setupTrendRange();
setupRankScope();
$("#refresh").addEventListener("click", () => {
  state.shadowAt = 0; // 手动刷新要真的重读主库，不等 30 秒缓存
  state.trendAt = 0;
  load();
  showToast("已刷新");
});
load();

// 轮询节奏：活跃时 5 秒（保持原来的手感），半分钟没动就 20 秒，
// 后台标签页直接不拉——后端 usage 聚合虽然有缓存，也别白烧流量
let lastActivityAt = Date.now();
let pollTimer = null;
["pointerdown", "keydown", "input"].forEach((t) =>
  document.addEventListener(
    t,
    () => {
      lastActivityAt = Date.now();
    },
    { passive: true, capture: true },
  ),
);
function schedulePoll() {
  clearTimeout(pollTimer);
  const idle = Date.now() - lastActivityAt > 30000;
  const delay = idle ? 20000 : 5000;
  pollTimer = setTimeout(async () => {
    if (!document.hidden) {
      try {
        await load();
      } catch {
        /* load 内部已处理错误，这里只是不让轮询链断掉 */
      }
    }
    schedulePoll();
  }, delay);
}
document.addEventListener("visibilitychange", () => {
  if (!document.hidden) {
    lastActivityAt = Date.now();
    load();
    schedulePoll();
  }
});
schedulePoll();

// 视口变化时重算折线坐标（SVG 按容器宽度重排，避免拉宽后变形）
let trendResizeTimer = null;
window.addEventListener("resize", () => {
  if (!TREND_KINDS_BY_VIEW[state.view]) return;
  clearTimeout(trendResizeTimer);
  trendResizeTimer = setTimeout(renderTrends, 160);
});


// ===== v1.5.3 ~ v1.6.1 视图与功能增强 =====
let priceSyncTimer = null; // 单价输入防抖重绘/重排序

function isUnknownModelName(name) {
  const s = String(name || "").trim().toLowerCase();
  return !s || s === "没记到模型名" || s === "未知模型" || s === "unknown" || s === "none" || s === "null";
}

function mergeUnknownModels(list) {
  const known = [];
  let merged = null;
  let mergedCount = 0;
  let firstName = "";
  for (const item of list || []) {
    if (!isUnknownModelName(item.model)) {
      known.push(item);
      continue;
    }
    mergedCount += 1;
    if (!merged) {
      firstName = String(item.model || "").trim();
      merged = {
        model: "没记到模型名（已归并）",
        prompt_tokens: 0,
        completion_tokens: 0,
        cached_tokens: 0,
        uncached_tokens: 0,
        runs: 0,
        duration_sum: 0,
        duration_runs: 0,
      };
    }
    merged.prompt_tokens += Number(item.prompt_tokens) || 0;
    merged.completion_tokens += Number(item.completion_tokens) || 0;
    merged.cached_tokens += Number(item.cached_tokens) || 0;
    merged.uncached_tokens += Number(item.uncached_tokens) || 0;
    merged.runs += Number(item.runs) || 0;
    merged.duration_sum += Number(item.duration_sum) || 0;
    merged.duration_runs += Number(item.duration_runs) || 0;
  }
  // 只有一条未知名记录时不叫「归并」：保留它原来的名字，免得误导
  if (merged && mergedCount <= 1) {
    merged.model = firstName || "没记到模型名";
  }
  return {
    models: merged ? [...known, merged] : known,
    mergedCount,
  };
}

const _v152RenderUsage = renderUsage;
renderUsage = function () {
  _v152RenderUsage();
  const u = state.usage || {};
  const todayBlock = u.today || null;
  let models = state.usageScope === "today" ? (todayBlock && todayBlock.top_models) || [] : u.top_models || [];
  let modelTotal = state.usageScope === "today" ? (todayBlock && todayBlock.model_total) || models.length : u.model_total || models.length;
  let mergedUnknownEntries = 0;

  if (state.hideUnknownModel) {
    const res = mergeUnknownModels(models);
    models = res.models;
    mergedUnknownEntries = res.mergedCount;
    if (mergedUnknownEntries > 1) {
      modelTotal = Math.max(1, modelTotal - (mergedUnknownEntries - 1));
    }
  }

  const modelCountEl = $("#usage-model-count");
  if (modelCountEl && models.length) {
    modelCountEl.textContent =
      modelTotal > models.length ? `前 ${fmt(models.length)} / 共 ${fmt(modelTotal)} 个模型` : `共 ${fmt(modelTotal)} 个模型`;
  }

  const box = $("#usage-top-models");
  if (box && models.length) {
    const costOn2 = costActive();
    const valOf = (r) =>
      costOn2
        ? costOf(r)
        : (Number(r.prompt_tokens) || 0) + (Number(r.completion_tokens) || 0);
    const max = Math.max(1, ...models.map(valOf));
    box.innerHTML = `<div class="rank-scroll">${models
      .map((r, i) => {
        const v = valOf(r);
        const tok = (Number(r.prompt_tokens) || 0) + (Number(r.completion_tokens) || 0);
        const runs = Number(r.runs) || 0;
        const durRuns = Number(r.duration_runs) || 0;
        const avg = durRuns ? `${(Number(r.duration_sum) / durRuns / 1000).toFixed(1)} 秒` : "—";
        const cHit = Number(r.cached_tokens) || 0;
        const cTot = cHit + (Number(r.uncached_tokens) || 0);
        const rate = cTot > 0 ? `缓存 ${pct(cHit / cTot)}` : "缓存 —";
        const rank = i + 1;
        const rankCls = rank <= 3 ? ` rank-top rank-${rank}` : "";
        const fullName = String(r.model || "—");
        const shortName = shortModelName(fullName);
        const titleVal = costOn2
          ? `${fmtMoney(v)}（${fmt(tok)} token）`
          : `${fmt(tok)} token`;
        return `<div class="rank-row model-full-row${rankCls}" title="${escapeAttr(`${fullName} · ${titleVal} · ${fmt(runs)} 次`)}">
          <span class="rank-no">${rank}</span>
          <span class="rank-label"><span class="rank-name">${escapeHtml(shortName)}</span></span>
          <span class="model-meta-col">${fmt(runs)} 次 · 平均 ${avg}</span>
          <span class="model-cache-col">${rate}</span>
          <span class="bar"><i style="width:${((v / max) * 100).toFixed(1)}%"></i></span>
          <span class="n">${costOn2 ? moneySpan(v) : numSpan(v)}</span>
        </div>`;
      })
      .join("")}</div>`;
    bindRankScroll(box);
  }

  const unkBtn = $("#toggle-unknown-model");
  if (unkBtn) {
    unkBtn.classList.toggle("active", state.hideUnknownModel);
    unkBtn.textContent = state.hideUnknownModel ? "已归并未知模型" : "归并旧版未知模型";
  }

  const modelNote = $("#usage-model-note");
  if (modelNote) {
    const unknown = Number(u && u.unknown_model_runs) || 0;
    if (unknown > 0) {
      modelNote.textContent = state.hideUnknownModel
        ? `已将 ${fmt(unknown)} 次旧版未记模型名的运行合并为单条置底展示`
        : `有 ${fmt(unknown)} 次运行是旧版本记的，没记模型名`;
    } else {
      modelNote.textContent = "";
    }
  }

  // 实际触发工具 Top（多工具同链均摊消耗）——工具均摊只有 token 口径，费用视角下仍显示 token
  const tools = state.usageScope === "today" ? (todayBlock && todayBlock.top_tools) || [] : u.top_tools || [];
  const toolTotal = state.usageScope === "today" ? (todayBlock && todayBlock.tool_total) || tools.length : u.tool_total || tools.length;
  const toolLabel = (r, plain) => {
    const name = String(r.name || "—");
    const src = String(r.source || "");
    const calls = Number(r.calls) || 0;
    if (plain) return `${name}${src ? ` (${src})` : ""} · 触发 ${fmt(calls)} 次 · 均摊 ${fmt(r.tokens)} token`;
    return `<span class="rank-name" title="${escapeAttr(name)}">${escapeHtml(name)}</span>${src ? `<span class="tool-rank-src">${escapeHtml(src)}</span>` : ""}`;
  };
  setRankList("#usage-top-tools", "#usage-tool-count", tools, toolTotal, toolLabel, "个工具", (r) => Number(r.tokens) || 0);
};

function setShadowScope(scope) {
  const next = scope === "today" ? "today" : "all";
  if (state.shadowScope === next) return;
  state.shadowScope = next;
  renderShadow();
}

function setupShadowScope() {
  document.querySelectorAll("[data-shadow-scope] button.chip").forEach((btn) => {
    if (btn.__ciShadowBound) return;
    btn.__ciShadowBound = true;
    btn.addEventListener("click", (e) => {
      e.preventDefault();
      e.stopPropagation();
      setShadowScope(btn.dataset.scope || "all");
    });
  });
}

const _v152RenderShadow = renderShadow;
renderShadow = function () {
  _v152RenderShadow();
  setupShadowScope();

  // 按钮高亮必须在任何早退之前更新：总账读取失败时 state.shadow 为空/不可用，
  // 若把高亮放在早退之后，用户点「今天」毫无视觉变化，会以为按钮坏了。
  document.querySelectorAll("[data-shadow-scope] button.chip").forEach((b) => {
    b.classList.toggle("active", b.dataset.scope === state.shadowScope);
  });

  const s = state.shadow;
  if (!s || !s.available) return;

  const t = s.totals || {};
  const d = s.today || {};
  const isToday = state.shadowScope === "today";
  // 「全部 / 今天」切换时，顶部大数字与标签也跟着切换，否则用户看着像没反应
  const shownHidden = isToday ? (Number(d.hidden_tokens) || 0) : (Number(t.hidden_tokens) || 0);
  const shownDb = isToday ? (Number(d.db_tokens) || 0) : (Number(t.db_tokens) || 0);
  const shownRate = shownDb > 0 ? pct(shownHidden / shownDb) : "0.0%";
  const scopeLabel = isToday ? `今日（${d.date || "今天"}）后台消耗` : `近 ${fmt(s.days)} 天后台消耗`;
  const shadowTiles = $("#shadow-tiles");
  if (shadowTiles) {
    shadowTiles.innerHTML =
      tile(scopeLabel, numSpan(shownHidden), `占 AstrBot 总账 ${shownRate}`, "miss", "后台总计") +
      tile("今日后台消耗", numSpan(d.hidden_tokens), "今天未进聊天记账本的消耗", "", "今日") +
      tile("插件后台唤醒", numSpan(t.plugin_tokens), `共 ${fmt(t.plugin_calls)} 次插件独立请求`, "", "插件调") +
      tile("工具循环中间轮", numSpan(Math.max(Number(t.toolloop_tokens) || 0, 0)), "多步工具调用漏记的中间轮次", "hit", "中间轮");
  }

  const lbl = $("#shadow-total-label");
  if (lbl) lbl.textContent = scopeLabel;
  const totalEl2 = $("#shadow-total");
  if (totalEl2) totalEl2.innerHTML = numSpan(shownHidden);

  const rankHint = $("#shadow-rank-hint");
  if (rankHint) {
    rankHint.textContent = isToday
      ? `当前显示今天（${d.date || "今日"}）后台调用明细`
      : `当前显示近 ${fmt(s.days)} 天后台调用累计`;
  }

  const rawSources = isToday ? s.by_source_today || [] : s.by_source || [];
  const rawModels = isToday ? s.by_model_today || [] : s.by_model || [];
  const pluginSources = rawSources.filter((r) => r.kind === "plugin");
  const srcTotal = isToday ? (s.source_total_today ?? pluginSources.length) : (s.source_total ?? pluginSources.length);
  const modelTotal = isToday ? (s.model_total_today ?? rawModels.length) : (s.model_total ?? rawModels.length);

  const srcLabel = (r, plain) => {
    const full = String(r.source || "—");
    const short = r.display || shortPluginName(full);
    if (plain) return `${short} · ${fmt(r.calls)} 次请求`;
    return `<span class="rank-name" title="${escapeAttr(full)}">${escapeHtml(short)}</span>`;
  };
  const modelLabel = (r, plain) => {
    const full = String(r.model || "—");
    const short = shortModelName(full);
    if (plain) return `${short} · ${fmt(r.calls)} 次请求`;
    return `<span class="rank-name" title="${escapeAttr(full)}">${escapeHtml(short)}</span>`;
  };
  const byTokens = (r) => Number(r.tokens) || 0;
  setRankList("#shadow-by-source", "#shadow-src-count", pluginSources, srcTotal, srcLabel, "个插件", byTokens);
  setRankList("#shadow-by-model", "#shadow-model-count", rawModels, modelTotal, modelLabel, "个模型", byTokens);

  if (isToday && !pluginSources.length) {
    const box = $("#shadow-by-source");
    if (box) box.innerHTML = '<div class="empty">今天还没有插件后台调用记录</div>';
  }
  if (isToday && !rawModels.length) {
    const box = $("#shadow-by-model");
    if (box) box.innerHTML = '<div class="empty">今天还没有后台模型调用记录</div>';
  }

  renderTrendExtras();
};

function updatePriceEstimateDisplay(totHit, totMiss, totOut) {
  const resEl = $("#tot-price-result");
  if (!resEl) return;
  const costTotal = (totMiss * state.priceIn + totHit * state.priceCache + totOut * state.priceOut) / 1e6;
  const savedCost = (totHit * Math.max(0, state.priceIn - state.priceCache)) / 1e6;
  resEl.innerHTML = `→ 近 30 天预估花费 <b>¥${costTotal.toFixed(2)}</b>${savedCost > 0 ? `（缓存已省 <b>¥${savedCost.toFixed(2)}</b>）` : ""}`;
}

renderTrendExtras = function () {
  const totalBox = $("#total-trend-extra");
  const totalTiles = $("#total-tiles");
  const t = state.trend;
  const s = state.shadow;

  if (!t || t.available === false) {
    const msg = t && t.reason ? `读不到 AstrBot 主库：${t.reason}` : "正在读取…";
    if (totalTiles) totalTiles.innerHTML = "";
    if (totalBox) totalBox.innerHTML = `<p class="extra-note">${escapeHtml(msg)}</p>`;
  } else {
    const today = t.today || {};
    const ledToday = (Number(today.ledger?.prompt_tokens) || 0) + (Number(today.ledger?.completion_tokens) || 0);
    const hidToday = (Number(today.hidden?.prompt_tokens) || 0) + (Number(today.hidden?.completion_tokens) || 0);
    const allToday = ledToday + hidToday;

    const sumBy = (arr, k) => arr.reduce((acc, r) => acc + (Number(r[k]) || 0), 0);
    const led7 = sumBy(trendSeries(t.ledger || [], 7), "total");
    const hid7 = sumBy(trendSeries(t.hidden || [], 7), "total");
    const all7 = led7 + hid7;

    const led30Rows = trendSeries(t.ledger || [], 30);
    const hid30Rows = trendSeries(t.hidden || [], 30);
    const led30 = sumBy(led30Rows, "total");
    const hid30 = sumBy(hid30Rows, "total");
    const all30 = led30 + hid30;
    const hiddenShare = all30 > 0 ? pct(hid30 / all30) : "0.0%";

    // 费用行：今日 / 近 7 天 / 本月（本月按自然月算，trend 拉 31 天保证不被窗口截掉）
    const costSum = (rows) => rows.reduce((s, r) => s + moneyOf(r.cached, r.uncached, r.comp), 0);
    const dayCost =
      (today.ledger
        ? moneyOf(
            today.ledger.cached_tokens,
            today.ledger.uncached_tokens,
            today.ledger.completion_tokens,
          )
        : 0) +
      (today.hidden
        ? moneyOf(
            today.hidden.cached_tokens,
            today.hidden.uncached_tokens,
            today.hidden.completion_tokens,
          )
        : 0);
    const weekCost =
      costSum(trendSeries(t.ledger || [], 7)) + costSum(trendSeries(t.hidden || [], 7));
    const nowD = new Date();
    const monthStart = `${nowD.getFullYear()}-${String(nowD.getMonth() + 1).padStart(2, "0")}-01`;
    const monthRows = [...(t.ledger || []), ...(t.hidden || [])].filter(
      (r) => String((r && r.date) || "") >= monthStart,
    );
    const monthCost = monthRows.reduce(
      (s, r) => s + moneyOf(r.cached_tokens, r.uncached_tokens, r.completion_tokens),
      0,
    );

    const ledHit = sumBy(led30Rows, "cached");
    const ledMiss = sumBy(led30Rows, "uncached");
    const ledOut = sumBy(led30Rows, "comp");
    const hidHit = sumBy(hid30Rows, "cached");
    const hidMiss = sumBy(hid30Rows, "uncached");
    const hidOut = sumBy(hid30Rows, "comp");

    const totHit = ledHit + hidHit;
    const totMiss = ledMiss + hidMiss;
    const totOut = ledOut + hidOut;
    const totPrompt = totHit + totMiss;
    const totRate = totPrompt > 0 ? pct(totHit / totPrompt) : "—";
    const ledRate = ledHit + ledMiss > 0 ? pct(ledHit / (ledHit + ledMiss)) : "—";
    const hidRate = hidHit + hidMiss > 0 ? pct(hidHit / (hidHit + hidMiss)) : "—";

    if (totalTiles) {
      totalTiles.innerHTML =
        tile("今日全部总账", numSpan(allToday), `聊天 ${fmtCompact(ledToday)} + 后台 ${fmtCompact(hidToday)}`, "", "今天") +
        tile("近 7 天总账", numSpan(all7), `聊天 ${fmtCompact(led7)} + 后台 ${fmtCompact(hid7)}`, "", "7 日") +
        tile("近 30 天总账", numSpan(all30), `后台占比 ${hiddenShare}`, "hit", "30 日") +
        tile("全部缓存命中率", totRate, `命中 ${fmtCompact(totHit)} / 未命中 ${fmtCompact(totMiss)}`, "hit", "缓存");
    }

    const segSum = Math.max(1, totHit + totMiss + totOut);
    const earlyNote =
      t.first_record_at && Number(t.unrecorded_tokens) > 0
        ? `注：${t.first_record_at} 之前尚无流水记录，那段 ${fmt(t.unrecorded_tokens)} token 未计入。`
        : "全部总账 = 聊天消耗 + 后台消耗，与 AstrBot 主库统计逐日严格对齐。";

    if (totalBox) {
      // 首次初始化骨架，后续 5 秒轮询仅局部更新数值，绝不重建 input DOM（防止输入框失焦与内容被清空）
      if (!totalBox.querySelector(".price-bar")) {
        totalBox.innerHTML = `
          <div class="sum-line">
            <span class="sum-k">今天</span>
            <span class="sum-item">聊天消耗 <b id="tot-led-today"></b></span>
            <span class="sum-op">+</span>
            <span class="sum-item">后台消耗 <b id="tot-hid-today"></b></span>
            <span class="sum-op">=</span>
            <span class="sum-total"><b id="tot-all-today"></b></span>
          </div>
          <div class="sum-line">
            <span class="sum-k">近 7 天</span>
            <span class="sum-item">聊天消耗 <b id="tot-led-7"></b></span>
            <span class="sum-op">+</span>
            <span class="sum-item">后台消耗 <b id="tot-hid-7"></b></span>
            <span class="sum-op">=</span>
            <span class="sum-total"><b id="tot-all-7"></b></span>
          </div>
          <div class="sum-line" id="tot-cost-line"></div>
          <div class="total-cache-box">
            <div class="cache-compare-row">
              <span id="tot-cache-summary"></span>
              <span class="cache-pills" id="tot-cache-pills"></span>
            </div>
            <div class="split-bar" id="tot-split-bar"></div>
            <div class="price-bar">
              <span>单价估算 (元 / 百万 token)：输入</span>
              <input class="price-input" id="p-in" type="number" min="0" step="0.1" placeholder="0" />
              <span>缓存</span>
              <input class="price-input" id="p-cache" type="number" min="0" step="0.1" placeholder="0" />
              <span>输出</span>
              <input class="price-input" id="p-out" type="number" min="0" step="0.1" placeholder="0" />
              <span id="tot-price-result"></span>
            </div>
          </div>
          <p class="extra-note" id="tot-early-note"></p>
        `;

        [
          ["#p-in", "priceIn", "ci.p.in"],
          ["#p-cache", "priceCache", "ci.p.cache"],
          ["#p-out", "priceOut", "ci.p.out"],
        ].forEach(([sel, key, lsKey]) => {
          const el = $(sel);
          if (!el) return;
          el.value = state[key] ? String(state[key]) : "";
          const syncPrice = () => {
            const raw = String(el.value || "").trim();
            state[key] = raw === "" ? 0 : Math.max(0, Number(raw) || 0);
            try {
              localStorage.setItem(lsKey, String(state[key]));
            } catch {}
            const latest = totalBox.__latest30 || { hit: totHit, miss: totMiss, out: totOut };
            updatePriceEstimateDisplay(latest.hit, latest.miss, latest.out);
            // 单价一变，各页的 ¥ 展示跟着刷新；费用视角下还要回服务端重排排行榜。
            // 防抖 400ms：边打字边全量刷新会抖。
            clearTimeout(priceSyncTimer);
            priceSyncTimer = setTimeout(() => {
              renderTrendExtras();
              renderUsage();
              renderTrends();
              if (state.costMode === "cost") load();
            }, 400);
          };
          el.addEventListener("input", syncPrice);
          el.addEventListener("change", syncPrice);
        });
      }

      totalBox.__latest30 = { hit: totHit, miss: totMiss, out: totOut };

      const setHtml = (sel, h) => {
        const el = $(sel);
        if (el) el.innerHTML = h;
      };
      const setTxt = (sel, txt) => {
        const el = $(sel);
        if (el) el.textContent = txt;
      };

      setHtml("#tot-led-today", numSpan(ledToday));
      setHtml("#tot-hid-today", numSpan(hidToday));
      setHtml("#tot-all-today", numSpan(allToday));
      setHtml("#tot-led-7", numSpan(led7));
      setHtml("#tot-hid-7", numSpan(hid7));
      setHtml("#tot-all-7", numSpan(all7));
      setHtml(
        "#tot-cache-summary",
        `<b>近 30 天总账构成</b>：缓存命中 <b>${fmtCompact(totHit)}</b> · 未命中 <b>${fmtCompact(totMiss)}</b> · 输出 <b>${fmtCompact(totOut)}</b>`,
      );
      setHtml(
        "#tot-cache-pills",
        `<span class="cache-pill">聊天命中率 <b>${ledRate}</b></span><span class="cache-pill">后台命中率 <b>${hidRate}</b></span>`,
      );
      setHtml(
        "#tot-split-bar",
        `<i class="seg seg-plugin" style="width:${((totHit / segSum) * 100).toFixed(2)}%" title="缓存命中 ${fmt(totHit)} token"></i>` +
          `<i class="seg seg-loop" style="width:${((totMiss / segSum) * 100).toFixed(2)}%" title="全新未命中 ${fmt(totMiss)} token"></i>` +
          `<i class="seg seg-nosession" style="width:${((totOut / segSum) * 100).toFixed(2)}%" title="输出 ${fmt(totOut)} token"></i>`,
      );
      setTxt("#tot-early-note", earlyNote);
      setHtml(
        "#tot-cost-line",
        hasPrices()
          ? `<span class="sum-k">费用</span><span class="sum-item">今日 <b>${fmtMoney(dayCost)}</b></span><span class="sum-item">近 7 天 <b>${fmtMoney(weekCost)}</b></span><span class="sum-item">本月 <b>${fmtMoney(monthCost)}</b></span>`
          : "",
      );

      // 仅当输入框未聚焦时才同步外部值，绝不打断用户正在进行的输入
      [
        ["#p-in", "priceIn"],
        ["#p-cache", "priceCache"],
        ["#p-out", "priceOut"],
      ].forEach(([sel, key]) => {
        const el = $(sel);
        if (el && document.activeElement !== el) {
          const want = state[key] ? String(state[key]) : "";
          if (el.value !== want) el.value = want;
        }
      });

      updatePriceEstimateDisplay(totHit, totMiss, totOut);
    }
  }

  const tbody = $("#shadow-rows");
  if (!tbody) return;
  if (!s || !s.available) {
    if (t && t.available !== false && Array.isArray(t.ledger)) {
      const todayStr = (t.today && t.today.date) || "";
      const hidMap = new Map((t.hidden || []).map((x) => [x.date, x]));
      const rows = [...t.ledger].reverse().map((lr) => {
        const hr = hidMap.get(lr.date) || {};
        const lTot = (Number(lr.prompt_tokens) || 0) + (Number(lr.completion_tokens) || 0);
        const hTot = (Number(hr.prompt_tokens) || 0) + (Number(hr.completion_tokens) || 0);
        const dbTot = lTot + hTot;
        return `<tr class="record">
          <td class="time${lr.date === todayStr ? " is-today" : ""}" title="${escapeAttr(lr.date)}">${escapeHtml(dayLabel(lr.date))}</td>
          <td class="num">${numSpan(dbTot)}</td>
          <td class="num">${numSpan(lTot)}</td>
          <td class="num">${numSpan(hTot)}</td>
        </tr>`;
      });
      const subEl = $("#shadow-day-sub");
      if (subEl && rows.length) subEl.textContent = `${t.ledger[0].date} 起 · 共 ${fmt(rows.length)} 天`;
      tbody.innerHTML = rows.join("");
      return;
    }
    tbody.innerHTML = `<tr><td colspan="4"><div class="empty">${escapeHtml((s && s.reason) || "正在读取 AstrBot 总账…")}</div></td></tr>`;
    return;
  }

  const d = s.today || {};
  const rows = s.day_rows || [];
  tbody.innerHTML = rows.length
    ? rows
        .map((r) => {
          return `<tr class="record">
            <td class="time${r.date === d.date ? " is-today" : ""}" title="${escapeAttr(r.date)}">${escapeHtml(dayLabel(r.date))}</td>
            <td class="num">${numSpan(r.db_tokens)}</td>
            <td class="num">${numSpan(r.inspector_tokens)}</td>
            <td class="num">${
              r.recorded === false
                ? `<span class="time" title="${escapeAttr(`这天的 ${fmt(r.unrecorded_tokens)} token 发生在最早一条流水之前，记账本没可能记到`)}">未记录</span>`
                : numSpan(r.hidden_tokens)
            }</td>
          </tr>`;
        })
        .join("")
    : `<tr><td colspan="4"><div class="empty">这段时间 AstrBot 总账里还没有调用记录。</div></td></tr>`;
};

// v1.6.2: 统一由底部捕获阶段全局委托接管筛选与归并按钮

function getFilteredSessions() {
  const q = String(state.sessQuery || "").trim().toLowerCase();
  const stype = state.sessType || "all";
  const sortBy = state.sessSort || "recent";
  let list = [...(state.rows || [])];

  if (stype !== "all") {
    list = list.filter((r) => (r.chat_type || "unknown") === stype);
  }
  if (q) {
    list = list.filter((r) => {
      const hay = [r.session_label, r.display, r.sender_name, r.group_id, r.umo, r.platform, r.model]
        .filter(Boolean)
        .join(" ")
        .toLowerCase();
      return hay.includes(q);
    });
  }

  const hitRateOf = (r) => {
    const c = r.cache || {};
    const hit = Number(c.cached_tokens) || 0;
    const miss = Number(c.uncached_tokens) || 0;
    const tot = hit + miss;
    return tot > 0 ? hit / tot : -1;
  };

  if (sortBy === "prompt") {
    list.sort((a, b) => (Number(b.actual?.prompt_tokens) || 0) - (Number(a.actual?.prompt_tokens) || 0));
  } else if (sortBy === "completion") {
    list.sort((a, b) => (Number(b.actual?.completion_tokens) || 0) - (Number(a.actual?.completion_tokens) || 0));
  } else if (sortBy === "hit_rate") {
    list.sort((a, b) => hitRateOf(b) - hitRateOf(a));
  } else if (sortBy === "duration") {
    list.sort((a, b) => (Number(b.duration_ms) || 0) - (Number(a.duration_ms) || 0));
  }
  return list;
}

const _v153RenderSessions = renderSessions;
renderSessions = function () {
  const tbody = $("#rows");
  if (!tbody) return _v153RenderSessions();
  const totalAll = (state.rows || []).length;
  const rows = getFilteredSessions();
  const rcEl = $("#row-count");
  if (rcEl) {
    rcEl.textContent = rows.length === totalAll ? String(totalAll) : `${rows.length} / ${totalAll}`;
  }
  if (!rows.length) {
    tbody.innerHTML = `<tr><td colspan="8"><div class="empty">
      <div class="empty-title">${totalAll ? "没有匹配的会话" : "还没有记录"}</div>
      ${totalAll ? "换个搜索词或切换筛选条件试试。" : "让机器人在任意会话里回一条消息，这里就会出现它的 token 足迹。"}
    </div></td></tr>`;
    return;
  }

  const html = [];
  for (const r of rows) {
    const actual = r.actual || {};
    const toolBadge =
      Number(r.tool_rounds) > 0
        ? `<span class="tag tag-tool" title="本轮共 ${fmt(r.tool_rounds)} 次工具调用">🔧 ${fmt(r.tool_rounds)}</span>`
        : "";
    html.push(`<tr class="record">
      <td><div class="session-name">${chatTypeTag(r)}${toolBadge}${escapeHtml(r.session_label || r.display || r.umo)}</div><div class="umo">${escapeHtml(r.umo || "")}</div></td>
      <td><span class="tag">${escapeHtml(r.platform || "—")}</span></td>
      <td class="time">${escapeHtml(r.updated_at || "")}</td>
      <td class="num">${numSpan(actual.prompt_tokens)}</td>
      <td class="num">${numSpan(actual.completion_tokens)}</td>
      <td class="num">${r.duration_ms ? (r.duration_ms / 1000).toFixed(2) + " s" : "—"}</td>
      <td>${cacheCell(r.cache)}</td>
      <td class="cell-action"><button class="link" data-umo="${escapeAttr(r.umo)}">${state.expanded.has(r.umo) ? "收起" : "详情"}</button></td>
    </tr>`);
    if (state.expanded.has(r.umo)) {
      html.push(`<tr class="detail"><td colspan="8">${detailHtml(r)}</td></tr>`);
    }
  }
  tbody.innerHTML = html.join("");

  tbody.querySelectorAll("button.link").forEach((btn) => {
    btn.addEventListener("click", () => {
      const umo = btn.dataset.umo;
      if (state.expanded.has(umo)) state.expanded.delete(umo);
      else state.expanded.add(umo);
      renderSessions();
    });
  });
};

// 重写 renderHistory：在选中会话与渲染右侧明细/走势前先执行搜索过滤，确保搜索后右侧联动切换
renderHistory = function () {
  const h = state.history;
  const entries = (h && h.entries) || [];
  const days = (h && h.days) || [];
  const proj = historyProjection(h);

  const keepInput = $("#keep-days");
  if (keepInput && document.activeElement !== keepInput && h && h.keep_days !== undefined) {
    keepInput.value = String(h.keep_days);
  }

  const chips = $("#date-chips");
  const more = $("#date-more");
  const CHIP_LIMIT = 14;
  if (!days.length) {
    chips.innerHTML = "";
    more.innerHTML = "";
    more.hidden = true;
  } else {
    chips.innerHTML = days
      .slice(0, CHIP_LIMIT)
      .map(
        (d) =>
          `<button class="chip${d.date === h.selected ? " active" : ""}" data-date="${escapeAttr(d.date)}" type="button" title="${escapeAttr(d.date)}">${dayLabel(d.date)} · ${fmt(d.count)} 条</button>`,
      )
      .join("");
    chips.querySelectorAll("button.chip").forEach((b) =>
      b.addEventListener("click", () => {
        state.selectedDate = b.dataset.date;
        state.histSession = null;
        load();
      }),
    );

    const byMonth = new Map();
    for (const d of days) {
      const m = d.date.slice(0, 7);
      if (!byMonth.has(m)) byMonth.set(m, []);
      byMonth.get(m).push(d);
    }
    const opts = ['<option value="">选择日期…</option>'];
    for (const [m, list] of byMonth) {
      opts.push(`<optgroup label="${escapeAttr(m)}">`);
      for (const d of list) {
        opts.push(
          `<option value="${escapeAttr(d.date)}"${d.date === h.selected ? " selected" : ""}>${escapeHtml(d.date.slice(5))} · ${fmt(d.count)} 条</option>`,
        );
      }
      opts.push("</optgroup>");
    }
    if (document.activeElement !== more) {
      const nextHtml = opts.join("");
      if (more.innerHTML !== nextHtml) more.innerHTML = nextHtml;
    }
    more.hidden = days.length <= CHIP_LIMIT;
    more.onchange = () => {
      if (more.value) {
        state.selectedDate = more.value;
        state.histSession = null;
        load();
      }
    };
  }

  renderHistoryFilters(h);

  const allGroups = groupHistory(entries, h && h.session_counts);
  const q = String(state.histSessQuery || "").trim().toLowerCase();
  const groups = q
    ? allGroups.filter((g) => {
        const hay = [g.label, g.umo, g.platform, ...g.users.keys()].filter(Boolean).join(" ").toLowerCase();
        return hay.includes(q);
      })
    : allGroups;

  const listEl = $("#hist-sess-list");
  const cntEl = $("#hist-sess-count");
  if (cntEl) {
    if (!allGroups.length) {
      cntEl.textContent = "—";
    } else if (q) {
      cntEl.textContent = `匹配 ${fmt(groups.length)} / ${fmt(allGroups.length)} 个`;
    } else {
      cntEl.textContent = `${fmt(groups.length)} 个 · 点选看流水`;
    }
  }

  const set = (id, v) => {
    const el = $(id);
    if (el) el.textContent = v;
  };
  set("#hist-total", fmt(h ? h.total : 0));
  set("#hist-bytes", fmtBytes(h ? h.history_bytes : 0));
  set("#hist-avg", h && h.entry_bytes_avg ? fmtBytes(h.entry_bytes_avg) : "—");
  set("#hist-proj", proj ? `${fmt(proj.perDay)} 条 / ${fmtBytes(proj.bytes)}` : "—");

  if (!groups.length) {
    if (allGroups.length > 0 && q) {
      listEl.innerHTML = `<div class="empty">没有匹配「${escapeHtml(state.histSessQuery.trim())}」的会话</div>`;
      $("#hist-runs").innerHTML = '<div class="empty">左侧没有匹配的会话，清空搜索词即可查看全部流水。</div>';
      $("#hist-detail-sub").textContent = "无匹配会话";
    } else {
      listEl.innerHTML = `<div class="empty">${days.length ? "这一天没有流水" : "还没有流水"}</div>`;
      $("#hist-runs").innerHTML = `<div class="empty">${days.length ? "换个日期或分类按钮看看别的。" : "每次模型运行完成后这里会记一条；保留天数设 0 则不记录。"}</div>`;
      $("#hist-detail-sub").textContent = "—";
    }
    loadHistTrend(null);
    return;
  }

  if (!state.histSession || !groups.some((g) => g.umo === state.histSession)) {
    state.histSession = groups[0].umo;
  }
  const current = groups.find((g) => g.umo === state.histSession) || groups[0];

  listEl.innerHTML = groups.map(histSessionItemHtml).join("");
  listEl.querySelectorAll("button.sess-item").forEach((b) => {
    b.addEventListener("click", () => {
      state.histSession = b.dataset.umo;
      renderHistory();
    });
  });

  const shown = current.rows.length;
  const total = Number.isFinite(current.totalCount) ? current.totalCount : shown;
  const truncNote = total > shown ? `（仅显示最近 ${fmt(shown)} 条）` : "";
  $("#hist-detail-sub").textContent = `${current.label} · ${fmt(total)} 条${truncNote} · 按时间倒序 · 框内滚动`;
  $("#hist-runs").innerHTML = current.rows.map(histRunCardHtml).join("");

  loadHistTrend(current.umo);
};

function setupV161Controls() {
  setupShadowScope();
  const sInput = $("#sess-search");
  if (sInput) {
    sInput.addEventListener("input", () => {
      state.sessQuery = sInput.value;
      renderSessions();
    });
  }
  const sortSel = $("#sess-sort");
  if (sortSel) {
    sortSel.addEventListener("change", () => {
      state.sessSort = sortSel.value || "recent";
      renderSessions();
    });
  }
  const histSearch = $("#hist-sess-search");
  if (histSearch) {
    histSearch.addEventListener("input", () => {
      state.histSessQuery = histSearch.value;
      renderHistory();
    });
  }
}

// 统一全局事件委托（捕获阶段）：确保所有筛选胶囊、归并开关与时间切换在任何重绘下 100% 可点击
document.addEventListener(
  "click",
  (e) => {
    const target = e.target;
    if (!(target instanceof Element)) return;

    // 1. 聊天消耗排行榜：全部 / 今天
    const rankChip = target.closest("[data-rank-scope] button.chip");
    if (rankChip) {
      e.preventDefault();
      e.stopPropagation();
      const scope = rankChip.dataset.scope === "today" ? "today" : "all";
      if (state.usageScope !== scope) {
        state.usageScope = scope;
        renderUsage();
      }
      return;
    }

    // 2. 聊天消耗排行榜：归并旧版未知模型
    const unkBtn = target.closest("#toggle-unknown-model");
    if (unkBtn) {
      e.preventDefault();
      e.stopPropagation();
      state.hideUnknownModel = !state.hideUnknownModel;
      renderUsage();
      return;
    }

    // 2.5 聊天消耗排行榜：¥ 费用视角（token / 费用口径切换，服务端重排）
    const costBtn = target.closest("#toggle-cost-mode");
    if (costBtn) {
      e.preventDefault();
      e.stopPropagation();
      state.costMode = state.costMode === "cost" ? "token" : "cost";
      lsSet("ci.costmode", state.costMode);
      if (state.costMode === "cost" && !hasPrices()) {
        showToast("还没填单价：榜单仍按 token 排序，去「全部总账」页填好单价后自动切到费用口径");
      }
      load();
      return;
    }

    // 3. 后台调用排行榜：全部 / 今天
    const shadowChip = target.closest("[data-shadow-scope] button.chip");
    if (shadowChip) {
      e.preventDefault();
      e.stopPropagation();
      setShadowScope(shadowChip.dataset.scope || "all");
      return;
    }

    // 4. 概览页会话明细：全部 / 群聊 / 私聊
    const sessTypeChip = target.closest("#sess-type-filter button.chip");
    if (sessTypeChip) {
      e.preventDefault();
      e.stopPropagation();
      const stype = sessTypeChip.dataset.stype || "all";
      state.sessType = stype;
      document.querySelectorAll("#sess-type-filter button.chip").forEach((b) => {
        b.classList.toggle("active", b === sessTypeChip);
      });
      renderSessions();
      return;
    }

    // 5. 运行流水页会话类型筛选：全部 / 群聊 / 私聊 / 其他
    const histFilterChip = target.closest("#hist-filters button.chip");
    if (histFilterChip) {
      e.preventDefault();
      e.stopPropagation();
      state.histFilter = histFilterChip.dataset.type || "all";
      state.histSession = null;
      renderHistoryFilters(state.history);
      load();
      return;
    }

    // 6. 走势图时间范围（7/14/30天）与形态（平滑曲线/堆叠构成）
    const rangeChip = target.closest("[data-trend-range] button.chip");
    if (rangeChip) {
      e.preventDefault();
      e.stopPropagation();
      const days = Number(rangeChip.dataset.days);
      if (Number.isFinite(days) && days !== state.trendDays) {
        state.trendDays = days;
        renderTrends();
      }
      return;
    }
    const modeChip = target.closest("[data-trend-mode] button.chip");
    if (modeChip) {
      e.preventDefault();
      e.stopPropagation();
      const mode = modeChip.dataset.mode;
      if (mode && mode !== state.trendMode) {
        state.trendMode = mode;
        renderTrends();
      }
      return;
    }
  },
  true,
);

setupV161Controls();
