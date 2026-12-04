// 計算は analytics.js（MCP サーバーと同じもの）。ここには画面の組み立てだけを書く
import {
  parseISODate,
  shiftYmd,
  median,
  buildSeriesByItem,
  computeDeviations,
  computeWeekly,
  makeScaler,
  periodRange,
  phaseTrack,
  supplyCalendar,
  actualTime,
  itemReading,
  normalizeName,
  nameKeys,
} from "./analytics.js";

(function () {
  const config = window.DASHBOARD_CONFIG || {};
  const statusEl = document.getElementById("statusMessage");
  const recentUpdatesSectionEl = document.getElementById("recentUpdatesSection");
  const recentUpdatesListEl = document.getElementById("recentUpdatesList");
  const kpiCardsEl = document.getElementById("kpiCards");
  const kpiDateLabelEl = document.getElementById("kpiDateLabel");
  const trendChipsEl = document.getElementById("trendChips");
  const trendAddBtn = document.getElementById("trendAddBtn");
  const trendDialogEl = document.getElementById("trendDialog");
  const trendSearchEl = document.getElementById("trendSearch");
  const trendOptionsEl = document.getElementById("trendOptions");
  const trendSelCountEl = document.getElementById("trendSelCount");
  const trendNoMatchEl = document.getElementById("trendNoMatch");
  const focusItemEl = document.getElementById("focusItem");
  const corrFocusItemEl = document.getElementById("corrFocusItem");
  const corrSectionEl = document.getElementById("corrSection");
  const corrMetaLabelEl = document.getElementById("corrMetaLabel");
  const supplyMetaLabelEl = document.getElementById("supplyMetaLabel");
  const supplyChartEl = document.getElementById("supplyChart");
  const supplyButtons = Array.from(document.querySelectorAll("[data-supply]"));
  const weeklyMapMetaLabelEl = document.getElementById("weeklyMapMetaLabel");
  const weeklyMapNoticeEl = document.getElementById("weeklyMapNotice");
  const qtyPhaseMetaLabelEl = document.getElementById("qtyPhaseMetaLabel");
  const qtyPhaseNoticeEl = document.getElementById("qtyPhaseNotice");
  const phaseMetaLabelEl = document.getElementById("phaseMetaLabel");
  const phaseNoticeEl = document.getElementById("phaseNotice");
  const scaleButtons = Array.from(document.querySelectorAll(".scale-btn[data-scale]"));
  const corrTopPairsBodyEl = document.getElementById("corrTopPairsBody");
  const corrBottomPairsBodyEl = document.getElementById("corrBottomPairsBody");
  const corrFocusRankingBodyEl = document.getElementById("corrFocusRankingBody");
  const periodButtons = Array.from(document.querySelectorAll(".period-btn"));

  const state = {
    rows: [],
    periodRows: [],
    seriesByItem: new Map(),
    // 0 = 全期間
    periodDays: Number(config.defaultDays) || 30,
    trendItems: [],
    focusItem: "",
    corrFocusItem: "",
    // 軌跡・相平面図の正規化: "ratio" = 中央値比（対数軸） / "z" = 頑健なZスコア
    phaseScale: "ratio",
    // 出回りカレンダーに全品目を出すか（false なら入荷量の多い config.supplyCalendarTopItems 品目）
    supplyAll: false,
    // 直近の行だけで描画し、古い行を取得している間 true
    loadingOlder: false,
    analyticsClient: null,
  };
  const UPDATES_JSON_PATH = "./updates.json";
  // ツールチップをグラフの枠内に収め、狭い画面では長い行を折り返す
  const TOOLTIP_BASE = {
    confine: true,
    extraCssText: "max-width: min(92vw, 360px); white-space: normal; overflow-wrap: anywhere;",
  };
  // 品目チップの色をグラフの線と一致させるため、ECharts既定パレットを明示する
  const TREND_COLORS = ["#5470c6", "#91cc75", "#fac858", "#ee6666", "#73c0de", "#3ba272", "#fc8452", "#9a60b4", "#ea7ccc"];

  const trendChart = echarts.init(document.getElementById("trendChart"));
  const comboChart = echarts.init(document.getElementById("comboChart"));
  const weeklyMapChart = echarts.init(document.getElementById("weeklyMapChart"));
  const qtyPhaseChart = echarts.init(document.getElementById("qtyPhaseChart"));
  const phaseChart = echarts.init(document.getElementById("phaseChart"));
  const supplyChart = echarts.init(supplyChartEl);
  const VISITOR_ID_KEY = "agri_dashboard_visitor_id";
  const SELECTOR_PREFS_KEY = "agri_dashboard_selector_prefs_v1";

  function setStatus(message) {
    statusEl.textContent = message;
  }

  function clearChildren(el) {
    while (el.firstChild) {
      el.removeChild(el.firstChild);
    }
  }

  function appendOption(selectEl, value, label) {
    const option = document.createElement("option");
    option.value = value;
    option.textContent = label;
    selectEl.appendChild(option);
  }

  function parseLocalYmd(value) {
    if (typeof value !== "string" || !/^\d{4}-\d{2}-\d{2}$/.test(value)) {
      return null;
    }
    const d = new Date(`${value}T00:00:00`);
    if (Number.isNaN(d.getTime())) {
      return null;
    }
    d.setHours(0, 0, 0, 0);
    return d;
  }

  function filterRecentUpdates(items, maxDays) {
    if (!Array.isArray(items) || !Number.isFinite(maxDays) || maxDays < 0) {
      return [];
    }
    const today = new Date();
    today.setHours(0, 0, 0, 0);
    const msPerDay = 24 * 60 * 60 * 1000;
    return items.filter((item) => {
      if (!item || typeof item !== "object") {
        return false;
      }
      const posted = parseLocalYmd(item.posted_at);
      if (!posted || typeof item.message !== "string" || !item.message.trim()) {
        return false;
      }
      const diffDays = Math.floor((today.getTime() - posted.getTime()) / msPerDay);
      return diffDays >= 0 && diffDays <= maxDays;
    });
  }

  async function loadUpdatesFromJson() {
    try {
      const response = await fetch(UPDATES_JSON_PATH, { cache: "no-store" });
      if (!response.ok) {
        return [];
      }
      const data = await response.json();
      return Array.isArray(data) ? data : [];
    } catch (_) {
      return [];
    }
  }

  async function renderRecentUpdates() {
    if (!recentUpdatesSectionEl || !recentUpdatesListEl) {
      return;
    }
    const loaded = await loadUpdatesFromJson();
    const recentUpdates = filterRecentUpdates(loaded, 7);
    if (!recentUpdates.length) {
      clearChildren(recentUpdatesListEl);
      recentUpdatesSectionEl.hidden = true;
      return;
    }
    clearChildren(recentUpdatesListEl);
    recentUpdates.forEach((item) => {
      const li = document.createElement("li");
      li.textContent = item.message;
      recentUpdatesListEl.appendChild(li);
    });
    recentUpdatesSectionEl.hidden = false;
  }

  function setupMcpConnectorCopy() {
    const urlEl = document.getElementById("mcpConnectorUrl");
    const btn = document.getElementById("mcpConnectorCopy");
    if (!urlEl || !btn) {
      return;
    }
    if (!navigator.clipboard) {
      btn.hidden = true;
      return;
    }
    const label = btn.textContent;
    btn.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(urlEl.textContent.trim());
        btn.textContent = "コピーしました";
      } catch (_) {
        btn.textContent = "コピーできませんでした";
      }
      setTimeout(() => {
        btn.textContent = label;
      }, 2000);
    });
  }

  function appendTableCell(rowEl, text, className, title) {
    const td = document.createElement("td");
    td.textContent = text;
    if (className) {
      td.className = className;
    }
    if (title) {
      td.title = title;
    }
    rowEl.appendChild(td);
  }

  function renderEmptyTableRow(targetEl, colspan, message) {
    clearChildren(targetEl);
    const tr = document.createElement("tr");
    const td = document.createElement("td");
    td.colSpan = colspan;
    td.textContent = message;
    tr.appendChild(td);
    targetEl.appendChild(tr);
  }

  function asNumber(value) {
    const n = Number(value);
    return Number.isFinite(n) ? n : null;
  }

  function formatYmd(value) {
    const d = parseISODate(value);
    return d.toLocaleDateString("ja-JP", { month: "2-digit", day: "2-digit" });
  }

  function fmtPrice(value) {
    if (value == null) {
      return "-";
    }
    return `${Math.round(value).toLocaleString("ja-JP")}円`;
  }

  function fmtRate(rate) {
    const sign = rate > 0 ? "+" : "";
    return `${sign}${rate.toFixed(1)}%`;
  }

  function fmtCorr(value) {
    if (!Number.isFinite(value)) {
      return "-";
    }
    return value.toFixed(3);
  }

  function createVisitorId() {
    if (window.crypto && typeof window.crypto.randomUUID === "function") {
      return window.crypto.randomUUID();
    }
    return `v_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 10)}`;
  }

  function getVisitorId() {
    try {
      const current = localStorage.getItem(VISITOR_ID_KEY);
      if (current && current.length >= 8 && current.length <= 64) {
        return current;
      }
      const next = createVisitorId();
      localStorage.setItem(VISITOR_ID_KEY, next);
      return next;
    } catch (_) {
      return createVisitorId();
    }
  }

  function sanitizeMessage(message) {
    if (!message) {
      return "";
    }
    return String(message).replace(/\s+/g, " ").slice(0, 200);
  }

  function loadSelectorPrefs() {
    try {
      const raw = localStorage.getItem(SELECTOR_PREFS_KEY);
      if (!raw) {
        return;
      }
      const parsed = JSON.parse(raw);
      if (!parsed || typeof parsed !== "object") {
        return;
      }
      if (Array.isArray(parsed.trendItems)) {
        state.trendItems = parsed.trendItems.filter((v) => typeof v === "string");
      }
      if (typeof parsed.focusItem === "string") {
        state.focusItem = parsed.focusItem;
      }
      if (typeof parsed.corrFocusItem === "string") {
        state.corrFocusItem = parsed.corrFocusItem;
      }
      if (typeof parsed.supplyAll === "boolean") {
        state.supplyAll = parsed.supplyAll;
      }
      if (parsed.phaseScale === "ratio" || parsed.phaseScale === "z") {
        state.phaseScale = parsed.phaseScale;
      }
      // 期間ボタンにある値（0 = 全期間）のときだけ復元する
      if (periodButtons.some((b) => parsePeriodDays(b.dataset.days) === parsed.periodDays)) {
        state.periodDays = parsed.periodDays;
      }
    } catch (_) {
      // No-op: local preference loading should not block UI rendering.
    }
  }

  function saveSelectorPrefs() {
    try {
      localStorage.setItem(
        SELECTOR_PREFS_KEY,
        JSON.stringify({
          trendItems: state.trendItems,
          focusItem: state.focusItem,
          corrFocusItem: state.corrFocusItem,
          periodDays: state.periodDays,
          phaseScale: state.phaseScale,
          supplyAll: state.supplyAll,
        })
      );
    } catch (_) {
      // No-op: local preference saving should not block UI rendering.
    }
  }

  async function logUsageEvent(client, payload) {
    if (!client) {
      return;
    }
    try {
      await client.from("usage_events").insert(payload);
    } catch (_) {
      // No-op: logging failure should not block UI rendering.
    }
  }

  function setupErrorLogging(client) {
    window.addEventListener("error", (event) => {
      void logUsageEvent(client, {
        visitor_id: getVisitorId(),
        event_type: "error",
        page_path: window.location.pathname || "/",
        error_code: "window_error",
        message_summary: sanitizeMessage(event.message),
        metadata: {
          filename: event.filename || "",
          line: event.lineno || null,
          col: event.colno || null,
        },
      });
    });

    window.addEventListener("unhandledrejection", (event) => {
      const reason = event.reason && event.reason.message ? event.reason.message : String(event.reason || "");
      void logUsageEvent(client, {
        visitor_id: getVisitorId(),
        event_type: "error",
        page_path: window.location.pathname || "/",
        error_code: "unhandled_rejection",
        message_summary: sanitizeMessage(reason),
        metadata: {},
      });
    });
  }

  function scoreBand(score) {
    if (score <= -0.8) {
      return { band: 1, label: "-1.00~-0.80" };
    }
    if (score <= -0.6) {
      return { band: 2, label: "-0.80~-0.60" };
    }
    if (score <= -0.4) {
      return { band: 3, label: "-0.60~-0.40" };
    }
    if (score <= -0.2) {
      return { band: 4, label: "-0.40~-0.20" };
    }
    if (score <= 0.19) {
      return { band: 5, label: "-0.19~0.19" };
    }
    if (score <= 0.4) {
      return { band: 6, label: "0.20~0.40" };
    }
    if (score <= 0.6) {
      return { band: 7, label: "0.40~0.60" };
    }
    if (score <= 0.8) {
      return { band: 8, label: "0.60~0.80" };
    }
    return { band: 9, label: "0.80~1.00" };
  }

  function getLatestDate(rows) {
    return rows.length ? rows[rows.length - 1].sale_date : null;
  }

  function parsePeriodDays(value) {
    if (value === "all") {
      return 0;
    }
    const days = Number(value);
    return Number.isFinite(days) && days > 0 ? days : null;
  }

  function periodLabel(periodDays) {
    return periodDays > 0 ? `直近 ${periodDays} 日` : "全期間";
  }

  function filterRowsByPeriod(rows, periodDays) {
    if (!rows.length) {
      return [];
    }
    if (!(periodDays > 0)) {
      return rows;
    }
    const latest = parseISODate(getLatestDate(rows));
    const cutoff = new Date(latest);
    cutoff.setUTCDate(cutoff.getUTCDate() - Math.max(0, periodDays - 1));
    return rows.filter((row) => parseISODate(row.sale_date) >= cutoff);
  }

  // 取り込みの最初の取引日。全期間と古い行の件数の見積もりに使う（これより前の行があっても、続きのページで取れる）
  const DATA_START_DATE = "2026-04-03";
  // 暦日1日あたりの行数の見積もり。休市日を含めた実績は約62行で、見積もりが足りないと往復が1回増えるので多めにとる
  const ROWS_PER_CALENDAR_DAY = 70;

  function estimateRows(fromYmd, toYmd) {
    const days = (parseISODate(toYmd) - parseISODate(fromYmd)) / 86400000 + 1;
    return Math.max(0, days) * ROWS_PER_CALENDAR_DAY;
  }

  // Supabase は1回に最大1000行しか返さない。件数を先に問い合わせると往復が1回増えるので、
  // 見積もった行数ぶんのページを並列に取り、最後のページが埋まっていれば続きのページを取る。
  // 行より先のページは空の配列が返る。
  async function fetchRows(client, applyFilter, estimatedRows) {
    const pageSize = 1000;
    const fetchPage = async (from) => {
      const { data, error } = await applyFilter(
        client.from("market_daily_item_stats").select("sale_date,item_name,quantity,avg_price,high_price,low_price")
      )
        .order("sale_date", { ascending: true })
        .order("item_name", { ascending: true })
        .range(from, from + pageSize - 1);
      if (error) {
        throw error;
      }
      return data || [];
    };

    const pages = [];
    let batchSize = Math.max(1, Math.ceil(estimatedRows / pageSize));
    do {
      const start = pages.length * pageSize;
      const offsets = Array.from({ length: batchSize }, (_, i) => start + i * pageSize);
      pages.push(...(await Promise.all(offsets.map((from) => fetchPage(from)))));
      batchSize = 2;
    } while (pages[pages.length - 1].length === pageSize);

    return pages.flatMap((page) =>
      page.map((r) => ({
        sale_date: r.sale_date,
        item_name: r.item_name,
        quantity: asNumber(r.quantity),
        // avg_price はPDFの「中値」列（販売価格中値）
        avg_price: asNumber(r.avg_price),
        high_price: asNumber(r.high_price),
        low_price: asNumber(r.low_price),
      }))
    );
  }

  // 表示期間の描画に要る、最新日からさかのぼる日数。相平面図は表示期間の7日前から計算し、
  // その移動平均がさらに8日前までを使う。KPI の比較期間と前週比マップ（14日）もこの範囲に収まる。
  function lookbackDays(periodDays) {
    return Math.max(periodDays + 14, Number(config.kpiBaselineDays) || 14);
  }

  function todayJst() {
    return new Intl.DateTimeFormat("sv-SE", { timeZone: "Asia/Tokyo" }).format(new Date());
  }

  function applyRows(rows) {
    rows.sort((a, b) => a.sale_date.localeCompare(b.sale_date));
    state.rows = rows;
    state.seriesByItem = buildSeriesByItem(rows);
  }

  // 直近の期間を先に取って描画し、それより古い行はその後に取得して、届いたら全体を描き直す。
  // 古い行を同時に取ると、直近の行の取得と回線を取り合って最初の描画が遅れる。
  // 全期間を表示するときは、最初から全行を待つ。onFirstRender は最初の描画の後に呼ぶ。
  async function loadRows(client, onFirstRender) {
    const today = todayJst();
    if (!(state.periodDays > 0)) {
      applyRows(await fetchRows(client, (q) => q, estimateRows(DATA_START_DATE, today)));
      return;
    }
    const lookback = lookbackDays(state.periodDays);
    // 最新日は前日や休市前の日になるため、7日の余裕をみて今日からさかのぼる
    const cutoff = shiftYmd(today, -(lookback + 7));
    const recent = await fetchRows(client, (q) => q.gte("sale_date", cutoff), estimateRows(cutoff, today));
    const fetchOlder = () =>
      fetchRows(client, (q) => q.lt("sale_date", cutoff), estimateRows(DATA_START_DATE, shiftYmd(cutoff, -1)));

    // 取り込みが止まって最新日が古いと、直近の行だけでは表示期間を満たさないので、先に描かない
    if (!(recent.length && shiftYmd(getLatestDate(recent), -lookback) >= cutoff)) {
      applyRows((await fetchOlder()).concat(recent));
      return;
    }
    applyRows(recent);
    state.loadingOlder = true;
    renderAll();
    onFirstRender();
    try {
      applyRows((await fetchOlder()).concat(recent));
    } finally {
      state.loadingOlder = false;
    }
  }

  function getItemCandidates(rows) {
    const latestDate = getLatestDate(rows);
    const latestRows = rows.filter((r) => r.sale_date === latestDate);
    latestRows.sort((a, b) => (b.quantity || 0) - (a.quantity || 0));
    return latestRows.map((r) => r.item_name);
  }

  // 品目の読み（itemReading）は analytics.js。読みの分からない漢字を含む品目は候補リストの末尾に並ぶので、
  // 見つけたら analytics.js の KANJI_READINGS に追記する。
  const KANJI_PATTERN = /[\u3400-\u9fff]/;
  const OTHER_PREFIX = "その他";
  const jaCollator = new Intl.Collator("ja");

  // あいうえお順。「その他◯◯」は通常品目の後ろにまとめ、「その他」を除いた読みで並べる。
  // 読みの分からない漢字を含む品目は各グループの末尾。
  function sortItemsByReading(items) {
    return items
      .map((name) => {
        const isOther = name.startsWith(OTHER_PREFIX);
        const reading = itemReading(isOther ? name.slice(OTHER_PREFIX.length) : name);
        return { name, reading, isOther, unknown: KANJI_PATTERN.test(reading) };
      })
      .sort(
        (a, b) =>
          a.isOther - b.isOther ||
          a.unknown - b.unknown ||
          jaCollator.compare(a.reading, b.reading) ||
          jaCollator.compare(a.name, b.name)
      )
      .map((x) => x.name);
  }

  function trendColor(index) {
    return TREND_COLORS[index % TREND_COLORS.length];
  }

  function renderTrendChips() {
    clearChildren(trendChipsEl);
    const removable = state.trendItems.length > 1;
    state.trendItems.forEach((item, idx) => {
      const li = document.createElement("li");
      li.className = "chip";
      li.style.setProperty("--chip-color", trendColor(idx));

      const dot = document.createElement("span");
      dot.className = "chip-dot";
      dot.setAttribute("aria-hidden", "true");
      li.appendChild(dot);

      const label = document.createElement("span");
      label.className = "chip-label";
      label.textContent = item;
      li.appendChild(label);

      if (removable) {
        const btn = document.createElement("button");
        btn.type = "button";
        btn.className = "chip-remove";
        btn.dataset.item = item;
        btn.setAttribute("aria-label", `${item}を外す`);
        btn.textContent = "×";
        li.appendChild(btn);
      }
      trendChipsEl.appendChild(li);
    });
  }

  function syncTrendOptions() {
    const lastOne = state.trendItems.length <= 1;
    Array.from(trendOptionsEl.querySelectorAll("input[type=checkbox]")).forEach((cb) => {
      cb.checked = state.trendItems.includes(cb.value);
      // 最低1品目は残す
      cb.disabled = lastOne && cb.checked;
    });
    trendSelCountEl.textContent = `${state.trendItems.length}品目を選択中`;
  }

  function buildTrendOptions(orderedItems) {
    clearChildren(trendOptionsEl);
    orderedItems.forEach((item) => {
      const li = document.createElement("li");
      li.dataset.search = nameKeys(item).join("|");
      const label = document.createElement("label");
      label.className = "item-option";
      const cb = document.createElement("input");
      cb.type = "checkbox";
      cb.value = item;
      label.appendChild(cb);
      const text = document.createElement("span");
      text.textContent = item;
      label.appendChild(text);
      li.appendChild(label);
      trendOptionsEl.appendChild(li);
    });
    syncTrendOptions();
    applyTrendSearch();
  }

  function applyTrendSearch() {
    const query = normalizeName(trendSearchEl.value);
    let visible = 0;
    Array.from(trendOptionsEl.children).forEach((li) => {
      const match = !query || li.dataset.search.includes(query);
      li.hidden = !match;
      if (match) {
        visible += 1;
      }
    });
    trendNoMatchEl.hidden = visible > 0;
  }

  function updateTrendItems(nextItems) {
    if (!nextItems.length) {
      return;
    }
    state.trendItems = nextItems;
    saveSelectorPrefs();
    renderTrendChips();
    syncTrendOptions();
    renderTrendChart(state.periodRows);
    renderWeeklyMap();
    renderPhaseCharts();
  }

  function ensureSelectors(periodRows) {
    const items = Array.from(new Set(periodRows.map((r) => r.item_name)));
    const ranked = getItemCandidates(periodRows).filter((item) => items.includes(item));
    // 初期選択は入荷量の多い順、選択候補の表示はあいうえお順
    const orderedItems = [...ranked, ...items.filter((i) => !ranked.includes(i))];
    const sortedItems = sortItemsByReading(orderedItems);

    clearChildren(focusItemEl);
    clearChildren(corrFocusItemEl);
    sortedItems.forEach((item) => {
      appendOption(focusItemEl, item, item);
      appendOption(corrFocusItemEl, item, item);
    });

    const defaultTrendCount = Math.min(Number(config.trendDefaultItems) || 6, orderedItems.length);
    if (!state.trendItems.length) {
      state.trendItems = orderedItems.slice(0, defaultTrendCount);
    } else {
      state.trendItems = state.trendItems.filter((item) => orderedItems.includes(item));
      if (!state.trendItems.length) {
        state.trendItems = orderedItems.slice(0, defaultTrendCount);
      }
    }
    buildTrendOptions(sortedItems);
    renderTrendChips();

    if (!state.focusItem || !orderedItems.includes(state.focusItem)) {
      state.focusItem = orderedItems[0] || "";
    }
    focusItemEl.value = state.focusItem;

    if (!state.corrFocusItem || !orderedItems.includes(state.corrFocusItem)) {
      state.corrFocusItem = orderedItems[0] || "";
    }
    corrFocusItemEl.value = state.corrFocusItem;
    saveSelectorPrefs();
  }

  // 本日の販売価格中値を、同じ品目の過去N日（本日を含まない）の中値の中央値と比べる。
  // 表示期間の切り替えとは連動せず、常に全データの最新日を基準にする。
  function renderKpiCards() {
    const latestDate = getLatestDate(state.rows);
    if (!latestDate) {
      clearChildren(kpiCardsEl);
      kpiDateLabelEl.textContent = "";
      return;
    }

    const baseDays = Number(config.kpiBaselineDays) || 14;
    const minBaseDays = Number(config.kpiMinBaselineDays) || 7;
    document.getElementById("kpiBaseDays").textContent = String(baseDays);
    const { baseStart, baseEnd, items: deviations } = computeDeviations(state.seriesByItem, latestDate, {
      baseDays,
      minBaseDays,
    });

    const high = deviations
      .filter((d) => d.deviationPct > 0)
      .sort((a, b) => b.deviationPct - a.deviationPct)
      .slice(0, 3);
    const low = deviations
      .filter((d) => d.deviationPct < 0)
      .sort((a, b) => a.deviationPct - b.deviationPct)
      .slice(0, 3);

    clearChildren(kpiCardsEl);
    const appendCard = (d, index, type) => {
      const article = document.createElement("article");
      article.className = `kpi-card ${type}`;

      const rank = document.createElement("div");
      rank.className = "kpi-rank";
      rank.textContent = `${type === "up" ? "割高" : "割安"} ${index + 1}`;
      article.appendChild(rank);

      const item = document.createElement("div");
      item.className = "kpi-item";
      item.textContent = d.item;
      article.appendChild(item);

      const rate = document.createElement("div");
      rate.className = `kpi-rate ${type}`;
      rate.textContent = fmtRate(d.deviationPct);
      article.appendChild(rate);

      [
        ["kpi-sub", `本日 ${fmtPrice(d.price)}`],
        ["kpi-sub", `${baseDays}日中央値 ${fmtPrice(d.baseline)}`],
        ["kpi-sub kpi-sub-minor", `前日比 ${d.dayChangePct == null ? "-" : fmtRate(d.dayChangePct)}`],
      ].forEach(([className, text]) => {
        const sub = document.createElement("div");
        sub.className = className;
        sub.textContent = text;
        article.appendChild(sub);
      });

      kpiCardsEl.appendChild(article);
    };

    high.forEach((d, i) => appendCard(d, i, "up"));
    low.forEach((d, i) => appendCard(d, i, "down"));
    if (!high.length && !low.length) {
      const p = document.createElement("p");
      p.className = "muted";
      p.textContent = "比較できる品目がありません。";
      kpiCardsEl.appendChild(p);
    }
    kpiDateLabelEl.textContent = `基準日: ${latestDate} | 比較期間: ${formatYmd(baseStart)}〜${formatYmd(baseEnd)}（取引${minBaseDays}日以上の品目）`;
  }

  function renderTrendChart(periodRows) {
    const dates = Array.from(new Set(periodRows.map((r) => r.sale_date))).sort();
    const itemSet = new Set(state.trendItems);
    const valueMap = new Map();
    periodRows.forEach((r) => {
      if (!itemSet.has(r.item_name)) {
        return;
      }
      valueMap.set(`${r.item_name}__${r.sale_date}`, r.avg_price);
    });

    const series = state.trendItems.map((item) => ({
      name: item,
      type: "line",
      smooth: true,
      showSymbol: false,
      data: dates.map((d) => valueMap.get(`${item}__${d}`) ?? null),
    }));

    trendChart.setOption(
      {
        animationDuration: 400,
        tooltip: { ...TOOLTIP_BASE, trigger: "axis" },
        legend: { top: 0, type: "scroll" },
        // 軸ラベルの桁数に合わせて余白を自動調整する
        grid: { left: 8, right: 22, top: 36, bottom: 8, containLabel: true },
        xAxis: { type: "category", data: dates.map(formatYmd), axisLabel: { color: "#4f6164" } },
        yAxis: {
          type: "value",
          axisLabel: { color: "#4f6164", formatter: "{value}円" },
          splitLine: { lineStyle: { color: "#e6eded" } },
        },
        color: TREND_COLORS,
        series,
      },
      true
    );
  }

  // 保存する画像の右下にだけ入れる出典（ブラウザ上のグラフには出さない）
  const COMBO_IMAGE_CREDIT = "データ：沖縄協同青果 市況　@inoo_farm";
  // 保存する画像の大きさ。ブラウザで見るグラフと同じくらいの大きさ（CSSピクセル）で描き、
  // 文字とグラフの大きさの比をブラウザと同程度にしたうえで、pixelRatio で解像度を上げる
  const COMBO_IMAGE_SIZE = { width: 560, height: 460, pixelRatio: 3 };
  const COMBO_LEGEND = ["入荷量", "販売価格中値"];

  function getComboItemRows(periodRows) {
    const itemRows = periodRows.filter((r) => r.item_name === state.focusItem);
    itemRows.sort((a, b) => a.sale_date.localeCompare(b.sale_date));
    return itemRows;
  }

  function buildComboOption(itemRows, { forImage = false } = {}) {
    const option = {
      animation: !forImage,
      animationDuration: 400,
      tooltip: { ...TOOLTIP_BASE, trigger: "axis" },
      // 画像では凡例をグラフの中の空いた角に縦に並べる（位置は saveComboImage で決める）
      legend: forImage
        ? { orient: "vertical", left: 0, top: 0, itemGap: 6, padding: 6, backgroundColor: "rgba(255, 255, 255, 0.95)", borderRadius: 6, data: COMBO_LEGEND }
        : { top: 0, data: COMBO_LEGEND },
      grid: forImage
        ? { left: 12, right: 12, top: 64, bottom: 28, containLabel: true }
        : { left: 8, right: 8, top: 54, bottom: 8, containLabel: true },
      xAxis: { type: "category", data: itemRows.map((r) => formatYmd(r.sale_date)), axisLabel: { color: "#4f6164" } },
      yAxis: [
        {
          type: "value",
          name: "入荷量",
          axisLabel: { color: "#4f6164", formatter: "{value}kg" },
          splitLine: { lineStyle: { color: "#e6eded" } },
        },
        {
          type: "value",
          name: "価格",
          // ブラウザでは短く「円」、保存する画像では単位をはっきり「円/kg」と書く
          axisLabel: { color: "#4f6164", formatter: forImage ? "{value}円/kg" : "{value}円" },
          // 左軸と目盛りの位置がずれるので、補助線は左軸の分だけにする
          splitLine: { show: false },
        },
      ],
      series: [
        {
          name: "入荷量",
          type: "bar",
          yAxisIndex: 0,
          barMaxWidth: 18,
          itemStyle: { color: "#6fb3b5", borderRadius: [4, 4, 0, 0] },
          data: itemRows.map((r) => r.quantity),
        },
        {
          name: "販売価格中値",
          type: "line",
          yAxisIndex: 1,
          smooth: true,
          symbolSize: 6,
          itemStyle: { color: "#d06f3b" },
          data: itemRows.map((r) => r.avg_price),
        },
      ],
    };
    if (forImage) {
      option.title = {
        text: `${state.focusItem}　入荷量 × 価格（2軸）`,
        left: 10,
        top: 8,
        textStyle: { fontSize: 15, fontWeight: 600, color: "#13262a" },
      };
      option.graphic = [
        {
          type: "text",
          right: 10,
          bottom: 6,
          style: { text: COMBO_IMAGE_CREDIT, fill: "#7a8b8d", fontSize: 11 },
        },
      ];
    }
    return option;
  }

  function renderComboChart(periodRows) {
    comboChart.setOption(buildComboOption(getComboItemRows(periodRows)), true);
  }

  // 縦並びの凡例の大きさ（目安）。記号 25px + 間 5px + 文字、上下左右の余白 6px
  function comboLegendSize() {
    const ctx = document.createElement("canvas").getContext("2d");
    ctx.font = "12px sans-serif";
    const textWidth = Math.max(...COMBO_LEGEND.map((t) => ctx.measureText(t).width));
    return { width: 25 + 5 + textWidth + 12, height: COMBO_LEGEND.length * 14 + (COMBO_LEGEND.length - 1) * 6 + 12 };
  }

  // 凡例はグラフの中の4つの角のどれかに縦に並べて置く。
  // 線と、棒の上端（値の読み取りに要る部分）にかからない角を選ぶ。棒の下の方は情報がないので重なってもよい。
  // どの角でもかかってしまうときは、かかりの最も少ない角（同じなら左下）にする
  function placeComboLegend(chart, itemRows) {
    const rect = chart.getModel().getComponent("grid", 0).coordinateSystem.getRect();
    const size = comboLegendSize();
    const inset = 6;
    const barTops = [];
    const linePts = [];
    itemRows.forEach((r, i) => {
      if (r.quantity != null) {
        const [x, y] = chart.convertToPixel({ seriesIndex: 0 }, [i, r.quantity]);
        barTops.push({ x0: x - 9, x1: x + 9, y });
      }
      if (r.avg_price != null) {
        linePts.push(chart.convertToPixel({ seriesIndex: 1 }, [i, r.avg_price]));
      }
    });
    // 線は点の間を細かく区切り、その点が凡例の枠に入るかで見る（なめらかな曲線のふくらみ分、枠を広げて判定する）
    const samples = [];
    linePts.forEach((p, i) => {
      samples.push(p);
      const q = linePts[i + 1];
      if (q) {
        for (let k = 1; k < 12; k += 1) {
          samples.push([p[0] + ((q[0] - p[0]) * k) / 12, p[1] + ((q[1] - p[1]) * k) / 12]);
        }
      }
    });
    const xl = rect.x + inset;
    const xr = rect.x + rect.width - inset - size.width;
    const yt = rect.y + inset;
    const yb = rect.y + rect.height - inset - size.height;
    // 同じかかり具合なら、この順で選ぶ（左下を優先）
    const corners = [
      { left: xl, top: yb },
      { left: xl, top: yt },
      { left: xr, top: yt },
      { left: xr, top: yb },
    ];
    let best = corners[0];
    let bestScore = Infinity;
    corners.forEach((c) => {
      const pad = 8;
      const box = { x0: c.left - pad, x1: c.left + size.width + pad, y0: c.top - pad, y1: c.top + size.height + pad };
      let score = 0;
      barTops.forEach((b) => {
        const w = Math.min(box.x1, b.x1) - Math.max(box.x0, b.x0);
        // 棒の上端が凡例の枠の高さの範囲にあるときだけ、かかったとみなす
        if (w > 0 && b.y >= box.y0 && b.y <= box.y1) {
          score += w;
        }
      });
      samples.forEach(([x, y]) => {
        if (x >= box.x0 && x <= box.x1 && y >= box.y0 && y <= box.y1) {
          score += 20;
        }
      });
      if (score < bestScore) {
        bestScore = score;
        best = c;
      }
    });
    chart.setOption({ legend: { left: Math.round(best.left), top: Math.round(best.top) } });
  }

  // 画面外に同じグラフを決まった大きさで描き、タイトルと出典を入れたPNGを保存する
  function saveComboImage() {
    const itemRows = getComboItemRows(state.periodRows);
    if (!itemRows.length) {
      return;
    }
    const host = document.createElement("div");
    host.style.cssText = `position: fixed; left: -10000px; top: 0; width: ${COMBO_IMAGE_SIZE.width}px; height: ${COMBO_IMAGE_SIZE.height}px;`;
    document.body.appendChild(host);
    const chart = echarts.init(host, null, { width: COMBO_IMAGE_SIZE.width, height: COMBO_IMAGE_SIZE.height });
    try {
      chart.setOption(buildComboOption(itemRows, { forImage: true }));
      try {
        placeComboLegend(chart, itemRows);
      } catch (err) {
        // 位置を決められないときは、左上の初期位置のまま保存する
        console.warn("凡例の位置を決められませんでした", err);
      }
      const url = chart.getDataURL({ type: "png", pixelRatio: COMBO_IMAGE_SIZE.pixelRatio, backgroundColor: "#ffffff" });
      const compact = (ymd) => ymd.replaceAll("-", "");
      const link = document.createElement("a");
      link.href = url;
      link.download = `${state.focusItem}_${compact(itemRows[0].sale_date)}-${compact(itemRows[itemRows.length - 1].sale_date)}.png`;
      document.body.appendChild(link);
      link.click();
      link.remove();
    } finally {
      chart.dispose();
      host.remove();
    }
  }

  function quantile(values, q) {
    if (!values.length) {
      return 0;
    }
    const sorted = [...values].sort((a, b) => a - b);
    const pos = (sorted.length - 1) * q;
    const base = Math.floor(pos);
    const rest = pos - base;
    const next = sorted[base + 1];
    return next == null ? sorted[base] : sorted[base] + rest * (next - sorted[base]);
  }

  function rankValues(values) {
    const pairs = values.map((v, idx) => ({ v, idx }));
    pairs.sort((a, b) => a.v - b.v);
    const ranks = new Array(values.length).fill(0);
    let i = 0;
    while (i < pairs.length) {
      let j = i + 1;
      while (j < pairs.length && pairs[j].v === pairs[i].v) {
        j += 1;
      }
      const rank = (i + j - 1) / 2 + 1;
      for (let k = i; k < j; k += 1) {
        ranks[pairs[k].idx] = rank;
      }
      i = j;
    }
    return ranks;
  }

  function pearson(x, y) {
    const n = x.length;
    if (n < 2) {
      return NaN;
    }
    const mx = x.reduce((a, b) => a + b, 0) / n;
    const my = y.reduce((a, b) => a + b, 0) / n;
    let num = 0;
    let sx = 0;
    let sy = 0;
    for (let i = 0; i < n; i += 1) {
      const dx = x[i] - mx;
      const dy = y[i] - my;
      num += dx * dy;
      sx += dx * dx;
      sy += dy * dy;
    }
    const den = Math.sqrt(sx * sy);
    return den === 0 ? NaN : num / den;
  }

  function spearman(x, y) {
    return pearson(rankValues(x), rankValues(y));
  }

  function computeCorrelationData(periodRows) {
    const uniqueDates = Array.from(new Set(periodRows.map((r) => r.sale_date)));
    const maxPossibleOverlap = Math.max(2, uniqueDates.length - 1);
    const byItem = buildSeriesByItem(periodRows);
    const rawReturnsByItem = new Map();
    const dayReturns = new Map();

    byItem.forEach((series, item) => {
      const returns = [];
      for (let i = 1; i < series.length; i += 1) {
        const prev = series[i - 1].avg_price;
        const curr = series[i].avg_price;
        if (!(prev > 0) || !(curr > 0)) {
          continue;
        }
        const date = series[i].sale_date;
        const r = Math.log(curr) - Math.log(prev);
        returns.push({ date, value: r });
        if (!dayReturns.has(date)) {
          dayReturns.set(date, []);
        }
        dayReturns.get(date).push(r);
      }
      if (returns.length) {
        rawReturnsByItem.set(item, returns);
      }
    });

    const dayMedian = new Map();
    dayReturns.forEach((vals, date) => {
      dayMedian.set(date, median(vals));
    });

    const standardizedByItem = new Map();
    rawReturnsByItem.forEach((series, item) => {
      const adjusted = series.map((p) => ({ date: p.date, value: p.value - (dayMedian.get(p.date) || 0) }));
      const arr = adjusted.map((p) => p.value);
      if (arr.length < 4) {
        return;
      }
      const q01 = quantile(arr, 0.01);
      const q99 = quantile(arr, 0.99);
      const clipped = adjusted.map((p) => ({
        date: p.date,
        value: Math.max(q01, Math.min(q99, p.value)),
      }));
      const clippedValues = clipped.map((p) => p.value);
      const med = median(clippedValues);
      const mad = median(clippedValues.map((v) => Math.abs(v - med)));
      const scale = mad > 1e-9 ? mad * 1.4826 : (Math.sqrt(clippedValues.reduce((a, v) => a + (v - med) ** 2, 0) / clippedValues.length) || 1);
      const zMap = new Map();
      clipped.forEach((p) => {
        zMap.set(p.date, (p.value - med) / scale);
      });
      standardizedByItem.set(item, zMap);
    });

    const items = Array.from(standardizedByItem.keys()).sort();
    const minOverlap = Math.min(Number(config.corrMinOverlapDays) || 30, maxPossibleOverlap);
    const pairs = [];

    for (let i = 0; i < items.length; i += 1) {
      for (let j = i + 1; j < items.length; j += 1) {
        const a = items[i];
        const b = items[j];
        const mapA = standardizedByItem.get(a);
        const mapB = standardizedByItem.get(b);
        const x = [];
        const y = [];
        mapA.forEach((va, date) => {
          if (mapB.has(date)) {
            x.push(va);
            y.push(mapB.get(date));
          }
        });
        if (x.length < minOverlap) {
          continue;
        }
        const p = pearson(x, y);
        const s = spearman(x, y);
        if (!Number.isFinite(p) || !Number.isFinite(s)) {
          continue;
        }
        pairs.push({
          itemA: a,
          itemB: b,
          pearson: p,
          spearman: s,
          score: 0.6 * s + 0.4 * p,
          overlap: x.length,
        });
      }
    }
    return { items, pairs, minOverlap };
  }

  function renderPairTable(targetEl, rows, emptyText) {
    if (!rows.length) {
      renderEmptyTableRow(targetEl, 4, emptyText);
      return;
    }
    clearChildren(targetEl);
    rows.forEach((row, idx) => {
      const zone = scoreBand(row.score);
      const tr = document.createElement("tr");
      appendTableCell(tr, String(idx + 1), "rank");
      appendTableCell(tr, `${row.itemA} × ${row.itemB}`);
      appendTableCell(tr, fmtCorr(row.score), `corr score-band-${zone.band}`, zone.label);
      appendTableCell(tr, String(row.overlap));
      targetEl.appendChild(tr);
    });
  }

  // 出回りカレンダー（品目 × 週の入荷量）。表示期間によらず、読み込んだ全期間で描く（季節を見る図のため）。
  // 色は、その品目の取引のある週の中央値と比べた、1取引日あたりの入荷量の、前後の週との平均。計算は analytics.js の supplyCalendar
  // オレンジ 1 色の濃淡。多いほど濃く、ふだんより少ない週（0.8倍未満）と取引のない週は白。
  // ふだん並み（0.8〜1.25倍）を 1 段にまとめ、1 倍の前後を行き来する品目がまだらにならないようにした。
  // 2 色（茶と青緑）は、まだらでごちゃついた。青系は、濃いと悪い意味に読まれるおそれがある。
  // 凡例は index.html、色は styles.css の .supply-* にもある
  const SUPPLY_LEVELS = [
    { min: 2, color: "#94461a" },
    { min: 1.25, color: "#d4742c" },
    { min: 0.8, color: "#eda766" },
    { min: 0, color: "#ffffff" },
  ];
  const SUPPLY_NONE_COLOR = "#ffffff";
  const SUPPLY_ROW_HEIGHT = 15;

  function supplyLevel(ratio) {
    return SUPPLY_LEVELS.findIndex((l) => ratio >= l.min);
  }

  function fmtMonthDay(ymd) {
    const d = parseISODate(ymd);
    return `${d.getUTCMonth() + 1}/${d.getUTCDate()}`;
  }

  function renderSupplyCalendar() {
    const topItems = Number(config.supplyCalendarTopItems) || 50;
    const { weeks, items, itemCount } = supplyCalendar(state.seriesByItem || new Map(), {
      limit: state.supplyAll ? Infinity : topItems,
      minSeasonWeeks: Number(config.supplyCalendarMinSeasonWeeks) || 1,
    });
    if (!items.length) {
      supplyMetaLabelEl.textContent = "表示データがありません。";
      supplyChartEl.style.height = "";
      supplyChart.resize();
      renderEmptyChart(supplyChart, "表示できるデータがありません。");
      return;
    }
    supplyMetaLabelEl.textContent = `${fmtMonthDay(weeks[0])}の週〜${fmtMonthDay(weeks[weeks.length - 1])}の週（${weeks.length}週）| ${items.length < itemCount ? `入荷量の多い${items.length}品目（全${itemCount}品目）` : `${itemCount}品目`} | 表示期間によらず全期間${state.loadingOlder ? "（過去のデータを読み込み中）" : ""}`;

    const grid = { left: 118, right: 12, top: 28, bottom: 12 };
    supplyChartEl.style.height = `${grid.top + grid.bottom + items.length * SUPPLY_ROW_HEIGHT}px`;
    supplyChart.resize();

    const data = [];
    items.forEach((it, y) => {
      it.cells.forEach((c, x) => {
        // 色は前後の週との平均（週ごとの揺れでまだらにならないように）。取引のない週は塗らない
        data.push({ value: [x, y, c ? supplyLevel(c.smoothRatio) : -1], item: it.item, week: weeks[x], cell: c });
      });
    });
    const focus = state.focusItem;

    supplyChart.setOption(
      {
        animation: false,
        tooltip: {
          ...TOOLTIP_BASE,
          trigger: "item",
          formatter: (p) => {
            const d = p.data;
            const head = `${d.item}<br/>${fmtMonthDay(d.week)}〜${fmtMonthDay(shiftYmd(d.week, 6))}`;
            if (!d.cell) {
              return `${head}<br/>取引なし`;
            }
            const c = d.cell;
            return `${head}<br/>入荷量: ${Math.round(c.quantityPerDay).toLocaleString("ja-JP")}kg/取引日（ふだんの${c.ratio.toFixed(1)}倍、前後の週との平均${c.smoothRatio.toFixed(1)}倍）<br/>販売価格中値: ${fmtPrice(c.price)}<br/>取引日: ${c.days}日`;
          },
        },
        grid,
        xAxis: {
          type: "category",
          position: "top",
          data: weeks,
          axisTick: { show: false },
          axisLine: { show: false },
          axisLabel: {
            color: "#4f6164",
            fontSize: 11,
            // 月の最初の週にだけ月を出す
            interval: 0,
            formatter: (w) => (parseISODate(w).getUTCDate() <= 7 ? `${parseISODate(w).getUTCMonth() + 1}月` : ""),
          },
        },
        yAxis: {
          type: "category",
          inverse: true,
          data: items.map((it) => it.item),
          axisTick: { show: false },
          axisLine: { show: false },
          axisLabel: {
            fontSize: 11,
            color: "#2c3e41",
            width: 108,
            overflow: "truncate",
            formatter: (name) => (name === focus ? `{focus|${name}}` : name),
            rich: { focus: { color: "#0b6b72", fontWeight: 700, fontSize: 11 } },
          },
        },
        visualMap: {
          show: false,
          type: "piecewise",
          dimension: 2,
          pieces: [
            { value: -1, color: SUPPLY_NONE_COLOR },
            ...SUPPLY_LEVELS.map((l, i) => ({ value: i, color: l.color })),
          ],
        },
        series: [
          {
            type: "heatmap",
            data,
            // 既定ではマスが多いと数回に分けて描き、途中で止まって見えることがある
            progressive: 0,
            itemStyle: { borderColor: "#fff", borderWidth: 1 },
            emphasis: { itemStyle: { borderColor: "#13262a", borderWidth: 1.5 } },
          },
        ],
      },
      true
    );
  }

  function renderFocusRanking(corrData) {
    const focus = state.corrFocusItem;
    if (!focus) {
      renderEmptyTableRow(corrFocusRankingBodyEl, 4, "品目を選択してください。");
      return;
    }
    const related = corrData.pairs
      .filter((p) => p.itemA === focus || p.itemB === focus)
      .map((p) => ({
        other: p.itemA === focus ? p.itemB : p.itemA,
        score: p.score,
        overlap: p.overlap,
      }))
      .sort((a, b) => Math.abs(b.score) - Math.abs(a.score))
      .slice(0, 20);

    if (!related.length) {
      renderEmptyTableRow(corrFocusRankingBodyEl, 4, "十分な共通日数のペアがありません。");
      return;
    }
    clearChildren(corrFocusRankingBodyEl);
    related.forEach((r, idx) => {
      const zone = scoreBand(r.score);
      const tr = document.createElement("tr");
      appendTableCell(tr, String(idx + 1), "rank");
      appendTableCell(tr, r.other);
      appendTableCell(tr, fmtCorr(r.score), `corr score-band-${zone.band}`, zone.label);
      appendTableCell(tr, String(r.overlap));
      corrFocusRankingBodyEl.appendChild(tr);
    });
  }

  function renderCorrelationTables(periodRows) {
    const corrData = computeCorrelationData(periodRows);
    const top = [...corrData.pairs].sort((a, b) => b.score - a.score).slice(0, 20);
    const bottom = [...corrData.pairs].sort((a, b) => a.score - b.score).slice(0, 20);

    renderPairTable(corrTopPairsBodyEl, top, "表示可能な相関ペアがありません。");
    renderPairTable(corrBottomPairsBodyEl, bottom, "表示可能な相関ペアがありません。");
    renderFocusRanking(corrData);

    corrMetaLabelEl.textContent = `期間: ${periodLabel(state.periodDays)} | 最低共通日数: ${corrData.minOverlap} 日 | ペア数: ${corrData.pairs.length}`;
  }

  // 直近7日と前の7日を比べた、入荷量の変化率(横軸)と販売価格中値の変化率(縦軸)。
  // 中値は入荷量で加重平均する。表示期間の切り替えとは連動しない。
  function renderWeeklyMap() {
    const latestDate = getLatestDate(state.rows);
    if (!latestDate) {
      weeklyMapMetaLabelEl.textContent = "";
      weeklyMapNoticeEl.hidden = true;
      weeklyMapChart.clear();
      return;
    }
    const { recentStart, priorStart, priorEnd, points } = computeWeekly(state.seriesByItem, latestDate);
    const topN = Number(config.weeklyMapTopItems) || 20;
    // 2軸グラフ・品目別価格推移で選択中の品目は、入荷量の順位に関係なく必ず表示する
    const selectedItems = [...new Set([state.focusItem, ...state.trendItems].filter(Boolean))];
    const selectedSet = new Set(selectedItems);
    const topPoints = points.slice(0, topN);
    const topSet = new Set(topPoints.map((p) => p.item));
    const extraPoints = points.filter((p) => selectedSet.has(p.item) && !topSet.has(p.item));
    const shown = [...topPoints, ...extraPoints];
    const shownSet = new Set(shown.map((p) => p.item));
    const missing = selectedItems.filter((item) => !shownSet.has(item));

    weeklyMapMetaLabelEl.textContent = `直近7日（${formatYmd(recentStart)}〜${formatYmd(latestDate)}） vs 前の7日（${formatYmd(priorStart)}〜${formatYmd(priorEnd)}） | 入荷量上位${topPoints.length}品目${extraPoints.length ? `＋選択中の${extraPoints.length}品目` : ""}`;
    weeklyMapNoticeEl.textContent = missing.length
      ? `選択中の${missing.join("、")}は、どちらかの7日間に入荷がないため表示できません。`
      : "";
    weeklyMapNoticeEl.hidden = !missing.length;

    if (!shown.length) {
      weeklyMapChart.setOption(
        {
          title: {
            text: "比較できる品目がありません。",
            left: "center",
            top: "middle",
            textStyle: { color: "#56696c", fontSize: 14, fontWeight: 500 },
          },
        },
        true
      );
      return;
    }

    const niceMax = (values) => Math.ceil((Math.max(10, ...values.map(Math.abs)) * 1.15) / 20) * 20;
    const xMax = niceMax(shown.map((p) => p.quantityChangePct));
    const yMax = niceMax(shown.map((p) => p.priceChangePct));
    const maxTotal = Math.max(...shown.map((p) => p.total));
    // 変化の大きい品目と、2軸グラフで選択中の品目だけ名前を出す
    const labelCount = Number(config.weeklyMapLabelItems) || 6;
    const labeled = new Set(
      [...shown]
        .sort(
          (a, b) =>
            Math.hypot(b.quantityChangePct / xMax, b.priceChangePct / yMax) - Math.hypot(a.quantityChangePct / xMax, a.priceChangePct / yMax)
        )
        .slice(0, labelCount)
        .map((p) => p.item)
    );
    selectedItems.forEach((item) => labeled.add(item));

    const fmtPct = (v) => `${v > 0 ? "+" : ""}${v.toFixed(1)}%`;
    const toMapPoint = (d) => {
      const isFocus = d.item === state.focusItem;
      const trendIdx = state.trendItems.indexOf(d.item);
      const isSelected = isFocus || trendIdx >= 0;
      return {
        name: d.item,
        value: [d.quantityChangePct, d.priceChangePct],
        point: d,
        symbolSize: 8 + 16 * Math.sqrt(d.total / maxTotal),
        // オレンジ: 2軸グラフの品目 / 線と同じ色: 品目別価格推移の品目 / 灰色: その他
        itemStyle: isFocus
          ? { color: "#d06f3b", borderColor: "#7a3514", borderWidth: 2, opacity: 1 }
          : isSelected
            ? { color: trendColor(trendIdx), borderColor: "#fff", borderWidth: 1.5, opacity: 0.95 }
            : { color: "#a2afb0", opacity: 0.6 },
        label: {
          show: labeled.has(d.item),
          formatter: "{b}",
          position: "top",
          color: isFocus ? "#b0552a" : isSelected ? "#1d2c2f" : "#56696c",
          fontSize: 11,
          fontWeight: isSelected ? 700 : 400,
        },
      };
    };

    weeklyMapChart.setOption(
      {
        animationDuration: 400,
        tooltip: {
          ...TOOLTIP_BASE,
          trigger: "item",
          formatter: (p) => {
            const d = p.data && p.data.point;
            if (!d) {
              return "";
            }
            return [
              `<b>${d.item}</b>`,
              `入荷量: ${fmtPct(d.quantityChangePct)}（${Math.round(d.quantityPrior).toLocaleString("ja-JP")} → ${Math.round(d.quantityRecent).toLocaleString("ja-JP")}）`,
              `販売価格中値: ${fmtPct(d.priceChangePct)}（${fmtPrice(d.pricePrior)} → ${fmtPrice(d.priceRecent)}）`,
            ].join("<br/>");
          },
        },
        grid: { left: 52, right: 20, top: 16, bottom: 52 },
        xAxis: {
          type: "value",
          min: -xMax,
          max: xMax,
          // スマホ幅でラベルが詰まらないよう横軸は目盛りを少なめに
          interval: xMax / 2,
          name: "入荷量 前週比",
          nameLocation: "middle",
          nameGap: 30,
          nameTextStyle: { color: "#4f6164" },
          axisLabel: { color: "#4f6164", formatter: (v) => `${Math.round(v)}%` },
          splitLine: { lineStyle: { color: "#e6eded" } },
        },
        yAxis: {
          type: "value",
          min: -yMax,
          max: yMax,
          interval: yMax / 4,
          name: "中値 前週比",
          nameLocation: "middle",
          nameGap: 40,
          nameTextStyle: { color: "#4f6164" },
          axisLabel: { color: "#4f6164", formatter: (v) => `${Math.round(v)}%` },
          splitLine: { lineStyle: { color: "#e6eded" } },
        },
        series: [
          {
            type: "scatter",
            silent: true,
            symbolSize: 0,
            data: [],
            // 左上（品薄・値上がり）と右下（出回り増・値下がり）を薄く色付け
            markArea: {
              silent: true,
              data: [
                [{ coord: [-xMax, 0], itemStyle: { color: "rgba(206, 77, 65, 0.07)" } }, { coord: [0, yMax] }],
                [{ coord: [0, -yMax], itemStyle: { color: "rgba(42, 86, 168, 0.07)" } }, { coord: [xMax, 0] }],
              ],
            },
            markLine: {
              silent: true,
              symbol: "none",
              label: { show: false },
              lineStyle: { color: "#93a4a5", type: "solid", width: 1 },
              data: [{ xAxis: 0 }, { yAxis: 0 }],
            },
            z: 1,
          },
          // 選択外の品目（重なったラベルは隠す）
          {
            type: "scatter",
            cursor: "pointer",
            labelLayout: { hideOverlap: true },
            data: shown.filter((d) => !selectedSet.has(d.item)).map(toMapPoint),
            z: 2,
          },
          // 選択中の品目（ラベルは常に表示）
          {
            type: "scatter",
            cursor: "pointer",
            labelLayout: { moveOverlap: "shiftY" },
            data: shown.filter((d) => selectedSet.has(d.item)).map(toMapPoint),
            z: 3,
          },
        ],
      },
      true
    );
  }

  // ---- 相平面図（7日 → 3日の二段の移動平均） ----

  function getPeriodRange() {
    const latest = getLatestDate(state.rows);
    if (!latest) {
      return null;
    }
    return periodRange(latest, state.rows[0].sale_date, state.periodDays);
  }

  function getSelectedItems() {
    return [...new Set([state.focusItem, ...state.trendItems].filter(Boolean))];
  }

  // オレンジ: 2軸グラフの品目 / 線と同じ色: 品目別価格推移の品目
  function selectionColor(item) {
    if (item === state.focusItem) {
      return "#d06f3b";
    }
    return trendColor(Math.max(0, state.trendItems.indexOf(item)));
  }

  function fmtRatio(v) {
    if (!Number.isFinite(v)) {
      return "-";
    }
    return `×${v >= 10 ? v.toFixed(0) : v >= 1 ? v.toFixed(2).replace(/0$/, "") : v.toFixed(2)}`;
  }

  function fmtScaled(v, mode) {
    return mode === "ratio" ? fmtRatio(v) : `${v > 0 ? "+" : ""}${v.toFixed(2)}σ`;
  }

  // 片側4目盛り以内になる、切りのよい目盛り間隔（1, 2, 5 × 10^n など）
  function niceStep(maxAbs, factors) {
    const raw = maxAbs / 4;
    const base = 10 ** Math.floor(Math.log10(raw));
    const f = factors.find((x) => x * base >= raw) || 10;
    return f * base;
  }

  // 正規化後の値の範囲から、原点を中心にした対称な軸を作る
  function symmetricAxis(values, mode, name, extra) {
    if (mode === "ratio") {
      const maxLog = Math.max(...values.map((v) => Math.abs(Math.log2(v))), 0);
      const k = Math.max(1, Math.ceil(maxLog * 1.05));
      return {
        type: "log",
        logBase: 2,
        min: 2 ** -k,
        max: 2 ** k,
        name,
        axisLabel: { color: "#4f6164", formatter: (v) => fmtRatio(v) },
        k,
        ...extra,
      };
    }
    // 目盛り間隔を先に決め、軸の端をその倍数にそろえる（必ず 0 を通る）
    const maxAbs = Math.max(2, Math.max(...values.map(Math.abs), 0) * 1.05);
    const step = Math.max(1, niceStep(maxAbs, [1, 2, 5]));
    const k = Math.ceil(maxAbs / step) * step;
    return {
      type: "value",
      min: -k,
      max: k,
      interval: step,
      name,
      axisLabel: { color: "#4f6164", formatter: (v) => (v === 0 ? "0" : `${v > 0 ? "+" : ""}${v}σ`) },
      k,
      ...extra,
    };
  }

  // 横軸の名前は下中央、縦軸の名前は軸の上端に置く（containLabel は軸名を含めないため）
  function axisStyle(axis, isY) {
    const { k, ...rest } = axis;
    return {
      ...rest,
      nameLocation: isY ? "end" : "middle",
      nameGap: isY ? 10 : 26,
      nameTextStyle: { color: "#4f6164", align: isY ? "left" : "center" },
      splitLine: { lineStyle: { color: "#e6eded" } },
      axisLine: { onZero: false },
    };
  }

  // 1品目の軌跡を、古いほど薄く細い複数の線に分けて描く（時間の向きを濃淡で表す）
  function fadingLineSeries(item, points, color) {
    const chunks = 5;
    const n = points.length;
    const series = [];
    for (let j = 0; j < chunks; j += 1) {
      const from = Math.floor((j * n) / chunks);
      const to = Math.min(n - 1, Math.floor(((j + 1) * n) / chunks));
      if (to <= from) {
        continue;
      }
      const t = (j + 1) / chunks;
      series.push({
        type: "line",
        name: item,
        data: points.slice(from, to + 1),
        showSymbol: true,
        symbol: "circle",
        symbolSize: 7,
        itemStyle: { color, opacity: 0 },
        emphasis: { itemStyle: { opacity: 1 }, lineStyle: { width: 3 } },
        lineStyle: { color, width: 0.8 + 1.8 * t, opacity: 0.12 + 0.88 * t ** 1.4 },
        connectNulls: false,
        z: 2,
      });
    }
    return series;
  }

  function finalPointSeries(points, maxQty) {
    return {
      type: "scatter",
      name: "最新",
      data: points.map((pt) => {
        const isFocus = pt.item === state.focusItem;
        return {
          ...pt,
          symbolSize: 8 + 16 * Math.sqrt((pt.q || 0) / maxQty),
          itemStyle: isFocus
            ? { color: "#d06f3b", borderColor: "#7a3514", borderWidth: 2, opacity: 1 }
            : { color: selectionColor(pt.item), borderColor: "#fff", borderWidth: 1.5, opacity: 0.95 },
          label: {
            show: true,
            formatter: pt.item,
            position: "top",
            color: isFocus ? "#b0552a" : "#1d2c2f",
            fontSize: 11,
            fontWeight: 700,
            // 線の上でも読めるよう白で縁取る
            textBorderColor: "#fff",
            textBorderWidth: 3,
          },
        };
      }),
      labelLayout: { moveOverlap: "shiftY" },
      z: 4,
    };
  }

  function renderEmptyChart(chart, text) {
    chart.setOption(
      {
        title: { text, left: "center", top: "middle", textStyle: { color: "#56696c", fontSize: 14, fontWeight: 500 } },
      },
      true
    );
  }

  function setNotice(el, missing) {
    el.textContent = missing.length
      ? `選択中の${missing.join("、")}は、表示期間に7日間で${Number(config.rollingMinTradingDays) || 3}日以上の取引がないため表示できません。`
      : "";
    el.hidden = !missing.length;
  }

  function scaleLabel(mode) {
    return mode === "ratio" ? "表示期間の中央値との比" : "Zスコア（中央値・MAD基準）";
  }

  // 相平面図（横軸: 水準 / 縦軸: 前週比 = 7日前からの変化）。spec.key が "p" なら販売価格中値、"q" なら入荷量（1取引日平均）
  function renderPhasePortrait(spec) {
    const { chart, metaEl, noticeEl, key } = spec;
    const range = getPeriodRange();
    const mode = state.phaseScale;
    const items = getSelectedItems();
    if (!range || !items.length) {
      metaEl.textContent = "";
      setNotice(noticeEl, []);
      renderEmptyChart(chart, "表示できるデータがありません。");
      return;
    }

    const tracks = [];
    const missing = [];
    const minDays = Number(config.rollingMinTradingDays) || 3;
    items.forEach((item) => {
      const raw = phaseTrack(state.seriesByItem.get(item), range, key, minDays);
      const valid = raw.filter(Boolean);
      if (valid.length < 2) {
        missing.push(item);
        return;
      }
      const sx = makeScaler(valid.map((r) => r.level), mode);
      // 変化の速さは「0 = 横ばい」を原点にする
      const sy = mode === "ratio" ? (v) => v * 100 : makeScaler(valid.map((r) => r.change), "z", 0);
      const points = raw.map((r) =>
        r == null ? "-" : { value: [sx(r.level), sy(r.change)], item, date: r.date, p: r.p, q: r.q, change: r.change }
      );
      tracks.push({ item, points, last: points.filter((pt) => pt !== "-").pop() });
    });

    const latestPoint = actualTime(range.end);
    metaEl.textContent = `${formatYmd(range.start)}〜${formatYmd(range.end)} | 7日→3日の二段移動平均 | 横軸: ${scaleLabel(mode)} | 最新の点: ${formatYmd(latestPoint.asOfFrom)}〜${formatYmd(latestPoint.asOfTo)}頃の状態`;
    setNotice(noticeEl, missing);
    if (!tracks.length) {
      renderEmptyChart(chart, "表示できるデータがありません。");
      return;
    }

    const all = tracks.flatMap((t) => t.points.filter((pt) => pt !== "-"));
    // 軸の名前は前週比マップと同じにする（最新の点では、前週比マップの値とほぼ同じ量になる）
    const changeName = key === "p" ? "中値 前週比" : "入荷量 前週比";
    const xAxis = symmetricAxis(all.map((pt) => pt.value[0]), mode, key === "p" ? "販売価格中値の水準" : "入荷量の水準");
    let yAxis;
    if (mode === "ratio") {
      const maxAbs = Math.max(10, ...all.map((pt) => Math.abs(pt.value[1]))) * 1.1;
      const step = niceStep(maxAbs, [1, 2, 2.5, 5]);
      const yMax = Math.ceil(maxAbs / step) * step;
      yAxis = {
        type: "value",
        min: -yMax,
        max: yMax,
        interval: step,
        name: changeName,
        axisLabel: { color: "#4f6164", formatter: (v) => `${v > 0 ? "+" : ""}${Math.round(v)}%` },
        k: 0,
      };
    } else {
      yAxis = symmetricAxis(all.map((pt) => pt.value[1]), "z", changeName);
    }
    const one = mode === "ratio" ? 1 : 0;
    const maxQty = Math.max(...tracks.map((t) => t.last.q));
    // 象限の背景色は価格への影響の向き（赤: 値上がり方向、青: 値下がり方向）。前週比マップと同じ色を使う。
    // 価格: 左上（安値圏から回復）を赤、右下（高値圏から下落）を青。
    // 入荷量: 右上（多くてさらに増加 = 出回りのピークへ）を青、左下（少なくてさらに減少 = 品薄が深まる）を赤。
    const red = "rgba(206, 77, 65, 0.07)";
    const blue = "rgba(42, 86, 168, 0.07)";
    const none = "rgba(0, 0, 0, 0)";
    const tints =
      key === "p"
        ? { upperRight: none, lowerRight: blue, lowerLeft: none, upperLeft: red }
        : { upperRight: blue, lowerRight: none, lowerLeft: red, upperLeft: none };
    const fmtChange = (pt) =>
      mode === "ratio" ? `${pt.change > 0 ? "+" : ""}${(pt.change * 100).toFixed(1)}%` : `${fmtScaled(pt.value[1], "z")}（${(pt.change * 100).toFixed(1)}%）`;

    // 表示用の「実際の時点」（analytics.js の actualTime）。点は計算上の日付の約7.5日前（d−8〜d−7）の状態を表す
    const levelLine = (pt) => {
      const t = actualTime(pt.date);
      const when = `${formatYmd(t.asOfFrom)}〜${formatYmd(t.asOfTo)}頃`;
      return key === "p"
        ? `販売価格中値（${when}）: ${fmtPrice(pt.p)}（${fmtScaled(pt.value[0], mode)}）`
        : `入荷量・1取引日平均（${when}）: ${Math.round(pt.q).toLocaleString("ja-JP")}（${fmtScaled(pt.value[0], mode)}）`;
    };

    chart.setOption(
      {
        animationDuration: 400,
        tooltip: {
          ...TOOLTIP_BASE,
          trigger: "item",
          formatter: (params) => {
            const pt = params.data;
            if (!pt || !pt.item) {
              return "";
            }
            const t = actualTime(pt.date);
            return [
              `<b>${pt.item}</b>`,
              levelLine(pt),
              `${changeName}（${formatYmd(t.changeFrom)}頃→${formatYmd(t.changeTo)}頃）: ${fmtChange(pt)}`,
            ].join("<br/>");
          },
        },
        grid: { left: 8, right: 16, top: 34, bottom: 36, containLabel: true },
        xAxis: axisStyle(xAxis, false),
        yAxis: axisStyle(yAxis, true),
        series: [
          {
            type: "line",
            silent: true,
            data: [],
            // 象限の背景色（グラフ上部のキャプションと同じ配色）
            markArea: {
              silent: true,
              data: [
                [{ coord: [one, 0], itemStyle: { color: tints.upperRight } }, { coord: [xAxis.max, yAxis.max] }],
                [{ coord: [one, yAxis.min], itemStyle: { color: tints.lowerRight } }, { coord: [xAxis.max, 0] }],
                [{ coord: [xAxis.min, yAxis.min], itemStyle: { color: tints.lowerLeft } }, { coord: [one, 0] }],
                [{ coord: [xAxis.min, 0], itemStyle: { color: tints.upperLeft } }, { coord: [one, yAxis.max] }],
              ],
            },
            markLine: {
              silent: true,
              symbol: "none",
              label: { show: false },
              lineStyle: { color: "#93a4a5", type: "solid", width: 1 },
              data: [{ xAxis: one }, { yAxis: 0 }],
            },
          },
          ...tracks.flatMap((t) => fadingLineSeries(t.item, t.points, selectionColor(t.item))),
          finalPointSeries(tracks.map((t) => t.last), maxQty),
        ],
      },
      true
    );
  }

  function renderPhaseCharts() {
    renderPhasePortrait({ chart: phaseChart, metaEl: phaseMetaLabelEl, noticeEl: phaseNoticeEl, key: "p" });
    renderPhasePortrait({ chart: qtyPhaseChart, metaEl: qtyPhaseMetaLabelEl, noticeEl: qtyPhaseNoticeEl, key: "q" });
  }

  function setFocusItem(item) {
    if (!item || !Array.from(focusItemEl.options).some((opt) => opt.value === item)) {
      return;
    }
    state.focusItem = item;
    focusItemEl.value = item;
    saveSelectorPrefs();
    renderComboChart(state.periodRows);
    renderWeeklyMap();
    renderPhaseCharts();
    renderSupplyCalendar();
  }

  function renderAll() {
    const periodRows = filterRowsByPeriod(state.rows, state.periodDays);
    state.periodRows = periodRows;
    ensureSelectors(periodRows);
    renderKpiCards();
    renderTrendChart(periodRows);
    renderComboChart(periodRows);
    renderWeeklyMap();
    renderPhaseCharts();
    if (!corrSectionEl.hidden) {
      renderCorrelationTables(periodRows);
    }
    renderSupplyCalendar();
    setStatus(
      `表示期間: ${periodLabel(state.periodDays)} | データ件数: ${periodRows.length}${state.loadingOlder ? " | 過去のデータを読み込み中..." : ""}`
    );
  }

  function attachEvents() {
    periodButtons.forEach((b) => {
      b.classList.toggle("is-active", parsePeriodDays(b.dataset.days) === state.periodDays);
    });

    periodButtons.forEach((btn) => {
      btn.addEventListener("click", () => {
        const days = parsePeriodDays(btn.dataset.days);
        if (days == null) {
          return;
        }
        state.periodDays = days;
        periodButtons.forEach((b) => b.classList.toggle("is-active", b === btn));
        saveSelectorPrefs();
        renderAll();
      });
    });

    trendChipsEl.addEventListener("click", (event) => {
      const btn = event.target.closest(".chip-remove");
      if (!btn) {
        return;
      }
      updateTrendItems(state.trendItems.filter((item) => item !== btn.dataset.item));
    });

    trendAddBtn.addEventListener("click", () => {
      trendSearchEl.value = "";
      applyTrendSearch();
      syncTrendOptions();
      trendDialogEl.showModal();
      trendOptionsEl.scrollTop = 0;
    });

    // 背景（ダイアログ外）タップで閉じる
    trendDialogEl.addEventListener("click", (event) => {
      if (event.target === trendDialogEl) {
        trendDialogEl.close();
      }
    });

    trendSearchEl.addEventListener("input", applyTrendSearch);

    trendOptionsEl.addEventListener("change", (event) => {
      const cb = event.target;
      if (!(cb instanceof HTMLInputElement) || cb.type !== "checkbox") {
        return;
      }
      const next = cb.checked
        ? [...state.trendItems.filter((item) => item !== cb.value), cb.value]
        : state.trendItems.filter((item) => item !== cb.value);
      updateTrendItems(next);
    });

    focusItemEl.addEventListener("change", () => {
      setFocusItem(focusItemEl.value);
    });

    weeklyMapChart.on("click", (params) => {
      if (params.data && params.data.point) {
        setFocusItem(params.data.point.item_name);
      }
    });

    supplyChart.on("click", (params) => {
      if (params.data && params.data.item) {
        setFocusItem(params.data.item);
      }
    });

    [phaseChart, qtyPhaseChart].forEach((chart) => {
      chart.on("click", (params) => {
        if (params.data && params.data.item) {
          setFocusItem(params.data.item);
        }
      });
    });

    const syncSupplyButtons = () => {
      supplyButtons.forEach((b) => b.classList.toggle("is-active", (b.dataset.supply === "all") === state.supplyAll));
    };
    syncSupplyButtons();
    supplyButtons.forEach((btn) => {
      btn.addEventListener("click", () => {
        state.supplyAll = btn.dataset.supply === "all";
        syncSupplyButtons();
        saveSelectorPrefs();
        renderSupplyCalendar();
      });
    });

    const syncScaleButtons = () => {
      scaleButtons.forEach((b) => b.classList.toggle("is-active", b.dataset.scale === state.phaseScale));
    };
    syncScaleButtons();
    scaleButtons.forEach((btn) => {
      btn.addEventListener("click", () => {
        state.phaseScale = btn.dataset.scale;
        syncScaleButtons();
        saveSelectorPrefs();
        renderPhaseCharts();
      });
    });

    corrFocusItemEl.addEventListener("change", () => {
      state.corrFocusItem = corrFocusItemEl.value;
      saveSelectorPrefs();
      renderAll();
    });

    document.getElementById("comboSaveBtn").addEventListener("click", saveComboImage);

    window.addEventListener("resize", () => {
      trendChart.resize();
      comboChart.resize();
      weeklyMapChart.resize();
      qtyPhaseChart.resize();
      phaseChart.resize();
      supplyChart.resize();
    });
  }

  async function main() {
    setupMcpConnectorCopy();
    if (!config.supabaseUrl || !config.supabaseAnonKey || config.supabaseUrl.includes("YOUR-PROJECT-REF")) {
      setStatus("config.js の Supabase 設定を入力してください。");
      return;
    }

    // 期間ボタンの初期表示に反映するため、イベント登録より先に復元する
    loadSelectorPrefs();
    attachEvents();
    // アップデート一覧はデータの取得と並行して読む
    void renderRecentUpdates();
    setStatus("Supabaseからデータを取得中...");

    // 閲覧の記録はデータの取得と回線を取り合わないよう、最初の描画の後か、読み込みを終えたときに1回だけ送る
    let pageViewLogged = false;
    const logPageView = () => {
      if (pageViewLogged || !state.analyticsClient) {
        return;
      }
      pageViewLogged = true;
      void logUsageEvent(state.analyticsClient, {
        visitor_id: getVisitorId(),
        event_type: "page_view",
        page_path: window.location.pathname || "/",
        metadata: {
          referrer: document.referrer || "",
        },
      });
    };

    try {
      // 同じドメイン（yonhon.github.io）の field_plan と、Supabase のログイン情報の保存場所（localStorage）が同じになる。
      // そのままだと field_plan のログイン情報を読み、期限切れならトークンの更新を待ってからデータを取る（携帯で約 0.7 秒）うえ、
      // field_plan のログイン情報を書き換える。このページはログインを使わない（anon で読める）ので、ログイン情報を持たない
      const client = window.supabase.createClient(config.supabaseUrl, config.supabaseAnonKey, { auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false } });
      state.analyticsClient = client;
      setupErrorLogging(client);
      await loadRows(client, logPageView);
      if (!state.rows.length) {
        setStatus("表示できるデータがありません。");
        return;
      }
      renderAll();
    } catch (error) {
      if (state.analyticsClient) {
        void logUsageEvent(state.analyticsClient, {
          visitor_id: getVisitorId(),
          event_type: "error",
          page_path: window.location.pathname || "/",
          error_code: "dashboard_load_failed",
          message_summary: sanitizeMessage(error.message || String(error)),
          metadata: {},
        });
      }
      setStatus(`読み込み失敗: ${error.message || String(error)}`);
    } finally {
      logPageView();
    }
  }

  main();
})();
