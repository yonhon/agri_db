// ダッシュボード（dashboard/app.js）と MCP サーバー（supabase/functions/agri-mcp/）が使う計算。
// 計算はここにだけ書く。MCP サーバーへは、テストと配備の前に scripts/sync-mcp-lib.mjs が写す
// （2026-12-03 まで 2 か所に同じ計算を書いていた）。ここで画面や DOM に触れない。
// avg_price は市況PDFの「中値」列（販売価格中値）。

export function parseISODate(value) {
  return new Date(`${value}T00:00:00Z`);
}

export function shiftYmd(ymd, days) {
  const d = parseISODate(ymd);
  d.setUTCDate(d.getUTCDate() + days);
  return d.toISOString().slice(0, 10);
}

export function isPositive(value) {
  return Number.isFinite(value) && value > 0;
}

export function median(values) {
  if (!values.length) {
    return 0;
  }
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 0 ? (sorted[mid - 1] + sorted[mid]) / 2 : sorted[mid];
}

export function weightedPrice(rows) {
  let qty = 0;
  let sum = 0;
  rows.forEach((r) => {
    if (isPositive(r.avg_price) && isPositive(r.quantity)) {
      qty += r.quantity;
      sum += r.avg_price * r.quantity;
    }
  });
  return qty > 0 ? sum / qty : null;
}

export function sumQuantity(rows) {
  return rows.reduce((acc, r) => acc + (isPositive(r.quantity) ? r.quantity : 0), 0);
}

export function buildSeriesByItem(rows) {
  const map = new Map();
  rows.forEach((row) => {
    if (!map.has(row.item_name)) {
      map.set(row.item_name, []);
    }
    map.get(row.item_name).push(row);
  });
  map.forEach((series) => series.sort((a, b) => a.sale_date.localeCompare(b.sale_date)));
  return map;
}

export function latestDate(rows) {
  let latest = null;
  rows.forEach((r) => {
    if (!latest || r.sale_date > latest) {
      latest = r.sale_date;
    }
  });
  return latest;
}

// ---- KPI: 本日の中値を、過去 baseDays 日（本日を含まない）の中値の中央値と比べる ----
export function computeDeviations(seriesByItem, latest, { baseDays = 14, minBaseDays = 7 } = {}) {
  const baseStart = shiftYmd(latest, -baseDays);
  const baseEnd = shiftYmd(latest, -1);
  const out = [];
  seriesByItem.forEach((series, itemName) => {
    const today = series.find((r) => r.sale_date === latest);
    if (!today || !isPositive(today.avg_price) || !isPositive(today.quantity)) {
      return;
    }
    const baseRows = series.filter((r) => r.sale_date >= baseStart && r.sale_date <= baseEnd && isPositive(r.avg_price));
    if (baseRows.length < minBaseDays) {
      return;
    }
    const baseline = median(baseRows.map((r) => r.avg_price));
    const idx = series.indexOf(today);
    const prev = idx > 0 ? series[idx - 1] : null;
    out.push({
      item: itemName,
      price: today.avg_price,
      quantity: today.quantity,
      baseline,
      baselineDays: baseRows.length,
      deviationPct: ((today.avg_price - baseline) / baseline) * 100,
      dayChangePct: prev && isPositive(prev.avg_price) ? ((today.avg_price - prev.avg_price) / prev.avg_price) * 100 : null,
      previousDate: prev ? prev.sale_date : null,
    });
  });
  return { baseStart, baseEnd, items: out };
}

// ---- 前週比: 直近7日と前の7日の入荷量合計・入荷量加重平均の中値 ----
export function computeWeekly(seriesByItem, latest) {
  const recentStart = shiftYmd(latest, -6);
  const priorStart = shiftYmd(latest, -13);
  const priorEnd = shiftYmd(latest, -7);
  const points = [];
  seriesByItem.forEach((series, itemName) => {
    const recent = series.filter((r) => r.sale_date >= recentStart && r.sale_date <= latest);
    const prior = series.filter((r) => r.sale_date >= priorStart && r.sale_date <= priorEnd);
    const qRecent = sumQuantity(recent);
    const qPrior = sumQuantity(prior);
    const pRecent = weightedPrice(recent);
    const pPrior = weightedPrice(prior);
    if (!(qRecent > 0) || !(qPrior > 0) || pRecent == null || pPrior == null) {
      return;
    }
    points.push({
      item: itemName,
      quantityRecent: qRecent,
      quantityPrior: qPrior,
      priceRecent: pRecent,
      pricePrior: pPrior,
      quantityChangePct: ((qRecent - qPrior) / qPrior) * 100,
      priceChangePct: ((pRecent - pPrior) / pPrior) * 100,
      total: qRecent + qPrior,
    });
  });
  points.sort((a, b) => b.total - a.total);
  return { recentStart, recentEnd: latest, priorStart, priorEnd, points };
}

// ---- 相平面図: 「7日 → 3日」の二段の移動平均 ----

// 1段目: 暦の7日間（その日を含む過去7日）の、1取引日あたりの入荷量と、入荷量加重平均の中値。
// 暦の7日間には各曜日が1回ずつ入るので、曜日による偏りが消える。
// 入荷量を合計ではなく取引日数で割るのは、祝日などで7日間の取引日数が変わっても揺れないようにするため。
// 取引日が少ない日は null（線を途切れさせる）。
function rolling7(byDate, d, minDays) {
  const rows = [];
  for (let k = 6; k >= 0; k -= 1) {
    const r = byDate.get(shiftYmd(d, -k));
    if (r && isPositive(r.quantity) && isPositive(r.avg_price)) {
      rows.push(r);
    }
  }
  if (rows.length < minDays) {
    return null;
  }
  const total = sumQuantity(rows);
  return { q: total / rows.length, p: weightedPrice(rows), total };
}

// 2段目: 1段目の値をさらに過去3日間で平均する（重みは9日間で 1・2・3・3・3・3・3・2・1 になる）。
// 突出した入荷の日が窓に出入りするときの跳ねを抑える。中値は7日間の入荷量合計で重み付けする。
export function rollingSeries(series, fromYmd, toYmd, minDays = 3) {
  const byDate = new Map((series || []).map((r) => [r.sale_date, r]));
  const first = new Map();
  for (let d = shiftYmd(fromYmd, -2); d <= toYmd; d = shiftYmd(d, 1)) {
    first.set(d, rolling7(byDate, d, minDays));
  }
  const out = [];
  for (let d = fromYmd; d <= toYmd; d = shiftYmd(d, 1)) {
    const parts = [0, 1, 2].map((k) => first.get(shiftYmd(d, -k)));
    if (parts.some((x) => x == null)) {
      out.push({ date: d, q: null, p: null });
      continue;
    }
    const total = parts.reduce((a, x) => a + x.total, 0);
    out.push({
      date: d,
      q: parts.reduce((a, x) => a + x.q, 0) / 3,
      p: parts.reduce((a, x) => a + x.p * x.total, 0) / total,
    });
  }
  return out;
}

// 正規化。mode が "ratio" なら中央値との比、"z" なら頑健なZスコア（(値 − 中央値) ÷ (1.4826 × MAD)）。
// center を渡すとその値を中心にする。
export function makeScaler(values, mode, center) {
  const med = center == null ? median(values) : center;
  if (mode === "ratio") {
    return (v) => v / med;
  }
  const mad = median(values.map((v) => Math.abs(v - med)));
  // 値がほとんど動かない期間が長いと MAD が 0 に近づき、Zスコアが極端に大きくなるため下限を設ける
  // （水準は中央値の2%、0 を中心にする変化率は1ポイント）
  const floor = center === 0 ? 0.01 : Math.abs(med) * 0.02;
  const scale = Math.max(mad * 1.4826, floor) || 1;
  return (v) => (v - med) / scale;
}

export function makeZScaler(values, center) {
  return makeScaler(values, "z", center);
}

export function periodRange(latest, earliest, periodDays) {
  return { start: periodDays > 0 ? shiftYmd(latest, -(periodDays - 1)) : earliest, end: latest };
}

// 相平面図の軌跡。表示期間の日ごとに 1 つ（計算できない日は null。グラフでは線を途切れさせる）。
// key は "p"（販売価格中値）または "q"（入荷量・1取引日平均）。
// 縦軸の前週比（7日前からの変化）は区間 [t−7, t] の真ん中（t−3.5日）の速さを表すため、
// 横軸の水準も同じ時刻（t−4日と t−3日の平均）にそろえる。
// 最新日の水準を使うと時刻が3.5日ずれ、偶然の揺れで点が斜めに流れる。
export function phaseTrack(series, range, key, minDays = 3) {
  // 7日前との比較のため、表示期間の7日前から計算する
  const rolled = rollingSeries(series, shiftYmd(range.start, -7), range.end, minDays);
  return rolled.slice(7).map((r, i) => {
    const prev = rolled[i];
    const midA = rolled[i + 3];
    const midB = rolled[i + 4];
    if (r[key] == null || prev[key] == null || midA[key] == null || midB[key] == null) {
      return null;
    }
    return {
      date: r.date,
      level: (midA[key] + midB[key]) / 2,
      p: (midA.p + midB.p) / 2,
      q: (midA.q + midB.q) / 2,
      change: r[key] / prev[key] - 1,
    };
  });
}

// 相平面図の点（計算できた日だけ）。2 点に満たなければ null。
export function computePhase(series, range, key, minDays = 3) {
  const valid = phaseTrack(series, range, key, minDays).filter(Boolean);
  if (valid.length < 2) {
    return null;
  }
  const levels = valid.map((r) => r.level);
  const med = median(levels);
  const zLevel = makeZScaler(levels);
  const zChange = makeZScaler(valid.map((r) => r.change), 0);
  const points = valid.map((r) => ({
    ...actualTime(r.date),
    level: r.level,
    levelRatio: r.level / med,
    levelZ: zLevel(r.level),
    changePct: r.change * 100,
    changeZ: zChange(r.change),
  }));
  return { median: med, points };
}

// 二段の移動平均（9日窓）の値は計算上の日付 d より約4日前が中心。水準をさらに3.5日前にそろえるので、
// 点は d の約7.5日前（d−8〜d−7）の状態。変化は約 d−11 から約 d−4 への変化。
export function actualTime(d) {
  return {
    asOfFrom: shiftYmd(d, -8),
    asOfTo: shiftYmd(d, -7),
    changeFrom: shiftYmd(d, -11),
    changeTo: shiftYmd(d, -4),
  };
}

const PRICE_QUADRANTS = {
  upperRight: "高値圏で上昇中",
  lowerRight: "高値圏から下落",
  lowerLeft: "安値圏で下落中",
  upperLeft: "安値圏から回復",
};
const QUANTITY_QUADRANTS = {
  upperRight: "出回りのピークへ",
  lowerRight: "ピークを過ぎた",
  lowerLeft: "品薄が深まる",
  upperLeft: "出回りが回復",
};
// 入荷量の局面が価格に与える圧力（ダッシュボードの背景色と同じ考え方）
const QUANTITY_PRESSURE = {
  upperRight: "値下がり方向（強い）",
  lowerRight: "値下がり方向（弱まりつつある）",
  lowerLeft: "値上がり方向（強い）",
  upperLeft: "値上がり方向（弱まりつつある）",
};

export function quadrantKey(levelRatio, changePct) {
  const right = levelRatio >= 1;
  const up = changePct >= 0;
  return right ? (up ? "upperRight" : "lowerRight") : up ? "upperLeft" : "lowerLeft";
}

export function priceQuadrant(levelRatio, changePct) {
  return PRICE_QUADRANTS[quadrantKey(levelRatio, changePct)];
}

export function quantityQuadrant(levelRatio, changePct) {
  const k = quadrantKey(levelRatio, changePct);
  return { phase: QUANTITY_QUADRANTS[k], pricePressure: QUANTITY_PRESSURE[k] };
}

export function weeklyLabel(quantityChangePct, priceChangePct) {
  const more = quantityChangePct >= 0;
  const up = priceChangePct >= 0;
  if (!more && up) return "品薄・値上がり";
  if (more && up) return "出回り増・値上がり";
  if (!more && !up) return "品薄・値下がり";
  return "出回り増・値下がり";
}

// ---- 出回りカレンダー: 品目 × 週の入荷量 ----
// 週は月曜はじまり。各週の入荷量は 1 取引日あたり（祝日などで取引日数が変わっても揺れない）。
// ratio は、その品目の「取引のある週の中央値」との比。品目ごとの量の違いを消し、季節の形だけを見る。
// smoothRatio は ratio の前後 1 週との平均（両端は 2 週、取引のない週は 0）で、色に使う。
// limit を渡すと、期間の入荷量の合計が多い品目から limit 個に絞る。
// 品目は、直近の旬の山の新しい順（今が旬の品目が上）に並べる。旬は、smoothRatio が peakRatio 以上の週が
// minSeasonWeeks 週以上続く区間（最新の週まで続く区間は短くてもよい）。そのうちいちばん新しい区間の、smoothRatio が
// いちばん高い週を山とする。旬のない品目は、全期間でいちばん高い週。
// 山が 2 つある品目（データが 1 年に満たず、冬春の作物の旬が両端に分かれるなど）は、新しいほうで並ぶ。
// docs/analyses.md の「品目どうしの関係」で、価格より入荷量のほうが季節の形がはっきり分かれた。

// 出回りカレンダーの段階（色と、MCP の言葉）。smoothRatio が min 以上でいちばん上の段階。
// ふだん並み（0.8〜1.25 倍）を 1 段にまとめ、1 倍の前後を行き来する品目がまだらにならないようにした
export const SUPPLY_LEVELS = [
  { min: 0, name: "少ない" },
  { min: 0.8, name: "ふだん並み" },
  { min: 1.25, name: "多め" },
  { min: 2, name: "2倍以上" },
];

export function supplyLevel(ratio) {
  return SUPPLY_LEVELS.findLastIndex((l) => ratio >= l.min);
}

export function weekStart(ymd) {
  const day = parseISODate(ymd).getUTCDay();
  return shiftYmd(ymd, -((day + 6) % 7));
}

// 前後 1 週との平均。期間の両端は 2 週の平均（最新の週を、まだない翌週で薄めない）
function smoothRatios(ratios) {
  return ratios.map((_, i) => {
    const window = ratios.slice(Math.max(0, i - 1), i + 2);
    return window.reduce((a, b) => a + b, 0) / window.length;
  });
}

// from から to まで（to を含む）で、いちばん高い週。同じ高さなら新しい週
function argmaxLatest(values, from, to) {
  let best = from;
  for (let i = from; i <= to; i += 1) {
    if (values[i] >= values[best]) best = i;
  }
  return best;
}

// 新しい区間から順に見て、minSeasonWeeks 週以上続く最初の旬の山。週ごとの揺れで 1〜2 週だけ超えた区間は旬としない。
// ただし最新の週まで続く区間は、短くても旬とする（始まったばかりの旬は、まだ短い）
function latestPeakIndex(smooth, peakRatio, minSeasonWeeks) {
  let end = smooth.length - 1;
  while (end >= 0) {
    if (smooth[end] < peakRatio) {
      end -= 1;
      continue;
    }
    let start = end;
    while (start > 0 && smooth[start - 1] >= peakRatio) start -= 1;
    if (end === smooth.length - 1 || end - start + 1 >= minSeasonWeeks) {
      return argmaxLatest(smooth, start, end);
    }
    end = start - 1;
  }
  return argmaxLatest(smooth, 0, smooth.length - 1);
}

export function supplyCalendar(seriesByItem, { minWeeks = 4, maxWeeks = 53, limit = Infinity, peakRatio = 1.5, minSeasonWeeks = 4 } = {}
) {
  let first = null;
  let last = null;
  seriesByItem.forEach((series) => {
    series.forEach((r) => {
      if (!isPositive(r.quantity)) return;
      if (!first || r.sale_date < first) first = r.sale_date;
      if (!last || r.sale_date > last) last = r.sale_date;
    });
  });
  if (!last) {
    return { weeks: [], items: [] };
  }
  const weeks = [];
  for (let w = weekStart(last); w >= weekStart(first) && weeks.length < maxWeeks; w = shiftYmd(w, -7)) {
    weeks.unshift(w);
  }
  const index = new Map(weeks.map((w, i) => [w, i]));

  const items = [];
  seriesByItem.forEach((series, item) => {
    const byWeek = weeks.map(() => []);
    series.forEach((r) => {
      const i = index.get(weekStart(r.sale_date));
      if (i !== undefined && isPositive(r.quantity)) byWeek[i].push(r);
    });
    const perDay = byWeek.map((rows) => (rows.length ? sumQuantity(rows) / rows.length : null));
    const traded = perDay.filter((v) => v !== null);
    if (traded.length < minWeeks) return;
    const base = median(traded);
    const cells = byWeek.map((rows, i) =>
      rows.length
        ? { quantityPerDay: perDay[i], ratio: perDay[i] / base, price: weightedPrice(rows), days: rows.length }
        : null
    );
    // 取引のない週は 0 として平均する。smoothRatio は色に使う（週ごとの揺れでまだらにならないように）
    const smooth = smoothRatios(cells.map((c) => (c ? c.ratio : 0)));
    cells.forEach((c, i) => {
      if (c) c.smoothRatio = smooth[i];
    });
    const peak = latestPeakIndex(smooth, peakRatio, minSeasonWeeks);
    // inSeason: 最新の週が旬の中（smoothRatio が peakRatio 以上）
    const inSeason = smooth[smooth.length - 1] >= peakRatio;
    items.push({ item, peakWeek: weeks[peak], inSeason, cells, total: sumQuantity(byWeek.flat()) });
  });
  const kept = items.sort((a, b) => b.total - a.total).slice(0, limit);
  // 並べ替えは元の順を保つので、山が同じ週の品目は入荷量の多い順のまま
  kept.sort((a, b) => b.peakWeek.localeCompare(a.peakWeek));
  return { weeks, items: kept, itemCount: items.length };
}

// 品目の並び替え・検索用の読み（漢字表記のみ）。長い語から順に置換するため、
// 「島バナナ」のような複合名は「島」+「バナナ」として読める。
// ここにない漢字を含む品目は候補リストの末尾に並ぶので、見つけたら追記する。
export const KANJI_READINGS = {
  大根: "だいこん", 人参: "にんじん", 白菜: "はくさい", 玉葱: "たまねぎ", 玉: "たま", 葱: "ねぎ",
  胡瓜: "きゅうり", 茄子: "なす", 南瓜: "かぼちゃ", 冬瓜: "とうがん", 牛蒡: "ごぼう", 生姜: "しょうが",
  大蒜: "にんにく", 里芋: "さといも", 田芋: "たいも", 紅芋: "べにいも", 甘藷: "かんしょ",
  馬鈴薯: "ばれいしょ", 薩摩芋: "さつまいも", 山芋: "やまいも", 長芋: "ながいも", 芋: "いも",
  青梗菜: "ちんげんさい", 小松菜: "こまつな", 水菜: "みずな", 春菊: "しゅんぎく", 法蓮草: "ほうれんそう",
  菠薐草: "ほうれんそう", 草: "そう", 分葱: "わけぎ", 韮: "にら", 蓮根: "れんこん", 筍: "たけのこ",
  枝豆: "えだまめ", 豆: "まめ", 隠元: "いんげん", 蕪: "かぶ", 大葉: "おおば", 紫蘇: "しそ",
  三つ葉: "みつば", 芹: "せり", 芥子菜: "からしな", 菜: "な", 長命草: "ちょうめいそう",
  唐辛子: "とうがらし", 落花生: "らっかせい", 西瓜: "すいか", 蜜柑: "みかん", 林檎: "りんご",
  梨: "なし", 苺: "いちご", 桃: "もも", 柿: "かき", 葡萄: "ぶどう", 甘夏: "あまなつ", 檸檬: "れもん",
  新興: "しんこう", 豊水: "ほうすい", 巨峰: "きょほう", 温州: "うんしゅう", 豆苗: "とうみょう",
  山菜: "さんさい", 山東菜: "さんとうさい", 軟皮: "なんぴ", 果実: "かじつ", 柑橘: "かんきつ",
  香辛: "こうしん", 根菜: "こんさい", 土物: "つちもの", 物: "もの", 野菜: "やさい",
  葉茎菜: "ようけいさい", 類: "るい", その他: "そのた",
  島: "しま", 紅: "べに", 赤: "あか", 青: "あお", 白: "しろ", 黄: "き", 黒: "くろ", 紫: "むらさき",
  新: "しん", 小: "こ", 大: "おお", 長: "なが", 丸: "まる", 花: "はな", 実: "み", 葉: "は", 生: "なま",
};
const KANJI_READING_KEYS = Object.keys(KANJI_READINGS).sort((a, b) => b.length - a.length);

export function itemReading(name) {
  let reading = String(name).normalize("NFKC");
  KANJI_READING_KEYS.forEach((kanji) => {
    reading = reading.split(kanji).join(KANJI_READINGS[kanji]);
  });
  return reading;
}

// 品目名の照合用（全角半角・ひらがな／カタカナ・空白の違いを吸収）
export function normalizeName(value) {
  return String(value)
    .normalize("NFKC")
    .toLowerCase()
    .replace(/[ぁ-ゖ]/g, (ch) => String.fromCharCode(ch.charCodeAt(0) + 0x60))
    .replace(/\s+/g, "");
}

// 品目名の照合キー（表記そのものと、漢字を読みに変えたもの）
export function nameKeys(name) {
  return [normalizeName(name), normalizeName(itemReading(name))];
}
