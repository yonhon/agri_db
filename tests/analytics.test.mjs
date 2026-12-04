// ダッシュボードと MCP サーバーが使う計算（dashboard/analytics.js）のテスト。値は手で計算したものと比べる。
// 期間の端（その日を含むか）、件数の下限、0 や欠けた値の扱いを、境目の両側で確かめる。
import assert from "node:assert/strict";
import { test } from "./test-api.mjs";
import {
  actualTime,
  buildSeriesByItem,
  computeDeviations,
  computePhase,
  computeWeekly,
  isPositive,
  KANJI_READINGS,
  itemReading,
  latestDate,
  makeScaler,
  makeZScaler,
  median,
  nameKeys,
  normalizeName,
  parseISODate,
  periodRange,
  phaseTrack,
  priceQuadrant,
  quadrantKey,
  quantityQuadrant,
  rollingSeries,
  shiftYmd,
  sumQuantity,
  SUPPLY_LEVELS,
  supplyCalendar,
  supplyLevel,
  weeklyLabel,
  weekStart,
  weightedPrice,
} from "../dashboard/analytics.js";

const row = (sale_date, quantity, avg_price, item_name = "A") => ({ sale_date, item_name, quantity, avg_price });
const close = (actual, expected, message) => assert.ok(Math.abs(actual - expected) < 1e-9, `${message ?? ""} ${actual} ≠ ${expected}`);

// 2026-05-01 から days 日、毎日の行。値は日の番号 i（0 から）の関数
function daily(days, quantity, price, from = "2026-05-01") {
  return Array.from({ length: days }, (_, i) => row(shiftYmd(from, i), quantity(i), price(i)));
}

test("日付: UTC の 0 時として読み、月と年をまたいでずらす", () => {
  assert.equal(parseISODate("2026-06-15").toISOString(), "2026-06-15T00:00:00.000Z");
  assert.equal(shiftYmd("2026-12-31", 1), "2027-01-01");
  assert.equal(shiftYmd("2026-03-01", -1), "2026-02-28");
  assert.equal(shiftYmd("2026-06-15", 0), "2026-06-15");
  assert.equal(shiftYmd("2026-06-15", -14), "2026-06-01");
});

test("正の数だけを正とする", () => {
  assert.equal(isPositive(1), true);
  assert.equal(isPositive(0.001), true);
  for (const v of [0, -1, NaN, Infinity, "5", null, undefined]) assert.equal(isPositive(v), false, String(v));
});

test("中央値: 空は 0、奇数は真ん中、偶数は真ん中 2 つの平均。元の配列は並べ替えない", () => {
  assert.equal(median([]), 0);
  assert.equal(median([7]), 7);
  const values = [3, 1, 2];
  assert.equal(median(values), 2);
  assert.deepEqual(values, [3, 1, 2]);
  assert.equal(median([4, 1, 3, 2]), 2.5);
  assert.equal(median([10, 2, 1]), 2, "文字列ではなく数として並べる");
});

test("入荷量の合計と、入荷量加重平均の中値は、正の値の行だけを使う", () => {
  const rows = [row("d", 100, 200), row("d", 300, 100), row("d", 0, 999), row("d", 50, 0), row("d", NaN, 10)];
  assert.equal(weightedPrice(rows), 125);
  assert.equal(sumQuantity(rows), 450, "中値が 0 の行の入荷量は合計に入る");
  assert.equal(sumQuantity([row("d", -5, 1), row("d", 7, 1)]), 7);
  assert.equal(weightedPrice([]), null);
  assert.equal(weightedPrice([row("d", 0, 100), row("d", 100, 0)]), null);
});

test("品目ごとに分け、日付の順に並べる。最新日はいちばん新しい日", () => {
  const rows = [row("2026-06-03", 1, 1, "A"), row("2026-06-01", 1, 1, "B"), row("2026-06-02", 1, 1, "A"), row("2026-06-01", 1, 1, "A")];
  const map = buildSeriesByItem(rows);
  assert.deepEqual([...map.keys()], ["A", "B"]);
  assert.deepEqual(map.get("A").map((r) => r.sale_date), ["2026-06-01", "2026-06-02", "2026-06-03"]);
  assert.equal(latestDate(rows), "2026-06-03");
  assert.equal(latestDate([row("2026-06-01", 1, 1), row("2026-06-05", 1, 1), row("2026-06-02", 1, 1)]), "2026-06-05", "先頭でない日");
  assert.equal(latestDate([]), null);
});

test("割高・割安: 本日の中値を、本日を含まない過去 14 日の中央値と比べる", () => {
  const latest = "2026-06-15";
  const base = (item, dates, prices) => dates.map((d, i) => row(d, 10, prices[i], item));
  const days = (from, n) => Array.from({ length: n }, (_, i) => shiftYmd(from, i));
  const rows = [
    // A: 06-08〜06-14 の 7 日。中央値 100、前日 100
    ...base("A", days("2026-06-08", 7), [100, 100, 100, 100, 120, 80, 100]),
    row(latest, 10, 150, "A"),
    // B: 比べる日が 6 日しかない
    ...base("B", days("2026-06-09", 6), [100, 100, 100, 100, 100, 100]),
    row(latest, 10, 150, "B"),
    // C: 06-01（期間の始め）を含めて 7 日。05-31 は期間の外。割安
    ...base("C", ["2026-05-31", ...days("2026-06-01", 7)], [999, 200, 200, 200, 200, 200, 200, 200]),
    row(latest, 10, 150, "C"),
    // D: 本日の入荷量が 0。E: 本日の行がない
    ...base("D", days("2026-06-08", 7), [100, 100, 100, 100, 100, 100, 100]),
    row(latest, 0, 150, "D"),
    ...base("E", days("2026-06-08", 7), [100, 100, 100, 100, 100, 100, 100]),
    // F: 前日（06-14）の中値が 0。比べる日には数えず、前日比は出さない
    ...base("F", days("2026-06-07", 7), [100, 100, 100, 100, 100, 100, 100]),
    row("2026-06-14", 10, 0, "F"),
    row(latest, 10, 50, "F"),
  ];
  const result = computeDeviations(buildSeriesByItem(rows), latest);
  assert.equal(result.baseStart, "2026-06-01");
  assert.equal(result.baseEnd, "2026-06-14");
  const byItem = Object.fromEntries(result.items.map((d) => [d.item, d]));
  assert.deepEqual(Object.keys(byItem).sort(), ["A", "C", "F"]);
  assert.deepEqual(byItem.A, {
    item: "A",
    price: 150,
    quantity: 10,
    baseline: 100,
    baselineDays: 7,
    deviationPct: 50,
    dayChangePct: 50,
    previousDate: "2026-06-14",
  });
  assert.equal(byItem.C.baselineDays, 7);
  assert.equal(byItem.C.deviationPct, -25);
  assert.equal(byItem.C.dayChangePct, -25);
  assert.equal(byItem.F.baselineDays, 7);
  assert.equal(byItem.F.deviationPct, -50);
  assert.equal(byItem.F.dayChangePct, null);
  assert.equal(byItem.F.previousDate, "2026-06-14");
});

test("割高・割安: 比べる日数と、必要な日数の下限を変えられる", () => {
  const rows = [row("2026-06-11", 1, 999), row("2026-06-12", 1, 100), row("2026-06-13", 1, 200), row("2026-06-14", 1, 300), row("2026-06-15", 1, 400)];
  const series = buildSeriesByItem(rows);
  const three = computeDeviations(series, "2026-06-15", { baseDays: 3, minBaseDays: 3 });
  assert.equal(three.baseStart, "2026-06-12");
  assert.equal(three.items[0].baseline, 200);
  assert.equal(three.items[0].deviationPct, 100);
  assert.equal(computeDeviations(series, "2026-06-15", { baseDays: 3, minBaseDays: 4 }).items.length, 0);
  // 下限を 0 にすると、前の行がない品目も入る。前日比と前日は出さない
  const [only] = computeDeviations(buildSeriesByItem([row("2026-06-15", 1, 400)]), "2026-06-15", { minBaseDays: 0 }).items;
  assert.equal(only.dayChangePct, null);
  assert.equal(only.previousDate, null);
});

test("前週比: 直近 7 日と前の 7 日の、入荷量の合計と入荷量加重平均の中値", () => {
  const latest = "2026-06-14";
  const rows = [
    // A: 前の 7 日は 06-01 と 06-07（端）、直近 7 日は 06-08（端）と 06-14。05-31 と 06-15 は外
    row("2026-05-31", 999, 999, "A"),
    row("2026-06-01", 100, 100, "A"),
    row("2026-06-07", 100, 300, "A"),
    row("2026-06-08", 300, 100, "A"),
    row("2026-06-14", 100, 500, "A"),
    row("2026-06-15", 999, 999, "A"),
    // B: 前の 7 日に入荷がない
    row("2026-06-10", 50, 100, "B"),
    // C: 入荷量が少ないので A の後ろ
    row("2026-06-03", 10, 100, "C"),
    row("2026-06-10", 20, 50, "C"),
    // D: 前の 7 日の中値がすべて 0。E: 直近 7 日の中値がすべて 0
    row("2026-06-03", 10, 0, "D"),
    row("2026-06-10", 10, 100, "D"),
    row("2026-06-03", 10, 100, "E"),
    row("2026-06-10", 10, 0, "E"),
    // F: 入荷量がいちばん多いので、後から出てきても先頭
    row("2026-06-03", 1000, 100, "F"),
    row("2026-06-10", 1000, 100, "F"),
  ];
  const result = computeWeekly(buildSeriesByItem(rows), latest);
  assert.deepEqual(
    { recentStart: result.recentStart, recentEnd: result.recentEnd, priorStart: result.priorStart, priorEnd: result.priorEnd },
    { recentStart: "2026-06-08", recentEnd: "2026-06-14", priorStart: "2026-06-01", priorEnd: "2026-06-07" },
  );
  assert.deepEqual(result.points, [
    { item: "F", quantityRecent: 1000, quantityPrior: 1000, priceRecent: 100, pricePrior: 100, quantityChangePct: 0, priceChangePct: 0, total: 2000 },
    { item: "A", quantityRecent: 400, quantityPrior: 200, priceRecent: 200, pricePrior: 200, quantityChangePct: 100, priceChangePct: 0, total: 600 },
    { item: "C", quantityRecent: 20, quantityPrior: 10, priceRecent: 50, pricePrior: 100, quantityChangePct: 100, priceChangePct: -50, total: 30 },
  ]);
});

test("移動平均: 1 段目は 7 日間の 1 取引日あたりの入荷量と加重平均の中値、2 段目は入荷量の合計で重み付け", () => {
  // 06-05〜06-07 の 3 日。06-08 は中値が 0 なので数えない
  const series = [row("2026-06-05", 100, 100), row("2026-06-06", 200, 200), row("2026-06-07", 300, 300), row("2026-06-08", 1000, 0)];
  // 06-11: 1 段目の 06-09・06-10・06-11 はどれも 3 日ぶん（06-11 の窓は 06-05〜06-11）
  const [full] = rollingSeries(series, "2026-06-11", "2026-06-11", 3);
  assert.equal(full.date, "2026-06-11");
  close(full.q, 200, "q");
  close(full.p, 140000 / 600, "p");
  // 06-13: 1 段目は 06-11（3 日）、06-12（06-06 から、2 日）、06-13（06-07 から、1 日）
  const [tail] = rollingSeries(series, "2026-06-13", "2026-06-13", 1);
  close(tail.q, (200 + 250 + 300) / 3, "q は 3 つの平均");
  close(tail.p, (140000 + 130000 + 90000) / 1400, "p は入荷量の合計で重み付け");
  // 取引日が下限に足りない日は null
  assert.deepEqual(rollingSeries(series, "2026-06-11", "2026-06-11", 4), [{ date: "2026-06-11", q: null, p: null }]);
  assert.equal(rollingSeries(series, "2026-06-12", "2026-06-12", 3)[0].q, null, "06-12 の窓は 2 日しかない");
  assert.deepEqual(rollingSeries(undefined, "2026-06-11", "2026-06-12"), [
    { date: "2026-06-11", q: null, p: null },
    { date: "2026-06-12", q: null, p: null },
  ]);
});

test("移動平均の下限は、既定で 3 日", () => {
  const series = [row("2026-06-05", 100, 100), row("2026-06-06", 100, 100), row("2026-06-07", 100, 100)];
  assert.equal(rollingSeries(series, "2026-06-09", "2026-06-09")[0].q, 100);
  assert.equal(rollingSeries(series.slice(1), "2026-06-09", "2026-06-09")[0].q, null);
});

test("正規化: 中央値との比と、頑健な Z スコア（下限つき）", () => {
  const values = [1, 2, 3, 4, 100];
  assert.equal(makeScaler(values, "ratio")(6), 2);
  assert.equal(makeScaler(values, "ratio", 2)(4), 2, "中心を渡すと、それとの比");
  // 中央値 3、MAD 1 → 尺度 1.4826
  close(makeScaler(values, "z")(6), 3 / 1.4826);
  close(makeZScaler(values)(6), 3 / 1.4826);
  // MAD が 0 なら下限: 水準は中央値の 2%
  close(makeScaler([10, 10, 10, 10, 11], "z")(11), 5);
  close(makeScaler([-10, -10, -10, -11], "z")(-11), -5, "中央値が負でも下限は正");
  // 0 を中心にするときの下限は 0.01
  close(makeZScaler([0, 0, 0, 0.005], 0)(0.005), 0.5);
  close(makeZScaler([3, 3, 3, 4], 0)(4), 4 / (3 * 1.4826), "中心を渡すと、MAD もその中心から測る");
  // 中央値も MAD も 0 なら、尺度は 1
  assert.equal(makeScaler([0, 0, 0], "z")(2), 2);
});

test("表示期間: 最新日を含めて periodDays 日。0 は全期間", () => {
  assert.deepEqual(periodRange("2026-06-30", "2026-01-01", 30), { start: "2026-06-01", end: "2026-06-30" });
  assert.deepEqual(periodRange("2026-06-30", "2026-01-01", 1), { start: "2026-06-30", end: "2026-06-30" });
  assert.deepEqual(periodRange("2026-06-30", "2026-01-01", 0), { start: "2026-01-01", end: "2026-06-30" });
});

test("相平面図の点の実際の時点は、計算上の日付の 8〜7 日前。変化は 11 日前から 4 日前", () => {
  assert.deepEqual(actualTime("2026-06-20"), {
    asOfFrom: "2026-06-12",
    asOfTo: "2026-06-13",
    changeFrom: "2026-06-09",
    changeTo: "2026-06-16",
  });
});

// 入荷量が一定で、中値が 1 日に 1 ずつ上がる系列。二段の移動平均は重みが左右対称なので、
// 計算上の日付 t の値は t−4 日の中値になる（1 段目で 3 日、2 段目で 1 日ずれる）
const LINEAR = daily(61, () => 100, (i) => 100 + i);
const priceOf = (ymd) => 100 + (parseISODate(ymd) - parseISODate("2026-05-01")) / 864e5;

test("相平面図の軌跡: 水準は t−8 と t−7 の中値の平均、変化は t−11 から t−4 への変化", () => {
  const range = { start: "2026-06-10", end: "2026-06-20" };
  const track = phaseTrack(LINEAR, range, "p");
  assert.equal(track.length, 11);
  assert.equal(track[0].date, "2026-06-10");
  const last = track.at(-1);
  assert.equal(last.date, "2026-06-20");
  close(last.level, (priceOf("2026-06-12") + priceOf("2026-06-13")) / 2, "level");
  close(last.p, last.level, "p");
  close(last.q, 100, "q");
  close(last.change, priceOf("2026-06-16") / priceOf("2026-06-09") - 1, "change");
  // 入荷量で見ると、一定なので水準 100、変化 0
  const qty = phaseTrack(LINEAR, range, "q").at(-1);
  close(qty.level, 100);
  close(qty.change, 0);
});

test("相平面図の軌跡: 計算できない日は null。点が 2 つに満たなければ相平面図は出さない", () => {
  // 06-05 以降のデータがない。06-10 の点は 7 日前（06-03）の移動平均まで要る
  const cut = LINEAR.filter((r) => r.sale_date < "2026-06-05");
  const track = phaseTrack(cut, { start: "2026-06-01", end: "2026-06-12" }, "p");
  assert.equal(track[0].date, "2026-06-01");
  assert.ok(track[0] !== null);
  assert.equal(track.at(-1), null);
  assert.equal(computePhase(LINEAR, { start: "2026-06-20", end: "2026-06-20" }, "p"), null, "点が 1 つ");
  assert.ok(computePhase(LINEAR, { start: "2026-06-19", end: "2026-06-20" }, "p"), "点が 2 つ");
});

test("相平面図の軌跡: 当日、7 日前、4 日前、3 日前のどれかが欠けたら、その日は null", () => {
  // 06-02〜06-08 の 7 日、データがない（06-01 が最後で、06-09 から再開）。取引日の下限は 1 日。
  // 二段の移動平均が null になるのは 06-08〜06-10。そこに当日（t）、3 日前、4 日前、7 日前のどれか 1 つだけが入る日を選ぶ
  const gap = LINEAR.filter((r) => r.sale_date < "2026-06-02" || r.sale_date > "2026-06-08");
  const rolled = rollingSeries(gap, "2026-06-05", "2026-06-12", 1);
  assert.deepEqual(rolled.filter((r) => r.p == null).map((r) => r.date), ["2026-06-08", "2026-06-09", "2026-06-10"]);
  const track = phaseTrack(gap, { start: "2026-06-07", end: "2026-06-19" }, "p", 1);
  const at = (ymd) => track.find((r) => r?.date === ymd) ?? null;
  const nulls = track.map((r, i) => (r === null ? shiftYmd("2026-06-07", i) : null)).filter(Boolean);
  // 当日だけ: 06-08。3 日前だけ: 06-11。4 日前だけ: 06-14。7 日前だけ: 06-17
  for (const ymd of ["2026-06-08", "2026-06-11", "2026-06-14", "2026-06-17"]) assert.ok(nulls.includes(ymd), ymd);
  assert.ok(at("2026-06-07"), "06-07 は欠けがない");
  assert.ok(at("2026-06-18"), "06-18 は欠けがない");
});

test("相平面図: 取引日の下限を渡せる", () => {
  // 1 日おきのデータ。7 日の窓に 3〜4 日しか入らないので、下限 5 では点がなく、下限 3 ではある
  const sparse = LINEAR.filter((_, i) => i % 2 === 0);
  const range = { start: "2026-06-10", end: "2026-06-20" };
  assert.equal(computePhase(sparse, range, "p", 5), null);
  assert.ok(computePhase(sparse, range, "p", 3));
});

test("相平面図: 水準は期間の中央値との比と Z スコア、変化は % と 0 を中心にした Z スコア", () => {
  const range = { start: "2026-06-10", end: "2026-06-20" };
  const phase = computePhase(LINEAR, range, "p");
  const track = phaseTrack(LINEAR, range, "p");
  const levels = track.map((r) => r.level);
  const changes = track.map((r) => r.change);
  close(phase.median, median(levels));
  assert.equal(phase.points.length, 11);
  const last = phase.points.at(-1);
  assert.deepEqual(
    { asOfFrom: last.asOfFrom, asOfTo: last.asOfTo, changeFrom: last.changeFrom, changeTo: last.changeTo },
    actualTime("2026-06-20"),
  );
  close(last.level, track.at(-1).level);
  close(last.levelRatio, track.at(-1).level / median(levels));
  close(last.levelZ, makeZScaler(levels)(track.at(-1).level));
  close(last.changePct, track.at(-1).change * 100);
  close(last.changeZ, makeZScaler(changes, 0)(track.at(-1).change));
});

test("局面の名前: 水準 1 と変化 0 は、右・上に入れる", () => {
  assert.equal(quadrantKey(1, 0), "upperRight");
  assert.equal(quadrantKey(0.99, 0), "upperLeft");
  assert.equal(quadrantKey(1, -0.1), "lowerRight");
  assert.equal(quadrantKey(0.5, -1), "lowerLeft");
  assert.equal(priceQuadrant(1.2, 5), "高値圏で上昇中");
  assert.equal(priceQuadrant(1.2, -5), "高値圏から下落");
  assert.equal(priceQuadrant(0.8, -5), "安値圏で下落中");
  assert.equal(priceQuadrant(0.8, 5), "安値圏から回復");
  assert.deepEqual(quantityQuadrant(1.2, 5), { phase: "出回りのピークへ", pricePressure: "値下がり方向（強い）" });
  assert.deepEqual(quantityQuadrant(1.2, -5), { phase: "ピークを過ぎた", pricePressure: "値下がり方向（弱まりつつある）" });
  assert.deepEqual(quantityQuadrant(0.8, -5), { phase: "品薄が深まる", pricePressure: "値上がり方向（強い）" });
  assert.deepEqual(quantityQuadrant(0.8, 5), { phase: "出回りが回復", pricePressure: "値上がり方向（弱まりつつある）" });
});

test("前週比の名前: 変化 0 は、増・値上がりに入れる", () => {
  assert.equal(weeklyLabel(0, 0), "出回り増・値上がり");
  assert.equal(weeklyLabel(-1, 1), "品薄・値上がり");
  assert.equal(weeklyLabel(-1, -1), "品薄・値下がり");
  assert.equal(weeklyLabel(1, -1), "出回り増・値下がり");
  assert.equal(weeklyLabel(-1, 0), "品薄・値上がり");
  assert.equal(weeklyLabel(0, -1), "出回り増・値下がり");
});

test("品目名の読み: 長い語から置き換え、全角半角をそろえる", () => {
  assert.equal(itemReading("島バナナ"), "しまバナナ");
  assert.equal(itemReading("玉葱"), "たまねぎ", "「玉」「葱」より「玉葱」が先");
  assert.equal(itemReading("その他葉茎菜類"), "そのたようけいさいるい");
  assert.equal(itemReading("ｶﾎﾞﾁｬ"), "カボチャ");
  assert.equal(itemReading("レタス"), "レタス");
});

test("品目名の読みの表: 読みはすべてひらがな", () => {
  for (const [kanji, reading] of Object.entries(KANJI_READINGS)) assert.match(reading, /^[ぁ-ゖ]+$/, kanji);
});

test("品目名の照合: ひらがなをカタカナに、英字を小文字に、空白を除く", () => {
  assert.equal(normalizeName(" ﾚ タ ス "), "レタス");
  assert.equal(normalizeName("れたす"), "レタス");
  assert.equal(normalizeName("ABC"), "abc");
  assert.deepEqual(nameKeys("玉葱"), ["玉葱", "タマネギ"]);
  assert.deepEqual(nameKeys("しまバナナ"), ["シマバナナ", "シマバナナ"]);
});

// 出回りカレンダー。2026-04-06 は月曜
test("週のはじまり: 月曜はそのまま、日曜は 6 日前の月曜。月をまたぐ", () => {
  assert.equal(weekStart("2026-04-06"), "2026-04-06");
  assert.equal(weekStart("2026-04-12"), "2026-04-06");
  assert.equal(weekStart("2026-04-13"), "2026-04-13");
  assert.equal(weekStart("2026-05-01"), "2026-04-27");
});

test("出回りカレンダー: 週は最初から最後まで欠けなく並べ、取引のない週は null", () => {
  const rows = [row("2026-04-07", 10, 100), row("2026-04-21", 10, 100), row("2026-04-28", 10, 100), row("2026-05-05", 10, 100)];
  const { weeks, items } = supplyCalendar(buildSeriesByItem(rows));
  assert.deepEqual(weeks, ["2026-04-06", "2026-04-13", "2026-04-20", "2026-04-27", "2026-05-04"]);
  assert.equal(items.length, 1);
  assert.equal(items[0].cells[1], null);
  assert.equal(items[0].cells.filter(Boolean).length, 4);
});

test("出回りカレンダー: 入荷量は 1 取引日あたり、比は取引のある週の中央値と比べる。中値は入荷量加重", () => {
  const rows = [
    row("2026-04-06", 10, 100),
    row("2026-04-07", 30, 200), // 1 週目: (10+30)/2 = 20、中値 (1000+6000)/40 = 175
    row("2026-04-13", 40, 100), // 2 週目: 40
    row("2026-04-20", 10, 100), // 3 週目: 10
    row("2026-04-27", 60, 100), // 4 週目: 60。中央値は (20+40)/2 = 30
    row("2026-04-28", 0, 500), // 入荷量 0 の行は数えない
  ];
  const [a] = supplyCalendar(buildSeriesByItem(rows)).items;
  assert.deepEqual(
    a.cells.map((c) => c.quantityPerDay),
    [20, 40, 10, 60]
  );
  assert.deepEqual(
    a.cells.map((c) => c.days),
    [2, 1, 1, 1]
  );
  close(a.cells[0].ratio, 20 / 30);
  close(a.cells[3].ratio, 2);
  close(a.cells[0].price, 175);
  assert.equal(a.total, 150);
});

test("出回りカレンダー: 取引のある週が minWeeks 以上の品目だけ。週の数は maxWeeks まで、新しい週を残す", () => {
  const weeks = (n, item) => Array.from({ length: n }, (_, i) => row(shiftYmd("2026-04-06", 7 * i), 10, 100, item));
  const series = buildSeriesByItem([...weeks(4, "A"), ...weeks(3, "B")]);
  assert.deepEqual(
    supplyCalendar(series).items.map((x) => x.item),
    ["A"]
  );
  assert.deepEqual(
    supplyCalendar(series, { minWeeks: 3 }).items.map((x) => x.item).sort(),
    ["A", "B"]
  );
  const { weeks: kept, items } = supplyCalendar(series, { maxWeeks: 2 });
  assert.deepEqual(kept, ["2026-04-20", "2026-04-27"]);
  assert.equal(items.length, 0, "2 週に縮めると、どの品目も 4 週に満たない");
  assert.deepEqual(supplyCalendar(new Map()), { weeks: [], items: [] });
});

const weekly = (item, quantities) =>
  quantities.map((q, i) => (q ? row(shiftYmd("2026-04-06", 7 * i), q, 100, item) : null)).filter(Boolean);
// 短い旬の扱いは別のテストで確かめるので、ここでは 1 週の旬も数える
const peakOf = (quantities) =>
  supplyCalendar(buildSeriesByItem(weekly("A", quantities)), { minSeasonWeeks: 1 }).items[0].peakWeek;

test("出回りカレンダー: 山は直近の旬（移動平均が 1.5 倍以上の続く区間）の中でいちばん高い週", () => {
  // 中央値 10。比 8,8,8,1,1,1,1,1,1,1,2,6,2,1,1 の 3 週平均は 8,8,5.7,3.3,1,…,1.3,3,3.3,3,1.3,1
  // 旬は 0〜3 週目と 10〜12 週目。新しいほうの山は 11 週目。全期間でいちばん高いのは 1 週目
  assert.equal(peakOf([80, 80, 80, 10, 10, 10, 10, 10, 10, 10, 20, 60, 20, 10, 10]), "2026-06-22");
});

test("出回りカレンダー: 移動平均は前後 1 週ずつ、両端は 2 週。1.5 倍ちょうどは旬に入れる", () => {
  // 比 4,4,1×5,2 の 3 週平均は 4,3,2,1,1,1,1.33,1.5。最後の週は (1+2)/2 = 1.5 ちょうどで、新しい旬になる。
  // 3 週で割ると 1 になり、0〜2 週目の旬の山（0 週目）に戻る
  assert.equal(peakOf([40, 40, 10, 10, 10, 10, 10, 20]), "2026-05-25");
  // 旬の最後の週が山（比 1×4,2,4 の 3 週平均は 1,1,1,1.33,2.33,3）
  assert.equal(peakOf([10, 10, 10, 10, 20, 40]), "2026-05-11");
  // 3 週目だけ 2 倍の品目は、2〜4 週目の平均が 4/3 で 1.5 に届かない。全期間でいちばん高い週のうち新しい週
  assert.equal(peakOf([10, 10, 20, 10, 10]), "2026-04-27");
});

test("出回りカレンダー: 直近の山の新しい順、同じ週なら入荷量の多い順に並べる", () => {
  const rows = [
    // 入荷量の少ない品目を先に入れる（絞るときは、入れた順でなく入荷量の順に選ぶ）
    ...weekly("early-small", [4, 4, 4, 1, 1, 1, 1]),
    // 1 週だけ突き出た週（2 週目）より、新しい旬（5〜9 週目、山は 7 週目）を選ぶ
    ...weekly("late", [10, 60, 10, 10, 10, 40, 40, 40, 10]),
    // 入荷量は late より多い（並びは入荷量でなく山で決まる）
    ...weekly("early", [90, 90, 90, 10, 10, 10, 10]),
  ];
  const { items } = supplyCalendar(buildSeriesByItem(rows));
  assert.deepEqual(
    items.map((x) => [x.item, x.peakWeek]),
    [
      ["late", "2026-05-18"],
      ["early", "2026-04-13"],
      ["early-small", "2026-04-13"],
    ]
  );
  const top2 = supplyCalendar(buildSeriesByItem(rows), { limit: 2 });
  assert.deepEqual(
    top2.items.map((x) => x.item),
    ["late", "early"],
    "入荷量の合計が多い 2 品目に絞ってから、山の順に並べる"
  );
  assert.equal(top2.itemCount, 3, "絞る前の品目の数");
});

test("出回りカレンダー: 週の範囲は、入荷量のある行の最初と最後。品目をまたいで決める", () => {
  const rows = [
    row("2026-03-30", 0, 100, "A"), // 入荷量 0 の行は範囲に入れない
    ...[0, 1, 2, 3].map((i) => row(shiftYmd("2026-04-13", 7 * i), 10, 100, "A")),
    row("2026-04-07", 10, 100, "B"), // A より早い日
    row("2026-05-12", 10, 100, "B"), // A より遅い日
  ];
  assert.deepEqual(supplyCalendar(buildSeriesByItem(rows)).weeks, [
    "2026-04-06",
    "2026-04-13",
    "2026-04-20",
    "2026-04-27",
    "2026-05-04",
    "2026-05-11",
  ]);
});

// 比を 10 倍して週ごとの入荷量にする（中央値が 1 になるよう、1 の週を半分より多くする）
const peakWith = (ratios, options) =>
  supplyCalendar(buildSeriesByItem(weekly("A", ratios.map((r) => r * 10))), options).items[0].peakWeek;

test("出回りカレンダー: minSeasonWeeks 週に満たない旬は飛ばす。ちょうどの長さは旬", () => {
  // 比 4×4, 1×7, 4, 1×5 の 3 週平均は 4,4,4,3,2,1,…,1,2,2,2,1,… 旬は 0〜4 週目（5 週）と 10〜12 週目（3 週）
  const ratios = [4, 4, 4, 4, 1, 1, 1, 1, 1, 1, 1, 4, 1, 1, 1, 1, 1];
  assert.equal(peakWith(ratios, { minSeasonWeeks: 4 }), "2026-04-20", "3 週の旬を飛ばし、0〜4 週目の山（4 が並ぶうち新しい 2 週目）");
  assert.equal(peakWith(ratios, { minSeasonWeeks: 3 }), "2026-06-29", "3 週ちょうどの旬は数える");
  assert.equal(peakWith(ratios), "2026-04-20", "既定は 4 週");
  // 11 週目の 3 週平均は (1+1+2.5)/3 = 1.5 ちょうどで、旬の始まりに入れる。11〜14 週目でちょうど 4 週の旬になり、山は 13 週目
  const edge = [4, 4, 4, 4, 1, 1, 1, 1, 1, 1, 1, 1, 2.5, 2, 2, 1, 1, 1, 1, 1, 1];
  assert.equal(peakWith(edge, { minSeasonWeeks: 4 }), "2026-07-06");
});

test("出回りカレンダー: 最新の週まで続く旬は、短くても数える。旬がなければ全期間でいちばん高い週", () => {
  // 最後の 2 週の 3 週平均は 2 と 2.5（両端は 2 週の平均）
  assert.equal(peakWith([4, 4, 4, 4, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 4], { minSeasonWeeks: 4 }), "2026-07-13");
  // 1〜3 週目の旬（3 週）は短く、最新の週にも届かない。全期間でいちばん高い週（2 が並ぶうち新しい 3 週目）
  assert.equal(peakWith([1, 1, 4, 1, 1, 1, 1], { minSeasonWeeks: 4 }), "2026-04-27");
});

test("出回りカレンダー: 色に使う smoothRatio は前後 1 週との平均。取引のない週は 0 として平均し、マスは null", () => {
  // 取引のある週は 10, 20, 40, 10。中央値 15 で、比は 2/3, 4/3, （なし）, 8/3, 2/3
  const [a] = supplyCalendar(buildSeriesByItem(weekly("A", [10, 20, 0, 40, 10]))).items;
  assert.equal(a.cells[2], null);
  close(a.cells[0].smoothRatio, 1, "最初の週は 2 週の平均");
  close(a.cells[1].smoothRatio, 2 / 3);
  close(a.cells[3].smoothRatio, 10 / 9);
  close(a.cells[4].smoothRatio, 5 / 3, "最後の週は 2 週の平均");
  close(a.cells[1].ratio, 4 / 3, "ratio はその週の値のまま");
});

test("出回りカレンダーの段階: 境目はその段階に入れる", () => {
  assert.deepEqual(
    SUPPLY_LEVELS.map((l) => l.name),
    ["少ない", "ふだん並み", "多め", "2倍以上"]
  );
  assert.deepEqual(
    [0, 0.79, 0.8, 1.24, 1.25, 1.99, 2, 5].map(supplyLevel),
    [0, 0, 1, 1, 2, 2, 3, 3]
  );
});

test("出回りカレンダー: 最新の週の smoothRatio が 1.5 以上なら、今が旬", () => {
  const [now] = supplyCalendar(buildSeriesByItem(weekly("A", [10, 10, 10, 10, 10, 10, 10, 20]))).items;
  assert.equal(now.inSeason, true, "最後の週は (1+2)/2 = 1.5");
  const [past] = supplyCalendar(buildSeriesByItem(weekly("A", [40, 40, 40, 40, 10, 10, 10, 10, 10]))).items;
  assert.equal(past.inSeason, false);
});
