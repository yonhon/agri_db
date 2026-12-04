"""品目どうしの値動きに関係があるかを、週単位で調べる（docs/analyses.md の「品目どうしの関係」）。

調べること:
  1. 日ごとの変化と週ごとの変化で、品目の組の相関がどれだけあるか
  2. 市場全体の動き（全品目に共通する動き）が、各品目の変動のどれだけを説明するか
  3. 季節の形（ならした価格・入荷量の水準）が似た品目のまとまり
  4. 1〜2 週の遅れのある関係（A が動いた後に B が動く）が、偶然より多いか
  5. 同じ品目の、季節の中での入荷量と価格の関係

偶然でも出る大きさと比べるため、並べ替え（シャッフル）やランダムウォークの値も出す。

使い方:
  pip install -r analyses/requirements.txt
  python analyses/item_relations.py [--until YYYY-MM-DD]
  （SUPABASE_DB_URL が要る。読むだけで、DB は変えない。--until で期間の終わりを決めると、同じ結果をもう一度出せる）
"""

from __future__ import annotations

import argparse
import os
import sys

import numpy as np
import pandas as pd
import psycopg

MIN_WEEK_COVERAGE = 0.9  # 取引のある週がこの割合以上の品目だけを使う
SMOOTH_WEEKS = 3  # 季節の形を見るときの、週の移動平均の幅
GROUPS = 8  # 季節の形で分けるグループの数
SEED = 0


def load_daily(db_url: str, until: str | None) -> pd.DataFrame:
    sql = "select sale_date, item_name, quantity, avg_price from market_daily_item_stats"
    params: list = []
    if until:
        sql += " where sale_date <= %s"
        params.append(until)
    with psycopg.connect(db_url) as conn:
        rows = conn.execute(sql, params).fetchall()
    d = pd.DataFrame(rows, columns=["sale_date", "item_name", "quantity", "avg_price"])
    d["sale_date"] = pd.to_datetime(d["sale_date"])
    d[["quantity", "avg_price"]] = d[["quantity", "avg_price"]].astype(float)
    return d[(d.avg_price > 0) & (d.quantity > 0)]


def weekly(d: pd.DataFrame):
    """週（月曜はじまり）ごとの、入荷量加重平均の中値と、1 取引日あたりの入荷量。両端の欠けた週は除く。"""
    d = d.assign(wk=d.sale_date.dt.to_period("W-SUN").dt.start_time, pq=d.avg_price * d.quantity)
    w = d.groupby(["item_name", "wk"]).agg(pq=("pq", "sum"), q=("quantity", "sum"), n=("quantity", "size")).reset_index()
    w["price"] = w.pq / w.q
    w["qpd"] = w.q / w.n
    weeks = sorted(w.wk.unique())[1:-1]
    w = w[w.wk.isin(weeks)]
    price = w.pivot(index="wk", columns="item_name", values="price")
    qty = w.pivot(index="wk", columns="item_name", values="qpd")
    keep = price.columns[price.notna().mean() >= MIN_WEEK_COVERAGE]
    price = np.log(price[keep]).interpolate(limit_direction="both")
    qty = np.log(qty[keep]).interpolate(limit_direction="both")
    return price, qty


def pair_corr_summary(x: pd.DataFrame) -> str:
    c = x.corr(min_periods=10).values
    v = c[np.triu_indices_from(c, 1)]
    v = v[~np.isnan(v)]
    return f"平均 {v.mean():.3f}、|r| の平均 {np.mean(np.abs(v)):.3f}、r > 0.3 の組 {np.mean(v > 0.3):.1%}"


def average_linkage(dist: np.ndarray, k: int) -> np.ndarray:
    """平均連結の階層クラスタリングで k 個に分ける（scipy を使わない、品目数が 100 前後なら十分速い）。"""
    clusters = [[i] for i in range(len(dist))]
    while len(clusters) > k:
        best = (np.inf, 0, 0)
        for a in range(len(clusters)):
            for b in range(a + 1, len(clusters)):
                v = dist[np.ix_(clusters[a], clusters[b])].mean()
                if v < best[0]:
                    best = (v, a, b)
        _, a, b = best
        clusters[a] += clusters[b]
        del clusters[b]
    labels = np.zeros(len(dist), int)
    for g, members in enumerate(clusters):
        labels[members] = g + 1
    return labels


def smooth_levels(x: pd.DataFrame) -> pd.DataFrame:
    s = x.rolling(SMOOTH_WEEKS, center=True, min_periods=1).mean()
    return s - s.mean()


def print_groups(levels: pd.DataFrame, title: str) -> None:
    c = levels.corr().values
    labels = average_linkage(1 - c, GROUPS)
    print(f"\n## 3. 季節の形のまとまり（{title}）")
    singles = []
    for g in sorted(set(labels)):
        idx = labels == g
        members = list(levels.columns[idx])
        if len(members) < 2:
            singles += members
            continue
        sub = c[np.ix_(idx, idx)]
        within = sub[np.triu_indices_from(sub, 1)].mean()
        prof = levels[members].mean(axis=1)
        print(
            f"- {len(members)} 品目、まとまりの中の r {within:.2f}、山 {prof.idxmax():%m/%d}、谷 {prof.idxmin():%m/%d}、"
            f"山と谷の比 {np.exp(prof.max() - prof.min()):.1f} 倍: " + "、".join(members)
        )
    if singles:
        print("- どこにも入らない: " + "、".join(singles))


def lead_lag_share(a: pd.DataFrame, b: pd.DataFrame, lag: int, same: bool) -> float:
    x = a.iloc[:-lag].values
    y = b.iloc[lag:].values
    x = (x - x.mean(0)) / x.std(0)
    y = (y - y.mean(0)) / y.std(0)
    c = x.T @ y / len(x)
    if same:
        np.fill_diagonal(c, np.nan)
    return float(np.nanmean(np.abs(c) > 0.5))


def main() -> None:
    sys.stdout.reconfigure(encoding="utf-8")
    parser = argparse.ArgumentParser()
    parser.add_argument("--until", help="期間の終わりの日（YYYY-MM-DD）。省くと最新日まで")
    args = parser.parse_args()
    db_url = os.getenv("SUPABASE_DB_URL")
    if not db_url:
        raise SystemExit("SUPABASE_DB_URL is not set")
    rng = np.random.default_rng(SEED)

    d = load_daily(db_url, args.until)
    price, qty = weekly(d)
    items = price.columns
    print(f"# 期間 {price.index[0]:%Y-%m-%d} の週 〜 {price.index[-1]:%Y-%m-%d} の週（{len(price)} 週）、{len(items)} 品目")

    print("\n## 1. 品目の組の相関")
    daily = d[d.item_name.isin(items)].pivot_table(index="sale_date", columns="item_name", values="avg_price")
    print("- 日ごとの変化: " + pair_corr_summary(np.log(daily).diff()))
    change = price.diff().dropna()
    print("- 週ごとの変化: " + pair_corr_summary(change))

    print("\n## 2. 市場全体の動き")
    z = (change - change.mean()) / change.std()
    ev = np.linalg.eigvalsh(np.corrcoef(z.values.T))[::-1]
    null = []
    for _ in range(200):
        shuffled = np.column_stack([rng.permutation(z.values[:, j]) for j in range(z.shape[1])])
        e = np.linalg.eigvalsh(np.corrcoef(shuffled.T))
        null.append(e[-1] / e.sum())
    print(f"- 共通の動き（主成分 1）が説明する割合 {ev[0] / ev.sum():.0%}（並べ替えた場合の 95% 点 {np.quantile(null, 0.95):.0%}）")
    market = change.median(axis=1)
    r2 = pd.Series({c: np.corrcoef(change[c], market)[0, 1] ** 2 for c in items}).sort_values()
    print(f"- 市場（全品目の変化の中央値）との決定係数: 中央値 {r2.median():.2f}")
    print("  - 高い: " + "、".join(f"{k} {v:.2f}" for k, v in r2[::-1][:8].items()))
    print("  - 低い: " + "、".join(f"{k} {v:.2f}" for k, v in r2[:8].items()))
    big = market.reindex(market.abs().sort_values(ascending=False).index)[:6]
    print("- 市場が大きく動いた週: " + "、".join(f"{k:%m/%d} {np.expm1(v):+.0%}" for k, v in big.items()))
    level = (price - price.mean()).median(axis=1)
    by_month = level.groupby(level.index.month).mean()
    print("- 月ごとの水準（各品目の平均との比の中央値）: " + "、".join(f"{m} 月 {np.expm1(v):+.0%}" for m, v in by_month.items()))

    print_groups(smooth_levels(price), "価格")
    walks = pd.DataFrame(np.cumsum(rng.normal(size=(len(price), 400)), axis=0))
    walk_r = np.abs(smooth_levels(walks).corr().values[np.triu_indices(400, 1)])
    real_r = np.abs(smooth_levels(price).corr().values[np.triu_indices(len(items), 1)])
    print(
        f"- 比べる値: 価格の水準の |r| の中央値 {np.median(real_r):.2f}（同じ長さのランダムウォーク {np.median(walk_r):.2f}）、"
        f"|r| > 0.8 の組 {np.mean(real_r > 0.8):.0%}（ランダムウォーク {np.mean(walk_r > 0.8):.0%}）"
    )
    print_groups(smooth_levels(qty), "入荷量")

    print("\n## 4. 遅れのある関係（市場全体の動きを引いた週ごとの変化、|r| > 0.5 の組の割合）")
    resid = change.sub(market, axis=0)
    qty_change = qty.diff().loc[resid.index]
    for name, lead in (("価格 → 価格", resid), ("入荷量 → 価格", qty_change)):
        for lag in (1, 2):
            share = lead_lag_share(lead, resid, lag, lead is resid)
            null_share = np.mean(
                [
                    lead_lag_share(lead.reset_index(drop=True), resid.sample(frac=1, random_state=int(rng.integers(1e9))).reset_index(drop=True), lag, False)
                    for _ in range(100)
                ]
            )
            print(f"- {name}、{lag} 週遅れ: {share:.1%}（週を並べ替えた場合 {null_share:.1%}）")

    print("\n## 5. 同じ品目の、季節の中での入荷量と価格")
    ps = price.rolling(SMOOTH_WEEKS, center=True, min_periods=1).mean()
    qs = qty.rolling(SMOOTH_WEEKS, center=True, min_periods=1).mean()
    pq = pd.Series({c: np.corrcoef(ps[c], qs[c])[0, 1] for c in items}).sort_values()
    print(f"- 相関の中央値 {pq.median():.2f}、-0.5 より強い品目 {np.mean(pq < -0.5):.0%}、+0.3 より強い品目 {np.mean(pq > 0.3):.0%}")
    print("  - 負に強い: " + "、".join(f"{k} {v:.2f}" for k, v in pq[:10].items()))
    print("  - 正: " + "、".join(f"{k} {v:.2f}" for k, v in pq[pq > 0.3][::-1].items()))


if __name__ == "__main__":
    main()
