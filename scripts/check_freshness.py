"""ダッシュボードのデータが古くなっていないかを確かめる（.github/workflows/freshness.yml が毎日動かす）。

いちばん新しい取引日より後の「ふだんの取引日」（月・火・木・金・土。市場は水・日が休み）を、
今日（日本時間）まで数える。MISSED_LIMIT 日以上欠けていたら、終了コード 1 で終わる。

取り込みの失敗（PDF が見つからない、読み取りの失敗、書式の変化）は、取り込みのワークフローが失敗して知らせる。
ここで拾うのは、それでは気づけないとき: 取り込みが動いていない、失敗の通知を見落とした、市場のサイトが更新されない。

MISSED_LIMIT を 3 にしたのは、2026 年の旧盆や台風の休み（ふだんの取引日が 2 日欠けた）で鳴らさないため。
PDF はサイトに 1〜2 週間残るので、3 日で気づけば取り直せる。年末年始の休みでは鳴るが、取引が始まれば自動で閉じる。

使い方: python scripts/check_freshness.py（SUPABASE_DB_URL が要る）
"""

from __future__ import annotations

import os
import sys
from datetime import date, datetime, timedelta, timezone

MISSED_LIMIT = 3
MARKET_WEEKDAYS = {0, 1, 3, 4, 5}  # 月・火・木・金・土（date.weekday()）
JST = timezone(timedelta(hours=9))


def missed_market_days(latest: date, today: date) -> list[date]:
    """latest の翌日から today まで（today を含む）の、ふだんの取引日。"""
    days = []
    d = latest + timedelta(days=1)
    while d <= today:
        if d.weekday() in MARKET_WEEKDAYS:
            days.append(d)
        d += timedelta(days=1)
    return days


def main() -> None:
    db_url = os.getenv("SUPABASE_DB_URL")
    if not db_url:
        raise SystemExit("SUPABASE_DB_URL is not set")
    import psycopg

    with psycopg.connect(db_url) as conn:
        conn.read_only = True
        # ダッシュボードと MCP が読むビュー。PDF を取れても行が入っていなければ、利用者には古いまま
        latest = conn.execute("select max(sale_date) from market_daily_item_stats").fetchone()[0]
    today = datetime.now(JST).date()
    if latest is None:
        print("[ERROR] market_daily_item_stats にデータがない")
        sys.exit(1)
    missed = missed_market_days(latest, today)
    print(f"[INFO] 今日 {today}、いちばん新しい取引日 {latest}、欠けているふだんの取引日 {len(missed)} 日")
    if len(missed) >= MISSED_LIMIT:
        print(f"[ERROR] ふだんの取引日が {len(missed)} 日欠けている: {', '.join(map(str, missed))}")
        sys.exit(1)


if __name__ == "__main__":
    main()
