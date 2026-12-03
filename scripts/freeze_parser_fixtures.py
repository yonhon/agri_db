"""保存した市況 PDF の読み取りの結果を、テストの期待値（tests/fixtures/parser/<取引日>.json）として固定する。

使い方（SUPABASE_DB_URL が要る）:
  python scripts/freeze_parser_fixtures.py 2026-11-21 2026-12-03
  python scripts/freeze_parser_fixtures.py --all      # 期待値のある日をすべて作り直す

読み取りを直して結果が変わったときは、差分が意図どおりかを確かめてから作り直す。
書き出す前に、DB の market_rows（取り込んだときの結果）とも比べて、違いがあれば表示する。
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

import psycopg  # noqa: E402

from parser_fixtures import FIXTURE_DIR, dump_fixture, load_fixtures, row_to_jsonable  # noqa: E402
from src.agri_db.main import extract_market_rows_from_pdf  # noqa: E402


def load_pdf_for_date(conn: psycopg.Connection, sale_date: str) -> tuple[str, bytes, int]:
    with conn.cursor() as cur:
        # 同じ日の PDF が差し替わったときは、今の取り込みの元になっている版を使う
        cur.execute(
            """
            select p.pdf_sha256, p.pdf_bytes, sf.id
            from source_files sf
            join source_pdfs p on p.pdf_sha256 = sf.pdf_sha256
            where sf.sale_date = %s;
            """,
            (sale_date,),
        )
        row = cur.fetchone()
    if not row:
        raise SystemExit(f"{sale_date}: source_pdfs に PDF がありません")
    return str(row[0]), bytes(row[1]), int(row[2])


def db_rows(conn: psycopg.Connection, source_file_id: int) -> list[dict]:
    with conn.cursor() as cur:
        cur.execute(
            """
            select line_no, section, item_name, quantity, high_price, avg_price, low_price, parse_confidence, raw_line
            from market_rows where source_file_id = %s order by line_no;
            """,
            (source_file_id,),
        )
        cols = [d.name for d in cur.description]
        return [row_to_jsonable(dict(zip(cols, r))) for r in cur.fetchall()]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("dates", nargs="*", help="取引日（YYYY-MM-DD）")
    parser.add_argument("--all", action="store_true", help="期待値のある日をすべて作り直す")
    args = parser.parse_args()
    dates = list(args.dates)
    if args.all:
        dates += [f["sale_date"] for f in load_fixtures()]
    if not dates:
        parser.error("取引日か --all を指定する")

    db_url = os.getenv("SUPABASE_DB_URL")
    if not db_url:
        raise SystemExit("SUPABASE_DB_URL is not set")

    FIXTURE_DIR.mkdir(parents=True, exist_ok=True)
    with psycopg.connect(db_url) as conn:
        conn.read_only = True
        for sale_date in sorted(set(dates)):
            sha, pdf_bytes, source_file_id = load_pdf_for_date(conn, sale_date)
            rows, caption_signature = extract_market_rows_from_pdf(pdf_bytes)
            parsed = [row_to_jsonable(r) for r in rows]
            stored = db_rows(conn, source_file_id)
            note = "DB の行と一致" if parsed == stored else f"DB の行と違う（DB {len(stored)} 行、今の読み取り {len(parsed)} 行）"
            dump_fixture(
                FIXTURE_DIR / f"{sale_date}.json",
                {"sale_date": sale_date, "pdf_sha256": sha, "caption_signature": caption_signature, "rows": parsed},
            )
            print(f"{sale_date}: {len(parsed)} 行を書き出した。{note}")


if __name__ == "__main__":
    main()
