"""市況 PDF の読み取り（extract_market_rows_from_pdf）が、固定した期待値と同じ結果を返すか。

PDF は DB の source_pdfs から読むので、SUPABASE_DB_URL が要る。ないときは飛ばすが、
CI（環境変数 CI がある）では飛ばさずに失敗させる。
流し方: python -m unittest discover -s tests -p "test_*.py"
期待値の作り方は scripts/freeze_parser_fixtures.py。
"""

from __future__ import annotations

import os
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "tests"))

from parser_fixtures import fetch_pdfs, load_fixtures, row_to_jsonable  # noqa: E402
from src.agri_db.main import SECTION_MARKERS, SECTION_QUALIFIED_ITEMS, extract_market_rows_from_pdf  # noqa: E402


class ParserFixtureTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.fixtures = load_fixtures()
        db_url = os.getenv("SUPABASE_DB_URL")
        if not db_url:
            if os.getenv("CI"):
                raise RuntimeError("SUPABASE_DB_URL is not set in CI")
            raise unittest.SkipTest("SUPABASE_DB_URL が無いので、PDF の読み取りのテストを飛ばす")
        import psycopg

        with psycopg.connect(db_url) as conn:
            conn.read_only = True
            cls.pdfs = fetch_pdfs(conn, [f["pdf_sha256"] for f in cls.fixtures])

    def test_has_fixtures(self) -> None:
        self.assertGreater(len(self.fixtures), 0)

    def test_parser_matches_fixtures(self) -> None:
        for fixture in self.fixtures:
            with self.subTest(sale_date=fixture["sale_date"]):
                pdf_bytes = self.pdfs.get(fixture["pdf_sha256"])
                self.assertIsNotNone(pdf_bytes, "source_pdfs に PDF が無い")
                rows, caption_signature = extract_market_rows_from_pdf(pdf_bytes)
                self.assertEqual(caption_signature, fixture["caption_signature"])
                actual = [row_to_jsonable(r) for r in rows]
                expected = fixture["rows"]
                # 違うときは、最初に違う行だけを示す（全行の差分は長すぎて読めない）
                for a, e in zip(actual, expected):
                    self.assertEqual(a, e, f"line_no {e['line_no']} が違う")
                self.assertEqual(len(actual), len(expected), "行の数が違う")

    def test_fixtures_match_pdf_text(self) -> None:
        # 期待値そのものの確かめ。読み取りとは別の方法（PyMuPDF の文字を 1 行ずつ）で品目の行を読み、
        # 品目・数量・値段が期待値と同じかを見る。読み取りの誤りを期待値として固定してしまうのを防ぐ
        # （2026-12-03 に、1,000 円以上の安値が「1」になる誤りをこれで見つけた）
        for fixture in self.fixtures:
            with self.subTest(sale_date=fixture["sale_date"]):
                from_text = read_item_lines_from_pdf_text(self.pdfs[fixture["pdf_sha256"]])
                expected = [
                    (r["item_name"], r["quantity"], r["high_price"], r["avg_price"], r["low_price"]) for r in fixture["rows"]
                ]
                self.assertEqual(from_text, expected)


ITEM_LINE = re.compile(r"^ {3}(\S+?)[　 ]+([\d,. ]+?)\s{2,}([\d, ]+?)\s{2,}([\d, ]+?)\s{2,}([\d, ]+)$")


def read_item_lines_from_pdf_text(pdf_bytes: bytes) -> list[tuple[str, str, str, str, str]]:
    """品目の行（字下げ 3 文字。産地の行は 7 文字）から、品目・数量・高値・中値・安値を読む。
    両方の部に載る品目（SECTION_QUALIFIED_ITEMS）は、頁の見出しの部を名前に付ける。"""
    import fitz

    def number(s: str) -> str:
        return s.replace(" ", "").replace(",", "")

    out = []
    with fitz.open(stream=pdf_bytes, filetype="pdf") as doc:
        for page in doc:
            text = page.get_text()
            section = next((s for s, marker in SECTION_MARKERS.items() if marker in text.replace(" ", "")), None)
            for line in text.splitlines():
                m = ITEM_LINE.match(line)
                if m:
                    name = m.group(1).replace("　", "")
                    if name in SECTION_QUALIFIED_ITEMS:
                        name = f"{name}（{section}）"
                    out.append((name, *(number(m.group(i)) for i in range(2, 6))))
    return out


if __name__ == "__main__":
    unittest.main()
