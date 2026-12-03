"""市況 PDF の読み取りのテストで使う、期待値（tests/fixtures/parser/*.json）の読み書き。

期待値には、読み取りの結果（行と見出しの署名）を、PDF の sha256 とともに残す。
PDF そのものは公開リポジトリに置かず、DB の source_pdfs から読む（SUPABASE_DB_URL が要る）。
期待値を作る・作り直すときは scripts/freeze_parser_fixtures.py を使う。
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

FIXTURE_DIR = Path(__file__).resolve().parent / "fixtures" / "parser"

ROW_KEYS = ("line_no", "section", "item_name", "quantity", "high_price", "avg_price", "low_price", "parse_confidence", "raw_line")


def row_to_jsonable(row: dict[str, Any]) -> dict[str, Any]:
    # Decimal は桁（"318.50" など）まで比べるため、文字列で残す
    return {k: (str(row[k]) if k in ("quantity", "high_price", "avg_price", "low_price") else row[k]) for k in ROW_KEYS}


def dump_fixture(path: Path, fixture: dict[str, Any]) -> None:
    # 差分が行ごとに読めるよう、1 行に 1 件で書く
    head = {k: v for k, v in fixture.items() if k != "rows"}
    lines = ["{"]
    for k, v in head.items():
        lines.append(f"  {json.dumps(k)}: {json.dumps(v, ensure_ascii=False)},")
    lines.append('  "rows": [')
    rows = fixture["rows"]
    for i, row in enumerate(rows):
        lines.append("    " + json.dumps(row, ensure_ascii=False) + ("," if i < len(rows) - 1 else ""))
    lines.append("  ]")
    lines.append("}")
    path.write_text("\n".join(lines) + "\n", encoding="utf-8", newline="\n")


def load_fixtures() -> list[dict[str, Any]]:
    return [json.loads(p.read_text(encoding="utf-8")) for p in sorted(FIXTURE_DIR.glob("*.json"))]


def fetch_pdfs(conn: Any, sha256s: list[str]) -> dict[str, bytes]:
    with conn.cursor() as cur:
        cur.execute("select pdf_sha256, pdf_bytes from source_pdfs where pdf_sha256 = any(%s);", (sha256s,))
        return {sha: bytes(data) for sha, data in cur.fetchall()}
