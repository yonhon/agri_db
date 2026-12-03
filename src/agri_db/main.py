import hashlib
import html
import io
import os
import re
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable
from urllib.parse import urljoin

import fitz  # PyMuPDF
import pdfplumber
import psycopg
import requests
from bs4 import BeautifulSoup

BASE_URL = "https://www.oki-kyoudou.jp/Shikyo/shikyo.php"
PDF_URL_TEMPLATE = "https://www.oki-kyoudou.jp/Shikyo/PDF/HP%E5%B8%82%E6%B3%81{yyyymmdd}.pdf"
DATE_PATTERN = re.compile(r"(20\d{6})")
PDF_URL_PATTERN = re.compile(r"""["']([^"'<>\\s]+\.pdf)["']""", re.IGNORECASE)
ITEM_NAME_PATTERN = re.compile(r"[A-Za-z\u3040-\u30ff\u3400-\u9fff]")
# PDF \u306f\u91ce\u83dc\u306e\u90e8\u3068\u679c\u5b9f\u306e\u90e8\u306b\u5206\u304b\u308c\u3001\u5404\u9801\u306e\u898b\u51fa\u3057\u306b\u300c\u91ce\u83dc\u53d6\u6271\u5408\u8a08\u300d\u300c\u679c\u5b9f\u53d6\u6271\u5408\u8a08\u300d\u304c\u3042\u308b
SECTION_MARKERS = {"\u91ce\u83dc": "\u91ce\u83dc\u53d6\u6271\u5408\u8a08", "\u679c\u5b9f": "\u679c\u5b9f\u53d6\u6271\u5408\u8a08"}
# \u91ce\u83dc\u3068\u679c\u5b9f\u306e\u4e21\u65b9\u306b\u540c\u3058\u540d\u524d\u3067\u8f09\u308b\u54c1\u76ee\u3002\u540d\u524d\u306b\u90e8\u3092\u4ed8\u3051\u3066\u5206\u3051\u308b\uff08\u4f8b: \u30d1\u30d1\u30a4\u30e4\uff08\u91ce\u83dc\uff09\u3001\u30d1\u30d1\u30a4\u30e4\uff08\u679c\u5b9f\uff09\uff09\u3002
# \u4ed8\u3051\u306a\u3044\u3068\u3001\u540c\u3058\u65e5\u306b\u540c\u3058\u540d\u524d\u306e\u884c\u304c 2 \u3064\u3067\u304d\u3001\u96c6\u8a08\uff08market_daily_item_stats\uff09\u3067\u5024\u6bb5\u304c\u5e73\u5747\u3055\u308c\u3066\u3057\u307e\u3046
SECTION_QUALIFIED_ITEMS = {"\u30d1\u30d1\u30a4\u30e4"}


def fetch_pdf_links(session: requests.Session) -> list[tuple[str, date]]:
    response = session.get(BASE_URL, timeout=30)
    response.raise_for_status()

    soup = BeautifulSoup(response.text, "html.parser")
    candidates: list[str] = []
    for tag in soup.find_all(["a", "area"], href=True):
        href = tag["href"].strip()
        if href:
            candidates.append(href)
    candidates.extend(match.group(1) for match in PDF_URL_PATTERN.finditer(response.text))

    links: list[tuple[str, date]] = []
    for raw_url in candidates:
        normalized = html.unescape(raw_url).replace("\\", "/").strip()
        if ".pdf" not in normalized.lower():
            continue
        date_match = DATE_PATTERN.search(normalized)
        if not date_match:
            continue
        yyyymmdd = date_match.group(1)
        try:
            sale_date = datetime.strptime(yyyymmdd, "%Y%m%d").date()
        except ValueError:
            continue
        absolute_url = urljoin(BASE_URL, normalized)
        links.append((absolute_url, sale_date))

    unique = {(u, d) for u, d in links}
    return sorted(unique, key=lambda x: x[1], reverse=True)


def probe_recent_pdf_links(session: requests.Session, days_back: int = 45) -> list[tuple[str, date]]:
    results: list[tuple[str, date]] = []
    today = datetime.now().date()
    for offset in range(days_back + 1):
        target_date = today - timedelta(days=offset)
        yyyymmdd = target_date.strftime("%Y%m%d")
        url = PDF_URL_TEMPLATE.format(yyyymmdd=yyyymmdd)
        try:
            response = session.head(url, timeout=20, allow_redirects=True)
            if response.status_code == 405:
                response = session.get(url, timeout=30, stream=True)
            if response.status_code != 200:
                continue
            content_type = (response.headers.get("Content-Type") or "").lower()
            if "pdf" in content_type or url.lower().endswith(".pdf"):
                results.append((url, target_date))
        except requests.RequestException:
            continue
    return sorted(results, key=lambda x: x[1], reverse=True)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def normalize_text_for_parse(text: str) -> str:
    normalized = text.translate(str.maketrans("０１２３４５６７８９，．", "0123456789,."))
    return normalized.replace("\u3000", " ").strip()


def pick_item_label_only(text: str) -> str:
    compact = re.sub(r"\s+", " ", text.strip())
    if not compact:
        return ""
    return compact.split(" ")[0].strip()


def has_number(text: str) -> bool:
    return bool(re.search(r"\d", text))


def is_zero_like(text: str) -> bool:
    compact = re.sub(r"[\s,.\-]", "", text)
    return compact != "" and set(compact) == {"0"}


def pick_first_numeric_token(text: str) -> str:
    normalized = normalize_text_for_parse(text)
    # 表の枠線が欠けた欄（各頁の最後の行など）は PDF の単語をつないで埋めるので、
    # 「1, 026」「444. 00」のように数字の途中に空白が入る。詰めないと「1,」で切れて 1 と読む
    normalized = re.sub(r"(\d),\s+(?=\d{3}(?!\d))", r"\1,", normalized)
    normalized = re.sub(r"(\d)\.\s+(?=\d)", r"\1.", normalized)
    match = re.search(r"\d[\d,]*(?:\.\d+)?", normalized)
    if match:
        return match.group(0)
    return ""


def parse_decimal_from_text(text: str) -> Decimal | None:
    token = pick_first_numeric_token(text)
    if not token:
        return None
    try:
        return Decimal(token.replace(",", ""))
    except (InvalidOperation, ValueError):
        return None


def normalize_row_values(row: list[str]) -> list[str]:
    if not row:
        return row
    if not has_number(" ".join(row[1:])):
        return row
    normalized = [row[0].strip()]
    for cell in row[1:]:
        token = pick_first_numeric_token(cell)
        normalized.append(token if token else cell.strip())
    return normalized


def get_pymupdf_page_words(pdf_bytes: bytes, page_idx: int) -> list[dict[str, Any]]:
    with fitz.open(stream=pdf_bytes, filetype="pdf") as doc:
        if page_idx < 0 or page_idx >= len(doc):
            return []
        page = doc[page_idx]
        words = page.get_text("words")
    out: list[dict[str, Any]] = []
    for w in words:
        out.append(
            {
                "x0": float(w[0]),
                "top": float(w[1]),
                "x1": float(w[2]),
                "bottom": float(w[3]),
                "text": str(w[4]).strip(),
            }
        )
    return out


def cluster_words_to_lines(words: list[dict[str, Any]], tolerance: float = 2.0) -> list[str]:
    sorted_words = sorted(words, key=lambda w: (float(w.get("top", 0.0)), float(w.get("x0", 0.0))))
    lines: list[list[dict[str, Any]]] = []
    current: list[dict[str, Any]] = []
    current_top: float | None = None
    for word in sorted_words:
        top = float(word.get("top", 0.0))
        if current_top is None or abs(top - current_top) <= tolerance:
            current.append(word)
            current_top = top if current_top is None else (current_top + top) / 2
        else:
            lines.append(current)
            current = [word]
            current_top = top
    if current:
        lines.append(current)

    out: list[str] = []
    for line_words in lines:
        parts = [str(w.get("text", "")).strip() for w in sorted(line_words, key=lambda w: float(w.get("x0", 0.0)))]
        text = "".join(p for p in parts if p).strip()
        if text and not is_zero_like(text):
            out.append(text)
    return out


def _row_bbox_from_pdfplumber_row(row: Any) -> tuple[float, float, float, float] | None:
    bbox = getattr(row, "bbox", None)
    if bbox and len(bbox) == 4:
        return (float(bbox[0]), float(bbox[1]), float(bbox[2]), float(bbox[3]))
    cells = getattr(row, "cells", None)
    if not cells:
        return None
    valid = [c for c in cells if c is not None and len(c) == 4]
    if not valid:
        return None
    return (
        min(float(c[0]) for c in valid),
        min(float(c[1]) for c in valid),
        max(float(c[2]) for c in valid),
        max(float(c[3]) for c in valid),
    )


def _column_xranges_from_table(table: Any, ncols: int) -> list[tuple[float, float] | None]:
    rows = getattr(table, "rows", None) or []
    ranges: list[list[tuple[float, float]]] = [[] for _ in range(ncols)]
    for row in rows:
        cells = getattr(row, "cells", None) or []
        for cidx in range(min(ncols, len(cells))):
            cell = cells[cidx]
            if cell is None or len(cell) != 4:
                continue
            ranges[cidx].append((float(cell[0]), float(cell[2])))
    out: list[tuple[float, float] | None] = []
    for col_ranges in ranges:
        if not col_ranges:
            out.append(None)
        else:
            out.append((min(a for a, _ in col_ranges), max(b for _, b in col_ranges)))
    return out


def _join_words_in_bbox(words: list[dict[str, Any]], bbox: tuple[float, float, float, float]) -> str:
    x0, y0, x1, y1 = bbox
    picked: list[dict[str, Any]] = []
    for w in words:
        if not w["text"]:
            continue
        if w["x1"] < x0 or w["x0"] > x1:
            continue
        if w["bottom"] < y0 or w["top"] > y1:
            continue
        picked.append(w)
    if not picked:
        return ""
    picked = sorted(picked, key=lambda w: (w["top"], w["x0"]))
    return " ".join(w["text"] for w in picked).strip()


def fill_missing_cells_from_pymupdf(table: Any, data: list[list[Any]], page_words: list[dict[str, Any]]) -> list[list[str]]:
    rows = [[str(c).replace("\n", " ").strip() if c is not None else "" for c in row] for row in data]
    if not rows:
        return rows
    ncols = max(len(r) for r in rows)
    col_ranges = _column_xranges_from_table(table, ncols)
    table_rows = getattr(table, "rows", None) or []
    for ridx, row in enumerate(rows):
        if ridx >= len(table_rows):
            continue
        row_bbox = _row_bbox_from_pdfplumber_row(table_rows[ridx])
        if row_bbox is None:
            continue
        _, ry0, _, ry1 = row_bbox
        for cidx in range(len(row)):
            if row[cidx]:
                continue
            col = col_ranges[cidx] if cidx < len(col_ranges) else None
            if col is None:
                continue
            cx0, cx1 = col
            row[cidx] = _join_words_in_bbox(page_words, (cx0 - 0.8, ry0 - 1.5, cx1 + 0.8, ry1 + 1.5))
    return rows


def _first_col_xrange_from_table(table: Any) -> tuple[float, float] | None:
    rows = getattr(table, "rows", None) or []
    xs: list[tuple[float, float]] = []
    for row in rows:
        cells = getattr(row, "cells", None) or []
        if not cells:
            continue
        c0 = cells[0]
        if c0 is not None and len(c0) == 4:
            xs.append((float(c0[0]), float(c0[2])))
    if not xs:
        return None
    return (min(a for a, _ in xs), max(b for _, b in xs))


def extract_first_col_by_row_pymupdf(page_words: list[dict[str, Any]], table: Any) -> list[str]:
    x0, top, x1, bottom = table.bbox
    x_range = _first_col_xrange_from_table(table)
    if x_range is None:
        x_range = (x0, x0 + (x1 - x0) * 0.35)
    col_x0, col_x1 = x_range

    left_words: list[dict[str, Any]] = []
    for w in page_words:
        if w["x1"] < col_x0 or w["x0"] > col_x1:
            continue
        if w["bottom"] < top or w["top"] > bottom:
            continue
        left_words.append(w)

    rows = getattr(table, "rows", None) or []
    out: list[str] = []
    for row in rows:
        rb = _row_bbox_from_pdfplumber_row(row)
        if rb is None:
            out.append("")
            continue
        _, ry0, _, ry1 = rb
        row_words = [w for w in left_words if not (w["bottom"] < ry0 - 1.2 or w["top"] > ry1 + 1.2)]
        lines = cluster_words_to_lines(row_words, tolerance=1.8)
        picked = ""
        for line in lines:
            s = line.strip()
            if not s or is_zero_like(s) or has_number(s):
                continue
            picked = pick_item_label_only(s)
            break
        out.append(picked)
    return out


def fill_first_col_by_row_values(data: list[list[str]], first_col_values: list[str]) -> list[list[str]]:
    rows = [row[:] for row in data]
    for ridx, row in enumerate(rows):
        if ridx >= len(first_col_values) or not row:
            continue
        candidate = pick_item_label_only(first_col_values[ridx])
        if candidate:
            row[0] = candidate
    return rows


def extract_raw_text_basic(pdf_bytes: bytes) -> str:
    pages: list[str] = []
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        for index, page in enumerate(pdf.pages, start=1):
            pages.append(f"=== PAGE {index} ===\n{page.extract_text() or ''}")
    return "\n\n".join(pages).strip()


def canonicalize_caption(text: str) -> str:
    t = normalize_text_for_parse(text)
    t = re.sub(r"[\s/／()（）\[\]【】]+", "", t)
    return t


def detect_page_section(page_words: list[dict[str, Any]]) -> str | None:
    for section, marker in SECTION_MARKERS.items():
        if any(marker in w["text"] for w in page_words):
            return section
    return None


def qualify_item_name(item_name: str, section: str | None) -> str:
    if item_name not in SECTION_QUALIFIED_ITEMS:
        return item_name
    if section is None:
        raise ValueError(f"{item_name} の部（野菜・果実）が頁の見出しから分からない")
    return f"{item_name}（{section}）"


def find_names_in_both_sections(rows: list[dict[str, Any]]) -> list[str]:
    """野菜と果実の両方に同じ名前で載った品目（SECTION_QUALIFIED_ITEMS で分けていないもの）。"""
    sections: dict[str, set[str]] = {}
    for row in rows:
        sections.setdefault(row["item_name"], set()).add(row.get("section") or "")
    return sorted(name for name, secs in sections.items() if len(secs) > 1)


def extract_market_rows_from_pdf(pdf_bytes: bytes) -> tuple[list[dict[str, Any]], str]:
    rows_out: list[dict[str, Any]] = []
    line_no = 0
    caption_signature = ""

    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        for page_idx, page in enumerate(pdf.pages):
            tables = page.find_tables()
            if not tables:
                continue
            page_words = get_pymupdf_page_words(pdf_bytes, page_idx)
            section = detect_page_section(page_words)
            for table in tables:
                extracted = table.extract() or []
                if not extracted:
                    continue
                merged = fill_missing_cells_from_pymupdf(table, extracted, page_words)
                first_col = extract_first_col_by_row_pymupdf(page_words, table)
                merged = fill_first_col_by_row_values(merged, first_col)

                for ridx, row in enumerate(merged):
                    normalized_row = normalize_row_values(row)
                    if ridx == 0 and not caption_signature:
                        caption_signature = "|".join(canonicalize_caption(c) for c in normalized_row[:5] if c.strip())

                    if len(normalized_row) < 5:
                        continue

                    item_name = pick_item_label_only(normalized_row[0])
                    if not item_name or not ITEM_NAME_PATTERN.search(item_name):
                        continue

                    quantity = parse_decimal_from_text(normalized_row[1])
                    high_price = parse_decimal_from_text(normalized_row[2])
                    avg_price = parse_decimal_from_text(normalized_row[3])
                    low_price = parse_decimal_from_text(normalized_row[4])
                    if any(v is None for v in (quantity, high_price, avg_price, low_price)):
                        continue
                    if high_price == 0 and avg_price == 0 and low_price == 0 and quantity == 0:
                        continue

                    line_no += 1
                    rows_out.append(
                        {
                            "line_no": line_no,
                            "raw_line": "\t".join(normalized_row[:5]),
                            "item_name": qualify_item_name(item_name, section),
                            "section": section,
                            "quantity": quantity,
                            "high_price": high_price,
                            "avg_price": avg_price,
                            "low_price": low_price,
                            "parse_confidence": 95,
                        }
                    )

    return rows_out, caption_signature


def ensure_schema(conn: psycopg.Connection) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            create table if not exists source_files (
              id bigserial primary key,
              sale_date date not null,
              source_url text not null unique,
              pdf_sha256 text not null,
              pdf_size_bytes integer not null,
              raw_text text,
              caption_signature text,
              format_alert boolean not null default false,
              parse_status text not null default 'fetched',
              error_message text,
              fetched_at timestamptz not null default now(),
              created_at timestamptz not null default now(),
              updated_at timestamptz not null default now()
            );
            """
        )
        cur.execute("alter table source_files add column if not exists caption_signature text;")
        cur.execute("alter table source_files add column if not exists format_alert boolean not null default false;")
        cur.execute(
            """
            create table if not exists ingest_metadata (
              key text primary key,
              value text not null,
              updated_at timestamptz not null default now()
            );
            """
        )
        cur.execute(
            """
            create index if not exists idx_source_files_sale_date
            on source_files(sale_date desc);
            """
        )
        cur.execute(
            """
            create or replace function touch_updated_at_source_files()
            returns trigger as $$
            begin
              new.updated_at = now();
              return new;
            end;
            $$ language plpgsql;
            """
        )
        cur.execute(
            """
            drop trigger if exists trg_source_files_updated_at on source_files;
            create trigger trg_source_files_updated_at
              before update on source_files
              for each row
              execute function touch_updated_at_source_files();
            """
        )
        cur.execute(
            """
            create table if not exists market_rows (
              id bigserial primary key,
              source_file_id bigint not null references source_files(id) on delete cascade,
              line_no integer not null,
              raw_line text not null,
              item_name text,
              quantity numeric,
              high_price numeric,
              avg_price numeric,
              low_price numeric,
              parse_confidence smallint not null default 0,
              created_at timestamptz not null default now(),
              unique(source_file_id, line_no)
            );
            """
        )
        # PDF の部（野菜・果実）。2026-12-03 に足した。それより前の行は raw_text の頁の見出しから埋めた
        cur.execute("alter table market_rows add column if not exists section text;")
        cur.execute(
            """
            create index if not exists idx_market_rows_source_file_id
            on market_rows(source_file_id);
            """
        )
        cur.execute(
            """
            create index if not exists idx_market_rows_item_name
            on market_rows(item_name);
            """
        )
        # 取り込んだ PDF そのもの（sql/init.sql の source_pdfs と同じ）。公開が 1〜2 週間で終わるので、
        # 読み取りのテストと読み直しのために残す。ダッシュボードからは読まない
        cur.execute(
            """
            create table if not exists source_pdfs (
              pdf_sha256 text primary key,
              source_file_id bigint not null references source_files(id) on delete cascade,
              pdf_bytes bytea not null,
              saved_at timestamptz not null default now()
            );
            """
        )
        cur.execute("create index if not exists idx_source_pdfs_source_file_id on source_pdfs(source_file_id);")
        cur.execute("alter table source_pdfs enable row level security;")
        cur.execute("revoke all on table source_pdfs from anon, authenticated;")
        cur.execute(
            """
            drop view if exists source_files_jst;
            """
        )
        cur.execute(
            """
            create or replace view source_files_jst as
            select
              id,
              sale_date,
              source_url,
              pdf_sha256,
              pdf_size_bytes,
              raw_text,
              caption_signature,
              format_alert,
              parse_status,
              error_message,
              fetched_at,
              created_at,
              updated_at,
              fetched_at at time zone 'Asia/Tokyo' as fetched_at_jst,
              created_at at time zone 'Asia/Tokyo' as created_at_jst,
              updated_at at time zone 'Asia/Tokyo' as updated_at_jst
            from source_files;
            """
        )
        cur.execute(
            """
            drop view if exists market_rows_jst;
            """
        )
        cur.execute(
            """
            create or replace view market_rows_jst as
            select
              id,
              source_file_id,
              line_no,
              raw_line,
              item_name,
              quantity,
              high_price,
              avg_price,
              low_price,
              parse_confidence,
              created_at,
              created_at at time zone 'Asia/Tokyo' as created_at_jst
            from market_rows;
            """
        )
        cur.execute(
            """
            drop view if exists market_daily_item_stats;
            """
        )
        cur.execute(
            """
            create or replace view market_daily_item_stats as
            select
              sf.sale_date,
              mr.item_name,
              sum(mr.quantity)::numeric as quantity,
              avg(mr.high_price)::numeric as high_price,
              avg(mr.avg_price)::numeric as avg_price,
              avg(mr.low_price)::numeric as low_price
            from market_rows mr
            join source_files sf on sf.id = mr.source_file_id
            where sf.parse_status = 'fetched'
              and mr.item_name is not null
              and mr.item_name <> ''
            group by sf.sale_date, mr.item_name;
            """
        )
        cur.execute("grant select on table market_daily_item_stats to anon, authenticated;")
        cur.execute(
            """
            create table if not exists usage_events (
              id bigserial primary key,
              event_at timestamptz not null default now(),
              visitor_id text not null,
              event_type text not null check (event_type in ('page_view', 'error')),
              page_path text not null,
              error_code text,
              message_summary text,
              metadata jsonb not null default '{}'::jsonb,
              created_at timestamptz not null default now()
            );
            """
        )
        cur.execute(
            """
            create index if not exists idx_usage_events_event_at
            on usage_events(event_at desc);
            """
        )
        cur.execute(
            """
            create index if not exists idx_usage_events_event_type
            on usage_events(event_type, event_at desc);
            """
        )
        cur.execute(
            """
            create index if not exists idx_usage_events_visitor_id
            on usage_events(visitor_id, event_at desc);
            """
        )
        # MCP サーバー（supabase/functions/agri-mcp）の利用も記録する。既存テーブルの制約も付け替える
        cur.execute(
            """
            alter table usage_events drop constraint if exists usage_events_event_type_check;
            """
        )
        cur.execute(
            """
            alter table usage_events add constraint usage_events_event_type_check
            check (event_type in ('page_view', 'error', 'mcp_connect', 'mcp_call'));
            """
        )
        cur.execute("alter table usage_events enable row level security;")
        cur.execute("drop policy if exists usage_events_insert_anon on usage_events;")
        cur.execute(
            """
            create policy usage_events_insert_anon
            on usage_events
            for insert
            to anon, authenticated
            with check (
              char_length(visitor_id) between 8 and 64
              and event_type in ('page_view', 'error', 'mcp_connect', 'mcp_call')
              and char_length(page_path) between 1 and 255
              and (message_summary is null or char_length(message_summary) <= 200)
            );
            """
        )
        cur.execute("drop view if exists usage_daily_metrics_jst;")
        cur.execute(
            """
            create or replace view usage_daily_metrics_jst as
            select
              (event_at at time zone 'Asia/Tokyo')::date as day_jst,
              count(*) filter (where event_type = 'page_view')::bigint as pv,
              count(distinct visitor_id) filter (where event_type = 'page_view')::bigint as uu,
              count(*) filter (where event_type = 'error')::bigint as error_count
            from usage_events
            where page_path not like '%usage-admin.html%'
            group by 1;
            """
        )
        cur.execute("drop view if exists usage_monthly_metrics_jst;")
        cur.execute(
            """
            create or replace view usage_monthly_metrics_jst as
            select
              date_trunc('month', event_at at time zone 'Asia/Tokyo')::date as month_jst,
              count(*) filter (where event_type = 'page_view')::bigint as pv,
              count(distinct visitor_id) filter (where event_type = 'page_view')::bigint as uu,
              count(*) filter (where event_type = 'error')::bigint as error_count
            from usage_events
            where page_path not like '%usage-admin.html%'
            group by 1;
            """
        )
        cur.execute("drop view if exists usage_daily_user_pv_jst;")
        cur.execute(
            """
            create or replace view usage_daily_user_pv_jst as
            select
              (event_at at time zone 'Asia/Tokyo')::date as day_jst,
              visitor_id,
              count(*)::bigint as pv
            from usage_events
            where event_type = 'page_view'
              and page_path not like '%usage-admin.html%'
            group by 1, visitor_id;
            """
        )
        cur.execute("drop view if exists usage_monthly_user_pv_jst;")
        cur.execute(
            """
            create or replace view usage_monthly_user_pv_jst as
            select
              date_trunc('month', event_at at time zone 'Asia/Tokyo')::date as month_jst,
              visitor_id,
              count(*)::bigint as pv
            from usage_events
            where event_type = 'page_view'
              and page_path not like '%usage-admin.html%'
            group by 1, visitor_id;
            """
        )
        cur.execute("drop view if exists usage_error_latest_7d_jst;")
        cur.execute(
            """
            create or replace view usage_error_latest_7d_jst as
            select
              coalesce(error_code, 'unknown') as error_code,
              coalesce(nullif(message_summary, ''), '(no message)') as message_summary,
              count(*)::bigint as count_7d,
              max(event_at) as last_seen_at,
              max(event_at at time zone 'Asia/Tokyo') as last_seen_at_jst
            from usage_events
            where event_type = 'error'
              and page_path not like '%usage-admin.html%'
              and event_at >= now() - interval '7 days'
            group by 1, 2
            order by count_7d desc, last_seen_at desc;
            """
        )
        cur.execute("grant select on table usage_daily_metrics_jst to anon, authenticated;")
        cur.execute("grant select on table usage_monthly_metrics_jst to anon, authenticated;")
        cur.execute("grant select on table usage_daily_user_pv_jst to anon, authenticated;")
        cur.execute("grant select on table usage_monthly_user_pv_jst to anon, authenticated;")
        cur.execute("grant select on table usage_error_latest_7d_jst to anon, authenticated;")
        # MCP の利用状況（usage-admin.html の「MCP利用状況」で表示）
        cur.execute("drop view if exists usage_mcp_daily_jst;")
        cur.execute(
            """
            create or replace view usage_mcp_daily_jst as
            select
              (event_at at time zone 'Asia/Tokyo')::date as day_jst,
              coalesce(nullif(metadata->>'tool', ''), '(unknown)') as tool,
              count(*)::bigint as calls,
              count(*) filter (where metadata->>'is_error' = 'true')::bigint as errors,
              round(avg(case when metadata->>'ms' ~ '^[0-9]+([.][0-9]+)?$' then (metadata->>'ms')::numeric end))::bigint as avg_ms
            from usage_events
            where event_type = 'mcp_call'
            group by 1, 2;
            """
        )
        cur.execute("drop view if exists usage_mcp_client_daily_jst;")
        cur.execute(
            """
            create or replace view usage_mcp_client_daily_jst as
            select
              (event_at at time zone 'Asia/Tokyo')::date as day_jst,
              coalesce(nullif(metadata->>'client', ''), 'その他') as client,
              count(*) filter (where event_type = 'mcp_call')::bigint as calls,
              count(*) filter (where event_type = 'mcp_connect')::bigint as connects
            from usage_events
            where event_type in ('mcp_call', 'mcp_connect')
            group by 1, 2;
            """
        )
        cur.execute("drop view if exists usage_mcp_items_7d_jst;")
        cur.execute(
            """
            create or replace view usage_mcp_items_7d_jst as
            select
              item,
              count(*)::bigint as count_7d,
              max(e.event_at) as last_seen_at
            from usage_events e
            cross join lateral jsonb_array_elements_text(
              case when jsonb_typeof(e.metadata->'items') = 'array' then e.metadata->'items' else '[]'::jsonb end
            ) as item
            where e.event_type = 'mcp_call'
              and e.event_at >= now() - interval '7 days'
            group by item
            order by count_7d desc, last_seen_at desc;
            """
        )
        cur.execute("drop view if exists usage_mcp_errors_7d_jst;")
        cur.execute(
            """
            create or replace view usage_mcp_errors_7d_jst as
            select
              coalesce(nullif(metadata->>'tool', ''), '(unknown)') as tool,
              coalesce(error_code, 'unknown') as error_code,
              coalesce(nullif(message_summary, ''), '(no message)') as message_summary,
              count(*)::bigint as count_7d,
              max(event_at) as last_seen_at
            from usage_events
            where event_type = 'mcp_call'
              and metadata->>'is_error' = 'true'
              and event_at >= now() - interval '7 days'
            group by 1, 2, 3
            order by count_7d desc, last_seen_at desc;
            """
        )
        cur.execute("grant select on table usage_mcp_daily_jst to anon, authenticated;")
        cur.execute("grant select on table usage_mcp_client_daily_jst to anon, authenticated;")
        cur.execute("grant select on table usage_mcp_items_7d_jst to anon, authenticated;")
        cur.execute("grant select on table usage_mcp_errors_7d_jst to anon, authenticated;")
        cur.execute("grant insert on table usage_events to anon, authenticated;")
        cur.execute("grant usage, select on sequence usage_events_id_seq to anon, authenticated;")
        # Ensure PostgREST refreshes schema cache after view/index updates.
        cur.execute("select pg_notify('pgrst', 'reload schema');")
    conn.commit()


def detect_caption_change(conn: psycopg.Connection, current_signature: str) -> tuple[bool, str | None]:
    if not current_signature:
        return False, None
    previous: str | None = None
    with conn.cursor() as cur:
        cur.execute("select value from ingest_metadata where key = 'table_caption_last_seen';")
        row = cur.fetchone()
        if row:
            previous = str(row[0])
        cur.execute(
            """
            insert into ingest_metadata (key, value, updated_at)
            values ('table_caption_last_seen', %s, now())
            on conflict (key) do update set value = excluded.value, updated_at = now();
            """,
            (current_signature,),
        )
    return bool(previous and previous != current_signature), previous


def save_source_pdf(conn: psycopg.Connection, source_file_id: int, pdf_sha256: str, pdf_bytes: bytes) -> None:
    """PDF をまだ残していなければ残す。同じ内容（sha256）は 1 回だけ。"""
    with conn.cursor() as cur:
        cur.execute(
            """
            insert into source_pdfs (pdf_sha256, source_file_id, pdf_bytes)
            values (%s, %s, %s)
            on conflict (pdf_sha256) do nothing;
            """,
            (pdf_sha256, source_file_id, pdf_bytes),
        )


def upsert_source_file(
    conn: psycopg.Connection,
    sale_date: date,
    source_url: str,
    pdf_sha256: str,
    pdf_size_bytes: int,
    raw_text: str | None,
    caption_signature: str | None,
    format_alert: bool,
    parse_status: str,
    error_message: str | None,
) -> int:
    with conn.cursor() as cur:
        cur.execute(
            """
            insert into source_files (
              sale_date, source_url, pdf_sha256, pdf_size_bytes, raw_text,
              caption_signature, format_alert, parse_status, error_message, fetched_at
            ) values (%s, %s, %s, %s, %s, %s, %s, %s, %s, now())
            on conflict (source_url) do update set
              sale_date = excluded.sale_date,
              pdf_sha256 = excluded.pdf_sha256,
              pdf_size_bytes = excluded.pdf_size_bytes,
              raw_text = excluded.raw_text,
              caption_signature = excluded.caption_signature,
              format_alert = excluded.format_alert,
              parse_status = excluded.parse_status,
              error_message = excluded.error_message,
              fetched_at = now()
            returning id;
            """,
            (
                sale_date,
                source_url,
                pdf_sha256,
                pdf_size_bytes,
                raw_text,
                caption_signature,
                format_alert,
                parse_status,
                error_message,
            ),
        )
        row = cur.fetchone()
    if not row:
        raise RuntimeError("Failed to get source_files.id after upsert")
    return int(row[0])


def get_source_file_snapshot(conn: psycopg.Connection, source_url: str) -> dict[str, Any] | None:
    with conn.cursor() as cur:
        cur.execute(
            """
            select id, pdf_sha256
            from source_files
            where source_url = %s;
            """,
            (source_url,),
        )
        row = cur.fetchone()
    if not row:
        return None
    return {"id": int(row[0]), "pdf_sha256": str(row[1] or "")}


def touch_source_file_fetched(
    conn: psycopg.Connection,
    source_file_id: int,
    sale_date: date,
    pdf_sha256: str,
    pdf_size_bytes: int,
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            update source_files
            set sale_date = %s,
                pdf_sha256 = %s,
                pdf_size_bytes = %s,
                parse_status = 'fetched',
                error_message = null,
                fetched_at = now()
            where id = %s;
            """,
            (sale_date, pdf_sha256, pdf_size_bytes, source_file_id),
        )


def replace_market_rows(conn: psycopg.Connection, source_file_id: int, rows: list[dict[str, Any]]) -> None:
    with conn.cursor() as cur:
        cur.execute("delete from market_rows where source_file_id = %s;", (source_file_id,))
        for row in rows:
            cur.execute(
                """
                insert into market_rows (
                  source_file_id, line_no, raw_line, item_name,
                  quantity, high_price, avg_price, low_price, parse_confidence, section
                ) values (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                (
                    source_file_id,
                    row["line_no"],
                    row["raw_line"],
                    row["item_name"],
                    row["quantity"],
                    row["high_price"],
                    row["avg_price"],
                    row["low_price"],
                    row["parse_confidence"],
                    row.get("section"),
                ),
            )


def process_links(
    conn: psycopg.Connection, session: requests.Session, links: Iterable[tuple[str, date]]
) -> tuple[list[dict[str, str]], list[dict[str, str]]]:
    alerts: list[dict[str, str]] = []
    failures: list[dict[str, str]] = []
    for source_url, sale_date in links:
        pdf_bytes: bytes | None = None
        try:
            response = session.get(source_url, timeout=60)
            response.raise_for_status()
            pdf_bytes = response.content
            digest = sha256_hex(pdf_bytes)
            existing = get_source_file_snapshot(conn, source_url)
            if existing and existing["pdf_sha256"] == digest:
                with conn.transaction():
                    touch_source_file_fetched(
                        conn=conn,
                        source_file_id=int(existing["id"]),
                        sale_date=sale_date,
                        pdf_sha256=digest,
                        pdf_size_bytes=len(pdf_bytes),
                    )
                    # 保存を始める前に取り込んだ PDF も、公開中のうちに残す
                    save_source_pdf(conn, int(existing["id"]), digest, pdf_bytes)
                print(f"[SKIP] {sale_date} {source_url} unchanged_sha256={digest}")
                continue

            raw_text = extract_raw_text_basic(pdf_bytes)
            parsed_rows, caption_signature = extract_market_rows_from_pdf(pdf_bytes)
            with conn.transaction():
                format_alert, previous_signature = detect_caption_change(conn, caption_signature)

                source_file_id = upsert_source_file(
                    conn=conn,
                    sale_date=sale_date,
                    source_url=source_url,
                    pdf_sha256=digest,
                    pdf_size_bytes=len(pdf_bytes),
                    raw_text=raw_text,
                    caption_signature=caption_signature,
                    format_alert=format_alert,
                    parse_status="fetched",
                    error_message=None,
                )
                replace_market_rows(conn, source_file_id, parsed_rows)
                save_source_pdf(conn, source_file_id, digest, pdf_bytes)

            # 野菜と果実の両方に同じ名前で載った品目があれば、行は残したうえでジョブを失敗させて知らせる
            both = find_names_in_both_sections(parsed_rows)
            if both:
                failures.append(
                    {
                        "sale_date": str(sale_date),
                        "source_url": source_url,
                        "error_message": "野菜と果実の両方に同じ名前の品目がある: "
                        + "、".join(both)
                        + "。SECTION_QUALIFIED_ITEMS に足して、部を付けた名前に分ける",
                    }
                )

            if format_alert:
                alerts.append(
                    {
                        "sale_date": str(sale_date),
                        "source_url": source_url,
                        "previous_signature": previous_signature or "",
                        "current_signature": caption_signature,
                    }
                )
                print(
                    "::warning title=CaptionChanged::"
                    f"{sale_date} caption changed. prev={previous_signature} current={caption_signature}"
                )
            print(f"[OK] {sale_date} {source_url} rows={len(parsed_rows)}")
        except Exception as exc:  # noqa: BLE001
            with conn.transaction():
                failed_id = upsert_source_file(
                    conn=conn,
                    sale_date=sale_date,
                    source_url=source_url,
                    pdf_sha256="",
                    pdf_size_bytes=0,
                    raw_text=None,
                    caption_signature=None,
                    format_alert=False,
                    parse_status="failed",
                    error_message=str(exc)[:1000],
                )
                # 読み取りに失敗した PDF は、直すときのテストにいちばん要るので残す
                if pdf_bytes:
                    save_source_pdf(conn, failed_id, sha256_hex(pdf_bytes), pdf_bytes)
            failures.append(
                {
                    "sale_date": str(sale_date),
                    "source_url": source_url,
                    "error_message": str(exc)[:1000],
                }
            )
            print(f"[NG] {sale_date} {source_url} {exc}")
    return alerts, failures


def raise_on_format_alerts(alerts: list[dict[str, str]]) -> None:
    if not alerts:
        return
    for alert in alerts:
        print(
            "::error title=FormatAlert::"
            f"{alert['sale_date']} {alert['source_url']} "
            f"prev={alert['previous_signature']} current={alert['current_signature']}"
        )
    raise RuntimeError(f"format_alert detected in {len(alerts)} file(s)")


def raise_on_ingest_failures(failures: list[dict[str, str]]) -> None:
    if not failures:
        return
    for failure in failures:
        print(
            "::error title=IngestFailed::"
            f"{failure['sale_date']} {failure['source_url']} "
            f"error={failure['error_message']}"
        )
    raise RuntimeError(f"ingest failed in {len(failures)} file(s)")


def main() -> None:
    db_url = os.getenv("SUPABASE_DB_URL")
    if not db_url:
        raise RuntimeError("SUPABASE_DB_URL is not set")

    with psycopg.connect(db_url) as conn:
        ensure_schema(conn)
        session = requests.Session()
        session.headers.update({"User-Agent": "agri-db-bot/1.0 (+https://github.com/)"})
        links = fetch_pdf_links(session)
        print(f"[INFO] links from listing page: {len(links)}")
        if not links:
            links = probe_recent_pdf_links(session)
            print(f"[INFO] links from direct probe fallback: {len(links)}")
        if not links:
            raise RuntimeError("No PDF links found (listing + fallback probe)")
        alerts, failures = process_links(conn, session, links)
        raise_on_ingest_failures(failures)
        raise_on_format_alerts(alerts)


if __name__ == "__main__":
    main()
