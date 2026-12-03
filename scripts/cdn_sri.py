"""CDN のファイルの integrity（sha384）を出す。ダッシュボードのライブラリーの版を上げるときに使う。

使い方:
  python scripts/cdn_sri.py https://cdn.jsdelivr.net/npm/echarts@5.6.0/dist/echarts.min.js

2 回取って中身が同じことも確かめる（版を固定した URL なら、いつも同じ中身が返る）。
"""

from __future__ import annotations

import base64
import hashlib
import sys
import urllib.request


def fetch(url: str) -> bytes:
    request = urllib.request.Request(url, headers={"User-Agent": "agri-db-maintenance"})
    with urllib.request.urlopen(request, timeout=60) as response:
        return response.read()


def main() -> None:
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    for url in sys.argv[1:]:
        first, second = fetch(url), fetch(url)
        if first != second:
            raise SystemExit(f"{url}: 取るたびに中身が変わる。版を固定した URL か確かめる")
        digest = base64.b64encode(hashlib.sha384(first).digest()).decode()
        print(f"{url}\n  integrity=\"sha384-{digest}\"  ({len(first):,} bytes)")


if __name__ == "__main__":
    main()
