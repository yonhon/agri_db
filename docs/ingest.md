# 取り込み

沖縄協同青果の市況PDFを毎日読み取り、Supabase（Postgres）に入れる処理（`src/agri_db/main.py`）です。

## 動かし方

- `.github/workflows/daily_ingest.yml` は以下を設定済み
  - 手動実行 `workflow_dispatch`（Supabase からの定期起動もこの経路。下を参照）
  - GitHub の定時起動 JST 14:47（保険。混雑時は数時間遅れる）
- 市況PDFの公開は JST 11時台

Supabase から起動する設定は、[最初の準備](setup.md)の「Supabase から取り込みを起動する」にあります。

## 保存する内容

- PDFメタ情報（URL、日付、サイズ、ハッシュ）
- PDFから抽出した全文テキスト（`raw_text`）
- テーブルキャプション署名（`caption_signature`）
- フォーマット変化アラート（`format_alert`）
- 取得失敗時のエラー（`parse_status`, `error_message`）
- 行単位の構造化データ（`market_rows`）
  - `item_name`
  - `high_price`, `avg_price`, `low_price`, `quantity`
  - `raw_line`（元行を保持）
  - `parse_confidence`（暫定的な抽出信頼度）
  - `section`（PDF の部。野菜・果実）
- PDF そのもの（`source_pdfs`。内容の sha256 ごとに 1 行。anon からは読めない）
  - 市況PDFの公開は 1〜2 週間で終わるので、読み取りのテストと、後から読み直すために残す（2026-11-20 以降と 2026-04-16）

## 読み取りの仕様

- `pdfplumber.find_tables()` で表抽出
- 欠損セルを `PyMuPDF` の単語座標で補完
- 1列目（品目名）は PyMuPDF の左列テキストから復元
- 各列は先頭数値を採用して `quantity / high_price / avg_price / low_price` に正規化
- 各頁の見出し（「野菜取扱合計」「果実取扱合計」）から部を読み、`section`（野菜・果実）に残す
- 野菜と果実の両方に同じ名前で載る品目（`SECTION_QUALIFIED_ITEMS`。今はパパイヤ）は、名前に部を付けて分ける（`パパイヤ（野菜）`、`パパイヤ（果実）`）
  - それ以外の品目が両方の部に載ったときは、行を残したうえでジョブを失敗させて知らせる。`SECTION_QUALIFIED_ITEMS` に足して分ける
- 見出しキャプションが前回と変わった場合は `format_alert=true` と GitHub Actions warning を出力
- `format_alert=true` が1件でも出た実行は `::error::` を出してジョブ失敗
  - GitHub の標準通知（失敗通知メール/通知設定）で検知可能

PDFレイアウトの差異により誤抽出が混ざる可能性があるため、`raw_line` を見ながらルール改善する運用を想定しています。

## 読み取りのテスト

保存した PDF のうち数日分について、読み取りの結果を期待値（`tests/fixtures/parser/<取引日>.json`）として固定しています。
PDF は公開リポジトリに置かず、テストのときに DB の `source_pdfs` から読むので、`SUPABASE_DB_URL` が要ります（無いときは飛ばします）。

```bash
python -m unittest discover -s tests -p "test_*.py"
```

- 読み取りの結果が期待値と同じか
- 期待値が、読み取りとは別の方法（PDF の文字を 1 行ずつ）で読んだ品目・数量・値段と同じか

読み取りを直して結果が変わったときは、差分が意図どおりかを確かめてから、期待値を作り直します。
日を足すときも同じスクリプトを使います（例：特別な日や、読み取りで問題の出た日）。

```bash
python scripts/freeze_parser_fixtures.py --all          # 期待値のある日をすべて作り直す
python scripts/freeze_parser_fixtures.py 2026-12-29     # 日を足す
```

## データの古さを確かめる

`.github/workflows/freshness.yml` が毎日 JST 18:17 に 2 つを確かめ、おかしければ Issue を開きます（Issue が開くと GitHub からメールが届きます）。直れば、次の確かめで Issue を自動で閉じます。

- **データの古さ**（Issue「データの更新が止まっている」）: いちばん新しい取引日より後の、ふだんの取引日（月・火・木・金・土）が 3 日以上欠けたとき（`scripts/check_freshness.py`）。取り込みの失敗はワークフローの失敗として知らされますが、取り込みが動いていないときや、市場のサイトが更新されないときは、それでは気づけないためです。年末年始の休みでは開きますが、取引が始まれば閉じます。
- **Supabase からの起動**（Issue「Supabase からの取り込みの起動が止まっている」）: 24 時間、取り込みが `workflow_dispatch` で 1 度も動いていないとき。トークンの期限切れなどで止まっても、GitHub の定時起動（保険）でデータは入り続けるので、データの古さでは気づけないためです。手で動かした取り込みも数えるので、その日は止まっていても開きません。直し方は[最初の準備](setup.md)の「Supabase から取り込みを起動する」の「注意」。
