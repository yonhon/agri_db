# agri_db

沖縄協同青果の市況PDFを毎日取り込み、品目ごとの入荷量と販売価格中値を、ダッシュボードと AI（MCP コネクタ）で見られるようにする非公式のツールです。

- **ダッシュボード**: https://yonhon.github.io/agri_db/ 。割高・割安の品目、品目ごとの推移、前週比マップ、相平面図
- **MCP コネクタ**: Claude などの AI から市況データを使うためのサーバー。会話の中で、AI がデータを取って答えます
- **取り込み**: 市況PDFを毎日読み取り、Supabase（Postgres）に入れます

市況PDFの数値をそのまま使っています。相場判断の参考情報で、将来の価格を保証するものではありません。

## 文書

| 文書 | 内容 |
|---|---|
| [ダッシュボード](docs/dashboard.md) | 画面の中身と計算、直近アップデートの表示、利用状況ログ |
| [MCP コネクタ](docs/mcp.md) | 使えるツール、claude.ai への登録、配備 |
| [取り込み](docs/ingest.md) | 動かし方、保存する内容、読み取りの仕様とテスト、データの古さの確かめ |
| [最初の準備](docs/setup.md) | Supabase、GitHub、定期起動、公開の設定（一度だけ行う） |
| [開発の手順](docs/development.md) | テストと CI、CDN のライブラリーの版、Mutation testing、jev-lint、リリース |
| [AGENTS.md](AGENTS.md) | 実装のきまり（英語）。処理を書くとき、直すときに守る |
| [設計の判断](docs/decisions.md) | なぜそう作ったか |
| [分析の記録](docs/analyses.md) | 市況データで試した分析と結果（品目どうしの関係など） |

## 構成

ビルドのない静的な HTML/JS と、Python の取り込み、Supabase で作ります。Supabase のプロジェクトは field_plan と共用です。

| 場所 | 内容 |
|---|---|
| `src/agri_db/` | 取り込み。市況PDFを読み、DB に入れる |
| `sql/` | 表とビュー、権限（`init.sql`）と、Supabase からの定期起動（`schedule_ingest.sql`） |
| `dashboard/` | ダッシュボードと利用状況ログの画面。GitHub Pages に置く。計算は `analytics.js` にだけ書く |
| `supabase/functions/agri-mcp/` | MCP サーバー（Supabase Edge Function） |
| `scripts/` | 読み取りの期待値の作成、データの古さの確かめ、CDN の integrity の計算、MCP サーバーへの計算の写し |
| `tests/`、`tests/e2e/` | 読み取り、計算、MCP サーバーのテストと、Chrome で画面を開くテスト |
| `analyses/` | 分析のスクリプト。DB を読むだけ。結果は `docs/analyses.md` |
| `mutation/` | Mutation testing（mizchi/mutator）の道具と設定 |
| `.github/workflows/` | 取り込み、公開と配備、テスト、データの古さの確かめ、半年ごとの確かめの Issue |
| `docs/` | 文書 |

## データを守る仕組み

- 公開キー（anon）で読めるのは、ダッシュボードと MCP サーバーが読む市況のビュー（`market_daily_item_stats`）と、利用状況の集計のビューだけです。取り込みの表（`source_files`、`market_rows`、`source_pdfs`、`ingest_metadata`）は、読むことも書くこともできません。
- 公開キーで書けるのは、利用状況の記録（`usage_events`）に行を足すことだけです。記録の閲覧者 ID は、ブラウザーごとに作る乱数です。
- 市況PDFそのものは、公開しない表（`source_pdfs`）に置き、このリポジトリには入れません。
- 起動の計測などのブラウザーのログは、アカウントのトークンと閲覧者 ID を含むので、`log/` に置いてコミットしません。
- DB は field_plan と共用で、全体を毎日バックアップしています（仕組みは非公開のリポジトリ `shared_db_backup`）。
