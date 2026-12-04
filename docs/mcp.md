# MCP コネクタ

`supabase/functions/agri-mcp/` に、市況データを Claude から使うための MCP（Model Context Protocol）サーバーがあります。Supabase Edge Function として動き、claude.ai の「カスタムコネクタ」に登録すると、会話の中で Claude がデータを取得して答えます。

- 読み取り専用（anon キーで `market_daily_item_stats` ビューを読むだけ）。ログイン不要
- 計算はダッシュボードと同じもの（KPI・前週比・相平面図）。計算は `dashboard/analytics.js` にだけ書き、サーバーへは `scripts/sync-mcp-lib.mjs` が写しを `supabase/functions/agri-mcp/lib/` に作る（git には入れない）。写すのは、テスト（`tests/agri-mcp.test.mjs`）と配備のワークフローが自動で行う。手元から配備するときだけ、先に `node scripts/sync-mcp-lib.mjs` を流す
- 取得したデータは10分間キャッシュする
- 接続と呼び出しは利用状況ログ（`usage_events`）に記録し、`usage-admin.html` の「MCP利用状況」で確認できる（[ダッシュボード](dashboard.md)の「利用状況ログ」）。記録は応答を返した後に行い、失敗しても応答には影響しない

提供するツール:

| ツール | 内容 |
| --- | --- |
| `list_items` | 品目一覧（最新の中値・入荷量・取引日数）。品目名の検索（ひらがな・部分一致可） |
| `get_item_history` | 1品目の日次の入荷量・中値・高値・安値 |
| `get_price_ranking` | 最新日の中値の、過去14日中央値からの乖離ランキング（割高・割安） |
| `get_weekly_change` | 直近7日と前の7日の、入荷量・中値の変化率（品薄で値上がり 等の判定付き） |
| `get_phase_state` | 価格・入荷量の相平面図の局面（例: 高値圏から下落、出回りのピークへ）と過去の軌跡 |
| `get_supply_calendar` | 出回りカレンダーと同じ計算。品目ごとの今が旬か、直近の旬の山の週と、直近の週ごとの入荷量の段階（少ない・ふだん並み・多め・2倍以上） |

## 配備

1. Supabase のダッシュボードで Personal Access Token を発行する（Account → Access Tokens）
2. GitHub リポジトリの Settings → Secrets and variables → Actions に `SUPABASE_ACCESS_TOKEN` として登録する
3. `main` に `supabase/**` の変更が入ると `.github/workflows/deploy_mcp.yml` がテスト → 配備 → 動作確認を行う（Actions 画面から手動実行も可）

配備先の URL:

```
https://byhthaiwbutqstrqbwwc.supabase.co/functions/v1/agri-mcp
```

## claude.ai に登録する

1. claude.ai の設定 → コネクタ →「カスタムコネクタを追加」
2. 名前（例: 沖縄市況）と上記の URL を入力して追加（認証の設定は不要）
3. 会話の入力欄のツール設定でコネクタを有効にして質問する

質問の例:

- 「今日いちばん割安な野菜は？」
- 「レタスとズッキーニは今、値動きのどの局面？入荷量の動きと合わせて教えて」
- 「島バナナの直近30日の価格推移を表にして」

## 手元でのテスト

```bash
node --test tests/agri-mcp.test.mjs
```

注意:

- URL を知っていれば誰でも呼び出せます（データは市況PDFの公開情報）。Supabase の Edge Functions の無料枠（呼び出し回数）を超える使われ方をしていないか、Supabase のダッシュボードで確認してください
- 相平面図（`get_phase_state`）は移動平均のため、最新の点はデータ最新日の約1週間前の状態です

## LINE への毎朝の配信

この MCP サーバーを使って市況ダイジェストを LINE に配信する仕組みは、別リポジトリ [agri_line_digest](https://github.com/yonhon/agri_line_digest)（非公開）にあります。ローカルではこのリポジトリの `agri_line_digest/` に置き、`.gitignore` で対象外にしています。
