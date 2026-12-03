# 開発の手順

## テストと CI

| テスト | 流し方 | CI で流すとき |
|---|---|---|
| 取り込みの読み取り（`tests/test_parser.py`） | `python -m unittest discover -s tests -p "test_*.py"`（`SUPABASE_DB_URL` が要る） | `src/`・`tests/`・`scripts/`・`requirements.txt` を変えたとき（`test_ingest.yml`） |
| 計算（`tests/analytics.test.mjs`） | `node --test tests/analytics.test.mjs` | `dashboard/analytics.js` かこのテストを変えたとき。ダッシュボードの公開と MCP の配備の前（`deploy_dashboard.yml`、`deploy_mcp.yml`） |
| MCP サーバー（`tests/agri-mcp.test.mjs`） | `node --test tests/agri-mcp.test.mjs` | `supabase/` かこのテストを変えたとき。通ったら配備する（`deploy_mcp.yml`） |
| データの古さの数え方（`tests/test_freshness.py`） | `python -m unittest tests.test_freshness` | 取り込みの読み取りと一緒に流す（`test_ingest.yml`） |
| ダッシュボードの通しテスト（`tests/e2e/`） | `node --test "tests/e2e/*.test.mjs"`（Chrome と Node 22 以降が要る） | ダッシュボードを配る前。配る形（`public/`）で流し、失敗したら配らない（`deploy_dashboard.yml`） |

ダッシュボードの通しテストは、本番の Supabase からデータを読みます。閲覧の記録（`usage_events`）は送らないので、利用状況の数字には入りません。

## CDN のライブラリーの版を上げる

ダッシュボードの 2 つの画面（`dashboard/index.html`、`dashboard/usage-admin.html`）は、supabase-js と ECharts を jsDelivr から読みます。版は `x.y.z` まで固定し、中身のハッシュ（`integrity`）を付けています。「`@2`」のような指定だと、新しい版がテストなしで利用者に届くためです。版を固定した URL は 1 年キャッシュされるので、2 回目からは読み込みもありません。

版の固定と `integrity` は `tests/e2e/cdn-pins.test.mjs` が確かめます（2 つの画面で同じ版を使うことも）。

上げるとき:

1. 新しい版を決める（例: `https://cdn.jsdelivr.net/npm/echarts@5/package.json` の `version`）。
2. `python scripts/cdn_sri.py <版を固定した URL>` で `integrity` を出す。
3. 2 つの画面の `src` と `integrity` を書き換える。
4. `node --test "tests/e2e/*.test.mjs"` を流し、画面を開いてグラフと利用状況を確かめる。

## Mutation testing（計算のテストの効き目）

計算のテスト（`tests/analytics.test.mjs`）が、計算の誤りに本当に気づくかを、[mizchi/mutator](https://github.com/mizchi/mutator) で確かめます（field_plan と同じ）。計算のコード（`dashboard/analytics.js`）を 1 か所ずつ書き換え（`<` を `<=` に、`+` を `-` にする、など）、そのたびにテストを Vitest で動かして、テストが失敗するかを見ます。失敗しなかった書き換えは、テストが確かめていない所です。

mutator と Vitest は `mutation/` にだけ入れます（リポジトリの直下には package.json と node_modules を置きません）。計算のテストは `tests/test-api.mjs` から `test` を読むので、`node --test` でも Vitest でも動きます。初めに一度、入れます。

```bash
npm --prefix mutation ci
```

回し方:

```bash
node mutation/run.mjs --since HEAD    # コミットしていない変更の所だけ。計算を直したら、コミットの前に回す
node mutation/run.mjs                 # 全体（20 秒ほど）
node mutation/summary.mjs             # 結果の表（docs/mutation-runs.md に足す）
node mutation/run.mjs accept <key> --reason "等価: 理由"
```

- 結果は `mutation/report/index.html` で見ます。前回の結果は `.mutator/` に残り、変えていない関数は回し直しません（どちらも Git の対象外）。
- どう書き換えても結果が変わらない変異は、`accept` で理由を付けて `mutator.accepted.json`（リポジトリの直下）に記録し、コミットします。記録した変異がなくなったときは、mutator が `stale` として挙げるので、記録から消します。
- mutator と Vitest の版は field_plan と同じにします（`mutation/package.json`）。field_plan で版を上げたら、こちらも上げて全体を回し、`docs/mutation-runs.md` に足します。Dependabot の対象にはしません。

## jev-lint（変更を実装のきまりに照らす）

コミットの前に、変更が `AGENTS.md`（実装のきまり。英語）に合っているかを、jev-lint で確かめます（field_plan と同じ。設定は `.jev-lint.yaml`）。TypeSafe の API キー（環境変数 `TYPESAFE_API_KEY`）が要り、1 回 0.001 USD ほどかかります。

```bash
git add <直したファイル>
npx -y jev-lint@0.10.0 commits --staged
```

## リリース

公開は main に push するたびに行われます。リリース（GitHub の Releases）は、利用者に見える変更（ダッシュボード、MCP、データ）がまとまったときに出す、版ごとのまとめです。画面に 7 日間出す短い知らせ（`dashboard/updates.json`）は、これまでどおり変更のつど書きます。

版の付け方（0.x のまま）:

- 機能を足したとき、品目名などデータの意味が変わったときは、2 番目の数を上げる（0.6.0 → 0.7.0）
- 修正だけのときは、3 番目の数を上げる（0.6.0 → 0.6.1）

手順:

1. `supabase/functions/agri-mcp/mcp.js` の `SERVER_INFO.version` を新しい版にし、テストを流してコミットする（MCP の接続先に見える番号。push で配備される）
2. 前の版からのコミットを読み、ノートを書く。見出しは「追加」「変更」「修正」「改善」「運用・設定」「ドキュメント」「互換性」から使うものを選ぶ。名前や数字が変わるときは「互換性」に書く。圃場の情報や private のことは書かない
3. main のそのコミットに付けて作る: `gh release create v0.6.0 --target main --title v0.6.0 --notes-file <ノート>`
