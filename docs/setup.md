# 最初の準備

agri_db を一から立ち上げる手順です。今の環境では済んでいます。DB や GitHub の設定をやり直すときに読みます。

## 必要なもの

- GitHubアカウント
- Supabaseアカウント
- ローカルPCに `git` と `python 3.12+`

## Supabase

1. Supabaseで新規Projectを作成
2. SQL Editorで `sql/init.sql` の内容を実行
3. Project Settings > Database で接続文字列を取得
4. 接続文字列を `SUPABASE_DB_URL` として控える

`SUPABASE_DB_URL` 例:
`postgresql://postgres.<project-ref>:<password>@<host>:5432/postgres?sslmode=require`

ダッシュボードと MCP サーバーが読むビュー（`market_daily_item_stats`。列は `sale_date`、`item_name`、`quantity`、`high_price`、`avg_price`、`low_price`）と、利用状況ログの表とビューも、`sql/init.sql` で作られます。取り込み（`python -m src.agri_db.main`）を 1 回動かしても、`ensure_schema` が同じものを作ります。

ダッシュボードが公開キー（anon）でビューを読めるようにします（`sql/init.sql` にも書いてあります）。

```sql
grant select on table market_daily_item_stats to anon, authenticated;
```

## 手元で動かす

```bash
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

`.env.example` を参考に環境変数を設定し、実行:

```bash
set SUPABASE_DB_URL=postgresql://...
python -m src.agri_db.main
```

## GitHub リポジトリ

```bash
git init
git add .
git commit -m "initial ingest pipeline"
git branch -M main
git remote add origin <YOUR_REPO_URL>
git push -u origin main
```

## GitHub の Secrets

GitHubリポジトリ > Settings > Secrets and variables > Actions > New repository secret:

- `SUPABASE_DB_URL`: Supabaseの接続文字列

最初は Actions タブから取り込み（Daily Shikyo Ingest）を手で動かし、`source_files` にデータが入ることを確かめます。

## Supabase から取り込みを起動する

GitHub Actions の定時起動（`schedule`）は数時間遅れることがあるため、毎日の取り込みは Supabase の `pg_cron` から GitHub の API を呼んで起動します（JST 12:17、予備 JST 14:47）。手動実行と同じ経路なので、ほぼ時刻どおりに始まります。

初回の設定:

1. GitHub でトークンを発行する（Settings → Developer settings → Personal access tokens → Fine-grained tokens）
   - Repository access: Only select repositories → このリポジトリだけ
   - Permissions → Repository permissions → Actions: Read and write
2. Supabase の SQL Editor で、トークンを Vault に登録する（`github_pat_xxx` の部分を発行したトークンに置き換える。この SQL は保存しない）

   ```sql
   select vault.create_secret('github_pat_xxx', 'github_actions_dispatch_token');
   ```

3. SQL Editor で `sql/schedule_ingest.sql` を実行する

確認:

```sql
-- 登録されたジョブ
select jobname, schedule, active from cron.job;
-- GitHub からの応答（204 なら成功。401 はトークンの誤りか期限切れ、404 は権限不足）
select status_code, content, error_msg, created from net._http_response order by created desc limit 5;
```

注意:

- トークンには有効期限がある。期限が切れると Supabase からの起動は止まり、GitHub の定時起動（保険）だけになる。新しいトークンを発行し、Vault の値を更新する

  ```sql
  select vault.update_secret(
    (select id from vault.secrets where name = 'github_actions_dispatch_token'),
    'github_pat_新しいトークン'
  );
  ```

- トークンは Vault にだけ置く。リポジトリや SQL のファイルには書かない
- `pg_cron` の時刻は UTC（`sql/schedule_ingest.sql` の `17 3 * * *` が JST 12:17）

## ダッシュボードを公開する

`dashboard/config.js` の値を更新します。

- `supabaseUrl`: `https://<project-ref>.supabase.co`
- `supabaseAnonKey`: Supabaseの anon public key

`.github/workflows/deploy_dashboard.yml` が公開します。

1. GitHubの `Settings > Pages` で Build and deployment を `GitHub Actions` に設定
2. `main` へpush
3. Actions の `Deploy Dashboard (GitHub Pages)` 完了後、Pages URLで表示

## MCP サーバーを配備する

[MCP コネクタ](mcp.md)の「配備」を読みます。
