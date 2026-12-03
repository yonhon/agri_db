半年に 1 度の、agri_db の確かめです。field_plan の確かめと同じ日に開きます。

起動の速さの確かめです。

- [ ] PC の Chrome で、ダッシュボードの起動の記録（HAR）を取り、前回の分析と比べる（記録は `log/` に置き、コミットしない。分析は private のリポジトリに置く）
- [ ] Android の Chrome で、しばらく開いていなかったあとの起動の記録（net-export）を取り、前回と比べる
- [ ] データの行数が増えて、`dashboard/app.js` の `ROWS_PER_CALENDAR_DAY`（1 日あたりの行数の見積もり）とずれていないかを確かめる。ずれると、読み込みの往復が増える

読み取りの確かめです。

- [ ] 年末年始、旧盆などの特別な日の PDF を、読み取りのテストの日に足したかを確かめる（Issue #26。`scripts/freeze_parser_fixtures.py`）
- [ ] 半年の間に、書式の変化（`source_files.format_alert`）や読み取りの失敗がなかったかを見る。あれば、その日をテストの日に足す
- [ ] 読みの分からない漢字を含む品目（品目の一覧の末尾に並ぶ）があれば、`dashboard/analytics.js` の `KANJI_READINGS` に足す

ライブラリーと道具の版の確かめです。

- [ ] supabase-js と ECharts に新しい版があれば、docs/development.md の「CDN のライブラリーの版を上げる」の手順で上げる
- [ ] `.github/workflows/deploy_mcp.yml` の Supabase CLI の版（固定している）に新しい版があれば、上げて配備を確かめる
- [ ] Dependabot の PR が残っていないかを見る
- [ ] `requirements.txt` のライブラリー（pdfplumber、PyMuPDF など）に新しい版があれば、上げて読み取りのテストを流す

見張りとトークンの確かめです。

- [ ] Supabase から取り込みを起動する GitHub のトークンの有効期限を見る。次の確かめまでに切れるなら、docs/setup.md の「Supabase から取り込みを起動する」の手順で入れ替える
- [ ] 半年の間に開いた「データの更新が止まっている」「Supabase からの取り込みの起動が止まっている」の Issue を見て、年末年始のほかに鳴った理由を確かめる
- [ ] DB の容量（field_plan と共有。無料枠は 500 MB）と、そのうちの `source_pdfs` の大きさを確かめる

計算のテストの効き目の確かめです（docs/development.md の「Mutation testing」）。

- [ ] `node mutation/run.mjs` で全体を回し、`node mutation/summary.mjs` の表を `docs/mutation-runs.md` に足す。前の記録より気づかない変異が増えていたら、テストを足す
- [ ] field_plan で mutator の版を上げていたら、同じ版に上げ、全体を回して記録する

使われていないコードと、きまりの確かめです。

- [ ] エージェントに、`dashboard/` と `supabase/functions/agri-mcp/` の使われていない export と関数を探させる。`dashboard/analytics.js` は、ダッシュボードと MCP サーバー（`lib/` の写し）の両方から使われる
- [ ] `AGENTS.md` と `docs/decisions.md` が、いまの作りと合っているかを読む

- [ ] 記録をコミットし、この Issue を閉じる
