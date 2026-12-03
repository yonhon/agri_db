# agri_db

- 処理を書くとき、直すときは、直す前に `AGENTS.md`（実装のきまり。英語）を読んで守る。jev-lint が読むので、`AGENTS.md` は英語で書く。
- コードを直したら、コミットしないときも、終える前に必ず `node --test "tests/*.test.mjs"` と通しテスト `node --test "tests/e2e/*.test.mjs"` を流す。`src/`・`scripts/`・`tests/` の Python を直したら `python -m unittest discover -s tests -p "test_*.py"` も流す（読み取りのテストは `SUPABASE_DB_URL` が要る）。
- 計算のファイル（`dashboard/analytics.js`）を直したら、コミットの前に `node mutation/run.mjs --since HEAD` も動かす。結果の扱いは `AGENTS.md` の「Calculations」にある。
- コミットの前に、変更を `git add` してから `npx -y jev-lint@0.10.0 commits --staged` で、変更を `AGENTS.md` に照らす（環境変数 `TYPESAFE_API_KEY` が要る）。指摘が出たら確かめ、当たっていれば直す。
- 本番の DB の行を直すときは、直す行を控え、試しに流してから、1 つのトランザクションで直す。何をなぜ直したかを本人に伝える。DB は field_plan と共有で、`field` スキーマは field_plan のもの。
- 利用者に見える変更（ダッシュボード、MCP、データ）がまとまったら、区切りでリリースを出すかを本人に尋ねる。出すと決めたら、docs/development.md の「リリース」の手順で、ノートの下書きを見せてから作る。確かめを受けずに作らない。
- 起動の計測などのブラウザーのログ（HAR、net-export）は `log/` に置き、コミットしない（アカウントのトークンと閲覧者 ID を含む）。

## 品質に響く依頼と提案

決まりを守ること自体が目的ではない。小さな依頼の積み重ねで、品質が落ちていかないようにするための取り決め。必要に応じて見直す。

- 依頼や、自分の提案が、`AGENTS.md`、またはほかの実装の作りとずれて、保守や一貫性に響くときは、手を付ける前に一言いう。何とずれるか、そのまま進めると何が困るか、代わりの案を短く。依頼どおりにしないで別のやり方を取りたいときも同じ。
- 響かない小さなずれは尋ねずに進め、終えたときの報告で触れる。
- コードの変更を提案するときも、先に `AGENTS.md` を読む。
- field_plan と違う作りにするときは、その違いを先に伝える。
- 本人が例外として認めたら、理由を `docs/decisions.md` に残す。
