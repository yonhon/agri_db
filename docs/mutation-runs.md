# Mutation testing の記録

`node mutation/run.mjs` で全体を回した結果です（docs/development.md の「Mutation testing」）。点数は、テストが気づいた変異の割合で、`mutator.accepted.json` に記録した等価な変異は数えません。

| 日付 | mutator | ファイル | 点数 | 変異 | Killed | Timeout | Survived | NoCoverage | 記録した等価 | 時間 | メモ |
|---|---|---|---|---|---|---|---|---|---|---|---|
| 2026-12-03 | 0.5.3 | dashboard/analytics.js | 77.2% | 505 | 387 | 1 | 115 | 0 | 0 | 19 秒 | 入れた直後。計算のテスト（tests/analytics.test.mjs）は 20 件 |
| 2026-12-03 | 0.5.3 | dashboard/analytics.js | 100.0% | 505 | 490 | 1 | 0 | 0 | 12 | 19 秒 | テストを 23 件にした。最新日を探す処理、前週比の並び順と中値が 0 の品目、相図の欠けた日の 4 つの条件と取引日の下限、品目名の読みの表。残った 12 個は等価なので記録した |
| 2026-12-04 | 0.5.7 | dashboard/analytics.js | 100.0% | 510 | 495 | 1 | 0 | 0 | 12 | 20 秒 | 0.5.3 から上げた（field_plan に合わせた）。0.5.3 にもある変異は、すべて同じ結果。0.5.4 から既定で入った変異（正規表現のフラグを外す 2 件など）で 5 件増え、すべて気づいた。0.5.6 で直った Vitest の古い結果が残る不具合のあとも、6〜7 行目（parseISODate）の 2 件は RuntimeError のままで、中を空にすると呼ぶ側が例外を出す、本物の失敗。`mutation/run.mjs` で `skipped` と、値を取るオプション（`--exclude-mutator` など）を正しく渡すようにした |
