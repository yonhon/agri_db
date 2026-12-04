# Implementation rules

Rules to follow when writing or changing code in agri_db. Before a commit, `jev-lint` checks each change against this file (`docs/development.md`, section "jev-lint"). Decisions and their reasons are in `docs/decisions.md` (Japanese).

agri_db has three parts that share one Supabase database (also used by field_plan, a separate app):

- the ingest (`src/agri_db/main.py`), which reads the daily market PDF of 沖縄協同青果 into `source_files`, `source_pdfs` and `market_rows`;
- the dashboard (`dashboard/`), a static site on GitHub Pages that reads the `market_daily_item_stats` view with the anon key;
- the MCP server (`supabase/functions/agri-mcp/`), a Supabase Edge Function that answers Claude with the same numbers.

## Ingest and data

- **The parser is the only source of the data, so a change to the extraction must keep the frozen fixtures passing.** `tests/test_parser.py` reads the PDFs kept in `source_pdfs` and compares the result with `tests/fixtures/parser/`. A column that shifts under the same caption passes every other check.
- **Do not freeze a parser result as expected values without checking it against the PDF text.** `test_fixtures_match_pdf_text` reads the item lines another way. Freeze new days with `scripts/freeze_parser_fixtures.py`; it compares with the rows in the database. Low prices of 1,000 yen or more were once cut to "1" and would have been frozen as correct.
- **An item name that appears in both the vegetable and the fruit section gets the section in its name.** Add it to `SECTION_QUALIFIED_ITEMS` (パパイヤ becomes パパイヤ（野菜） and パパイヤ（果実）). The ingest fails when another name appears in both sections, so that two items never merge into one series.
- **Never commit a market PDF, an ingest log or a browser log (HAR, net-export) to this public repository.** PDFs are kept in `source_pdfs` (no anon or authenticated access). Browser logs contain account tokens and the visitor ID; keep them in the git-ignored `log/`.
- **When you change the schema, change both `ensure_schema` in `src/agri_db/main.py` and `sql/init.sql`.** The ingest applies `ensure_schema` on every run; `sql/init.sql` is what a new database is built from.
- **Give a new table RLS and revoke anon and authenticated, unless the dashboard must read it.** The dashboard reads through views granted to anon. Do not touch the `field` schema; it belongs to field_plan.
- **Repair data in the database in one transaction, after saving the affected rows and doing a dry run.** Tell the user what was changed and why. Record a fix that users can see in `dashboard/updates.json`.

## Analyses

- **Keep exploratory analyses out of the dashboard and the MCP server: put the script in `analyses/` and the results in `docs/analyses.md`.** A script there only reads the database, takes the last date as an argument so a result can be reproduced, and prints what chance alone would give (shuffled or random series) next to each result. Its extra packages go in `analyses/requirements.txt`, not in `requirements.txt`, which the ingest installs.

## Calculations

- **Write every calculation in `dashboard/analytics.js`, and only there.** The dashboard (`dashboard/app.js`) imports it and only builds the screen. The MCP server reads a copy in `supabase/functions/agri-mcp/lib/`, which `scripts/sync-mcp-lib.mjs` writes before the tests and the deploy. Until 2026-12-03 the MCP server had its own copy, and the two had to be kept equal by hand.
- **Keep `dashboard/analytics.js` free of the DOM, `window` and `echarts`.** The MCP server runs it in Deno.
- **Never edit or commit `supabase/functions/agri-mcp/lib/`.** It is a generated copy (in `.gitignore`). When you share another file, add it to `SHARED` in `scripts/sync-mcp-lib.mjs` and to `paths` in `.github/workflows/deploy_mcp.yml`.
- **Calculation tests import `test` from `tests/test-api.mjs`, not from `node:test`.** They run under `node --test` and, for mutation testing, under Vitest.
- **When you change `dashboard/analytics.js`, run `node mutation/run.mjs --since HEAD` before the commit and check that the tests notice errors.** If a Survived or NoCoverage mutant appears where you changed code, add a test. Record a mutant that gives the same result however it is rewritten with `node mutation/run.mjs accept <key> --reason "等価: reason"` and commit `mutator.accepted.json`; do not record one you cannot show to be equivalent. mutator and its version follow field_plan (`docs/development.md`, section "Mutation testing").
- **When a change should not move any number, compare the dashboard before and after.** Record the KPI cards, the weekly map and both phase charts for several items, periods and scales, and check they are the same. When a change does move numbers, say so in `dashboard/updates.json`.

## Dashboard

- **Create every Supabase client with `auth: { persistSession: false, autoRefreshToken: false, detectSessionInUrl: false }`.** The dashboard is served from the same origin as field_plan (`yonhon.github.io`), so a default client reads field_plan's login from `localStorage`, refreshes its token before loading data, and can sign the user out of field_plan.
- **Load an outside script only with a fixed `x.y.z` version, an `integrity` hash and `crossorigin="anonymous"`, and use the same version on both pages.** `tests/e2e/cdn-pins.test.mjs` checks this. A range such as `@2` sends a new release to users without any test. The upgrade steps are in `docs/development.md`, section "CDN のライブラリーの版を上げる".
- **When `app.js` imports a new module, make the build in `.github/workflows/deploy_dashboard.yml` hash that module before `app.js`.** The build adds a content hash to each file name and rewrites the names in the HTML and the JS files. A module hashed after its importer leaves the importer's hash computed from the old name.
- **Show the first screen from the recent rows, then load the older rows.** `loadRows` renders once the recent rows arrive. Do not add a request that the first render waits for.
- **Do not let tests count as visits.** The end-to-end tests block `usage_events`; keep any new test that opens the pages doing the same.

## Checks

- **After changing code, run `node --test "tests/*.test.mjs"` and `node --test "tests/e2e/*.test.mjs"`, and the Python tests (`python -m unittest discover -s tests -p "test_*.py"`) when you change `src/`, `scripts/` or `tests/`.** The parser tests need `SUPABASE_DB_URL`.
- **Keep the end-to-end tests in the deploy workflow.** Unlike field_plan, agri_db runs them on GitHub before publishing, because Dependabot merges reach the site without a local run (`docs/decisions.md`).
- **When a test or check fails only on GitHub, find the cause before raising a limit.** Chrome took up to 15 seconds to start on GitHub runners; the start-up wait was raised to 30 seconds only after that was measured.
