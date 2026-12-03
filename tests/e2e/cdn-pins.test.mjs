// ダッシュボードの HTML が外から読むスクリプトは、版を固定し（x.y.z）、integrity を付けていること。
// 「@2」のような指定だと、新しい版がテストなしで利用者に届く（2026-12-03 に固定した。docs/development.md の「CDN のライブラリーの版を上げる」）。
// 2 つの画面で同じ版を使うことも確かめる。
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";

const DASHBOARD = join(dirname(fileURLToPath(import.meta.url)), "..", "..", "dashboard");
const PAGES = ["index.html", "usage-admin.html"];

function externalScripts(html) {
  return [...html.matchAll(/<script\b([^>]*)>/g)]
    .map((m) => m[1])
    .filter((attrs) => /src="https?:/.test(attrs))
    .map((attrs) => ({
      src: attrs.match(/src="([^"]+)"/)[1],
      integrity: attrs.match(/integrity="([^"]+)"/)?.[1],
      crossorigin: attrs.match(/crossorigin="([^"]+)"/)?.[1],
    }));
}

test("外から読むスクリプトは版を固定し、integrity を付けている", () => {
  for (const page of PAGES) {
    const scripts = externalScripts(readFileSync(join(DASHBOARD, page), "utf8"));
    assert.ok(scripts.length > 0, `${page}: 外から読むスクリプトがない`);
    for (const s of scripts) {
      assert.match(s.src, /@\d+\.\d+\.\d+\//, `${page}: 版が固定されていない: ${s.src}`);
      assert.match(s.integrity || "", /^sha(256|384|512)-/, `${page}: integrity がない: ${s.src}`);
      assert.equal(s.crossorigin, "anonymous", `${page}: crossorigin="anonymous" がない: ${s.src}`);
    }
  }
});

test("2 つの画面で同じ版を読む", () => {
  const [a, b] = PAGES.map((page) => externalScripts(readFileSync(join(DASHBOARD, page), "utf8")));
  assert.deepEqual(a, b);
});
