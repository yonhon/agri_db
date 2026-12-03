// ダッシュボードの通しテスト。配る前のファイルを手元で配り、Chrome を画面なしで開いて、
// 本番の Supabase からデータが出るか、ページのエラーがないかを確かめる。
// 依存を増やさないため、Node の標準の部品だけで書く（field_plan の tests/e2e/browser.mjs と同じ作り）。
//
// 流し方: node --test "tests/e2e/*.test.mjs"
//   DASHBOARD_DIR  配るフォルダー（既定は dashboard/。公開のワークフローでは、名前にハッシュを付けた public/）
//   CHROME_PATH    Chrome の場所（見つからないとき）
//
// 閲覧の記録（usage_events への送信）は止める。止めないと、テストのたびに本番の利用状況の数字に入る。
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { existsSync, mkdtempSync, readFileSync, rmSync } from "node:fs";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { dirname, extname, join, normalize, resolve } from "node:path";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";

const ROOT = join(dirname(fileURLToPath(import.meta.url)), "..", "..");
const SITE = resolve(ROOT, process.env.DASHBOARD_DIR || "dashboard");
const WAIT_MS = 10000;
// Chrome の起動を待つ上限。GitHub Actions では起動に 10 秒ほどかかることがあり、10 秒では落ちた（2026-12-03）
const START_MS = 30000;
// データの取得を待つ上限。本番の Supabase から 1.5 万行ほど取るので、回線が遅いと数秒かかる
const LOAD_MS = 30000;
const POLL_MS = 100;
const BLOCKED = ["*/rest/v1/usage_events*", "*fonts.googleapis.com*", "*fonts.gstatic.com*"];
const TYPES = {
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript",
  ".css": "text/css",
  ".json": "application/json",
  ".svg": "image/svg+xml",
  ".png": "image/png",
};

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function findChrome() {
  return [
    process.env.CHROME_PATH,
    "C:/Program Files/Google/Chrome/Application/chrome.exe",
    "C:/Program Files (x86)/Google/Chrome/Application/chrome.exe",
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/usr/bin/google-chrome",
    "/usr/bin/chromium",
  ].find((path) => path && existsSync(path));
}

function serve(dir) {
  const server = createServer((request, response) => {
    const path = normalize(decodeURIComponent(new URL(request.url, "http://localhost").pathname)).replace(/^[\\/]+/, "") || "index.html";
    try {
      const body = readFileSync(join(dir, path));
      response.writeHead(200, { "content-type": TYPES[extname(path)] || "application/octet-stream", "cache-control": "no-store" });
      response.end(body);
    } catch {
      response.writeHead(404);
      response.end();
    }
  });
  return new Promise((r) => server.listen(0, "127.0.0.1", () => r(server)));
}

async function devtoolsPort(profile) {
  const file = join(profile, "DevToolsActivePort");
  for (let i = 0; i < START_MS / POLL_MS; i += 1) {
    if (existsSync(file)) {
      let port = "";
      try {
        port = readFileSync(file, "utf8").split("\n")[0].trim();
      } catch (error) {
        // Chrome が書いている途中は、Windows では開けない
        if (error.code !== "EBUSY" && error.code !== "EPERM") throw error;
      }
      if (port) return port;
    }
    await sleep(POLL_MS);
  }
  throw new Error("Chrome が起動しませんでした");
}

function connect(url) {
  const socket = new WebSocket(url);
  const waiting = new Map();
  const errors = [];
  let nextId = 1;
  socket.onmessage = ({ data }) => {
    const message = JSON.parse(data);
    if (waiting.has(message.id)) {
      waiting.get(message.id)(message);
      waiting.delete(message.id);
    } else if (message.method === "Runtime.exceptionThrown") {
      const { exception, text } = message.params.exceptionDetails;
      errors.push(exception?.description?.split("\n")[0] || text);
    }
  };
  const send = (method, params = {}) =>
    new Promise((resolveSend, reject) => {
      const id = nextId++;
      const timer = setTimeout(() => {
        waiting.delete(id);
        reject(new Error(`${method}: Chrome から返事がありませんでした`));
      }, WAIT_MS);
      waiting.set(id, (message) => {
        clearTimeout(timer);
        message.error ? reject(new Error(`${method}: ${message.error.message}`)) : resolveSend(message.result);
      });
      socket.send(JSON.stringify({ id, method, params }));
    });
  return new Promise((resolveConnect, reject) => {
    socket.onopen = () => resolveConnect({ send, errors, close: () => socket.close() });
    socket.onerror = () => reject(new Error("Chrome につながりませんでした"));
  });
}

async function pageTarget(port) {
  for (let i = 0; i < START_MS / POLL_MS; i += 1) {
    const targets = await fetch(`http://127.0.0.1:${port}/json/list`).then((r) => r.json());
    const found = targets.find((t) => t.type === "page");
    if (found) return found;
    await sleep(POLL_MS);
  }
  throw new Error("Chrome の画面が見つかりませんでした");
}

let server;
let chrome;
let profile;
let page;
let base;

before(async () => {
  const chromePath = findChrome();
  assert.ok(chromePath, "Chrome が見つかりません（CHROME_PATH で指定する）");
  assert.ok(existsSync(join(SITE, "index.html")), `${SITE} に index.html がありません`);
  server = await serve(SITE);
  base = `http://127.0.0.1:${server.address().port}/`;
  profile = mkdtempSync(join(tmpdir(), "agri-db-e2e-"));
  const args = ["--headless=new", "--remote-debugging-port=0", `--user-data-dir=${profile}`, "--no-first-run", "--window-size=1280,1000"];
  // GitHub Actions の Ubuntu では、Chrome のサンドボックスが OS の制限で起動できないことがある
  if (process.env.CI) args.push("--no-sandbox");
  chrome = spawn(chromePath, [...args, "about:blank"], { stdio: "ignore" });
  page = await connect((await pageTarget(await devtoolsPort(profile))).webSocketDebuggerUrl);
  await page.send("Page.enable");
  await page.send("Runtime.enable");
  await page.send("Network.enable");
  await page.send("Network.setBlockedURLs", { urls: BLOCKED });
});

after(() => {
  page?.close();
  chrome?.kill();
  server?.close();
  // Chrome が終わるまで消せないことがあるので、失敗しても止めない
  try {
    rmSync(profile, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
  } catch {}
});

async function statusText() {
  const { result } = await page.send("Runtime.evaluate", {
    expression: `document.getElementById("statusMessage")?.textContent || ""`,
    returnByValue: true,
  });
  return result.value;
}

// 状態の表示が「読み込み中」「取得中」でなくなるまで待つ
async function openAndWait(path) {
  page.errors.length = 0;
  await page.send("Page.navigate", { url: base + path });
  const start = Date.now();
  let text = "";
  while (Date.now() - start < LOAD_MS) {
    text = await statusText();
    if (text && !/読み込み中|取得中/.test(text)) return text;
    await sleep(POLL_MS);
  }
  throw new Error(`${path}: ${LOAD_MS / 1000} 秒たっても読み込みが終わりません（状態: ${text}）`);
}

test("ダッシュボードにデータが出て、ページのエラーがない", async () => {
  const text = await openAndWait("");
  assert.match(text, /^表示期間: .+ \| データ件数: \d+/, `状態の表示: ${text}`);
  assert.ok(Number(text.match(/データ件数: (\d+)/)[1]) > 0, `データが 0 件: ${text}`);
  assert.deepEqual(page.errors, []);
});

test("利用状況ログの画面が読み込めて、ページのエラーがない", async () => {
  const text = await openAndWait("usage-admin.html");
  assert.equal(text, "利用ログを表示中");
  assert.deepEqual(page.errors, []);
});
