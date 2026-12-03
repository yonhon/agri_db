// Mutation testing の結果を、ファイルごとの表にする（docs/mutation-runs.md に足す行の材料）。
//   node mutation/summary.mjs    mutator の結果（mutation/report/mutation.json）
// field_plan の同じスクリプトから、StrykerJS と比べる部分（--compare）を外したもの（agri_db は StrykerJS を使わない）
import { existsSync, readFileSync } from "node:fs";
import { dirname, join, relative } from "node:path";
import { fileURLToPath } from "node:url";

const root = join(dirname(fileURLToPath(import.meta.url)), "..");
const DETECTED = ["Killed", "Timeout", "RuntimeError", "CompileError"];
const UNDETECTED = ["Survived", "NoCoverage"];

// mutation-testing-elements の形の報告を、ファイル名（root からの相対、/ 区切り）→ 変異の一覧にする
function load(path) {
  if (!existsSync(join(root, path))) {
    console.error(`結果がありません: ${path}`);
    process.exit(1);
  }
  const report = JSON.parse(readFileSync(join(root, path), "utf8"));
  return new Map(Object.entries(report.files).map(([file, data]) => [relative(root, join(root, file)).split("\\").join("/"), data.mutants]));
}

const count = (mutants, statuses) => mutants.filter((mutant) => statuses.includes(mutant.status)).length;

// 点数は、全体を回した結果のときだけ出す（--since で差分だけを回すと、ほかは Pending のままで、点数にならない）
function row(file, mutants) {
  const detected = count(mutants, DETECTED);
  const undetected = count(mutants, UNDETECTED);
  const pending = count(mutants, ["Pending"]);
  const score = pending || !(detected + undetected) ? "-" : `${((detected / (detected + undetected)) * 100).toFixed(1)}%`;
  return `| ${file} | ${score} | ${mutants.length} | ${count(mutants, ["Killed"])} | ${count(mutants, ["Timeout"])} | ${count(mutants, ["Survived"])} | ${count(mutants, ["NoCoverage"])} | ${pending} |`;
}

const mutator = load("mutation/report/mutation.json");
console.log("| ファイル | 点数 | 変異 | Killed | Timeout | Survived | NoCoverage | Pending |");
console.log("|---|---|---|---|---|---|---|---|");
for (const [file, mutants] of mutator) {
  console.log(row(file, mutants));
}
