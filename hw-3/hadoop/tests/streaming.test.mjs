import { spawnSync } from "node:child_process";
import { strict as assert } from "node:assert";
import { test } from "node:test";

function run(file, input, args = []) {
  const result = spawnSync(process.execPath, [`dist/${file}.js`, ...args], {
    cwd: new URL("..", import.meta.url),
    input,
    encoding: "utf8",
  });
  assert.equal(result.status, 0, result.stderr);
  return result;
}

test("mapper skips malformed rows and reports the Hadoop counter", () => {
  const input = [
    "evt-1,1,view,2026-11-01T12:00:00Z,0.00",
    "evt-2,2,purchase,2026-11-02T12:00:00Z,12.34",
    "broken",
    "evt-3,3,purchase,2026-11-02T12:00:00Z,nope",
  ].join("\n") + "\n";
  const result = run("mapper", input);
  assert.equal(result.stdout, "view\t1,0\npurchase\t1,1234\n");
  assert.equal(result.stderr, "reporter:counter:InvalidRows,Skipped,1\n".repeat(2));
});

test("combiner output can be aggregated again without changing totals", () => {
  const input = "purchase\t1,1234\npurchase\t1,66\nview\t1,0\n";
  const combined = run("aggregate", input).stdout;
  assert.equal(combined, "purchase\t2,1300\nview\t1,0\n");
  assert.equal(run("aggregate", combined, ["--final"]).stdout,
    run("aggregate", input, ["--final"]).stdout);
  assert.equal(run("aggregate", combined, ["--final"]).stdout,
    "purchase\t2,13.00\nview\t1,0.00\n");
});
