import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import app from "../docs/app.js";

const report = JSON.parse(readFileSync(new URL("../docs/report.json", import.meta.url)));
const data = app.indexReport(report);
const sum = (balances) => Object.values(balances).reduce((a, b) => a + b, 0);

test("both receipts follow the recorded checkpoint and account totals in all 36 trials", () => {
  for (const run of report.runs) {
    const pair = app.receipts(data, run);
    assert.deepEqual(pair.map((r) => r.mode), ["split", "atomic"]);
    const row = pair.find((r) => r.mode === run.mode);
    assert.equal(row.saved, sum(run.at_crash));
    assert.equal(row.final, sum(run.recovered));
    assert.equal(row.replay.filter(Boolean).length, run.resumed);
    assert.equal(row.replay.indexOf(true), run.resumed ? run.checkpoint : -1);
    assert.equal(row.delta, row.final - sum(report.expected));
  }
});

test("same resume offset, different durable payment", () => {
  const [split, atomic] = app.receipts(data, { point: "after_write", offset: 1 });
  assert.deepEqual(split.replay, [false, true, true, true, true, true]);
  assert.deepEqual(split.replay, atomic.replay);
  assert.equal(split.saved - atomic.saved, 2500);
  assert.equal(split.delta, 2500);
  assert.equal(atomic.mismatch, false);
});

test("repeated refunds reduce the balance and the last commit needs no replay", () => {
  assert.equal(app.receipts(data, { point: "after_write", offset: 4 })[0].delta, -600);
  for (const row of app.receipts(data, { point: "after_commit", offset: 5 })) {
    assert.equal(row.replay.some(Boolean), false);
    assert.equal(row.mismatch, false);
  }
});
