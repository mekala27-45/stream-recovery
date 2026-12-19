import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import test from "node:test";
import { indexReport, describe, breakdown, snapshots } from "../docs/dual-store/app.js";

const load = () => JSON.parse(readFileSync(new URL("../docs/dual-store/results.json", import.meta.url)));
const { pairs, payment, expected } = indexReport(load());

test("both ledgers share the same reference for every recorded scenario", () => {
  assert.equal(pairs.size, 8);
  const rows = [...pairs.values()];
  assert.equal(rows.filter(pair => pair.naive.matches).length, 3);
  for (const { naive, idempotent } of rows) {
    assert.equal(idempotent.matches, true);
    assert.equal(breakdown(idempotent, expected).value, "$82.50");
    assert.ok(describe(naive, payment).length > 30);
  }
});

test("the two exposed commit boundaries leave the same state on disk", () => {
  const exposed = pairs.get("after_sink_commit");
  assert.deepEqual(snapshots(exposed), snapshots(pairs.get("before_ack_commit")));
  assert.deepEqual(snapshots(exposed)[0], ["Crash 1", 1, "$25.00", "$25.00"]);
  assert.equal(breakdown(exposed.naive, expected).label, "$25.00 extra");
  assert.deepEqual(snapshots(pairs.get("before_sink_commit"))[0], ["Crash 1", 1, "$0.00", "$0.00"]);
  assert.deepEqual(snapshots(pairs.get("after_ack_commit"))[0], ["Crash 1", 2, "$25.00", "$25.00"]);
});

test("repeated crashes retain all three checkpoints and a final balance", () => {
  const pair = pairs.get("repeat_crash");
  assert.deepEqual(snapshots(pair), [
    ["Crash 1", 1, "$25.00", "$25.00"],
    ["Crash 2", 1, "$50.00", "$25.00"],
    ["Crash 3", 1, "$75.00", "$25.00"],
    ["Final", 5, "$107.50", "$32.50"],
  ]);
  assert.equal(breakdown(pair.naive, expected).value, "$157.50");
  assert.match(breakdown(pair.idempotent, expected).detail, /3 repeats skipped/);
});

test("a new offset can carry a repeat or a conflicting amount", () => {
  const conflict = pairs.get("conflict");
  const duplicate = pairs.get("duplicate");
  assert.equal(snapshots(conflict).length, 1);
  assert.match(describe(conflict.naive, payment), /\$99\.00 instead of \$25\.00/);
  assert.match(breakdown(conflict.idempotent, expected).detail, /conflict flagged/);
  assert.match(breakdown(duplicate.idempotent, expected).detail, /repeat skipped/);
  assert.equal(breakdown(duplicate.naive, expected).value, "$107.50");
});

test("the dashboard refuses incomplete, duplicated or contradictory evidence", () => {
  const mutations = [
    report => report.runs.pop(),
    report => { report.runs[1] = report.runs[0]; },
    report => { report.expected.A++; },
    report => { report.runs[0].matches = false; },
    report => { report.runs.find(run => run.scenario === "repeat_crash").crashes[1].checkpoint++; },
    report => { report.runs.find(run => run.scenario === "conflict").extra.cents++; },
    report => { report.runs.find(run => run.scenario === "duplicate").final.balances.B--; },
  ];
  for (const mutate of mutations) {
    const report = load();
    mutate(report);
    assert.throws(() => indexReport(report), /inconsistent recovery evidence/);
  }
});
