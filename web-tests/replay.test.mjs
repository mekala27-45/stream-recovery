import test from "node:test";
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import replay from "../docs/app.js";

const raw = JSON.parse(readFileSync(new URL("../docs/report.json", import.meta.url), "utf8"));
const data = replay.indexReport(raw);
const select = (offset, mode = "split", point = "after_write") =>
  replay.describe(data, { mode, offset, point });

test("the same crash compares both recorded totals in integer cents", () => {
  const split = select(1);
  assert.deepEqual(split.values, [10750, 8250]);
  assert.equal(replay.money(split.delta), "$25.00");
  assert.equal(split.current.checkpoint, 1);
  assert.equal(split.current.resumed, 5);
  assert.match(split.why, /payment twice/);
  const atomic = select(1, "atomic");
  assert.deepEqual(atomic.values, split.values);
  assert.equal(atomic.mismatch, false);
  assert.equal(atomic.delta, 0);
  assert.match(atomic.why, /rolled it back/);
});

test("a repeated ID stays suppressed while the refund exposes a negative error", () => {
  const repeated = select(3);
  assert.equal(repeated.first, 1);
  assert.equal(repeated.delta, 0);
  assert.match(repeated.why, /duplicate delivery/);
  const refund = select(4);
  assert.equal(replay.money(refund.delta), "-$6.00");
  assert.match(refund.why, /refund twice/);
});

test("each selection references its exact recorded row, including end of stream", () => {
  assert.equal(raw.runs.length, 36);
  for (const row of raw.runs) {
    const result = replay.describe(data, row);
    assert.equal(result.current, row);
    assert.equal(result.mismatch, row.mode === "split" && row.point === "after_write" && row.offset !== 3);
  }
  const end = select(5, "atomic", "after_commit");
  assert.equal(end.current.resumed, 0);
  assert.match(end.why, /Nothing remains/);
});

test("incomplete or inconsistent evidence is rejected", () => {
  const missing = structuredClone(raw);
  missing.runs.pop();
  assert.throws(() => replay.indexReport(missing), /Incomplete/);
  for (const change of [{ checkpoint: -1 }, { resumed: 999 }, { recovered: { A: 1.5 } }, raw.runs[1]]) {
    const invalid = structuredClone(raw);
    Object.assign(invalid.runs[0], change);
    assert.throws(() => replay.indexReport(invalid), /Invalid/);
  }
});
