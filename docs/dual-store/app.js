"use strict";

const stops = {
  before_sink_commit: "Before ledger commit",
  after_sink_commit: "After ledger commit",
  before_ack_commit: "Before sender commit",
  after_ack_commit: "After sender commit",
};
const extras = {
  clean: "No crash",
  repeat_crash: "Three crashes",
  duplicate: "Duplicate delivery",
  conflict: "Conflicting amount",
};
const scenarios = { ...stops, ...extras };
const modes = ["naive", "idempotent"];
const money = (cents) => (cents < 0 ? "−$" : "$") + (Math.abs(cents) / 100).toFixed(2);
const total = (balances) => balances.A + balances.B;

function check(ok) {
  if (!ok) throw new Error("Incomplete or inconsistent recovery evidence");
}

// Check the fixed experiment before narrating it. Never fill gaps with simulated runs.
function indexReport(report) {
  const { version, events, expected, runs } = report;
  const count = Object.keys(scenarios).length;
  check(version === 1 && events.length === 5 && runs.length === count * modes.length);
  const sums = { A: 0, B: 0 };
  const ids = new Set();
  for (const event of events) {
    check(typeof event.event_id === "string" && event.event_id && !ids.has(event.event_id));
    check(Object.hasOwn(sums, event.account) && Number.isSafeInteger(event.cents));
    ids.add(event.event_id);
    sums[event.account] += event.cents;
  }
  check(sums.A === expected.A && sums.B === expected.B);
  const payment = events[1];
  check(events[0].account === "A" && payment.account === "B" && payment.cents > 0);
  const pairs = new Map(Object.keys(scenarios).map((key) => [key, {}]));
  for (const run of runs) {
    const { mode, scenario, crashes, final, extra } = run;
    const pair = pairs.get(scenario);
    check(pair && modes.includes(mode) && !pair[mode]);
    const guarded = mode === "idempotent";
    const conflict = scenario === "conflict";
    const appended = conflict || scenario === "duplicate";
    if (appended) {
      check(extra?.event_id === payment.event_id && extra.account === payment.account);
      check(Number.isSafeInteger(extra.cents) && (extra.cents !== payment.cents) === conflict);
    } else check(extra === null);
    const exits = scenario === "repeat_crash" ? 3 : Number(Object.hasOwn(stops, scenario));
    check(crashes.length === exits && run.deliveries === events.length + Number(appended));
    const posted = scenario !== "before_sink_commit";
    const acked = scenario === "after_ack_commit";
    crashes.forEach((snap, i) => {
      const copies = posted ? (guarded ? 1 : i + 1) : 0;
      check(snap.checkpoint === (acked ? 2 : 1) && snap.postings === 1 + copies);
      check(snap.balances.A === events[0].cents && snap.balances.B === payment.cents * copies);
      check(snap.duplicates === (guarded ? i : 0) && snap.conflicts === 0);
    });
    const retries = posted && !acked ? exits : 0;
    const excess = guarded ? 0 : retries * payment.cents + (extra?.cents ?? 0);
    check(final.checkpoint === run.deliveries);
    check(final.balances.A === sums.A && final.balances.B === sums.B + excess);
    check(final.postings === (guarded ? events.length : run.deliveries + retries));
    check(final.duplicates === (guarded ? retries + Number(scenario === "duplicate") : 0));
    check(final.conflicts === Number(guarded && conflict));
    check(run.matches === (excess === 0));
    pair[mode] = run;
  }
  const conflict = pairs.get("conflict");
  check(conflict.naive.extra.cents === conflict.idempotent.extra.cents);
  return { pairs, payment, expected };
}

function describe(run, payment) {
  const amount = money(payment.cents);
  switch (run.scenario) {
    case "clean":
      return "The worker finishes every delivery once. Both ledgers agree with the reference.";
    case "before_sink_commit":
      return (
        "The pending ledger write rolls back on exit. The worker retries from offset 1 and posts " +
        amount +
        " once."
      );
    case "after_sink_commit":
      return (
        "The ledger has the " +
        amount +
        " payment, but the sender still points to offset 1. The worker sends it again on restart."
      );
    case "before_ack_commit":
      return "The sender updated its checkpoint but crashed before committing it. SQLite rolls back that update. The payment stays in the other database.";
    case "after_ack_commit":
      return "Both commits reached disk. The worker resumes at offset 2, past the payment already in the ledger.";
    case "repeat_crash":
      return (
        "The worker crashes three times after posting the same " +
        amount +
        " payment. The fourth attempt finally advances the checkpoint."
      );
    case "duplicate":
      return "The same ID and amount arrive at a new offset. Tracking the sender’s position alone cannot catch this repeat.";
    case "conflict":
      return (
        "The same ID arrives again for " +
        money(run.extra.cents) +
        " instead of " +
        amount +
        ". The second ledger records the conflict and keeps the original amount."
      );
  }
}

function breakdown(run, expected) {
  const end = run.final;
  const balance = total(end.balances);
  const delta = balance - total(expected);
  const label = run.matches ? "Matches" : money(Math.abs(delta)) + (delta > 0 ? " extra" : " short");
  let detail = end.postings + " postings";
  if (end.duplicates)
    detail += " · " + end.duplicates + (end.duplicates === 1 ? " repeat skipped" : " repeats skipped");
  if (end.conflicts) detail += " · 1 conflict flagged";
  return { value: money(balance), label, detail };
}

function snapshots({ naive, idempotent }) {
  const rows = (run) => [...run.crashes, run.final];
  const right = rows(idempotent);
  return rows(naive).map((snap, i) => [
    i === naive.crashes.length ? "Final" : "Crash " + (i + 1),
    snap.checkpoint,
    money(snap.balances.B),
    money(right[i].balances.B),
  ]);
}

// Align each saved checkpoint with both receivers. All bars in the selected
// scenario use the same scale, including the final snapshot.
function timeline(pair) {
  const steps = snapshots(pair);
  const series = modes.map((mode) => [...pair[mode].crashes, pair[mode].final]);
  const peak = Math.max(1, ...series.flat().map((step) => Math.abs(step.balances.B)));
  return steps.map(([name, offset], index) => {
    const [left, right] = series.map((rows) => rows[index].balances.B);
    const last = index === steps.length - 1;
    const gap = left - right;
    let note = gap
      ? "The first ledger holds " + money(Math.abs(gap)) + (gap > 0 ? " more." : " less.")
      : "The two ledgers still agree.";
    if (last && pair.idempotent.final.conflicts) note += " The changed amount was flagged.";
    if (!last && offset === 1 && right > 0) note += " The sender will retry a saved payment.";
    return { name, offset, left, right, peak, note, last };
  });
}

function row(cells) {
  const tr = document.createElement("tr");
  cells.forEach((value, i) => {
    const cell = document.createElement(i === 0 ? "th" : "td");
    if (i === 0) cell.scope = "row";
    cell.textContent = value;
    tr.append(cell);
  });
  return tr;
}

function start({ pairs, payment, expected }) {
  const get = (id) => document.getElementById(id);
  const controls = new Map();
  get("event").textContent = payment.event_id + " · " + money(payment.cents) + " → Account B";
  get("target").textContent = money(total(expected));
  get("account").textContent =
    "Account B should finish at " +
    money(expected.B) +
    ". Account A ends at " +
    money(expected.A) +
    " in both ledgers.";
  for (const [key, pair] of pairs) {
    const button = document.createElement("button");
    button.type = "button";
    const stop = Object.hasOwn(stops, key);
    if (stop) {
      const marker = document.createElement("span");
      marker.setAttribute("aria-hidden", "true");
      marker.textContent = Object.keys(stops).indexOf(key) + 1;
      button.append(marker);
    }
    button.append(scenarios[key]);
    button.addEventListener("click", () => {
      window.location.hash = key;
    });
    get(stop ? "stops" : "cases").append(button);
    const totals = modes.map((mode) => money(total(pair[mode].final.balances)));
    const entry = row([scenarios[key], ...totals]);
    get("matrix").append(entry);
    controls.set(key, { button, entry });
  }
  const matches = (mode) => [...pairs.values()].filter((pair) => pair[mode].matches).length;
  get("summary").textContent =
    "Posting every delivery matched both accounts in " +
    matches("naive") +
    " of " +
    pairs.size +
    " cases. Checking IDs matched " +
    matches("idempotent") +
    " of " +
    pairs.size +
    ". These counts describe the eight fixed scenarios.";

  function showStep(series, selected) {
    const state = series[selected];
    for (const [i, btn] of Array.from(get("steps").children).entries()) {
      btn.setAttribute("aria-pressed", String(i === selected));
    }
    get("position").textContent = "Offset " + state.offset;
    get("action").textContent = state.last
      ? "Queue empty"
      : state.offset === 1
        ? "Retry " + payment.event_id
        : "Read next payment";
    for (const side of ["left", "right"]) {
      get(side).textContent = money(state[side]);
      get(side + "-bar").style.width = (100 * Math.abs(state[side])) / state.peak + "%";
    }
    get("finding").textContent = "Account B · " + state.name + ". " + state.note;
  }

  function render() {
    const requested = window.location.hash.slice(1);
    const selected = pairs.has(requested) ? requested : "after_sink_commit";
    const pair = pairs.get(selected);
    for (const [key, { button, entry }] of controls) {
      button.setAttribute("aria-pressed", String(key === selected));
      entry.setAttribute("aria-current", String(key === selected));
    }
    get("case").textContent = scenarios[selected];
    const series = timeline(pair);
    get("steps").replaceChildren(
      ...series.map((step, index) => {
        const btn = document.createElement("button");
        btn.textContent = step.name;
        btn.addEventListener("click", () => showStep(series, index));
        return btn;
      }),
    );
    showStep(series, series.length - 1);
    const story = describe(pair.naive, payment);
    get("story").textContent = story;
    for (const mode of modes) {
      const { value, label, detail } = breakdown(pair[mode], expected);
      get(mode + "-total").textContent = value;
      get(mode + "-detail").textContent = detail;
      const badge = get(mode + "-result");
      badge.textContent = label;
      badge.classList.toggle("off", !pair[mode].matches);
    }
    get("snapshots").replaceChildren(...snapshots(pair).map(row));
    get("announcement").textContent =
      story +
      " Post every delivery " +
      get("naive-total").textContent +
      ". Check the event ID " +
      get("idempotent-total").textContent +
      ".";
  }
  window.addEventListener("hashchange", render);
  render();
  get("lab").hidden = false;
  get("loading").hidden = true;
}

if (typeof module === "object") module.exports = { indexReport, describe, breakdown, snapshots, timeline };
if (typeof document !== "undefined") {
  fetch("./results.json")
    .then((response) => {
      if (!response.ok) throw new Error("Report unavailable");
      return response.json();
    })
    .then(indexReport)
    .then(start)
    .catch(() => {
      document.getElementById("loading").textContent =
        "The replay could not verify these records. Open the recorded runs below to inspect them.";
    });
}
