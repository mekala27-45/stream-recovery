"use strict";

const modes = ["split", "atomic"];
const points = ["before_write", "after_write", "after_commit"];
const usd = new Intl.NumberFormat("en-US", { style: "currency", currency: "USD" });
const money = cents => usd.format(cents / 100);
const total = balances => Object.values(balances).reduce((sum, value) => sum + value, 0);
const key = (mode, offset, point) => [mode, offset, point].join("/");

// Only display recorded comparisons. A missing trial must never look like a success.
function indexReport({ events, expected, runs }) {
  const accounts = Object.keys(expected);
  function validBalances(balances) {
    return Object.entries(balances).every(([id, value]) =>
      accounts.includes(id) && Number.isSafeInteger(value));
  }
  if (!accounts.length || !validBalances(expected) || events.length < 2 ||
      !events.every(e => accounts.includes(e.account) && Number.isSafeInteger(e.cents) &&
        typeof e.event_id === "string" && e.event_id.length)) throw Error("Invalid stream");

  const trials = new Map();
  for (const run of runs) {
    const id = key(run.mode, run.offset, run.point);
    if (!modes.includes(run.mode) || !points.includes(run.point) ||
        !Number.isInteger(run.offset) || !events[run.offset] || trials.has(id) ||
        !Number.isInteger(run.checkpoint) || run.checkpoint < 0 || run.checkpoint > events.length ||
        run.resumed !== events.length - run.checkpoint ||
        !validBalances(run.at_crash) || !validBalances(run.recovered)) throw Error("Invalid run");
    trials.set(id, run);
  }
  if (trials.size !== events.length * modes.length * points.length) throw Error("Incomplete runs");
  return { events, accounts, expected, trials };
}

function describe(data, selection) {
  const { events, expected, trials, accounts } = data;
  const { mode, point, offset } = selection;
  const current = trials.get(key(mode, offset, point));
  const event = events[offset];
  const first = events.findIndex(e => e.event_id === event.event_id);
  const delta = total(current.recovered) - total(expected);
  const mismatch = accounts.some(id => (current.recovered[id] ?? 0) !== expected[id]);
  const values = modes.map(m => total(trials.get(key(m, offset, point)).recovered));
  let why;
  if (mismatch) {
    why = mode === "split" && point === "after_write" && delta === event.cents && first === offset
      ? "The balance reached disk before the event ID and next offset. On restart, the consumer applied the same " +
        money(Math.abs(event.cents)) + (event.cents < 0 ? " refund" : " payment") + " twice."
      : "The recovered ledger differs from the reference. Compare each account below with its expected balance.";
  } else if (first < offset) {
    why = "Offset " + first + " already saved this event ID. The duplicate delivery cannot change the balance again.";
  } else if (point === "before_write") {
    why = "The crash came before the balance changed. The consumer reads this offset again and applies the event once.";
  } else if (point === "after_commit") {
    why = "The balance, event ID and next offset all reached disk." +
      (current.resumed ? " The consumer continues with the following delivery." : " The stream ends here. Nothing remains to replay.");
  } else {
    why = "The balance change was still inside the transaction. SQLite rolled it back. The consumer replays this offset and counts the event once.";
  }
  return { current, event, first, delta, values, mismatch, why };
}

function start(data) {
  const get = id => document.getElementById(id);
  const choices = name => Array.from(document.querySelectorAll("[data-" + name + "]"));
  const defaults = { mode: "split", offset: 1, point: "after_write" };
  const state = { ...defaults };
  const offsets = get("offsets");
  data.events.forEach((event, i) => {
    const button = document.createElement("button");
    button.dataset.offset = i;
    button.textContent = i;
    button.setAttribute("aria-label", "Offset " + i + ", " + event.event_id + ", " + money(event.cents));
    offsets.append(button);
  });

  const buttons = { mode: choices("mode"), point: choices("point"), offset: choices("offset") };
  function render() {
    const { current, event, first, delta, values, mismatch, why } = describe(data, state);
    for (const [name, group] of Object.entries(buttons)) {
      for (const button of group) {
        button.setAttribute("aria-pressed", button.dataset[name] === String(state[name]));
      }
    }
    get("event").textContent = event.event_id + " · Account " + event.account;
    get("amount").textContent = money(event.cents);
    get("delivery").textContent = first === state.offset
      ? "First delivery of this " + (event.cents < 0 ? "refund" : "payment")
      : "Repeat of offset " + first + " · Same event ID";
    buttons.mode.forEach((button, i) => {
      button.querySelector("strong").textContent = money(values[i]);
    });
    get("status").closest("section").dataset.mismatch = mismatch;
    get("status").textContent = mismatch ? "Out of balance" : "Balanced";
    get("expected").textContent = money(total(data.expected));
    get("delta").textContent = (delta > 0 ? "+" : "") + money(delta);
    get("checkpoint").textContent = current.checkpoint;
    get("resumed").textContent = current.resumed;
    get("explanation").textContent = why;
    get("balances").replaceChildren(...data.accounts.map(id => {
      const row = document.createElement("tr");
      const name = document.createElement("th");
      name.scope = "row";
      name.textContent = id;
      row.append(name);
      const final = current.recovered[id] ?? 0;
      row.insertCell().textContent = money(current.at_crash[id] ?? 0);
      const cell = row.insertCell();
      cell.textContent = money(final);
      if (final !== data.expected[id]) cell.className = "diff";
      row.insertCell().textContent = money(data.expected[id]);
      return row;
    }));
    get("announcement").textContent = "Offset " + state.offset + ". " + state.mode +
      " strategy. Recovered " + money(total(current.recovered)) + ". " + why;
  }
  for (const [name, group] of Object.entries(buttons)) {
    for (const button of group) {
      button.addEventListener("click", () => {
        state[name] = name === "offset" ? Number(button.dataset[name]) : button.dataset[name];
        render();
      });
    }
  }
  get("reset").addEventListener("click", () => {
    Object.assign(state, defaults);
    render();
  });
  render();
  get("experiment").hidden = false;
  get("loading").hidden = true;
}

if (typeof module === "object") module.exports = { indexReport, describe, money };
if (typeof document !== "undefined") {
  fetch("./report.json")
    .then(response => {
      if (!response.ok) throw Error("Cannot load report");
      return response.json();
    })
    .then(indexReport)
    .then(start)
    .catch(() => {
      document.getElementById("loading").textContent =
        "The replay data is unavailable or incomplete. Open the JSON below to inspect the recorded runs.";
    });
}
