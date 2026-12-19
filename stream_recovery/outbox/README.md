# What if the ledger commits but the dispatcher never records the reply?

A $25 payment reaches the ledger. The dispatcher dies before it can mark that
request complete. The source still owes a delivery, so the next process sends
the payment again. Three interruptions turn the intended $82.50 ledger into
$157.50 when the receiver accepts every call.

[Replay the recorded trials](https://mekala27-45.github.io/stream-recovery/dual-store/) · [Inspect the results](../../docs/dual-store/results.json) · [Read the tests](../../tests/test_outbox.py)

## Run the experiment

Use Python 3.11 or newer with SQLite 3.37 or newer. From the repository root,
run any of these commands. The worker uses only the standard library.

```sh
python -m stream_recovery.outbox --scenario repeat_crash
python -m stream_recovery.outbox --check docs/dual-store/results.json
python -m unittest discover -s tests -p test_outbox.py -v
```

Without arguments the command prints the complete matrix as JSON. The check
rebuilds every trial and compares it with the saved report. It exits with 0
for a match, 1 for a difference and 2 for an input or execution error. A
reproduced failure in the naive control belongs in a matching report.

## Two independent commits

```mermaid
sequenceDiagram
    participant S as Source database
    participant D as Dispatcher
    participant L as Ledger database
    S->>S: Commit request and outbox entry
    D->>S: Read next sequence
    S-->>D: Payment ID, account and cents
    D->>L: Deliver payment
    L->>L: Commit receipt and posting
    Note over D,L: Dispatcher exits before acknowledgement
    D->>S: Restart from saved sequence
    S-->>D: Same payment
    D->>L: Retry
    L-->>D: Original result if the payload matches
    D->>S: Commit outcome, remove pending entry and advance
```

The [dispatcher](./_store.py) processes one ordered outbox. Each source
transaction creates a request and queues a reference to its immutable payload.
The receiver owns a different SQLite file and commits independently.

- **Naive** appends every arrival to the journal.
- **Idempotent** uses a write transaction and a receipt keyed by event ID.
  The first receipt commits with its posting. A matching retry records a
  duplicate and returns the original acknowledgement. A changed account or
  amount records a conflict for review and leaves the original posting intact.

The source commits the delivery outcome, outbox deletion and next offset
together. A conflict is a terminal review decision, so later requests can
continue. The receiver retains a record of each declined write.

## What reached disk?

The [harness](./lab.py) creates fresh files for each trial. A subprocess
calls `os._exit(86)` at an exact boundary. The parent reads both stores through
new connections before starting another dispatcher. The second payment is
always the crash target. Offset 1 means it will be sent again.

| Scenario | Last checkpoint at exit | Naive final balance | Idempotent final balance |
| --- | ---: | ---: | ---: |
| Clean run | No exit | $82.50 | $82.50 |
| Before ledger commit | 1 | $82.50 | $82.50 |
| After ledger commit | 1 | $107.50 | $82.50 |
| During source acknowledgement, before commit | 1 | $107.50 | $82.50 |
| After source acknowledgement commits | 2 | $82.50 | $82.50 |
| Three exits after ledger commit | 1 | $157.50 | $82.50 |
| Matching ID and payload at a new offset | No exit | $107.50 | $82.50 |
| Same ID with $99 instead of $25 | No exit | $181.50 | $82.50 |

Across 16 trials the harness forces 14 exits. The naive receiver matches the
reference in 3 of 8 scenarios and the idempotent receiver in 8 of 8. Both
receivers finish every source queue. An empty queue alone would miss all five
incorrect outcomes.

A match requires the exact five postings in order, $50.00 in account A and
$32.50 in account B, the expected source decisions and the correct conflict
count. The duplicate and conflict cases each append a sixth request. The
independent test oracle checks the per-scenario excess, checkpoint and retry
counts. A separate eight-connection test races the same ID against the receiver.

## Scope

The source and receiver run on one host with a single ordered dispatcher.
Each crash ends a real process. The lab models a lost acknowledgement at a
database boundary. It makes no network requests and measures no network
partitions, power cuts, or independent host failures. Receipts live for the
entire experiment. Removing them while retries are possible would reopen the
duplicate window. The fixed scenarios do not estimate a production failure rate.
