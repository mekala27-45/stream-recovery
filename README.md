# StreamRecovery

**A consumer writes a $25 payment, then crashes. On restart, the ledger shows $107.50 instead of $82.50.** The payment reached disk. The record of processing it did not.

[Two databases, three crashes](https://mekala27-45.github.io/stream-recovery/dual-store/#repeat_crash) · [Single-database replay](https://mekala27-45.github.io/stream-recovery/) · [Inspect all 36 runs](docs/report.json) · [Run Kafka and Flink](integration/) · [Download the package](https://github.com/mekala27-45/stream-recovery/releases/latest) · [Check CI](https://github.com/mekala27-45/stream-recovery/actions/workflows/recovery.yml)

Start at offset 1 and switch from **Split commits** to **Atomic commit**. Then try offset 3, where the same payment arrives at a new position. Both strategies recognize the saved payment ID. At offset 4, a repeated refund makes the error go in the other direction.

Under **Restart receipts**, compare the saved totals and the offsets each worker reads on restart. At offset 1 after the balance write, both workers resume at the same place. Check which one already saved the $25 payment. Then move to **After commit** and compare the yellow segments again.

## When a single transaction cannot cover both writes

What if a separate ledger saves the payment before the sender records the reply? The [two-database experiment](stream_recovery/outbox/README.md) uses a transactional outbox, a separate SQLite ledger and a worker that exits at four different commit boundaries. A fresh process resumes from the last saved position.

[Replay three lost acknowledgements](https://mekala27-45.github.io/stream-recovery/dual-store/#repeat_crash). Each restart delivers the same $25 again. The naive receiver finishes with **$157.50**. A receiver that commits a unique event receipt and the posting in one transaction finishes with **$82.50**. When an ID returns with a different amount, the receiver records a conflict for review.

Both strategies emptied every queue. Only the final journal exposed the five failures. Across [16 synthetic trials](docs/dual-store/results.json) with 14 forced process exits, posting every delivery matched the reference in 3 of 8 cases. Checking the ID and payload matched it in 8 of 8. [The tests](tests/test_outbox.py) also send eight simultaneous copies of one payment through separate connections.

```sh
python -m stream_recovery.outbox --scenario repeat_crash
python -m stream_recovery.outbox --check docs/dual-store/results.json
```

## Did the tool finish or just send progress?

An agent can save a progress message before a tool writes to a ledger. A finished tool can also return `None`. How should the next worker distinguish those cases?

```sh
python -m stream_recovery.outbox.resume
python -m stream_recovery.outbox.resume --json
```

This [offline experiment](stream_recovery/outbox/resume.py) interrupts a worker four times in separate synthetic runs. After each exit, three restart rules receive independent SQLite copies of the same journal and ledger. A correct recovery posts the $25 payment once, passes the right input downstream and avoids repeating a completed call.

| Saved state | Trust any event | Require a non-null output | Check a completion record |
| --- | --- | --- | --- |
| Progress only | Skips the payment | Posts once | Posts once |
| Ledger committed, reply lost | Passes `None` downstream | Retries and recovers the ID | Retries and recovers the ID |
| Completed with `None` | Reuses the result | Repeats the call | Reuses the result |
| Completed with a receipt ID | Reuses the ID | Reuses the ID | Reuses the ID |

The first two journals look identical. A completion record tells the worker when to retry. The receiver's durable receipt prevents a second posting when the first request already committed. The [tests](tests/test_workflow_resume.py) count duplicate requests separately from postings.

Inspired by [SpiliosDimakopoulos's December 26 workflow report](https://github.com/google/adk-python/issues/8989). This is a standalone simulation of one fixed invocation with a new journal. It does not run ADK, migrate older histories or guarantee safe retries against arbitrary tools.

## What failed in the single-database replay?

Six synthetic deliveries contain five distinct events across two accounts. A Python worker exits abruptly at one of three points for each delivery. A new connection reads what SQLite persisted and resumes from the stored offset. An independent calculation counts each unique event once.

| Crash point | Split commits correct | Atomic commit correct |
| --- | ---: | ---: |
| Before writing the balance | 6/6 | 6/6 |
| After the balance step, before saving the ID and offset | 1/6 | 6/6 |
| After the final commit | 6/6 | 6/6 |
| **Total** | **13/18** | **18/18** |

The one surviving split case in the middle row is the duplicate at offset 3. The previous delivery already saved its ID. Every other event in that row changes the balance twice, including the $6 refund. These counts describe a fixed experiment, not a production failure rate.

## Run it locally

Use Python 3.11 or newer with SQLite 3.37 or newer. The Python replay has no third-party runtime dependencies. From the repository root, run these commands.

```sh
python -m stream_recovery examples/deliveries.json --offset 1 --mode atomic
python -m stream_recovery examples/deliveries.json --offset 1 --mode split
```

The second command intentionally exits with code 1 to flag the extra $25. Add `--point before_write` or `--point after_commit` to move the crash. The default is `after_write`. Install with `python -m pip install .` to use the `stream-recovery` command outside the checkout.

```sh
python -m stream_recovery examples/deliveries.json --check docs/report.json
python -m unittest discover -s tests -v
node --test web-tests/*.test.mjs
```

Use Node 22 for the browser logic tests. To inspect the demo locally, run `python -m http.server 8000 --bind 127.0.0.1 --directory docs` and open [localhost](http://127.0.0.1:8000/). The browser reads recorded results. It does not execute the worker.

## Where the transaction matters

```mermaid
flowchart TD
  A["Read delivery"] --> B{"Event ID already applied?"}
  B -->|Yes| C["Advance the next offset"]
  B -->|No| D{"Commit strategy"}
  D -->|Split| E["Commit balance"]
  E --> F["Commit ID and next offset"]
  D -->|Atomic| G["Commit balance, ID and next offset"]
  C --> H["Read next delivery"]
  F --> H
  G --> H
```

With split commits, a crash between the two transactions leaves the balance ahead of the checkpoint. With one transaction, SQLite either keeps all three changes or rolls them back. The [replay harness](stream_recovery/replay.py) runs a separate process for each trial. The [worker](stream_recovery/ledger.py) uses `os._exit` so application cleanup cannot hide a partial write.

### Try another input

Copy [deliveries.json](examples/deliveries.json). The array position is the offset. Each record has an `event_id`, an `account` and signed integer `cents`. A repeated ID must carry the same account and amount. Conflicting records fail validation before any write. A stored fingerprint prevents reuse of a checkpoint with a changed log or strategy.

Run `python -m stream_recovery your-log.json --matrix` to emit a fresh comparison. It launches six workers per delivery. Use small fixtures. Single runs exit with 0 for a match, 1 for a mismatch and 2 for invalid input or execution errors. Matrix generation includes both outcomes by design. The check command compares the complete result to a saved report.

## Batch recovery with SQLite WAL

Run the [batch benchmark](stream_recovery/benchmark.py) with Python 3.11 or newer.

```sh
python -m stream_recovery.benchmark
```

The benchmark generates 2,345 deliveries and commits 150 at a time. An injected exception rolls back batch 4 before commit. A new connection starts at offset 450, the first uncommitted record, and finishes at offset 2,345. The [store](stream_recovery/store.py) writes balances, event IDs, rejected records and the next offset with its watermark in one SQLite transaction.

| Expected result | Count |
| --- | ---: |
| Unique events applied | 2,000 |
| Duplicate deliveries skipped | 294 |
| Invalid amounts quarantined | 36 |
| Events over five seconds late quarantined | 15 |

The benchmark reports `exact_once_parity` when the per-account counts and sums and the total number of quarantined records match a reference calculation. [CI](.github/workflows/ci.yml) also checks the crash count and both offsets. Elapsed time and throughput depend on the machine.

The batch processor accepts nonnegative amounts and tracks a watermark per partition. The signed refund example above uses a separate schema. The standalone batch example is MIT-licensed.

## Separate Kafka and Flink test

The [Java integration test](integration/src/test/java/RecoveryTest.java) starts with a $100 sale in Kafka. Once Flink completes a checkpoint, the test publishes two refunds and a repeated sale. It fails the operator immediately after applying the first refund. The restart must restore the original balance, read that refund again and suppress the duplicate sale. The [observed run](https://github.com/mekala27-45/stream-recovery/actions/runs/50355436184) ended at **$75**.

```sh
bash integration/check.sh
```

Use Linux, Docker, JDK 17 and Maven. The script starts a loopback-only Kafka broker and stops it on exit. [See the expected trace and prerequisites](integration/README.md).

## Scope

The single-database replay assumes one writer, one fixed partition, one currency and a ledger in the same database as the checkpoint. It tests process exits, not power failure. The outbox experiment uses two independent files on one host and one dispatcher. The Flink test covers managed state and a source position on a local cluster. These tests make no claims about external payment APIs. The replay stores retain seen IDs. A long-running service would need a retention policy tied to its replay window.

Gemini proposed an initial offset-based replay. This implementation compares two commit boundaries and tracks event IDs separately so a retry at a different offset is observable.

[Apache License 2.0](LICENSE)
