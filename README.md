# StreamRecovery

What happens if a consumer updates the balance and crashes before it records the next offset?

The [Kafka and Flink test](integration/) starts a broker, checkpoints a $100 sale, fails while processing a $15 refund and restores the operator. A second copy of the sale and a $10 refund follow. The expected final balance is $75.

Run `bash integration/check.sh` with Docker, Java 17 and Maven. [Inspect the test run](https://github.com/mekala27-45/stream-recovery/actions/workflows/recovery.yml).
