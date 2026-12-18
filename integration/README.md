# Kafka and Flink recovery test

Run `bash integration/check.sh` from the repository root on Linux with Docker, JDK 17, Maven and port 9092 free. The script starts a temporary Kafka broker bound to loopback, creates a single-partition topic and runs JUnit against a local Flink cluster. It stops the broker on exit. The first run downloads the image and Maven dependencies.

## What the test observes

The test writes a $100 sale. A completed Flink checkpoint covering that sale triggers three more records. The operator crashes immediately after applying the first refund, before it can checkpoint that update. It has one restart available.

| Attempt | Event | Balance before | Balance after |
| --- | --- | ---: | ---: |
| 0 | Sale | $0 | $100 |
| 0 | First refund, then failure | $100 | $85 |
| 1 | First refund replayed | $100 | $85 |
| 1 | Same sale ID at a new Kafka offset | $85 | $85 |
| 1 | Second refund | $85 | $75 |

JUnit checks every row in order, the completion signal, the attempt number and Flink's restored-state flag. Seeing the first refund again checks the source position. Starting that refund at $100 checks the restored balance. Ignoring the second sale checks the restored event IDs. The trace file only records observations and cannot influence recovery.

This test covers Flink task recovery on a single machine. The fixed CSV fixture uses one account and retains every event ID. It does not cover broker loss, cross-account conflicts, state expiry or exactly-once delivery to an external sink. The Python replay and this integration test run independently.
