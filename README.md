# share-group-benchmark

Java benchmark comparing Kafka traditional consumer groups against share groups (KIP-932).

## Build

```
gradle shadowJar
```

## Run

```
./scripts/run-all.sh
./scripts/run-one.sh beyond-partition
```

## Scenarios

- `beyond-partition` - 3 partitions, 10 consumers, IO-bound work
- `background-jobs`  - 5 partitions, mixed-duration tasks
- `hot-partition`    - 80/15/5 key skew, CPU work

## Notes

Share groups need `start()` before producing; consumer position defaults to HWM.
Allow ~8s for share session to establish before producing test records.
Explicit ack modes require `commitSync()` after each poll batch.
