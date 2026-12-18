# skystream chaos verification

- Date: 2026-12-18T09:16:11Z
- Host: Apple M2, 8 cores, Darwin 27.3.0 arm64, Docker 29.10.2

## Scenario A: ClickHouse outage

- Outage duration: 15s at 5,000 events/sec
- Produced valid: 149234
- Persisted unique: 149234
- Produced corrupt: 766
- DLQ unique in ClickHouse / Kafka: 766 / 766 (extra ClickHouse rows: 0)
- Final consumer lag: 0
- Processor restarts during recovery: 7
- Zero-loss reconciliation: **PASS**

## Scenario B: poison pills and drift storm

- Injected: 50 new-field, 50 type-mismatch, 1,000 null/valid messages, 20 malformed
- Processor ready before shutdown: ready
- Processor restarts: 0
- Persisted unique: 1100 (expected 1,100)
- DLQ rows: 20 (unique malformed: 20, Kafka: 20, expected 20)
- Drift alert rows: 3 (expected 3 aggregated signatures)

```
lat	null_spike	1
mystery	new_field	50
seen	type_mismatch	50
```

- No alert flooding and no processor crash: **PASS**
