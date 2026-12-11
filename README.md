# streaming-feature-store

A real-time feature pipeline on a three-broker Kafka cluster, built and measured on one laptop: Avro events under a schema registry, a validation stage with a dead-letter queue and exactly-once transactions, sliding-window features in a single Python process, and a FastAPI read path over Redis.

```
feeder ──► e-commerce-events-feed ─┬─► Postgres sink ──► raw_events
                                   └─► validator ─┬─► validated-events ──► sliding-window consumer ──► Redis ──► FastAPI
                                                  └─► dead-letter-queue
```

The benchmark producer and consumer run against a separate topic, `e-commerce-events` (12 partitions, replication factor 3).

## Results

1. **The producer hit the GIL, and processes got past it.** One process plateaued at about 14.5k events/s. Five single-process redesigns all landed in the same 9.5–14.8k band. Six processes with two worker threads each sustain **61.7k events/s** with zero failures, clearing the 50k floor. Two workers per process is an optimum, not a coincidence: 4 × 3 gives 34.5k and 6 × 2 gives 60.9k from the same 12 threads. See the [investigation](docs/results/week1_load_test_throughput_investigation.md) and the [run](docs/results/week1_load_test_results_mp.md).
2. **Exactly-once costs latency at this rate, not throughput.** With the idempotent `acks=all` producer profile, the same 10-second run holds 61.8k events/s, and ack latency p99 rises from 129 ms to 370 ms. See the [EOS run](docs/results/week1_load_test_results_mp_eos.md).
3. **The consumer hits the same wall.** A single consumer process falls behind at 22.4k events/s. See the [consumer run](docs/results/week1_consume_results_1member.md).
4. **Schema evolution under `BACKWARD`.** The registry accepts all three drills: adding an optional field, removing a defaulted field, and promoting `int` to `long`. The first two round-trip in both directions. The promotion fails when an old consumer reads a new record ("long is not int"), which is what `BACKWARD` allows. See the [drills](docs/results/week1_schema_evolution_results.md).
5. **Long runs at the feeder's 200 events/s.** The Postgres sink wrote 574,600 rows over 48 minutes with no conflicts or failures ([sink run](docs/results/week1_postgres_sink_results.md)). The validator under transactional exactly-once processed 1,266,400 events over 1 h 45 min, with validation p99 of 201 µs ([validator run](docs/results/week2_eos_results.md)).
6. **Flink was prototyped and dropped.** The first PyFlink smoke run died in a Beam worker before any window emitted. The windows now run in one Python process with the same semantics: panes, watermarks and allowed lateness. See the [design](docs/design/week2_02_sliding_window_features_plain_consumer.md); the [PyFlink design](docs/design/week2_02_sliding_window_features.md) is kept as a record.

Each feature was built from a design doc in [`docs/design/`](docs/design/), one per PR, and each measured result is in [`docs/results/`](docs/results/).

## Layout

| Path | What it holds |
|---|---|
| `src/streaming_feature_store/` | One subpackage per stage: `producer`, `load`, `load_mp`, `consumer`, `consume`, `consume_mp`, `schemas`, `admin`, `feeder`, `sink`, `validate`, `validate_mp`, `eos`, `sliding`, `serving`. The `_mp` packages are the multi-process versions. |
| `schemas/` | The Avro schemas, including the versions used in the evolution drills. |
| `docker/` | Docker Compose for three Kafka brokers in KRaft mode, Schema Registry, Postgres 17 and Redis 7.4. |
| `scripts/` | The entry points the Makefile calls. |
| `tests/unit/`, `tests/integration/` | Unit tests need nothing running. Integration tests need the Compose stack. |
| `docs/` | Design docs, results, notes, and the blog posts as published. |

## Run it

Needs Python 3.11 or later, [uv](https://docs.astral.sh/uv/), and Docker for anything beyond the unit tests.

```bash
uv venv && make install
make test-unit                                # 1,004 tests, no Docker, about 3 minutes
make infra-up                                 # brokers, registry, Postgres, Redis
make register-schemas register-schemas-feed
make load-test-mp                             # 10 s at a 60k events/s target, multi-process
make test-integration                         # 95 tests against the running stack
```

The Makefile has a target for each stage: `pipeline-up` runs the feeder and the sink, `validator-run-eos` runs the transactional validator, and `infra-down` stops everything.

## Write-ups

- [The GIL Fingerprint: Why My Kafka Producer Stalled at 14k events/sec](https://seng-wei-chieh.hashnode.dev/the-gil-fingerprint-why-my-kafka-producer-stalled-at-14k-events-sec)
- [I Replaced a Flink Cluster With One Python Process](https://seng-wei-chieh.hashnode.dev/i-replaced-a-flink-cluster-with-one-python-process)

## Limits

- **One machine.** All three brokers share one laptop under WSL2, so replication protects against nothing physical. The numbers measure the software path, not a cluster.
- **No consumer-group number.** The committed multi-process consumer run found no backlog and consumed nothing, so only the single-consumer ceiling is claimed.
- **Serving latency is not benchmarked.** The API serves `GET /v1/features/users/{user_id}` with a p99 target under 5 ms, but the harness that would measure it is not built.
- **Not built yet:** offline features and point-in-time joins over the Postgres history, session windows, and freshness monitoring.
- **An unpublished plan.** The design docs cite a project plan, sometimes by line number. That plan is not in this repository.
