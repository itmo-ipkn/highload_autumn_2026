# Kafka event processing lab

The default workload answers a concrete question. If three generators produce 600 records for twelve users while the consumers repeatedly die on bad input, can the system account for every record? The expected outcome is 588 unique SQLite results, twelve dead letters for this consumer group, and a committed position past the last visible event in each partition. The audit checks those relationships using the event IDs and source offsets. Grafana records how the brokers and group behave along the way.

## Deployment and data flow

```mermaid
flowchart LR
    P["3 Rust producers"] --> E["events · partitions 0, 1, 2"]
    E --> C["events-processor · 3 Rust consumers"]
    C --> S[("SQLite results, duplicate counter, failures")]
    C --> D["events.dlt · partitions 0, 1, 2"]
    C --> O["Kafka group offsets"]
    E --> V["Rust verifier"]
    D --> V
    S --> V
    O --> V
    K["Kafka broker metadata and group offsets"] --> X["Kafka exporter"]
    X --> M[("Prometheus")]
    M --> G["Grafana"]
```

1. Compose creates the project network and named volumes. Each of the three Kafka containers starts with a stable node ID, a shared cluster ID and a different data volume. Each JVM starts with 256 MiB of heap and can grow to 384 MiB. Native memory, the filesystem cache and the optional monitoring processes use additional memory.
2. The three KRaft controllers form a quorum on port 9093. The broker API readiness check uses the internal listener on port 9092. The one-off initializer waits for all three health checks before it requests three replicas for each of the three partitions of each topic.
3. The initializer exits after both creation requests succeed. Its use of `--if-not-exists` makes subsequent starts safe for existing topics. Existing topic settings can be inspected with the commands in the README. Changing a creation flag affects newly created topics.
4. The three producer services and the replicated consumer service depend on that successful exit. They use the same application image and select different commands. Producers finish at a cumulative record target. Consumers remain in the group, and Compose restarts them after an error exit.
5. With the monitoring profile enabled, the exporter reads Kafka metadata, Prometheus scrapes the exporter over the project network, and Grafana queries Prometheus. The event write and offset commit paths work independently of monitoring.

### Addresses and ownership

| Resource | Container access | Host access or persistence |
|---|---|---|
| Broker 1 | `broker1:9092` | `127.0.0.1:19092`, volume `broker1` |
| Broker 2 | `broker2:9092` | `127.0.0.1:29092`, volume `broker2` |
| Broker 3 | `broker3:9092` | `127.0.0.1:39092`, volume `broker3` |
| Controller quorum | Each broker hostname on port 9093 | Internal to Compose |
| Result database | `/sink/events.sqlite` | Shared `sink` volume on this Docker host |
| Exporter | `kafka-exporter:9308/metrics` | Internal to Compose |
| Prometheus | `http://prometheus:9090` | Time-series history in volume `prometheus` |
| Grafana | `http://grafana:3000` | `127.0.0.1:${GRAFANA_PORT:-3000}`, volume `grafana` |

The broker host listener binds to container port 9094. Each broker advertises its own mapped host port when a client connects on that listener. This matters after bootstrap, when the client contacts the leader for a specific partition. The internal listener advertises Compose DNS names for the same reason. Volume names in the table are Compose keys. By default Docker prefixes them with the project name `hw2-kafka`.

## Source map and the ASUD conventions

The local ASUD backend places startup in `src/main.rs`, domain modules behind `src/lib.rs`, SQLite access in `src/database.rs`, schema files in `migrations/`, and tests in `src/testing/`. Its event types use Rust enums, its entry point reads typed environment settings, and its library exposes operations that take explicit dependencies. This project follows those conventions within one Rust crate. Kafka operations use synchronous librdkafka clients and SQLite transactions use rusqlite. One consumer thread can therefore finish a sink write and offset commit before its next poll.

| Path under hw-2 | Responsibility |
|---|---|
| `Cargo.toml`, `Cargo.lock` | Rust 2024 application and library. rdkafka provides Kafka clients, rusqlite includes SQLite, Serde handles the wire format, uuid generates and parses IDs, ctrlc supplies termination handling and anyhow propagates errors. The lockfile fixes the build's dependency resolution. |
| `Dockerfile`, `.dockerignore` | The build stage installs CMake and builds the locked release binary. The runtime stage copies the executable into Debian slim. The build context includes the manifests, source and SQL used at compile time. |
| `src/main.rs` | Dispatches `produce SHARD`, `consume` and `verify`. An invalid command or missing shard exits with an error. The binary remains the image entry point so the producer receives Docker's SIGTERM. |
| `src/lib.rs` | Exposes the producer, processor and verification entry points. Kafka transport, database, configuration and model helpers are internal to the library. |
| `src/config.rs`, `.env.example` | Parse producer rate, target, key mode, processing delay and pod identity. Only the producer reads producer pacing settings. The verifier also needs the cumulative target to compute expected counts. |
| `src/events.rs` | Defines the JSON fields and the three snake-case event types. Consumer decoding validates the UUID, positive sequence, SQLite integer range and object payload, then recognizes the injected poison flag. |
| `src/kafka.rs` | Configures clients, registers delivery-error logging, sets transactional producer guarantees, sends records, and reads committed partitions for recovery and audit. The scan also checks keys and DLT provenance. |
| `src/producer.rs` | Owns shard recovery, rate pacing, UUID and payload generation, ten-record transaction boundaries and signal-driven shutdown. |
| `src/processor.rs` | Owns subscription, poll timing, application delay and the choice between writing a result, recording a processing failure and quarantining a record. |
| `src/database.rs` | Owns the SQLite connection, schema initialization, result transaction, retry accounting and verifier queries. Production and in-memory test connections use the same initializer. |
| `migrations/0001_sink.sql` | Defines the existing three tables and initial counter. Rust embeds this idempotent schema at build time. Existing volume paths, table names, rows and keys survive the refactor. |
| `src/verification.rs` | Compares the retained source log, group commits, SQLite results and DLT contents. The command exits unsuccessfully on a mismatch. |
| `src/testing/mod.rs`, `src/testing/replay.rs` | Exercise the real SQLite write transaction in memory. Replay from two pods and two offsets checks first-writer metadata and duplicate accounting. The test also checks missing and malformed payloads. |
| `docker-compose.yaml` | Owns the cluster, topic initializer, application image, stable shard identities and three consumer replicas. YAML anchors share broker settings, producer settings and application startup dependencies. |
| `verify.sh` | Starts the workload and retries the audit while asynchronous generation, poison crashes and rebalances complete. Its failures mode also restarts application processes and temporarily takes broker 3 offline. |
| `monitoring/compose.yaml`, `monitoring/prometheus.yaml` | Define the optional services, pinned images, scrape target, five-second cadence and persistent metric storage. Compose resolves monitoring bind mounts relative to the included file. |
| `monitoring/grafana/provisioning/`, `monitoring/grafana/dashboards/events.json` | Provision a stable Prometheus datasource UID, a file dashboard provider and the four panel definitions. A new installation gets the dashboard at the same URL. |

## What happens to an event

Take producer 1 and its zero-based local record index `i`. Its four users are 1, 4, 7 and 10. The generator computes `user_id = 3 × (i mod 4) + 1` and `seq = floor(i / 4) + 1`. Index 0 is user 1, sequence 1. Index 4 is user 1, sequence 2. Index 49 is user 4, sequence 13 and the first poison record of this shard. Poison consumes a sequence number just like any other event. A user's sequence can therefore have a gap in the **normal-result table** even though every sequence number is present in the **source log**.

The type cycles by local index through `page_view`, `add_to_cart` and `purchase`. Each generation attempt creates a UUIDv4 and records Unix epoch milliseconds in `produced_at`. The generator's JSON payload contains its shard, chosen key mode and poison flag. Payloads in the public event model can carry additional fields. Wall-clock time describes when a record was generated. The rate limiter uses a separate monotonic clock so wall-clock adjustments do not set the pacing interval.

In `user_id` mode the UTF-8 key is the decimal user ID. The generator explicitly selects its shard partition. This makes the mapping reproducible across runs. In `none` mode the producer omits both the key and the explicit partition, giving librdkafka the partition choice. An empty key would be a different Kafka value. A consumer group orders records within a partition. Under keyless routing, the verifier gathers sequences across partitions to establish completeness.

The target is cumulative. With 200 committed records already present on a shard, setting a target of 220 creates twenty more. A restart reuses transactional ID `generator-N`, initializes transactions to fence older writers, then scans the committed history across all three partitions for its users. This also works when a previous run used keyless routing. Only successfully committed batches contribute to the resume count. This approach is appropriate for a finite retained teaching dataset. Its startup work grows with retained history, and it assumes exclusive use of the event stream by these generators for recovery and auditing.

## Storage, offset ownership and failure windows

| Durable state | Key | Contents and use |
|---|---|---|
| SQLite `results` | Canonical event UUID | User ID, sequence, first successful pod hostname, source topic, partition and absolute offset. The first insert wins. A duplicate preserves all original columns. |
| SQLite `counters` | Counter name | The `discarded_duplicates` row counts unsuccessful insert attempts caused by an existing UUID. The update commits in the same SQLite transaction as the conflict check. |
| SQLite `failures` | Source topic, partition, offset | The stored processing-error reason and attempt count, capped at three. Even an unparseable or null Kafka value has a usable source coordinate. |
| Kafka group offsets | Group, topic, partition | Position of the **next** record to read. `events-processor` treats a committed offset past the last visible source record as completion. |
| Kafka `events.dlt` | Original record key, including null | Original value and source partition. Headers hold UTF-8 error reason, source topic, decimal partition, decimal offset and group name. A null source value remains null. |

Each SQLite connection waits up to 15 seconds for a lock. A successful normal insert, or a successful duplicate-count update, precedes a synchronous Kafka offset commit. There is one in-flight application record per consumer. The next poll handles rebalance callbacks only after the preceding record's commit attempt has returned. If the member already lost ownership, a failed commit exits the worker and the new owner can replay safely. Kafka and SQLite have separate durability boundaries.

| Interruption point | What the next owner observes |
|---|---|
| Producer dies with an open batch | A read-committed consumer skips aborted work. The next producer initializes the same transactional ID and resumes from the committed count. |
| Producer receives SIGTERM with a partial batch | It stops generating, commits queued records, flushes and reports its final count. A Kafka timeout is an error exit. |
| Consumer dies during the delay or before SQLite commit | The source offset is still available. The next owner processes the record. |
| Consumer dies after SQLite commit and before Kafka commit | The next delivery encounters the existing UUID, increments the duplicate counter and can commit the source offset. |
| Poison processing fails for the first, second or third time | The consumer persists the count and exits. The restart policy and group reassignment allow any pod to receive the record again. |
| A pod receives a record with three recorded failures | It bypasses processing. In one Kafka transaction it publishes the DLT copy and submits the source offset plus one using its group metadata. |
| The DLT transaction fails before commit | Read-committed readers see no committed DLT copy from that transaction and the offset remains available. SQLite still records the exhausted attempts. |
| A broker stops | Two controllers can form a quorum. A partition with two in-sync replicas can still acknowledge writes under the configured minimum. The scripted outage specifically tests reads after processing completes. |
| The sink cannot accept writes | The consumer exits without advancing past that record. Infrastructure failures can recover on restart and do not consume a poison attempt. |

## Watching and interpreting a run

From `hw-2`, start the monitoring services first if you want a baseline before new traffic. The Grafana port defaults to 3000 on loopback. Anonymous access has the Viewer role. The Prometheus and exporter ports stay inside the Compose network.

```sh
docker compose --profile monitoring up -d kafka-exporter prometheus grafana
docker compose build consumer
./verify.sh
```

Open the provisioned dashboard. Prometheus samples every five seconds, and Grafana initially shows the last fifteen minutes. Open the dashboard before starting a slow-consumer test and extend the time range for a longer experiment. Earlier runs contribute samples only if monitoring was running at the time. [Kafka event processing dashboard](http://127.0.0.1:3000/d/hw2-events/kafka-event-processing)

| Panel | Read it during a test |
|---|---|
| Consumer lag by partition | A sustained increase means the group's committed positions are falling behind the log ends. A rebalance, the configured delay or repeated poison failures can all cause that pattern. Check consumer logs and assignments to distinguish them. |
| In-sync replicas | Expect three per topic partition when fully replicated. A broker outage can reduce this to two, the configured write minimum. Inspect all six series during recovery. |
| Source and DLT log end offsets | Source growth shows writes to each partition. DLT growth shows activity on the quarantine topic. Transaction markers occupy offsets on both logs. Use the verifier to count application events and attribute dead letters to this group. |
| Brokers in exporter metadata | Shows how many brokers the exporter most recently discovered. Metadata refresh and scraping introduce delay. A missing sample warrants checking the exporter scrape and logs. |

On the retained dataset, the exporter reported lag of one on each source partition while the application audit accounted for all 600 events. A group's last application-record commit can precede the transaction marker at the log end. This is why the pass condition examines visible record offsets. Grafana reads broker-side metrics. The verifier reads SQLite to determine sink correctness and the exact duplicate count.

### Repeatable experiments

**Pacing and backlog.** Starting from the default completed target of 200, the following adds 60 events per shard. Three producers target 60 events/s in aggregate. At 100 ms of simulated work per record, three consumers can complete at most about 30 processing attempts/s before SQLite, Kafka commits, retries and rebalances. Watch the lag rise and then drain. Keep using the new cumulative target for subsequent audits.

```sh
EVENT_RATE=20 PROCESSING_DELAY_MS=100 EVENTS_PER_PRODUCER=260 ./verify.sh
```

**Null keys.** After that run, the following adds another 40 events per shard. Producer ownership stays fixed. Partition placement is delegated to librdkafka. The audit checks null keys for these records and user-ID keys for the older ones.

```sh
KEY_MODE=none EVENTS_PER_PRODUCER=300 ./verify.sh
```

**One-broker outage and restart.** Set the target to the current cumulative total. The script restarts producer 0 and the consumers, waits for the normal audit, stops broker 3, reruns the same audit and starts broker 3 again. The exit trap also starts it if the outage audit fails. Use the panel history and Kafka's topic description to observe replication recovery. The Rust audit checks the data independently of chart sampling.

```sh
EVENTS_PER_PRODUCER=300 ./verify.sh failures
docker compose exec broker1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker1:9092 --describe --topic events
```

**Inspect a poison incident.** Use the consumer error log to find the source coordinate and the three failed attempts. Then inspect the DLT with a read-committed console consumer. On a volume retained from earlier assignments, older headerless DLT records can appear first. The Rust audit selects the records labeled for the current group.

```sh
docker compose logs consumer
docker compose exec broker1 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server broker1:9092 --topic events.dlt --from-beginning --isolation-level read_committed --property print.headers=true --property print.partition=true --property print.key=true --timeout-ms 5000
```

**Check a deployment.** Use the group command to see each member's assigned partition. Producer exit code zero is expected once its shard reaches the target. A failed `topics` service holds back dependent containers. Its log contains the broker-side topic creation error. A waiting audit prints transient mismatches until the group catches up, then reports the final totals. The wrapper retries for roughly five minutes. An intentionally very slow workload can outlast that window; rerun the verifier with the same target after processing.

```sh
docker compose --profile monitoring ps -a
docker compose logs topics producer0
docker compose exec broker1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker1:9092 --describe --group events-processor --members --verbose
docker compose run --rm --no-deps consumer verify
```

For a single audit after changing the total, pass the current target into the one-off container, for example `docker compose run --rm --no-deps -e EVENTS_PER_PRODUCER=300 consumer verify`. To stop processes while keeping Kafka, SQLite and monitoring history, use `docker compose --profile monitoring stop`. A volume reset erases the corresponding history.

The monitoring profile uses the exporter's native Kafka metrics and Grafana's file provisioning for the datasource and dashboard. [Kafka exporter metric reference](https://github.com/danielqsj/kafka_exporter) · [Grafana provisioning reference](https://grafana.com/docs/grafana/latest/administration/provisioning/)

## Build and local development

The Docker build supplies its own Rust toolchain, C/C++ compiler environment and CMake. Run `docker compose build consumer` after editing Rust or the embedded SQL. All producer and consumer definitions refer to that image tag. Recreate the services with `./verify.sh` to pick up the new image. An already completed producer target is a valid no-op, so increase the cumulative target to exercise a new generation path.

With a local Rust toolchain, CMake, make and a C/C++ compiler available, the same sources can be checked outside Docker:

```sh
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
docker compose config -q
docker compose --profile monitoring config -q
```

The `BROKERS` environment variable overrides the Rust client's bootstrap address list. Its default names resolve inside Compose. A host-side producer can use the published IPv4 listeners; it must have exclusive ownership of its shard because its transactional ID fences another instance. The consumer and verifier also require the sink database at `/sink/events.sqlite`. Running the verifier through the consumer service definition gives it the same volume and broker network as the deployed consumers.

The partition reader explicitly assigns a partition at its beginning and stops at read-committed EOF. The verifier uses these independent readers for inspection; they do not join the processing subscription or advance its offsets. It maintains UUID and per-user sequence sets, checks keyed ordering, and confirms the sink row for each ordinary record. For each generated poison event it checks the persisted attempt count, DLT source offset, parsed payload, key and nonempty error header. It then checks the consumer group's committed offset against the last visible source record. The shell wrapper returns the verifier's failure if retries expire.

The verifier's expected population comes from the finite generators. For a manual test that injects arbitrary malformed bytes, inspect the DLT headers, failed-attempt logs and group offset for those coordinates in a separate test dataset. The workload audit expects valid generator JSON on its source scan. As a result, independently injected records also affect generator restart scans. Keep the reference dataset intact when testing malformed input.

## Refactor acceptance results

| Run | Observed result |
|---|---|
| Existing deployment using its original volumes | The rebuilt application audited 600 source events, 588 SQLite results and 12 current-group dead letters with zero duplicate writes. The same audit passed with broker 3 stopped. After restart, all three brokers were healthy and each of the three group members owned one partition. |
| Separate empty cluster, then a key-mode change | Each shard first produced 13 keyed records. The first audit passed for 39 events. The next launch resumed each shard and extended it to 50 with null keys. The mixed-mode audit passed for 150 events and three dead letters. |
| Manual malformed value followed by two records with the same UUID and key | The malformed bytes at source partition 2, offset 71, appeared intact in the DLT with the decoding error and source headers. SQLite contained three failures for that coordinate. The following UUID had one result row with its first offset, 72, and the discarded duplicate counter reached one. This used the separate test cluster. |
| Monitoring | Grafana returned the provisioned dashboard and queries through its datasource returned all four panel metrics. The exporter reported three brokers and three in-sync replicas on each of the six topic partitions under healthy conditions. |
| Source checks | Formatting, locked Rust tests, Clippy with warnings treated as errors, shell syntax, both Compose configurations and the Docker release build passed. |
