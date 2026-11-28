# Kafka event generation and recovery

From this directory, run the following commands with Docker Compose 2.20 or later (the manifest uses Compose include). The first run builds the Rust executable and starts a finite workload. Producers exit successfully when their shards reach the default target of 200 committed events. Consumers continue polling.

```sh
docker compose build consumer
./verify.sh failures
docker compose ps -a
docker compose logs consumer
```

Use `./verify.sh` for a correctness check without deliberately interrupting services. Both modes start three producers and three members of the same consumer group. On a completed dataset, restarting a producer finds its shard complete. To repeat the generation and crash sequence from zero, first run `docker compose down -v` **only if you intend to erase this deployment's Kafka logs, group offsets and SQLite sink**. Use `docker compose stop` to preserve the data.

## Project guide and live dashboard

Read the [architecture and operations guide](docs/architecture.md) for the source map, startup dependencies, event walkthrough, crash windows, storage schema, dashboard interpretation and experiment recipes. The [configuration example](.env.example) lists the Compose controls. Shell variables work for a single run and a local .env file supplies persistent defaults.

To start the optional monitoring services, run the following from this directory. The dashboard refreshes every five seconds. [Open Kafka event processing](http://127.0.0.1:3000/d/hw2-events/kafka-event-processing).

```sh
docker compose --profile monitoring up -d kafka-exporter prometheus grafana
```

## Cluster and access

Each Kafka process serves as both a broker and a KRaft controller. The three controllers use port 9093 for their quorum. Brokers and container clients use broker1:9092, broker2:9092 and broker3:9092. Host clients bootstrap through 127.0.0.1:19092, 127.0.0.1:29092 or 127.0.0.1:39092. Each listener advertises addresses reachable from its own network so clients can follow metadata to any partition leader. The plaintext host ports bind to loopback for this local exercise.

Each broker has its own data volume and a 256–384 MiB JVM heap. The one-off topics service waits for all brokers, then creates events and events.dlt. Each topic has three partitions with three replicas per partition. Both use a minimum in-sync replica count of two so an acknowledged transactional write requires a second replica. Kafka also replicates the group offsets and transaction state. Automatic topic creation is disabled.

Inspect the actual assignments from a host Kafka installation or inside the cluster:

```sh
kafka-topics.sh --bootstrap-server 127.0.0.1:19092 --describe --topic events
docker compose exec broker1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker1:9092 --describe --topic events.dlt
```

## Event contract and producer recovery

In the default key mode, a record carries the decimal user ID as its Kafka key and a UTF-8 JSON object as its value. For example:

```json
{"event_id":"891ef6de-a86b-4be4-b0bb-80510c6b1fcd","user_id":0,"type":"page_view","seq":1,"produced_at":1795813200000,"payload":{"producer":0,"poison":false,"key_mode":"user_id"}}
```

The ID is a fresh UUIDv4. The timestamp is Unix epoch milliseconds. The event type cycles through page_view, add_to_cart and purchase. The payload is a JSON object containing the producer shard and a reproducible failure flag.

Producer N owns the four user IDs whose remainder modulo three is N. In user_id mode it writes to partition N and rotates among its four users. With the default target each user receives 50 events numbered 1 through 50. Every fiftieth record in each shard is poison, giving 12 poison records in 600.

A stable Kafka transactional ID fences a previous instance of the same shard. After initializing transactions, the producer counts its own committed records across all three partitions and resumes the deterministic sequence at that position. It commits batches of up to ten. Consumers use read_committed isolation, so interrupted batches can be regenerated without introducing visible duplicates or gaps. This recovery method assumes these topics belong to this exercise and retain its entire small dataset.

## Producer controls

| Compose variable | Default | Meaning |
|---|---|---|
| EVENT_RATE | 10 | Target events per second **per producer**, an integer from 1 to 1,000,000. The three default instances target 30 events/s together. |
| KEY_MODE | user_id | Send the decimal user ID as key. Use `none` for experiment 4.4 to send a Kafka null key and let librdkafka select the partition. |
| EVENTS_PER_PRODUCER | 200 | Cumulative committed event target per shard. Increase it to extend an existing run. |

For example, to add keyless traffic after the default run and verify it:

```sh
EVENT_RATE=5 KEY_MODE=none EVENTS_PER_PRODUCER=300 ./verify.sh
```

Each pod spaces generation using a monotonic clock. Broker latency, CPU capacity and transaction commits can reduce achieved throughput. With null keys, events from a user can reach different partitions. The verifier therefore checks sequence completeness across partitions and checks Kafka ordering for keyed records within their assigned partition. The payload records the generation mode so a single dataset can include both experiments.

Each transactional writer explicitly configures `acks=all` and `enable.idempotence=true`. Enqueue and commit errors propagate to stderr and fail the process. The delivery callback also logs asynchronous send failures with topic and partition. On SIGTERM the producer stops generating, commits its partial batch, flushes the producer, and logs the final committed count. Compose grants three minutes for shutdown. A broker outage that outlasts the Kafka timeout produces an error exit. The next launch resumes from committed records.

## Processing and failure experiments

Three replicas join `events-processor`. Each waits PROCESSING_DELAY_MS (default 10 ms) before writing a result to /sink/events.sqlite on the shared Docker volume. Each results row records the event UUID, user ID, seq, pod hostname and Kafka topic, partition and offset. An event_id primary key preserves the first successful result. If an insert conflicts, the same SQLite transaction increments the discarded_duplicates counter. SQLite serializes writers on this single host. A sink failure exits the process and leaves the source record available for replay.

Automatic offset commit and automatic offset storage are disabled. The single-threaded poll loop commits each source offset synchronously after the sink transaction. It completes the commit before polling again, including the poll that handles a rebalance, so it has no outstanding batch to flush on revocation. If ownership is already lost or a process crashes between SQLite and Kafka commits, the next owner can replay safely. The earliest reset policy reads all retained history when the group has no usable offset. On upgrade, the new group therefore populates its sink from the existing events topic.

Malformed JSON, invalid event fields, empty values and injected poison all use the same retry path. Each failed processing attempt records its reason and count by source topic, partition and offset in SQLite, then exits with an error. After three failures the next owner bypasses processing and quarantines the original bytes and key. A Kafka transaction publishes the DLT record and commits the source offset atomically. Headers error_reason, original_topic, original_partition and original_offset describe the failure. The consumer_group header distinguishes this group's dead letters from earlier deployments. Infrastructure errors leave progress uncommitted for recovery.

Run `./verify.sh` to audit the generated workload and print the discarded duplicate count. The audit checks each normal result's identity and source coordinates, the three-attempt poison counts, DLT payloads and source headers, and group progress. Run `docker compose exec broker1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server broker1:9092 --describe --group events-processor --members --verbose` to see partition assignments.

The failure script restarts a producer and the consumers, waits for the group to finish, then stops broker3 and repeats the read-side audit through the surviving brokers. An exit trap starts broker3 again if that audit fails. The experiment checks single-broker read availability after processing. The generation phase and poison crashes exercise separate recovery paths.

The Rust verifier reads each partition in Kafka order. It checks UUID uniqueness, key and shard ownership, consecutive per-user sequence numbers, supported types, timestamps and expected totals. It compares the complete ordered poison records against the DLT and checks that the processing group's committed offset is past the last visible event in every partition. Transaction control records also occupy offsets, so subtracting offsets would give an incorrect count of application events.

## Part 2 deployment measurements

The first 100 events per shard came from Part 1. With EVENT_RATE=4 and KEY_MODE=none, SIGTERM interrupted the three producers with partial transactions. Their final committed counts were 108, 108 and 109. The next launch used user_id keys and EVENT_RATE=10 and reached 200 records per shard. For the newly generated records, first-to-last generation timestamps gave 3.998–4.000 events/s per producer in the keyless run and 9.984–9.987 events/s in the keyed run. These rates measure generation over each active interval and exclude initialization and shutdown.

## Part 3 deployment measurements

The new group replayed 600 retained events. The audit located all 588 normal events in SQLite by UUID and source coordinates and matched 12 dead letters to their originals. Each poison record had three recorded failures. The live duplicate counter was zero. A separate Rust test submitted the same UUID three times, including a replay from another pod and offset. It observed one result with the original metadata and a duplicate count of two.
