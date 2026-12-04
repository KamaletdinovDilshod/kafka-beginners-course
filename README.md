# Apache Kafka: From First Principles to a Deeper Understanding

## Abstract

Apache Kafka is a distributed event-streaming platform. It lets applications publish, store, and process streams of events at high throughput and with fault tolerance.

Instead of connecting every application directly to every other application, Kafka provides a durable event log between them. Producers write events to Kafka, and consumers independently read those events when they are ready. This separation makes systems easier to scale, integrate, and recover.

Kafka is commonly used for:

- communication between microservices;
- collecting application logs and metrics;
- moving data between databases and data platforms;
- real-time analytics and monitoring;
- event-driven business workflows;
- change data capture (CDC);
- stream processing.

Kafka is not just a message queue. Its defining idea is that events are appended to a persistent, ordered log and remain available according to a retention policy, even after consumers read them.

## 1. The problem Kafka solves

Imagine an online store with order, payment, inventory, shipping, notification, analytics, and fraud-detection services.

Without an event platform, the order service may need to call every other service directly. This creates tight coupling: it must know where those services are, whether they are available, and how each API works. Adding another consumer also requires changing the producer or adding another integration.

With Kafka, the order service publishes an `OrderCreated` event once. Every interested system consumes it independently:

```text
Order Service
      |
      | OrderCreated
      v
+-------------------+
| Kafka topic       |
| orders            |
+-------------------+
   |       |       |
   v       v       v
Payment  Shipping  Analytics
```

Kafka therefore provides:

- **decoupling**: producers do not need to know their consumers;
- **buffering**: consumers can continue later after temporary downtime;
- **replay**: consumers can read old events again;
- **scaling**: work can be spread across partitions and consumer instances;
- **durability**: events can be replicated across brokers.

## 2. Kafka's core building blocks

### Event or record

An event represents something that happened. A Kafka record normally contains:

- a key;
- a value;
- a timestamp;
- optional headers;
- Kafka metadata such as topic, partition, and offset.

For example:

```json
{
  "key": "order-8421",
  "value": {
    "type": "OrderCreated",
    "customerId": "customer-17",
    "total": 49.90
  }
}
```

The key is important because it usually determines the partition. Events with the same key are normally sent to the same partition, which preserves their relative order.

### Producer

A producer publishes records to Kafka. It serializes the key and value into bytes, chooses a partition, groups records into batches, and sends those batches to a broker.

The producer example in this repository is located at:

`kafka-basics/src/main/java/io/kafka/demo/wikimedia`

### Topic

A topic is a named stream of related events, such as `orders`, `payments`, or `user-activity`.

A topic is not one physical queue. It is divided into one or more partitions.

### Partition

A partition is an append-only ordered log:

```text
Partition 0: [event offset 0] [event offset 1] [event offset 2] ...
Partition 1: [event offset 0] [event offset 1] [event offset 2] ...
```

Partitions are Kafka's main unit of parallelism. Different partitions can live on different brokers and can be processed by different consumers.

Kafka guarantees ordering **within one partition**, not across an entire multi-partition topic.

### Producing records with keys

A Kafka record can contain a key in addition to its value. In the Java producer API, the key is passed as the second argument:

```java
ProducerRecord<String, String> record =
        new ProducerRecord<>("truck_positions", "truck_id_123", positionJson);

producer.send(record);
```

With the default partitioning strategy, Kafka hashes the serialized key and uses that result to select a partition. Records with the same key therefore go to the same partition:

```text
truck_id_123 --+
truck_id_123 --+--> truck_positions / partition 0
truck_id_123 --+              |
                               +--> processed in order

truck_id_345 --+
truck_id_345 --+--> truck_positions / partition 1
```

The exact partition number is calculated from the key; the producer does not normally hard-code it. Different keys may also hash to the same partition, which is normal.

Kafka hashes the serialized key bytes, not the original Java object. With Kafka 3.9's built-in partitioning logic and `partitioner.ignore.keys=false` (the default), the calculation is conceptually:

```text
partition = toPositive(murmur2(serializedKeyBytes)) % numberOfPartitions
```

The modulo divisor is the full `numberOfPartitions`, not `numberOfPartitions - 1`; valid results are already `0` through `numberOfPartitions - 1`. Because hashing uses serialized bytes, producers that serialize logically identical keys differently are not guaranteed to select the same partition.

The useful guarantee is:

```text
same topic + same serialized key + same partition count
                         => same partition
                         => partition ordering for that key
```

For example, using `truckId` as the key keeps all location updates for one truck in one ordered partition. Other trucks may be handled in parallel by other partitions and consumers.

Keys also determine the destination broker indirectly:

1. The key selects a partition.
2. Kafka metadata identifies the broker that currently leads that partition.
3. The producer sends the record directly to that leader broker.

```text
Producer record
key = truck_id_123
        |
        | key hash selects partition 0
        v
Topic: truck_positions / partition 0
        |
        | metadata lookup
        v
Broker currently leading partition 0
```

Important caveats:

- “Same key, same partition” applies when using the same key serializer and compatible/default partitioning logic.
- Increasing a topic's partition count can remap keys, so future records for a key may move to a different partition.
- Ordering applies only within a partition and follows the order in which Kafka successfully appends the records.
- A custom partitioner or an explicitly supplied partition can override normal key-based selection.
- A `null` key does not provide key-based affinity; the producer distributes unkeyed records according to its configured partitioning behavior.

The Wikimedia producer currently constructs `new ProducerRecord<>(topic, data)`, so its key is `null`. Its records therefore use Kafka's unkeyed partition-selection behavior; if events for the same Wikimedia entity must remain ordered together, the producer would need to extract a stable field such as a page or domain identifier and use it as the record key.

Choose a key that matches the entity whose events must remain ordered, such as `orderId`, `customerId`, `accountId`, or `truckId`. Avoid a key that sends most traffic to one partition, because that creates a hot partition and limits parallelism.

### Offset

An offset is the position of a record inside a partition. It is unique only within that partition.

The pair below identifies a record's position:

```text
(partition, offset)
```

Consumers use offsets to track progress. Because reading does not delete a record, a consumer can reset its offset and replay earlier events.

### Broker and cluster

A broker is a Kafka server. Multiple brokers form a Kafka cluster.

Each partition has one leader replica and may have follower replicas on other brokers. Producers and consumers communicate with the leader. Followers copy the leader's data and can help the cluster recover if a broker fails.

### Connecting to Kafka when there are multiple brokers

Kafka clients use the `bootstrap.servers` setting to make their initial connection to a cluster. The value is a comma-separated list of broker addresses:

```java
properties.setProperty(
        "bootstrap.servers",
        "kafka-1.example.com:9092,kafka-2.example.com:9092,kafka-3.example.com:9092"
);
```

The client does **not** have to know which broker leads each partition, and it does not remain pinned to the first broker in this list. The connection process is:

1. The client tries one of the listed bootstrap brokers.
2. That broker returns cluster metadata containing all brokers, topics, partitions, and partition leaders.
3. The client opens direct connections to the brokers it actually needs.
4. The client refreshes metadata when leaders or broker availability change.

For example, if partition leaders are distributed like this:

```text
orders partition 0 -> broker 1
orders partition 1 -> broker 2
orders partition 2 -> broker 3
```

the producer sends each record directly to the broker leading its selected partition. A consumer also fetches records directly from the appropriate partition leaders. Leader placement may change after a failure or reassignment, and clients discover the new leaders through refreshed metadata.

The bootstrap list should contain two or three brokers for resilience. It does not need to contain every broker because any available broker can return metadata for the whole cluster. Listing only one broker works, but the client cannot bootstrap while that broker is unavailable, even if the rest of the cluster is healthy.

```text
Application
    |
    | bootstrap using any reachable address
    v
+----------+     returns cluster metadata
| Broker 1 | --------------------------------+
+----------+                                 |
                                             v
                                    +------------------+
                                    | Kafka client     |
                                    | metadata cache   |
                                    +------------------+
                                       |      |      |
                          direct I/O   v      v      v
                                  Broker 1 Broker 2 Broker 3
```

Important connection details:

- Use addresses that are reachable from the application's network.
- Each broker's `advertised.listeners` must publish a hostname and port that clients can resolve and reach. A client may successfully contact a bootstrap address and still fail afterward if the metadata contains `localhost`, an internal container name, or another unreachable address.
- The KRaft controller listener is for Kafka's internal metadata quorum; normal producers and consumers connect to a broker client listener instead.
- Security settings must match the listener, such as `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, or `SASL_SSL`.
- A normal network load balancer is not a substitute for correct broker addresses in metadata. Kafka clients use metadata to connect to individual brokers.

In this repository, both producer examples use:

```java
properties.setProperty("bootstrap.servers", "127.0.0.1:9092");
```

That is correct for a single local broker. For a local three-broker cluster, it could look like:

```java
properties.setProperty(
        "bootstrap.servers",
        "127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094"
);
```

The broker addresses provide entry points to one logical Kafka cluster. Do not mix brokers from unrelated clusters in the same `bootstrap.servers` list.

### Consumer

A consumer subscribes to one or more topics and polls Kafka for records. It deserializes the bytes and performs application-specific work.

### Consumer group

Consumers that share a group ID cooperate as one logical subscriber. Kafka assigns each partition to at most one consumer in that group at a time.

If a topic has three partitions:

- one consumer can process all three;
- three consumers can process one partition each;
- a fourth consumer in the same group will be idle until an assignment changes.

Different groups receive the same events independently. For example, a shipping group and an analytics group can both read every order event.

### Graceful consumer shutdown

A Kafka consumer normally spends most of its lifetime inside a polling loop. The application should respond cleanly when it receives a termination signal, such as `Ctrl+C`, a container stop, or a service shutdown.

A graceful shutdown should:

- interrupt a blocking or long-running `poll()` call;
- stop fetching new records;
- finish the polling loop on the consumer's own thread;
- close the consumer so it releases client resources and applies the configured membership behavior;
- release network connections and other resources;
- handle offsets according to the application's commit strategy.

`KafkaConsumer` is not thread-safe, so a shutdown hook should not call ordinary consumer methods such as `close()` while the polling thread is using the consumer. The special `wakeup()` method is designed to be called safely from another thread.

```java
KafkaConsumer<String, String> consumer = new KafkaConsumer<>(properties);

// The JVM runs this hook when the process receives a termination signal.
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    log.info("Shutdown signal received");
    consumer.wakeup();
}));

try {
    consumer.subscribe(List.of("orders"));

    while (true) {
        ConsumerRecords<String, String> records =
                consumer.poll(Duration.ofMillis(500));

        for (ConsumerRecord<String, String> record : records) {
            log.info(
                    "key={}, value={}, partition={}, offset={}",
                    record.key(),
                    record.value(),
                    record.partition(),
                    record.offset()
            );
        }
    }
} catch (WakeupException e) {
    // Expected only when wakeup() is used to request shutdown.
    log.info("Consumer wakeup requested");
} catch (Exception e) {
    log.error("Unexpected consumer failure", e);
} finally {
    consumer.close();
    log.info("Consumer closed gracefully");
}
```

The shutdown sequence is:

```text
Operating system / container sends termination signal
                         |
                         v
JVM shutdown hook calls consumer.wakeup()
                         |
                         v
poll() throws WakeupException on the consumer thread
                         |
                         v
finally block calls consumer.close()
                         |
                         v
client resources are released; group membership is handled
according to dynamic or static membership configuration
```

Important details:

- `WakeupException` is expected during this shutdown flow, but it should not hide an unexpected wakeup caused by an application bug.
- Keep all normal `KafkaConsumer` operations on the consumer thread. Use `wakeup()` only to signal that thread from the shutdown hook.
- For a normal dynamic member, `close()` informs the group coordinator that the consumer is leaving, which can make partition reassignment faster than waiting for a session timeout. A static member behaves differently: its membership and assignment are normally retained until it rejoins or its session expires.
- If automatic offset commits are enabled, closing may perform the final automatic commit. If manual commits are used, explicitly decide when to call `commitSync()` after successful processing; `close()` is not a substitute for a manual commit strategy.
- If record processing takes a long time, the application must decide whether to finish the current record, stop immediately, or enforce a shutdown timeout.
- In production code, log the `WakeupException` as a normal shutdown event rather than as an application failure.

## 3. How one event moves through Kafka

1. The producer creates a record with a topic, optional key, and value.
2. Serializers convert the key and value into byte arrays.
3. The partitioner chooses a partition. A key is commonly hashed so the same key goes to the same partition.
4. The producer batches records and sends them to the broker that leads the selected partition.
5. The broker appends the record to the partition log and assigns its offset.
6. Follower replicas copy the record, according to the topic's replication configuration.
7. A consumer polls the partition and processes the record.
8. The consumer commits an offset to record its progress.

This repository's callback producer logs the topic, partition, offset, and timestamp returned by Kafka:

`kafka-basics/src/main/java/io/kafka/demo/wikimedia`

That metadata is the observable result of steps 3 through 5.

## 4. Deep dive: durability and acknowledgements

Producer durability is controlled partly by the `acks` setting:

- `acks=0`: the producer does not wait for confirmation; lowest latency, highest risk of loss;
- `acks=1`: the partition leader confirms the write;
- `acks=all`: all required in-sync replicas must confirm the write.

Important related settings include:

- `replication.factor`: how many replicas of a partition exist;
- `min.insync.replicas`: the minimum in-sync replicas required for a successful durable write when using `acks=all`;
- `enable.idempotence`: prevents duplicate writes caused by producer retries within an idempotent producer session.

A common durable configuration is `acks=all`, replication factor `3`, and `min.insync.replicas=2`. Exact values depend on the system's availability and durability requirements.

### What if there are not enough in-sync replicas?

`min.insync.replicas` is enforced by the partition leader when the producer uses `acks=all` (also written as `acks=-1`). The leader counts as one member of the in-sync replica set (ISR).

For a partition with replication factor `3` and `min.insync.replicas=2`:

- if all three replicas are in sync, the leader accepts the write and waits for the current ISR to replicate it;
- if only the leader and one follower are in sync, the leader can still accept the write;
- if only the leader is in sync, the leader rejects the write because the ISR count is below `2`.

Depending on when the ISR becomes insufficient, the producer receives `NotEnoughReplicasException` or `NotEnoughReplicasAfterAppendException`. These errors are retriable: the producer retries while its retry and delivery-timeout configuration permits. The send succeeds if enough replicas recover in time; otherwise it ultimately fails and the producer callback or returned future receives the exception.

This behavior deliberately trades availability for durability. Kafka refuses the write rather than acknowledge a record that does not meet the configured replica-safety requirement. With `acks=1`, the leader acknowledges after its own local write and does not use `min.insync.replicas` to wait for followers.

### Producer retries

The producer automatically retries potentially transient failures, such as a temporary leader election, a recoverable network failure, or `NotEnoughReplicasException`. It does not retry permanent errors indefinitely.

Important producer settings in Kafka 3.9 are:

- `retries`: the maximum retry count, defaulting to `2147483647` (`Integer.MAX_VALUE`);
- `retry.backoff.ms`: the initial delay before retrying a failed request, defaulting to `100` ms;
- `retry.backoff.max.ms`: the maximum retry delay, defaulting to `1000` ms; repeated failures use exponential backoff with jitter up to this value;
- `delivery.timeout.ms`: the overall time limit for delivering a record, defaulting to `120000` ms (2 minutes).

Although the default retry count is very large, retries do not continue forever. A record fails when it encounters a non-retriable error, exhausts the configured retries, or reaches `delivery.timeout.ms`. Modern Kafka applications should generally leave `retries` at its default and use `delivery.timeout.ms` to control the total delivery window.

After a final failure, `send()` reports the exception through its callback or returned future. The application must decide whether to log the failure, persist the record elsewhere, send it to a dead-letter topic, or retry at the application level. Merely logging the exception means that record is lost from this pipeline.

### Retries, ordering, and idempotence

Kafka guarantees record ordering only within a partition. With the default partitioner, records carrying the same key are normally routed to the same partition, so retry-induced reordering can break an application's key-based ordering assumptions.

If idempotence is disabled, retries combined with more than one in-flight request can reorder batches. For example:

1. batch A is sent first but fails temporarily;
2. batch B is sent afterward and succeeds while A is waiting to retry;
3. batch A succeeds on retry and is appended after B.

`max.in.flight.requests.per.connection` controls how many unacknowledged requests the producer can send concurrently to one broker. Its default is `5`. Without idempotence, setting it to `1` prevents this retry reordering because the producer cannot send B until A completes, but the reduced concurrency can lower throughput.

Kafka 3.9 enables `enable.idempotence=true` by default when the other settings are compatible. The producer assigns sequence numbers so the broker can reject duplicate retry attempts and preserve ordering with up to five in-flight requests per connection. Idempotence requires `acks=all`, `retries` greater than `0`, and `max.in.flight.requests.per.connection` less than or equal to `5`.

No explicit setting is required for a normal Kafka 3.9 producer, but an application can make the requirement clear:

```java
properties.setProperty(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
```

With compatible defaults, the effective configuration is `acks=all`, `retries=2147483647`, and `max.in.flight.requests.per.connection=5`. The full configuration name includes `.per.connection`; `max.in.flight.requests` is not the producer property name.

Explicitly enabling idempotence is also a useful safety check. If the application simultaneously supplies an incompatible setting, such as `acks=1` or more than five in-flight requests, producer construction fails with `ConfigException`. If idempotence is left implicit, an incompatible explicit setting can instead cause Kafka to disable idempotence.

#### How an idempotent producer prevents retry duplicates

Without idempotence, the producer can encounter an ambiguous result:

1. the producer sends a batch;
2. the broker successfully appends it to the partition log;
3. the acknowledgement is lost because of a network failure;
4. the producer cannot know that the first attempt succeeded, so it retries;
5. the broker can append the same records again, creating duplicates.

With idempotence enabled, Kafka assigns the producer a producer ID and the producer attaches an increasing sequence number to each batch for each partition. The broker tracks the accepted sequence numbers. If an acknowledgement is lost and the same batch is retried, the broker recognizes its producer ID and sequence number and does not append a second copy.

The word "append" is important here: the diagram's "commit" means that the broker stored the record in the partition log. It is not a consumer offset commit and is not, by itself, a Kafka transaction.

Idempotence protects against duplicates created by producer retries during the producer session; it does not make an entire multi-step business operation exactly-once. Kafka transactions or application-level idempotency may still be needed for broader workflows.

It also cannot deduplicate an application that intentionally calls `send()` twice with the same business event. Those are two distinct producer operations with different sequence numbers. Likewise, ordinary producer idempotence does not make writes across multiple partitions atomic; use Kafka transactions when several writes must either all succeed or all abort.

### Producer timeout lifecycle

Several producer timeouts cover different stages of a send; they are not interchangeable:

1. `max.block.ms` limits how long the calling thread can block inside `send()` while waiting for metadata or free producer-buffer space. Its Kafka 3.9 default is `60000` ms.
2. `linger.ms` allows a record to wait briefly for more records so the producer can form a larger batch. Its Kafka 3.9 default is `0` ms.
3. `request.timeout.ms` limits how long the producer waits for a broker response to one request. Its default is `30000` ms. A timed-out request can be retried if the error is retriable and delivery time remains.
4. `retry.backoff.ms` and `retry.backoff.max.ms` control the delays between retry attempts.
5. `delivery.timeout.ms` is the overall upper bound for completing delivery after `send()` has accepted the record. It includes time waiting in a batch, sending requests, waiting for acknowledgements, and retrying. Its default is `120000` ms, which is 2 minutes.

`delivery.timeout.ms` must be greater than or equal to `linger.ms + request.timeout.ms`. Retry attempts and their backoff delays must fit within the remaining delivery window; a huge `retries` value cannot extend that deadline. The time spent blocked inside `send()` under `max.block.ms` is separate from `delivery.timeout.ms`.

If delivery cannot complete before the deadline, the record fails with a timeout exception through the callback or future. In this repository's Wikimedia handler, that final failure is logged by the callback passed to `kafkaProducer.send(...)`.

#### Buffer backpressure: `buffer.memory` and `max.block.ms`

`KafkaProducer.send()` is normally asynchronous: it serializes the record, chooses a partition, appends the record to an in-memory batch, and returns a future. A background sender thread later transmits the batch to Kafka.

`buffer.memory` controls the approximate total bytes available for producer-side record buffering. Its Kafka 3.9 default is `33554432` bytes (32 MiB). It is not a strict limit on all producer memory because compression buffers, in-flight requests, and other bookkeeping use additional memory.

If records arrive faster than the sender can deliver them, the buffer can run out of free space. The calling thread then waits for space instead of returning immediately. A slow, unavailable, or overloaded broker can cause this indirectly because completed batches are not drained from the producer quickly enough.

`max.block.ms`, defaulting to `60000` ms, limits the combined time `send()` may wait for:

- topic and partition metadata to become available;
- enough producer-buffer memory to append the record.

If the producer still cannot make progress before that deadline, `send()` fails synchronously with a timeout/buffer-exhaustion exception. Time spent in user-provided serializers or a custom partitioner is not counted against this limit. This is separate from `delivery.timeout.ms`, which governs a record after the producer has accepted it into the delivery pipeline.

Increasing `buffer.memory` can absorb a temporary traffic spike but does not fix a broker that remains unavailable or an application that continually produces faster than Kafka can accept data. Sustained buffer exhaustion is a backpressure signal: investigate broker health, network throughput, producer rate, batching, compression, and acknowledgement settings before merely increasing the buffer.

### Producer batching: `linger.ms` and `batch.size`

The producer groups records destined for the same partition into batches. A produce request sent to a broker can carry several batches, normally one for each partition on that broker that has data ready. Batching reduces request overhead and usually improves throughput, broker efficiency, and compression ratio.

Two settings control when a partition batch becomes ready:

- `batch.size` is the target upper bound for one uncompressed partition batch, measured in bytes. The Kafka 3.9 default is `16384` bytes (16 KiB). A full batch is eligible to send immediately; `batch.size=0` disables batching. A very large value can waste producer buffer memory.
- `linger.ms` is the maximum extra time to wait for a not-yet-full batch so more records can join it. The Kafka 3.9 default is `0` ms. For example, `linger.ms=5` can reduce the number of small requests, but may add up to roughly 5 ms of batching delay when traffic is light.

The producer sends when the batch reaches `batch.size` or the `linger.ms` deadline is reached, whichever happens first. Under heavy traffic, batches may fill naturally even with `linger.ms=0`, so batching still occurs.

Example tuning:

```java
properties.setProperty(ProducerConfig.LINGER_MS_CONFIG, "5");
properties.setProperty(ProducerConfig.BATCH_SIZE_CONFIG, "32768");
```

`max.in.flight.requests.per.connection` is related to request concurrency, not batch construction. Its default of `5` permits up to five unacknowledged produce requests on a broker connection; one request can contain batches for multiple partitions. Increasing batch size or linger can improve throughput and compression, but the correct values depend on message rate, latency goals, available memory, and payload size.

### Producer compression

Kafka producers can compress record batches before sending them to brokers. This is especially useful for repetitive text formats such as JSON: it can reduce network traffic, broker disk usage, and replication traffic at the cost of producer CPU and sometimes additional batching latency.

Enable compression with `compression.type`:

```java
properties.setProperty(ProducerConfig.COMPRESSION_TYPE_CONFIG, "zstd");
```

Typical benefits include:

- smaller produce requests and fewer bytes transferred over the network;
- potentially lower network latency and higher throughput when bandwidth is the bottleneck;
- smaller replicated batches and reduced broker-to-broker replication traffic;
- lower Kafka log-storage usage when the broker preserves the producer's codec.

The costs include:

- producer CPU for compression;
- consumer CPU for decompression;
- possible broker CPU for decompression and recompression when broker or topic policy forces a different codec;
- possible extra latency when `linger.ms` is increased to create larger batches.

Compression ratio is data- and codec-dependent. Repetitive JSON may compress very well, but a fixed claim such as "4x smaller" is not guaranteed, and already compressed or encrypted payloads may gain little.

Kafka 3.9 supports:

- `none`: no compression and the producer default;
- `gzip`: typically strong compression but higher CPU cost;
- `snappy`: prioritizes speed with a moderate compression ratio;
- `lz4`: fast compression and decompression with a moderate ratio;
- `zstd`: generally a strong balance of compression ratio and speed.

Compression operates on a whole producer batch rather than independently on each record. Larger batches usually compress better because the codec can exploit repetition across multiple records. Therefore, `batch.size`, `linger.ms`, message rate, and compression should be tuned together: waiting longer may form larger and more compressible batches, but it may also increase latency.

#### Broker and topic compression policy

The broker-level `compression.type` supplies the default final codec for topics, and an individual topic can override that setting. Kafka 3.9 accepts these topic-level values:

- `producer` (default): preserve the codec chosen by each producer and store the batch without forcing a different codec;
- `uncompressed`: store batches without compression, decompressing producer-compressed data when necessary;
- `gzip`, `snappy`, `lz4`, or `zstd`: store batches with the selected codec.

The producer and topic settings use the same property name but different no-compression values: producers use `none`, whereas broker/topic configuration uses `uncompressed`.

When a topic forces a codec that differs from the producer's codec, the broker must decompress and recompress the batch. This standardizes the on-disk format but consumes broker CPU and can increase write latency. Keeping the topic setting at `producer` normally avoids this recompression cost. Consumers inspect each batch's codec and decompress it automatically, so application code does not need codec-specific logic.

Compression is workload-dependent. Measure throughput, latency, CPU usage, and compression ratio with representative data before choosing a codec. For JSON event streams, `lz4` or `zstd` are common starting points rather than universal answers.

Replication is not a backup by itself. Accidental deletion or a bad event can be replicated too, so critical data still needs a recovery strategy.

## 5. Deep dive: delivery semantics

Kafka systems are usually described using three delivery models.

### At most once

With **at-most-once delivery**, each event is processed either zero times or one time. The consumer commits its progress **before** it performs the work. Once that offset is committed, Kafka considers the records consumed even if the application crashes before processing them.

The sequence is:

```text
poll records at offsets 0-9
          |
          v
commit offset 10
          |
          v
process offsets 0-9
```

If the consumer crashes after committing offset `10` but while processing offset `4`, a replacement consumer starts at offset `10`. Records `4` through `9` are not retried and their work may be lost. The same applies when processing throws an exception: because the batch was already committed, restarting the consumer does not recover the unfinished records.

A deliberate at-most-once consumer disables automatic commits and commits the positions returned by `poll()` before processing the batch:

```java
properties.setProperty("enable.auto.commit", "false");

while (true) {
    ConsumerRecords<String, String> records =
            consumer.poll(Duration.ofMillis(500));

    if (records.isEmpty()) {
        continue;
    }

    // Commit the next offsets before performing any side effects.
    consumer.commitSync();

    for (ConsumerRecord<String, String> record : records) {
        process(record);
    }
}
```

If `commitSync()` fails, the loop must not process that batch as at-most-once work; otherwise the records could be processed and later delivered again from the older committed offsets. Committing a whole batch before processing also increases the possible loss window: a failure on the first record can cause the rest of that already-committed batch to be skipped. Committing each record before processing narrows that window but requires more commit requests and reduces throughput.

Automatic committing is a poor way to express this guarantee because its timing is driven by calls to `poll()` and the commit interval. Explicit manual commits make the ordering—commit first, process second—clear.

At-most-once delivery is appropriate only when avoiding duplicates matters more than avoiding loss, such as some best-effort metrics, telemetry, or non-critical monitoring data. It is usually unsuitable for payments, orders, inventory changes, or other business events that must not disappear.

### At least once

An event is processed one or more times. Progress is committed after processing. If processing succeeds but the consumer crashes before committing, the event will be read again.

This is common and reliable, but consumers should be idempotent. Processing the same event twice should not create an incorrect result.

### At most once versus at least once

The key difference is **when the consumer commits its offset relative to processing**:

| Question | At most once | At least once |
|---|---|---|
| When is the offset committed? | Before processing | After successful processing |
| How many times may a record be processed? | Zero or one | One or more |
| What happens after a crash? | Already-committed but unfinished records may be skipped | Successfully processed but uncommitted records are delivered again |
| Main risk | Data loss | Duplicate processing |
| Application priority | Avoid duplicates, even if some work is lost | Avoid loss, even if some work is repeated |
| Consumer design | Accepts that failed work may not be retried | Makes processing idempotent or deduplicates records |

The same crash produces opposite results depending on the ordering:

```text
At most once:
commit offset -> process record -> crash
                                  ^
record is not retried; unfinished work may be lost

At least once:
process record -> crash -> commit offset
                  ^
offset was not committed; record is delivered again
```

For example, suppose a consumer writes an order event to a database and then crashes. With at-least-once processing, Kafka redelivers the event because its offset was not committed. The database write may therefore happen twice unless the operation is idempotent. With at-most-once processing, the offset was committed first, so Kafka does not redeliver the event; however, if the crash occurred before the database write completed, that order update is lost.

Neither choice is universally better. At-least-once is the usual choice for important business data because duplicates can often be detected or made harmless, while missing an event may be impossible to recover. At-most-once fits best-effort data where an occasional loss is acceptable and repeating an action would be worse.

### Exactly once

Kafka supports transactions and exactly-once processing for specific Kafka-to-Kafka workflows. This does not automatically make every external side effect exactly once. Writing to a database, charging a card, or calling an HTTP API requires coordination or an idempotency strategy in that external system.

## 6. Deep dive: ordering

Kafka's ordering guarantee stops at the partition boundary.

Suppose all events for `order-8421` use that order ID as their key:

```text
OrderCreated -> PaymentApproved -> OrderShipped
```

Because the same key normally maps to the same partition, a consumer sees those events in partition order.

Ordering can still be affected by application behavior. For example, a consumer that hands records to an unordered worker pool may finish later records before earlier ones. Good partition-key design and careful processing are therefore both necessary.

Choosing too few partitions limits parallelism. Choosing too many increases metadata, file, replication, and rebalance overhead. Partition count is an architectural decision, not just a tuning knob.

## 7. Deep dive: consumer offsets and rebalancing

Kafka stores committed consumer positions in an internal topic. A consumer group can resume from its last committed offsets after a restart.

### Automatic offset commit behavior

Kafka tracks two related positions for each consumer-group partition:

- the **current position** is the next offset the running consumer will fetch;
- the **committed offset** is the next offset a restarted or newly assigned consumer will fetch.

If a consumer has successfully handled records at offsets `0` through `9`, it commits offset `10`, because `10` is the next record to consume:

```text
processed records: 0 1 2 3 4 5 6 7 8 9
committed offset:                         10
```

The Java consumer can manage commits automatically:

```java
properties.setProperty("enable.auto.commit", "true");
properties.setProperty("auto.commit.interval.ms", "5000");
```

In Kafka 3.9, automatic committing is enabled by default and the default interval is five seconds. The interval is not an independent wall-clock timer that guarantees a commit at exactly every fifth second. Consumer activity through `poll()` drives auto-commit: when another poll occurs after the interval has elapsed, the consumer can commit the offsets represented by its consumed position.

A safe single-threaded loop looks like this:

```java
while (true) {
    ConsumerRecords<String, String> records =
            consumer.poll(Duration.ofMillis(500));

    for (ConsumerRecord<String, String> record : records) {
        process(record); // Finish every record before calling poll() again.
    }
}
```

The timing can be visualized as:

```text
poll() returns offsets 0-9
          |
          v
application finishes processing all ten records
          |
          v
auto.commit.interval.ms has elapsed
          |
          v
next poll() allows the consumer to commit offset 10
```

This can provide **at-least-once processing** under an important condition: finish every record returned by a poll before the next `poll()` call and before closing the consumer.

There is still a duplicate-processing window:

```text
process offsets 0-9 successfully
          |
          | process crashes before the next auto-commit
          v
restart from an older committed offset -> some records are processed again
```

The dangerous case is calling `poll()` again while records from the previous poll are still being processed, especially after handing them to asynchronous worker threads:

```text
poll() returns offsets 0-9
          |
          | work is still incomplete
          v
next poll() commits position 10
          |
          | process crashes
          v
restart begins at offset 10 -> unfinished records below 10 may be skipped
```

Therefore, auto-commit does not automatically guarantee at-least-once behavior. It provides that behavior only when processing is completed before a subsequent poll or close can commit the corresponding position.

Prefer manual commits when processing is asynchronous, takes unpredictable amounts of time, or performs important external side effects:

```java
properties.setProperty("enable.auto.commit", "false");

while (true) {
    ConsumerRecords<String, String> records =
            consumer.poll(Duration.ofMillis(500));

    for (ConsumerRecord<String, String> record : records) {
        process(record);
    }

    consumer.commitSync(); // Commit only after successful processing.
}
```

Manual commits provide control over when Kafka considers records consumed, but they do not magically create exactly-once external side effects. A crash after the external operation succeeds but before the offset commit can still cause the operation to run again. Consumers should use idempotency or coordinate the side effect and offset when stronger guarantees are required.

### Consumer offset reset behavior

`auto.offset.reset` tells Kafka where to start when a consumer group has no valid committed offset for a partition.

Kafka 3.9 supports three values:

- `earliest`: read from the oldest record that Kafka still has;
- `latest`: ignore existing records and wait for new ones;
- `none`: fail if Kafka cannot find a committed offset.

```java
properties.setProperty("auto.offset.reset", "earliest");
```

For example, assume a partition contains offsets `0` through `99` and a new consumer group starts:

```text
earliest -> starts at 0
latest   -> starts at 100 and waits for the next record
none     -> throws an exception
```

The important part is that this setting is only a fallback. If the group already committed offset `42`, the consumer starts at `42` regardless of whether the reset setting is `earliest` or `latest`.

```text
valid committed offset exists -> use it
no valid committed offset     -> use auto.offset.reset
```

A committed offset can become invalid when old records are deleted by retention. If Kafka now keeps offsets `60` through `99`, but the group committed offset `42`, then:

- `earliest` starts at `60`;
- `latest` starts at `100`;
- `none` fails.

`earliest` does not always mean offset `0`. It means the earliest offset that is still available.

Changing this setting does not reset an existing consumer group. To replay data, use a new `group.id`, reset the group's offsets with `kafka-consumer-groups.sh`, or explicitly call `seek()`:

```java
consumer.seek(partition, 10L);
consumer.seekToBeginning(List.of(partition));
consumer.seekToEnd(List.of(partition));
```

The partition must already be assigned before calling these methods. `seek()` changes the current consumer position, but it does not save that position as a committed offset.

Offset reset and offset commit are separate ideas:

```text
auto.offset.reset  -> where to start when no valid offset exists
offset commit      -> where to continue after a restart or rebalance
```

Kafka 3.9 accepts `earliest`, `latest`, and `none`. Do not use reset values from newer Kafka versions in this project without upgrading the client.

### Consumer offset commit strategies

An offset commit strategy answers two questions:

1. **When should progress be committed?** Before processing, after every record, after a batch, periodically, during a rebalance, or as part of a transaction.
2. **How should it be committed?** Automatically, synchronously, asynchronously, or transactionally.

The appropriate strategy depends on the required delivery semantics, processing cost, throughput, and acceptable replay window.

| Strategy | Commit timing | Main advantage | Main tradeoff |
|---|---|---|---|
| Automatic commit | Periodically as polling advances | Minimal application code | Commit timing is indirect and unsafe with unfinished asynchronous work |
| Synchronous batch commit | After a processed poll batch | Simple failure handling and clear at-least-once behavior | Blocks while Kafka acknowledges the commit |
| Asynchronous batch commit | After a processed poll batch | Higher throughput because processing does not wait for the commit | Failures require callback handling and careful offset ordering |
| Hybrid async/sync | Async during normal processing; sync during shutdown or revocation | Good throughput with a stronger final commit attempt | More lifecycle and error-handling logic |
| Per-record commit | After each successfully processed record | Small replay window | Many commit requests and lower throughput |
| Per-partition/contiguous commit | After the highest continuously completed offset in each partition | Works with uneven or parallel processing | Requires explicit progress tracking |
| Transactional offset commit | Atomically with Kafka output records | Exactly-once Kafka-to-Kafka processing | Additional transaction cost and complexity; does not include arbitrary external systems |

#### Synchronous commits with `commitSync()`

`commitSync()` blocks until the commit succeeds, an unrecoverable error occurs, or the configured timeout expires. It is the clearest manual strategy when correctness and simple error handling matter more than the latency of each commit.

```java
properties.setProperty("enable.auto.commit", "false");

while (true) {
    ConsumerRecords<String, String> records =
            consumer.poll(Duration.ofMillis(500));

    for (ConsumerRecord<String, String> record : records) {
        process(record);
    }

    if (!records.isEmpty()) {
        consumer.commitSync();
    }
}
```

This is an at-least-once batch strategy: all records are processed before the offsets returned by the poll are committed. A crash after processing but before `commitSync()` succeeds causes some or all of that batch to be read again.

#### Asynchronous commits with `commitAsync()`

`commitAsync()` sends the commit without blocking the processing loop. Always provide a callback if commit failures matter; without one, asynchronous commit errors are discarded.

```java
consumer.commitAsync((offsets, exception) -> {
    if (exception != null) {
        log.error("Offset commit failed for {}", offsets, exception);
    }
});
```

Kafka sends multiple asynchronous commits and invokes their callbacks in invocation order. Even so, do not blindly retry an old failed offset from a callback: a newer offset may already have succeeded, and a manual retry of the older value could move the committed position backward. Record the failure, stop the consumer when correctness requires it, or let a later commit advance the position.

Asynchronous commits reduce blocking, but they do not change the delivery guarantee. Committing after successful processing still gives at-least-once behavior; committing before processing gives at-most-once behavior.

#### Hybrid asynchronous and synchronous commits

A common throughput-oriented pattern uses `commitAsync()` while processing normally and `commitSync()` at controlled lifecycle boundaries:

```java
try {
    while (true) {
        ConsumerRecords<String, String> records =
                consumer.poll(Duration.ofMillis(500));

        for (ConsumerRecord<String, String> record : records) {
            process(record);
        }

        if (!records.isEmpty()) {
            consumer.commitAsync((offsets, exception) -> {
                if (exception != null) {
                    log.error("Asynchronous commit failed for {}", offsets, exception);
                }
            });
        }
    }
} finally {
    consumer.commitSync();
    consumer.close();
}
```

A synchronous commit waits for callbacks from earlier asynchronous commits before it returns. The final commit should represent only successfully completed work; do not use it to commit a batch that is still being processed.

#### Commit frequency: per record, per batch, or periodically

Commit frequency controls the tradeoff between commit overhead and the amount of work that may be replayed:

- **Per record:** commit `record.offset() + 1` after processing each record. This minimizes duplicate work after a crash but adds a network round trip for every record when using `commitSync()`.
- **Per poll batch:** process every record returned by `poll()` and commit once. This is simple and efficient, but the entire uncommitted part of the batch can be replayed.
- **Every N records or T seconds:** track successfully processed offsets and commit periodically. This provides a configurable balance between throughput and replay size.

The committed value is always the **next** offset to consume:

```java
TopicPartition partition =
        new TopicPartition(record.topic(), record.partition());

Map<TopicPartition, OffsetAndMetadata> offsets = Map.of(
        partition,
        new OffsetAndMetadata(record.offset() + 1)
);

consumer.commitSync(offsets);
```

#### Per-partition commits and parallel processing

A poll can return records from several partitions. When processing speeds differ, committing the consumer's complete position can skip unfinished work. Track progress separately for each partition and commit only the highest **contiguous** successfully processed offset:

```text
partition 0: offsets 10, 11, 12 completed -> commit 13
partition 1: offsets 20, 21 completed; 22 still running -> commit 22
```

Never commit offset `23` for partition 1 until offset `22` has completed, even if offset `23` finishes first. Otherwise, a crash can cause the unfinished offset `22` to be skipped after restart.

`KafkaConsumer` is not thread-safe. Keep polling and committing on the consumer thread, collect completion information from workers through a thread-safe handoff, and pause partitions when necessary to prevent unbounded in-flight work.

#### Commits during rebalancing and shutdown

When using manual commits, a rebalance can transfer a partition before the next normal commit. A `ConsumerRebalanceListener` should stop or drain work for revoked partitions and synchronously commit their successfully processed offsets in `onPartitionsRevoked()`.

With cooperative rebalancing, the callback may contain only the partitions that are actually moving, so commit and clean up only those partitions. `onPartitionsLost()` is different: the consumer may no longer own those partitions, so it may be too late to commit their offsets safely.

During graceful shutdown, stop accepting new work, finish or cancel the current work according to the application's policy, commit only completed offsets, and then close the consumer. Closing the consumer is not a replacement for an explicit manual commit decision.

#### Transactional commits

For Kafka-to-Kafka processing, a transactional producer can write output records and include the consumed offsets in the same Kafka transaction. Use the producer's transaction APIs and `sendOffsetsToTransaction()` instead of a separate consumer `commitSync()`. Either the output records and offsets are committed together, or neither is committed. Downstream consumers must use `isolation.level=read_committed` to avoid seeing aborted transactional records.

Transactions do not automatically include database writes, HTTP requests, emails, or other external side effects. Those operations still require idempotency, deduplication, an outbox/inbox pattern, or another coordination mechanism.

As a practical default, use manual synchronous batch commits after successful processing. Move to asynchronous or per-partition tracking only when measurements or concurrency requirements justify the additional complexity.

### Advanced: manual assignment and external offsets

Some applications need more control than Kafka's normal group-managed offset storage provides. They may need to:

- assign specific partitions to specific application instances at startup;
- restore positions from a database rather than Kafka's `__consumer_offsets` topic;
- store processing results and offsets in the same database transaction;
- preserve partition-local state on a particular machine;
- implement custom ownership, failover, or replay rules.

Two Kafka APIs have different responsibilities:

- `assign()` selects the partitions that a consumer owns;
- `seek()` changes the next offset that the consumer will read from an already assigned partition.

Therefore, manual startup normally uses **`assign()` followed by `seek()`**, not `seek()` alone.

There are two distinct architectures. They cannot be mixed on the same consumer:

| Architecture | Partition owner | Rebalances | How database offsets are restored |
|---|---|---|---|
| `assign()` + `seek()` | The application | No Kafka group rebalances | Load after `assign()`, then call `seek()` |
| `subscribe()` + `ConsumerRebalanceListener` | Kafka's group coordinator | Yes | Load and call `seek()` in `onPartitionsAssigned()` |

Kafka does not allow a consumer to use manual `assign()` and group-managed `subscribe()` at the same time. Call `unsubscribe()` before switching modes, although applications should normally choose one model and keep it consistent.

#### Modeling offsets in a database

Store one row for each logical consumer group, topic, and partition. Store the **next offset to consume**, not the last processed offset:

```sql
CREATE TABLE consumer_offsets (
    consumer_group VARCHAR(255) NOT NULL,
    topic          VARCHAR(255) NOT NULL,
    partition_id   INTEGER      NOT NULL,
    next_offset    BIGINT       NOT NULL,
    owner_id       VARCHAR(255),
    lease_version  BIGINT       NOT NULL DEFAULT 0,
    updated_at     TIMESTAMP    NOT NULL,
    PRIMARY KEY (consumer_group, topic, partition_id)
);
```

For example, after successfully processing offset `41`, persist `next_offset = 42`.

The `owner_id` and `lease_version` fields are useful when several instances can take ownership of a partition. A new owner increments or replaces the lease version, and database updates from an older owner are rejected. This **fencing** prevents a paused or disconnected consumer from overwriting progress written by the partition's new owner.

If record processing changes data in the same database, update the business data and `consumer_offsets` row in one database transaction:

```text
begin database transaction
        |
        +--> apply business change
        |
        +--> save next_offset
        |
commit database transaction
```

A crash before the commit saves neither change. A successful commit saves both. This can provide an exactly-once database effect for that transaction. It does not make unrelated HTTP calls, emails, or writes to other systems atomic.

#### Option 1: manual `assign()` and `seek()`

Use manual assignment when the application already knows which partitions each instance must own and does not want Kafka to redistribute them automatically.

```java
properties.setProperty("enable.auto.commit", "false");

TopicPartition partition0 = new TopicPartition("orders", 0);
TopicPartition partition1 = new TopicPartition("orders", 1);
List<TopicPartition> partitions = List.of(partition0, partition1);

consumer.assign(partitions);

for (TopicPartition partition : partitions) {
    OptionalLong nextOffset = offsetStore.load(
            "orders-service",
            partition.topic(),
            partition.partition()
    );

    if (nextOffset.isPresent()) {
        consumer.seek(partition, nextOffset.getAsLong());
    } else {
        consumer.seekToBeginning(List.of(partition));
    }
}

while (true) {
    ConsumerRecords<String, String> records =
            consumer.poll(Duration.ofMillis(500));

    for (ConsumerRecord<String, String> record : records) {
        database.inTransaction(() -> {
            process(record);
            offsetStore.save(
                    "orders-service",
                    record.topic(),
                    record.partition(),
                    record.offset() + 1
            );
        });
    }
}
```

Manual assignment disables Kafka's group coordination for those partitions. Adding or removing another consumer does not trigger a rebalance, a failed consumer's partitions are not automatically transferred, and `ConsumerRebalanceListener` is not invoked. The application or its deployment platform must handle:

- ensuring that two live instances do not own the same partition;
- assigning newly created partitions;
- detecting failed owners and transferring their partitions;
- fencing the previous owner before the replacement starts;
- balancing partitions when instances are added or removed.

This model is useful when partition ownership is tied to local state or is controlled by a separate scheduler. It is usually unnecessary for ordinary stateless consumers.

#### Option 2: `subscribe()` with external offsets

Use `subscribe()` when Kafka should continue distributing partitions across the consumer group, but offsets must be stored in a database. A `ConsumerRebalanceListener` connects Kafka's assignment lifecycle to the external offset store:

```java
properties.setProperty("enable.auto.commit", "false");

Map<TopicPartition, Long> processedOffsets = new HashMap<>();

consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        for (TopicPartition partition : partitions) {
            OptionalLong nextOffset = offsetStore.load(
                    "orders-service",
                    partition.topic(),
                    partition.partition()
            );

            if (nextOffset.isPresent()) {
                consumer.seek(partition, nextOffset.getAsLong());
            }
        }
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        finishInFlightWork(partitions);
        offsetStore.saveAllCompleted(partitions, processedOffsets);
        partitions.forEach(processedOffsets::remove);
    }

    @Override
    public void onPartitionsLost(Collection<TopicPartition> partitions) {
        // Ownership may already belong to another consumer. Do not write stale
        // offsets unless the database uses a valid fencing token.
        partitions.forEach(processedOffsets::remove);
    }
});
```

The listener callbacks run on the consumer thread as part of `poll()`. Keep them bounded and do not perform unbounded waits. If records are processed by worker threads, stop dispatching work for revoked partitions, wait only according to a defined timeout, and persist the highest contiguous completed offset per partition.

Do not wait until a rebalance to save progress. A process can crash without receiving `onPartitionsRevoked()`, so persist completed offsets regularly during normal processing as well. The callback is the final graceful handoff opportunity, not the primary persistence mechanism.

Important callback behavior:

- `onPartitionsAssigned()` loads each newly assigned partition's database offset and calls `seek()` before normal fetching continues.
- `onPartitionsRevoked()` finishes or stops work and persists completed progress before ownership moves under normal conditions.
- `onPartitionsLost()` means ownership may already have moved; writing an unfenced offset could overwrite progress from the new owner.

#### Choosing between the two models

Prefer Kafka-managed `subscribe()` with Kafka-managed offsets for most consumers. Add a `ConsumerRebalanceListener` when the consumer maintains partition-specific state or external offsets.

Choose `subscribe()` with database offsets when Kafka should handle scaling and failover but the application needs offsets coordinated with database state.

Choose `assign()` with database offsets only when the application has a separate, reliable partition-ownership system and deliberately accepts responsibility for balancing, failure detection, fencing, and newly added partitions.

Official references: [Kafka 3.9 consumer configuration](https://kafka.apache.org/39/generated/consumer_config.html), [Kafka 3.9 `KafkaConsumer` API](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html), [Kafka 3.9 `ConsumerRebalanceListener` API](https://kafka.apache.org/39/javadoc/org/apache/kafka/clients/consumer/ConsumerRebalanceListener.html), and [Kafka 3.9 basic operations](https://kafka.apache.org/39/operations/basic-kafka-operations/).

### Controlling consumer liveness

Consumers using group-managed `subscribe()` communicate with a **consumer group coordinator**, which is a broker responsible for tracking the group's members and coordinating partition assignments. Kafka uses two related mechanisms to decide whether a consumer is still healthy:

| Mechanism | Main setting | What it detects |
|---|---|---|
| Heartbeats | `session.timeout.ms` | A consumer process that has crashed, lost its network connection, or can no longer communicate with the coordinator |
| Poll progress | `max.poll.interval.ms` | An application that is still running but is taking too long to call `poll()` again |

The consumer sends periodic heartbeats to the coordinator. If the coordinator receives no heartbeat before `session.timeout.ms` expires, it removes the consumer from the group and starts a rebalance so another consumer can take over its partitions. With the classic consumer group protocol, `heartbeat.interval.ms` controls how frequently the client sends these heartbeats and must be shorter than the session timeout.

Heartbeats alone are not enough. A background heartbeat thread could remain alive while the application thread is stuck processing a record forever. Kafka therefore also requires the application to call `poll()` within `max.poll.interval.ms`. If a dynamic consumer exceeds this interval, Kafka treats it as no longer making progress and reassigns its partitions.

```text
consumer application
    |-- poll() progress --------------------------|
    |                                             v
    |                                      max.poll.interval.ms
    |
    |-- heartbeat --> consumer group coordinator
                           |
                           v
                    session.timeout.ms
```

These timers answer different questions:

- **Heartbeats:** “Can Kafka still communicate with this consumer?”
- **Polling:** “Is the consumer application still processing records and returning to `poll()`?”

The duration passed to `poll(Duration)` is not `max.poll.interval.ms`. The duration only limits how long that individual call may wait for records; `max.poll.interval.ms` limits the time between successive calls to `poll()`.

If record processing can take a long time, applications can reduce the number of records returned per call with `max.poll.records`, move controlled work to worker threads while continuing to poll safely, or increase `max.poll.interval.ms` to match the real worst-case processing time. The consumer must not simply increase timeouts without considering how much longer failure detection and partition takeover will then take.

### Consumer group rebalancing

A **consumer-group rebalance** is the process of changing which consumer owns each topic partition. The partition data does not physically move between consumers; only the group assignment changes.

Within one consumer group, a partition is assigned to at most one consumer at a time. One consumer can own multiple partitions:

```text
Before consumer 2 joins:

partition 0 --+
partition 1 --+--> consumer 1
partition 2 --+

After consumer 2 joins and the group rebalances:

partition 0 ------> consumer 1
partition 1 ------> consumer 2
partition 2 ------> consumer 2
```

The exact distribution depends on the configured partition assignment strategy. Kafka coordinates the group, calculates an assignment, and delivers that assignment to its members.

A rebalance happens when Kafka needs to reassign partitions, for example when:

- a consumer joins or leaves a group;
- a consumer stops sending heartbeats;
- a consumer exceeds the allowed interval between `poll()` calls;
- a consumer changes its topic subscription;
- an administrator adds partitions to a subscribed topic.

A typical rebalance proceeds like this:

1. A membership or topic change triggers the rebalance.
2. Consumers stop or reduce processing while assignments are coordinated, depending on the rebalance protocol.
3. Partitions are revoked from their previous consumers when necessary.
4. Kafka produces a new partition assignment.
5. Consumers receive their partitions and resume from the relevant offsets.

The new owner normally continues from the last committed offset. If the previous consumer processed records but did not commit their offsets before losing the partition, the new owner may process those records again. Consumers should therefore be prepared for duplicate delivery.

Applications can observe assignment changes with `ConsumerRebalanceListener`:

```java
consumer.subscribe(List.of("orders"), new ConsumerRebalanceListener() {
    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        log.info("Partitions revoked: {}", partitions);
        // With manual offset management, commit successfully processed
        // offsets and release partition-specific state here when appropriate.
    }

    @Override
    public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
        log.info("Partitions assigned: {}", partitions);
        // Initialize partition-specific state if the application has any.
    }
});
```

`onPartitionsRevoked` and `onPartitionsAssigned` run as part of consumer polling, so their work runs on the consumer thread. Keep these callbacks reliable and reasonably fast.

During reassignment, processing may pause. Long processing times, unstable consumers, or frequent deployments can cause repeated rebalances and reduce throughput.

### Eager versus cooperative rebalancing

In an **eager rebalance**, every consumer first gives up all of its partitions. The group then calculates and installs a complete new assignment, even when only one partition actually needs to move.

```text
Stable group:
consumer 1 -> partitions 0, 1
consumer 2 -> partitions 2, 3

Eager rebalance starts:
consumer 1 -> no partitions
consumer 2 -> no partitions
              processing pauses

New assignment:
consumer 1 -> partitions 0, 1
consumer 2 -> partition 2
consumer 3 -> partition 3
```

This is often described as a **stop-the-world** rebalance because the entire group temporarily stops consuming while all assignments are revoked and redistributed. The approach is simple and gives the coordinator a clean starting point, but a large group can experience a noticeable pause.

In a **cooperative rebalance**, consumers keep partitions that do not need to move. Only affected partitions are revoked and transferred, potentially over multiple rebalance rounds.

| Behavior | Eager rebalance | Cooperative rebalance |
|---|---|---|
| Initial revocation | Every consumer revokes every partition | Consumers revoke only partitions that must move |
| Processing impact | Whole group may pause | Unaffected partitions can continue processing |
| Assignment process | One complete reassignment | Incremental reassignment may require multiple rounds |
| Common client assignors | `RangeAssignor`, `RoundRobinAssignor`, `StickyAssignor` | `CooperativeStickyAssignor` |
| Operational tradeoff | Simpler, but potentially disruptive | Less disruption, but a more involved transition |

For the classic Java consumer group protocol, cooperative sticky assignment can be configured with:

```java
properties.setProperty(
        "partition.assignment.strategy",
        "org.apache.kafka.clients.consumer.CooperativeStickyAssignor"
);
```

The word **sticky** means the assignor tries to preserve existing assignments while still balancing partitions. Keeping assignments stable reduces unnecessary partition movement and the cost of rebuilding partition-local state.

Changing a running group from an eager assignor to a cooperative assignor requires a compatible rolling migration. All consumers in a group must use compatible assignment strategies during the transition; changing one instance independently can cause assignment conflicts or failed rebalances. A common migration uses an intermediate configuration that supports both the previous assignor and `CooperativeStickyAssignor`, rolls the entire group, and only then removes the previous assignor in a later roll.

Eager rebalancing is not inherently incorrect. It may be perfectly acceptable for small groups, infrequent deployments, short processing pauses, or applications without expensive partition-local state. Cooperative rebalancing becomes more valuable as group size, rebalance frequency, or state-restoration cost increases.

### Static group membership

By default, consumers are **dynamic members**. Kafka gives a dynamic consumer a generated member identity when it joins. If the process restarts, Kafka can see the restarted process as a different member, which may trigger a rebalance even when it is replacing the same application instance.

Static membership gives an application instance a stable identity through `group.instance.id`:

```java
properties.setProperty("group.id", "orders-service");
properties.setProperty("group.instance.id", "orders-consumer-1");
properties.setProperty("session.timeout.ms", "60000");
```

Each running consumer in the group must use a different, non-empty `group.instance.id`:

```text
orders-consumer-1 -> consumer instance 1
orders-consumer-2 -> consumer instance 2
orders-consumer-3 -> consumer instance 3
```

Do not generate a new random value on every startup; that would defeat the purpose of stable identity. Good IDs come from stable deployment identities, such as a StatefulSet pod name, a fixed host/slot name, or another durable instance identifier. Two live consumers must never share the same instance ID; Kafka fences the duplicate instance.

Static membership is useful during a short restart:

```text
1. orders-consumer-1 owns partitions 0 and 1
2. The process becomes unavailable
3. Kafka reserves its membership and assignment
4. It restarts with group.instance.id=orders-consumer-1
5. It rejoins before session.timeout.ms expires
6. It can recover the retained assignment without a full group rebalance
```

If the instance does not return before the session timeout, Kafka removes it and reassigns its partitions:

```text
static member unavailable
          |
          | returns before session timeout
          +------------------------------> retains/reclaims assignment
          |
          | session timeout expires
          +------------------------------> member removed -> rebalance
```

This creates an explicit tradeoff:

| Shorter session timeout | Longer session timeout |
|---|---|
| Faster recovery from a real failure | More time for a restarting instance to return without a rebalance |
| More sensitive to temporary interruptions | Partitions can remain unavailable longer after a permanent failure |

Static members also receive special treatment when they exceed `max.poll.interval.ms`: Kafka stops their heartbeats, but their partitions are not immediately reassigned. Reassignment waits for the session timeout. This gives the stable instance a recovery window, but it can delay failover.

Static membership does not eliminate every rebalance. A rebalance can still happen when:

- a genuinely new member joins;
- a static member remains unavailable beyond the session timeout;
- an administrator explicitly removes a member;
- topic subscriptions or available partitions change;
- another group-level change requires a new assignment.

Static membership and cooperative rebalancing solve different problems and can be used together:

- **static membership** gives each consumer a stable identity and avoids unnecessary rebalances during short restarts;
- **cooperative rebalancing** reduces disruption when a rebalance really is necessary by moving only affected partitions.

For static members, shutdown behavior is deliberately different from ordinary dynamic membership. A normal shutdown does not immediately make Kafka forget the static member; this allows a quick restart with the same `group.instance.id` to recover its assignment. If the instance is being permanently removed or the application is scaling down, operators may need to remove that static member explicitly rather than waiting for a long session timeout.

Official references: [Kafka 3.9 consumer configuration](https://kafka.apache.org/39/generated/consumer_config.html) and [KIP-345: static membership](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/87300241/KIP-345%2BIntroduce%2Bstatic%2Bmembership%2Bprotocol%2Bto%2Breduce%2Bconsumer%2Brebalances).

Ways to reduce rebalance disruption include:

- closing dynamic consumers gracefully so the group does not wait for a session timeout, while deliberately planning timeout or administrative removal behavior for static members;
- calling `poll()` often enough and setting `max.poll.interval.ms` for the real processing time;
- avoiding slow network calls directly inside the poll loop unless their timing is controlled;
- using cooperative rebalancing when supported and appropriate, so partitions can move incrementally instead of revoking every assignment at once;
- using static group membership for stable application instances when operationally appropriate;
- avoiding unnecessary consumer restarts and subscription changes.

Do not confuse a **consumer-group rebalance** with a **broker partition reassignment**:

- consumer rebalance changes which consumer processes a partition;
- broker reassignment changes which brokers store that partition's replicas.

Offset commits should match the processing guarantee:

- committing before work risks loss;
- committing after work may cause duplicates;
- committing offsets for a batch requires knowing which records completed successfully.

## 8. Deep dive: retention and log compaction

Kafka separates consumption from deletion. Records remain based on topic policy, not on whether a consumer read them.

Two important cleanup strategies are:

- **time/size retention**: old log segments are deleted after a configured duration or when size limits are reached;
- **log compaction**: Kafka keeps the latest value for each key over time, which is useful for reconstructing current state.

A compacted topic is still a log, not a normal key-value database. Compaction runs asynchronously, and older values may remain until cleanup occurs. A record with a key and a `null` value acts as a tombstone for that key.

## 9. Kafka ecosystem

Kafka's surrounding tools cover more than basic production and consumption:

- **Kafka Connect** moves data between Kafka and external systems using source and sink connectors;
- **Kafka Streams** is a Java library for stateful and stateless stream processing;
- **Schema Registry-style systems** manage event schemas and compatibility, often with Avro, Protobuf, or JSON Schema;
- **CDC connectors** publish database row changes as events;
- **monitoring tools** track broker health, throughput, consumer lag, replication, and storage.

### Kafka Connect architecture

Kafka Connect moves data between Kafka and external systems without requiring us to write a producer or consumer for every integration.

```text
source system -> source connector -> Kafka topic -> sink connector -> sink system
```

Following the flow in the diagram:

1. A source connector reads data from a system such as PostgreSQL, MongoDB, an API, or a file.
2. Its source tasks produce that data to Kafka topics.
3. Sink tasks consume records from Kafka topics.
4. The sink connector writes those records to a target such as Elasticsearch, MySQL, S3, or Redis.

The Connect cluster and the Kafka cluster are separate. Kafka brokers store the records. Connect workers run the connector code that moves them.

The main parts are:

- **Worker:** a running Kafka Connect process. It provides the REST API, loads plugins, and runs connector tasks.
- **Connector:** the configuration for one integration. It decides what work needs to be done.
- **Task:** the part that actually reads or writes records. A connector can create several tasks for parallelism.
- **Plugin:** the connector implementation installed on every worker that may run it.

```text
Connect cluster
  worker 1 -> source task 0, sink task 1
  worker 2 -> source task 1
  worker 3 -> sink task 0
```

If a worker fails in distributed mode, Connect moves its connectors and tasks to the remaining workers. Adding workers gives the cluster more capacity, but a connector cannot use more tasks than its source or sink can split into useful units. `tasks.max` is a limit, not a promise that all those tasks will be created.

Kafka Connect has two modes:

- **Standalone mode:** one worker process. It is simple and useful for development, but it has no worker-level failover.
- **Distributed mode:** several workers share the work. This is the normal production setup because it supports scaling and fault tolerance.

In distributed mode, Connect stores its own state in Kafka topics:

- connector and task configurations in `config.storage.topic`;
- source offsets in `offset.storage.topic`;
- connector and task status in `status.storage.topic`.

These are internal Connect topics, not the business-data topics used by the source and sink connectors.

Connect also manages progress. A source connector stores where it stopped reading the source system. A sink connector uses Kafka consumer offsets to track which Kafka records it has handled. Delivery guarantees still depend on the connector and the external system, so a connector should not be assumed to provide exactly-once behavior automatically.

Use Kafka Connect when a suitable connector already exists and the job is mainly moving or lightly transforming data. Use a normal producer, consumer, or Kafka Streams application when the integration requires substantial business logic.

Official reference: [Kafka 3.9 Connect overview and user guide](https://kafka.apache.org/39/kafka-connect/).

Modern Kafka clusters use the Kafka Raft metadata mode, commonly called KRaft, to manage cluster metadata without Apache ZooKeeper.

## 10. Where Kafka fits—and where it does not

Kafka is a strong fit when a system needs durable event streams, replay, high throughput, independent consumers, or real-time pipelines.

Kafka may be the wrong tool when:

- a simple in-process queue is enough;
- the workload is request/response and needs an immediate result;
- individual messages need arbitrary priority ordering;
- the team cannot operate or purchase a reliable Kafka platform;
- the problem is better solved by a database, job scheduler, or simpler message broker.

Kafka should complement a database, not automatically replace one. A database stores and queries current application state; Kafka is primarily optimized for ordered event streams and sequential consumption.

## 11. Operational signals that matter

Useful Kafka monitoring focuses on symptoms and their causes:

- **consumer lag**: how far consumers are behind the latest offsets;
- **under-replicated partitions**: partitions whose replica set is not fully caught up;
- **offline partitions**: partitions without an available leader;
- **produce/fetch latency and error rate**;
- **broker disk usage and disk latency**;
- **network throughput**;
- **request queue time**;
- **rebalance frequency**;
- **event processing failure and dead-letter rates**.

Lag alone is not always a failure. A batch consumer may intentionally lag and catch up later. Alert thresholds should reflect the business freshness requirement.

## 12. Practical design checklist

Before creating a Kafka topic, answer these questions:

1. What real-world event does each record represent?
2. What is the record key, and what ordering does it preserve?
3. How many consumers and how much throughput are expected?
4. How long must events remain available?
5. Is deletion-based retention, compaction, or both appropriate?
6. What replication and acknowledgement levels are required?
7. Can every consumer safely handle duplicate events?
8. How will schemas evolve without breaking consumers?
9. How will failed events be retried or quarantined?
10. Which metrics and business outcomes will be monitored?
11. Does the event contain sensitive data that needs access controls or encryption?
12. Who owns the topic and its data contract?

## 13. Suggested learning path for this repository

1. Run a local Kafka environment and learn the topic command-line tools.
2. Create a topic and inspect its partitions.
3. Study `ProducerDemo` to understand producer configuration and record creation.
4. Study `ProducerDemoWithCallback` to observe asynchronous sending and record metadata.
5. Add keys and verify that equal keys map to the same partition.
6. Add a consumer and observe offsets and consumer groups.
7. Run multiple consumers in one group and observe partition assignment.
8. Explore retries, idempotence, acknowledgements, and duplicate handling.
9. Introduce schemas and compatibility rules.
10. Build a small end-to-end event-driven workflow and monitor its lag.

## 14. Additional learning resources

- [Conduktor Kafka Programming Tutorials](https://www.conduktor.io/kafka/kafka-programming-tutorials) — practical producer, consumer, and Kafka client programming tutorials.

## Key takeaway

Kafka is best understood as a distributed, replicated, partitioned commit log. Producers append events, consumers track their own positions, and retention makes events replayable. Most of Kafka's power—and most of its design tradeoffs—comes from partitions: they provide ordering, scaling, replication, and consumer-group parallelism.
