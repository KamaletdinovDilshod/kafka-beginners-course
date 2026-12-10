# Kafka Beginners Course

Hands-on Apache Kafka examples covering producers, consumers, consumer groups, Kafka Connect, OpenSearch, Kafka Streams, topic configuration, Schema Registry concepts, retention, and log compaction.

The long-form course notes have moved to [KAFKA_LECTURE.md](KAFKA_LECTURE.md).

## Repository contents

| Path | Purpose |
|---|---|
| `kafka-basics/` | Standalone Gradle project with basic Java producer and consumer examples |
| `kafka-producer-wikimedia/` | Reads Wikimedia RecentChange events and publishes them to Kafka |
| `kafka-consumer-opensearch/` | Consumes Wikimedia events and indexes them in OpenSearch |
| `kafka-streams-wikimedia/` | Kafka Streams aggregations for bot, website, and time-series statistics |
| `kafka-scrypts/1-kafka-cli/` | Topic, console producer, console consumer, group, and offset commands |
| `kafka-scrypts/2-kafka-extended/` | Kafka Connect, OpenSearch connector, and Schema Registry examples |
| `kafka-scrypts/3-kafka-topic-configurations/` | Retention and log-compaction exercises |
| `conductor-platform/` | Optional local Kafka, Schema Registry, PostgreSQL, and Conduktor Console stack |
| `KAFKA_LECTURE.md` | Detailed Kafka theory, diagrams, configuration explanations, and operational guidance |

> The directory is named `kafka-scrypts` in the existing project. Commands in this README use that spelling intentionally.

## Main data flow

```mermaid
flowchart LR
    W["Wikimedia<br/>RecentChange stream"] --> P["Java producer or<br/>Kafka Connect source"]
    P --> K[("Kafka topic<br/>wikimedia.recentchange")]
    K --> O["Java consumer or<br/>OpenSearch sink connector"]
    O --> OS[("OpenSearch")]
    K --> S["Kafka Streams<br/>aggregations"]
    S --> T["wikimedia.stats.*<br/>output topics"]
```

## Prerequisites

- JDK 17 or a compatible newer JDK
- Docker Desktop and Docker Compose for the optional local services
- Apache Kafka 3.9.1 when running the local CLI and Kafka Connect scripts
- Bash or WSL for the `.sh` scripts
- IntelliJ IDEA or another Java IDE for running the example main classes

Current project versions include:

| Component | Version |
|---|---:|
| Java producer and consumer Kafka clients | `3.9.1` |
| Kafka Streams dependency | `3.3.1` |
| OpenSearch Java client and server | `1.2.4` |
| OpenSearch Dashboards | `1.2.0` |
| Aiven OpenSearch sink connector | `1.0.1` |

## 1. Start Kafka

Use either an existing Kafka installation or the optional Docker stack. Do not start two brokers that both try to use host port `9092`.

### Existing Kafka 3.9.1 installation

The examples expect a broker reachable at:

```text
localhost:9092
```

Several Kafka Connect scripts expect Kafka 3.9.1 at:

```text
/home/user/kafka_2.13-3.9.1
```

The connector installer accepts a different location through `KAFKA_391_HOME`, but the current OpenSearch launcher uses the path above directly.

### Optional Docker learning stack

From the repository root:

```bash
docker compose -f conductor-platform/docker-compose.yml up -d
```

Services include:

| Service | Address |
|---|---|
| Kafka from the host | `localhost:9092` |
| Schema Registry | `http://localhost:8081` |
| Conduktor Console | `http://localhost:8080` |

This stack is intended only for local learning. It uses plaintext Kafka access, permissive authorization, and example credentials.

If Docker reports that port `9999` is unavailable, another application or a Windows reserved-port rule is using the host JMX port. Change the Compose mapping from:

```yaml
- "9999:9999"
```

to an available host port such as:

```yaml
- "19999:9999"
```

## 2. Create the Wikimedia topic

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --if-not-exists \
  --topic wikimedia.recentchange \
  --partitions 3 \
  --replication-factor 1
```

Replication factor `1` is suitable only for a single-broker learning environment.

Verify the topic:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic wikimedia.recentchange
```

## 3. Run the Java examples

Import the repository as a Gradle project in IntelliJ IDEA and run the desired main class.

### Basic examples

`kafka-basics` is a separate Gradle build. Its main classes are under:

```text
kafka-basics/src/main/java/io/kafka/demo/wikimedia/
```

Examples include:

- `ProducerDemo`
- `ProducerDemoWithCallback`
- `ProducerDemoKeys`
- `ConsumerDemo`
- `ConsumerDemoWithShutdown`
- `ConsumerDemoCooperative`

### Wikimedia producer

Run:

```text
io.kafka.demo.wikimedia.WikiMediaChangesProducer
```

The producer connects to the Wikimedia RecentChange stream and publishes events to `wikimedia.recentchange`. It requires Internet access.

### OpenSearch consumer

Start OpenSearch first, then run:

```text
io.kafka.demo.opensearch.OpenSearchConsumer
```

### Kafka Streams application

Run:

```text
io.kafka.demo.streams.wikimedia.WikimediaStreamsApp
```

The application reads `wikimedia.recentchange` and writes these derived topics:

- `wikimedia.stats.bots`
- `wikimedia.stats.website`
- `wikimedia.stats.timeseries`

The broker may create the output topics automatically when auto-creation is enabled. For controlled environments, create them explicitly with the required partition count and retention policy.

## 4. Start OpenSearch

```bash
docker compose -f kafka-consumer-opensearch/docker-compose.yml up -d
```

| Service | Address |
|---|---|
| OpenSearch | `http://localhost:9200` |
| OpenSearch Dashboards | `http://localhost:5601` |

The local OpenSearch security plugin is disabled for this learning environment. Do not reuse this configuration for production.

Check cluster health:

```bash
curl http://localhost:9200/_cluster/health?pretty
```

Inspect the Wikimedia index from OpenSearch Dashboards Dev Tools:

```text
GET wikimedia.recentchange/_search
{
  "query": {
    "match_all": {}
  }
}
```

An `index_not_found_exception` means no connector or consumer has successfully indexed a record under that name yet. Confirm that the source topic contains events and that the sink is running without errors.

## 5. Use Kafka Connect with OpenSearch

The extended scripts use Kafka Connect 3.9.1 and the Aiven OpenSearch sink connector.

```bash
cd kafka-scrypts/2-kafka-extended
```

Install the connector:

```bash
./install-opensearch-connector.sh
```

Start OpenSearch if it is not already running:

```bash
docker compose -f ../../kafka-consumer-opensearch/docker-compose.yml up -d
```

Start the OpenSearch sink:

```bash
./1-kafka-connect-opensearch.sh
```

Do not invoke an unrelated `connect-standalone.sh` found earlier on `PATH`. A different Kafka Connect version can produce plugin or runtime incompatibilities. The provided launcher selects the expected Kafka 3.9.1 installation.

The legacy `elasticsearch.properties` file now points to the OpenSearch connector so older course commands remain understandable, but new work should use `config/opensearch.properties` and `1-kafka-connect-opensearch.sh`.

## 6. CLI and topic-configuration exercises

Run the scripts selectively and read them before execution; they create, alter, reset, or delete local Kafka resources.

```text
kafka-scrypts/1-kafka-cli/
├── 0-kafka-topics.sh
├── 1-kafka-console-producer.sh
├── 2-kafka-console-consumer.sh
├── 3-kafka-console-consumer-in-groups.sh
├── 4-kafka-consumer-groups.sh
└── 5-reset-offsets.sh
```

Topic configuration exercises are under:

```text
kafka-scrypts/3-kafka-topic-configurations/
```

They demonstrate dynamic topic configuration and `cleanup.policy=compact`.

## Gradle project layout

The root multi-project build includes:

```text
kafka-producer-wikimedia
kafka-consumer-opensearch
kafka-streams-wikimedia
```

`kafka-basics` has its own Gradle wrapper and settings file. On Windows, use `gradlew.bat`; in Bash or WSL, use `./gradlew`.

## Troubleshooting

### Bootstrap works but producing or consuming fails

Inspect Kafka's `advertised.listeners`. Clients bootstrap once and then connect directly to the broker addresses returned in metadata. Every advertised hostname and port must be resolvable and reachable from the client's network.

### Docker container cannot connect to `localhost:9092`

Inside a container, `localhost` refers to that container. Use the Kafka service name and internal listener configured for the Docker network.

### Kafka Connect loads the wrong version

Use the scripts in `kafka-scrypts/2-kafka-extended` and confirm the expected Kafka home. The current course configuration targets Kafka and Kafka Connect `3.9.1`.

### OpenSearch index does not exist

Confirm, in order:

1. OpenSearch responds on port `9200`.
2. Kafka contains records in `wikimedia.recentchange`.
3. The Java consumer or sink connector is running.
4. Its logs show successful writes rather than malformed-document or connection errors.

## Learning material

Read [KAFKA_LECTURE.md](KAFKA_LECTURE.md) for the complete theory guide, including:

- brokers, topics, partitions, offsets, and replication;
- producers, acknowledgements, retries, batching, and compression;
- consumers, groups, commits, delivery semantics, and rebalancing;
- retention, segments, delete cleanup, and log compaction;
- Schema Registry, Kafka Connect, Kafka Streams, and multi-cluster replication;
- TLS, SASL, authentication, authorization, and advertised listeners;
- large-message patterns and operational guidance.

## Safety notes

- The Docker configurations and sample credentials are for local learning only.
- Do not expose plaintext Kafka or unsecured OpenSearch ports to a public network.
- Review scripts before running commands that reset offsets, delete topics, or alter retention.
- Do not commit real passwords, tokens, certificates, or cloud credentials.
