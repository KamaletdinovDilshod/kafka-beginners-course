# Apache Kafka: From First Principles to a Deeper Understanding

> For repository setup, runnable modules, local services, and troubleshooting, see the [project README](README.md).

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

#### `listeners` versus `advertised.listeners`

These settings answer different networking questions:

- `listeners` defines the local interfaces and ports on which the broker opens server sockets. A bind address such as `0.0.0.0` means “listen on every interface.”
- `advertised.listeners` defines the hostnames and ports that the broker publishes in cluster metadata. Clients use those published endpoints for their later direct connections.

`0.0.0.0` is useful for binding but must not be advertised: it is not a destination that a remote client can resolve to a particular broker. Every advertised hostname must resolve from the intended client network, route to the correct broker, and expose the advertised port.

```mermaid
flowchart LR
    EXT["External client"] -->|"bootstrap via<br/>broker-1.example.com:9093"| EL["EXTERNAL listener"]
    INT["Internal service"] -->|"bootstrap via<br/>broker-1.kafka.local:29092"| IL["INTERNAL listener"]

    subgraph B["Kafka broker 1"]
        EL --> KB["Broker process"]
        IL --> KB
    end

    KB --> META["Metadata advertises<br/>EXTERNAL: broker-1.example.com:9093<br/>INTERNAL: broker-1.kafka.local:29092"]
    META -.-> EXT
    META -.-> INT

    classDef client fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef broker fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    classDef metadata fill:#f5f7fa,color:#202a38,stroke:#687386,stroke-width:1px;
    class EXT,INT client;
    class EL,IL,KB broker;
    class META metadata;
```

For example, a cloud broker might have private address `10.0.1.10` and a public DNS name `broker-1.example.com`. Advertising only the private address works for applications inside the private network but fails for an Internet or office-network client. Advertising only the public endpoint may force internal traffic through a public path. Separate listener names let each client use the correct network route:

```properties
listeners=INTERNAL://0.0.0.0:29092,EXTERNAL://0.0.0.0:9093

advertised.listeners=INTERNAL://broker-1.kafka.local:29092,\
  EXTERNAL://broker-1.example.com:9093

listener.security.protocol.map=INTERNAL:SASL_SSL,EXTERNAL:SASL_SSL
inter.broker.listener.name=INTERNAL
```

`INTERNAL` and `EXTERNAL` are listener names, not security protocols. `listener.security.protocol.map` maps each name to `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, or `SASL_SSL`. Brokers use the listener selected by `inter.broker.listener.name` for replication and other broker-to-broker traffic.

Clients implicitly select a listener by the bootstrap address and port they use. After connecting through a listener, they receive the advertised broker endpoints associated with that listener. Kafka does not inspect an arbitrary client's location and invent a reachable address; the operator must configure the listener topology correctly.

The same principle applies to Docker:

```properties
listeners=INTERNAL://0.0.0.0:29092,EXTERNAL://0.0.0.0:9092
advertised.listeners=INTERNAL://kafka:29092,EXTERNAL://localhost:9092
listener.security.protocol.map=INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT
inter.broker.listener.name=INTERNAL
```

| Client location | Address it should use |
|---|---|
| Another container on the Compose network | `kafka:29092` |
| An application running on the host machine | `localhost:9092` |
| A client on another computer | A routable server DNS name or IP—not `localhost` |

The Docker service name `kafka` normally resolves only inside its container network. Conversely, `localhost` inside a container refers to that container itself, not the Kafka container or the Windows host.

##### What should `advertised.listeners` contain?

Start from the client's network location and advertise the address that the client can actually resolve and reach:

| Client environment | Typical advertised endpoint | Notes |
|---|---|---|
| Application on the same machine | `localhost:9092` | Suitable only when every client is on that broker host |
| Containers on one Docker network | `kafka:29092` | Use the Compose service name and container port |
| Private cloud or data-center network | `broker-1.kafka.internal:9093` | Prefer private DNS; security groups and routing must permit access |
| Client connected through a VPN or private peering | `broker-1.kafka.internal:9093` | The VPN must provide both private DNS resolution and network routes |
| Kubernetes workloads | A stable per-broker service DNS name | Each broker needs an address that routes specifically to that broker |
| Remote client using a public network | `broker-1.example.com:9094` | Use public DNS, TLS, authentication, firewall restrictions, and preferably a private connectivity option |

Prefer stable DNS names to literal IP addresses when possible. DNS makes infrastructure changes easier and lets TLS certificates identify brokers by hostname. The advertised DNS name must appear in the certificate's subject alternative names when hostname verification is enabled.

For a multi-broker cluster, every broker must publish a distinct reachable endpoint. If several brokers share one public NAT address, map a separate external port to each broker or provide a separate per-broker load balancer or address:

```text
broker 1 internal kafka-1:29092 -> public kafka.example.com:19092
broker 2 internal kafka-2:29092 -> public kafka.example.com:29092
broker 3 internal kafka-3:29092 -> public kafka.example.com:39092
```

The corresponding external advertisements must use those mapped ports:

```properties
# Broker 1
advertised.listeners=INTERNAL://kafka-1:29092,EXTERNAL://kafka.example.com:19092

# Broker 2
advertised.listeners=INTERNAL://kafka-2:29092,EXTERNAL://kafka.example.com:29092

# Broker 3
advertised.listeners=INTERNAL://kafka-3:29092,EXTERNAL://kafka.example.com:39092
```

A single generic load-balancer endpoint may be useful for bootstrapping, but ordinary Kafka clients subsequently connect to the individual broker endpoints returned in metadata. Each advertised endpoint must therefore route to its intended broker; one load balancer that sends every connection to an arbitrary broker does not solve broker discovery by itself.

Before choosing an advertised endpoint, verify all of the following from the client environment:

1. DNS resolves the hostname to the intended address.
2. A network route exists and the firewall permits the advertised port.
3. NAT, port publishing, or the load balancer sends that endpoint to the correct broker.
4. The listener's security protocol matches the client's configuration.
5. A TLS certificate, when used, is trusted and covers the advertised hostname.
6. Metadata for every broker contains an endpoint reachable from that same client network.

Do not expose an unauthenticated `PLAINTEXT` Kafka listener directly to a public network. Prefer VPNs, private links, peering, or managed private endpoints. If public exposure is unavoidable, use `SASL_SSL` or properly configured mutual TLS together with least-privilege authorization and strict firewall rules.

Typical symptoms of an incorrect advertised listener include:

- the bootstrap connection succeeds, but produce or consume requests later time out;
- client logs show connection attempts to `localhost`, a container ID, or a private hostname that the client cannot reach;
- every broker advertises the same endpoint, so clients cannot connect to the actual partition leaders;
- TLS hostname verification fails because the advertised hostname is absent from the broker certificate;
- internal traffic unexpectedly leaves the private network or passes through a public load balancer.

When troubleshooting, first connect to a bootstrap endpoint, inspect the broker metadata returned to the client, and test DNS resolution and TCP reachability for **every advertised broker endpoint** from the same environment where the client runs.

### Encryption in transit with TLS

Kafka can protect network traffic with TLS, the same cryptographic protocol used by HTTPS. TLS provides three important properties while records travel between two endpoints:

- **confidentiality:** a network observer cannot read the Kafka protocol payload;
- **integrity:** modification of encrypted traffic is detected;
- **server authentication:** the client verifies that it connected to a broker whose certificate is trusted and valid for the advertised hostname.

Kafka configuration still uses the historical name `SSL`, but current deployments use TLS. Compare an unencrypted and encrypted listener:

```mermaid
flowchart TB
    subgraph PLAIN["PLAINTEXT listener"]
        C1["Kafka client<br/>producer or consumer"] -->|"unencrypted Kafka protocol bytes"| B1["Kafka broker<br/>PLAINTEXT"]
        O1["Network observer"] -.->|"traffic may be read or modified"| C1
    end

    subgraph SECURE["TLS-protected listener"]
        C2["Kafka client<br/>producer or consumer"] -->|"encrypted and integrity-protected TLS tunnel"| B2["Kafka broker<br/>SSL or SASL_SSL"]
        O2["Network observer"] -.->|"can see endpoints and traffic volume,<br/>but not the Kafka payload"| C2
    end

    classDef client fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef broker fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    classDef observer fill:#fff1f0,color:#9f1d20,stroke:#d9363e,stroke-width:2px;

    class C1,C2 client;
    class B1,B2 broker;
    class O1,O2 observer;
```

The listener security protocols mean:

| Protocol | Encryption | Authentication |
|---|---|---|
| `PLAINTEXT` | No | No protocol-level client authentication |
| `SSL` | TLS | Broker certificate; optional client certificates for mutual TLS |
| `SASL_PLAINTEXT` | No | SASL authentication, but credentials and data lack TLS protection |
| `SASL_SSL` | TLS | Broker certificate plus SASL client authentication |

Port numbers do not determine security. `9092` is commonly used for a local plaintext listener and `9093` is sometimes used for TLS, but either port can be configured for any listener protocol. The client's `security.protocol` must match the protocol configured for the broker address it uses.

A minimal TLS client configuration commonly includes:

```properties
bootstrap.servers=kafka-1.example.com:9093,kafka-2.example.com:9093
security.protocol=SSL
ssl.truststore.location=/path/to/client.truststore.p12
ssl.truststore.password=change-me
ssl.truststore.type=PKCS12
ssl.endpoint.identification.algorithm=https
```

The truststore contains the certificate authority certificates used to verify broker certificates. Hostname verification should remain enabled, and each broker certificate must cover the hostname published in `advertised.listeners`. For mutual TLS, the client also needs a private key and certificate through `ssl.keystore.location`, while the broker enables or requires client-certificate authentication.

TLS should be considered for every network hop that carries sensitive Kafka data:

- producers and consumers to brokers;
- broker-to-broker replication;
- Kafka Connect, Kafka Streams, and administration clients to brokers;
- KRaft controller and broker communication when configured on separate secured listeners;
- Schema Registry and other services on both their HTTP and Kafka connections.

TLS is **encryption in transit**, not encryption at rest or application-level end-to-end encryption. A broker terminates TLS and can access the record bytes it must store and serve. Protecting log segments, backups, local caches, application logs, and disks requires separate controls such as storage encryption and access restrictions. If even Kafka brokers must not see plaintext, the application must encrypt selected fields or the full payload before producing it and manage those encryption keys outside Kafka.

TLS adds certificate management, handshakes, encryption, and decryption work. Modern JVMs and CPUs optimize this substantially, and long-lived Kafka connections amortize handshake cost, but the overhead is not universally negligible. Benchmark realistic message sizes, connection counts, cipher suites, and throughput, then monitor handshake failures, certificate expiry, request latency, and broker CPU usage.

### Authentication with mTLS and SASL

Authentication answers **“Who is this client?”** A broker accepts Kafka requests only after the client proves an identity and Kafka maps that identity to a principal. Authentication is different from encryption and authorization:

```text
TLS encryption  -> protects data while it crosses the network
authentication  -> establishes the client or broker identity
authorization   -> decides what that authenticated principal may do
```

For example, a successfully authenticated principal can still be denied permission to produce to `payments`, consume from `orders`, create topics, or inspect a consumer group. Kafka ACLs or another configured authorizer enforce those permissions.

```mermaid
sequenceDiagram
    participant C as Kafka client
    participant B as Kafka broker
    participant V as Credential or certificate verifier
    participant A as Kafka authorizer

    C->>B: Open connection and negotiate TLS when configured
    B-->>C: Present broker certificate
    C->>B: Present client certificate, SASL credentials, or token
    B->>V: Verify authentication evidence
    V-->>B: Authenticated principal
    B-->>C: Authentication succeeds
    C->>B: Kafka request
    B->>A: Is this principal allowed to perform this operation?
    A-->>B: Allow or deny
    B-->>C: Response or authorization error
```

Kafka supports several common client-authentication mechanisms:

| Mechanism | Client identity | Important considerations |
|---|---|---|
| Mutual TLS (`SSL`) | X.509 client certificate | The broker requests or requires a client certificate and maps its subject to a Kafka principal. Provides encryption and mutual certificate authentication. |
| SASL/SCRAM-SHA-256 or SCRAM-SHA-512 | Username and password | A common Kafka-native choice. Use it with `SASL_SSL` so credentials and records travel inside TLS. |
| SASL/OAUTHBEARER | Access token | Useful with an identity provider. Production deployments need secure token validation and callback-handler configuration. |
| SASL/GSSAPI | Kerberos identity | Common in environments that already operate Kerberos infrastructure. |
| SASL/PLAIN | Username and password | Simple, but credentials are not protected by the mechanism itself; use only inside `SASL_SSL`. |

#### Authentication mechanism details

**Mutual TLS (mTLS).** With ordinary one-way TLS, the client validates the broker certificate. With mTLS, the broker also requests and validates a client certificate. Kafka derives a principal from the certificate identity, optionally using principal-mapping rules. This avoids application passwords but requires a well-operated public-key infrastructure for issuing, rotating, revoking, and monitoring certificates.

**SASL/PLAIN.** `PLAIN` is a SASL authentication mechanism that sends a username and password to the broker as part of the SASL exchange. It does not protect those credentials on its own, so it should be combined with TLS by setting `security.protocol=SASL_SSL`. The similarly named `SASL_PLAINTEXT` value is a transport choice with no TLS; it is not the name of the PLAIN mechanism.

Whether a PLAIN password change requires a broker restart depends on how the broker obtains credentials. Credentials placed in static broker JAAS configuration commonly require configuration reload or restart, while a custom callback handler or external identity store may support dynamic changes. A restart is therefore not an inherent property of SASL/PLAIN.

**SASL/SCRAM.** SCRAM uses a salted challenge-response exchange. The broker stores a salted verifier rather than the plaintext password, making it preferable to PLAIN when Kafka-managed usernames and passwords are required. Kafka supports `SCRAM-SHA-256` and `SCRAM-SHA-512`; use `SASL_SSL` as well so the whole connection is encrypted and the broker is authenticated.

In a modern Kafka 3.9 KRaft cluster, SCRAM credentials are stored in the Kafka metadata log—not ZooKeeper. User credentials can be added or changed administratively without restarting every broker, although clients must receive the new secret safely and credential rotation should be planned to avoid an outage. References to SCRAM credentials living in ZooKeeper apply to older ZooKeeper-based clusters.

**SASL/GSSAPI (Kerberos).** GSSAPI lets Kafka use Kerberos tickets and service principals. Microsoft Active Directory can participate because it supports Kerberos, but GSSAPI is not specific to Active Directory. It fits organizations that already operate Kerberos realms, keytabs, time synchronization, and ticket lifecycle management; introducing Kerberos only for Kafka can add substantial operational complexity.

**SASL/OAUTHBEARER.** Clients authenticate with time-limited bearer tokens, commonly obtained from an OAuth 2.0 or OpenID Connect identity provider. A production deployment must validate signatures, issuers, audiences, expiry, and relevant claims through appropriate broker callback handlers or platform integration. TLS remains necessary because possession of a bearer token may be sufficient to impersonate its owner until the token expires.

The configuration has two independent choices:

```properties
# Transport: should normally include TLS
security.protocol=SASL_SSL

# Authentication mechanism inside that transport
sasl.mechanism=SCRAM-SHA-512
```

Choose a mechanism based on the identity systems the organization can operate reliably:

| Situation | Common fit |
|---|---|
| Existing certificate authority and strong workload identity | Mutual TLS |
| Kafka-managed application accounts | SCRAM over TLS |
| Existing Kerberos environment | GSSAPI over TLS |
| Central OAuth/OIDC identity provider and short-lived tokens | OAUTHBEARER over TLS |
| Small development environment | PLAIN over TLS, with non-production credentials |

`SSL` can authenticate clients when mutual TLS is enabled. `SASL_SSL` first establishes a TLS-protected connection and then performs SASL authentication inside it. `SASL_PLAINTEXT` authenticates without encrypting the connection and is generally unsuitable across untrusted networks.

A SCRAM client configuration can look like this:

```properties
bootstrap.servers=kafka-1.example.com:9093,kafka-2.example.com:9093
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required \
  username="orders-service" \
  password="replace-with-a-secret";
ssl.truststore.location=/path/to/client.truststore.p12
ssl.truststore.password=replace-with-a-secret
ssl.truststore.type=PKCS12
ssl.endpoint.identification.algorithm=https
```

Do not commit real passwords, tokens, private keys, or truststore passwords to source control. Supply them through an approved secrets system or supported configuration provider and rotate them regularly.

Operationally, use a distinct principal for each application or workload, grant least-privilege ACLs, secure broker-to-broker and KRaft controller identities, and monitor authentication and authorization failures. Certificate expiry, clock skew, hostname mismatches, incorrect SASL mechanisms, missing ACLs, and credentials configured on the wrong listener are common causes of secure-connection failures.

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

### Handling large messages

Kafka is optimized for streams of moderate-sized records. Large records such as videos, archives, model files, or multi-megabyte documents consume more producer, broker, replica, and consumer resources; make retries expensive; reduce batching efficiency; and can cause head-of-line blocking. There are two main approaches.

#### Option 1: Store the payload externally

The preferred design for very large binary objects is often the **claim-check pattern**. The producer uploads the object to durable external storage and publishes only a small, immutable reference through Kafka:

```mermaid
flowchart LR
    P["Producer"] -->|"1. upload large object"| STORE[("Object storage<br/>S3, Azure Blob, GCS,<br/>MinIO, or HDFS")]
    STORE -->|"2. stable object key,<br/>version, and checksum"| P
    P -->|"3. small reference event"| K[("Kafka topic")]
    K -->|"4. reference event"| C["Consumer"]
    C -->|"5. retrieve object"| STORE

    classDef application fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef kafka fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    classDef storage fill:#6c4df5,color:#fff,stroke:#5034ce,stroke-width:2px;
    class P,C application;
    class K kafka;
    class STORE storage;
```

A reference event might contain:

```json
{
  "eventId": "event-3821",
  "objectKey": "videos/2026/12/video-3821.mp4",
  "objectVersion": "7f93c1",
  "contentType": "video/mp4",
  "size": 524288000,
  "checksum": "sha256:abc123..."
}
```

Upload the object before publishing the reference. If the upload succeeds but Kafka production fails permanently, the object becomes orphaned, so a cleanup or reconciliation process is still necessary. Consumers need retries for temporarily unavailable objects and should verify the size, version, and checksum before processing.

Use stable object identifiers rather than placing an expiring signed URL in a long-retained event. An authorized consumer can obtain a short-lived URL when it processes the record. Coordinate the object's lifecycle with Kafka retention, consumer downtime, replay requirements, security rules, and deletion workflows; the object must still exist whenever a legitimate consumer replays its reference.

#### Option 2: Send the large record through Kafka

Sending a record such as a 10 MiB payload directly through Kafka is possible, but all stages of the path must support the resulting record batch:

```mermaid
flowchart LR
    P["Producer<br/>max.request.size"] --> K["Leader broker<br/>max.message.bytes"]
    K --> R["Follower broker<br/>replica.fetch.max.bytes"]
    K --> C["Consumer<br/>max.partition.fetch.bytes"]

    classDef application fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef kafka fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    class P,C application;
    class K,R kafka;
```

The related Kafka 3.9 settings are:

| Component | Setting | What it limits |
|---|---|---|
| Producer | `max.request.size` | Total produce-request size and effectively the maximum uncompressed record-batch size sent by that producer |
| Broker default | `message.max.bytes` | Largest record batch accepted for topics without an override, after compression when compression is enabled |
| Topic override | `max.message.bytes` | Per-topic replacement for the broker's `message.max.bytes` default |
| Follower replication | `replica.fetch.max.bytes` | Target bytes fetched per partition by a follower |
| Follower response | `replica.fetch.response.max.bytes` | Target size of the complete follower fetch response |
| Consumer partition | `max.partition.fetch.bytes` | Target bytes returned for one partition in a consumer fetch |
| Consumer response | `fetch.max.bytes` | Target size of an entire consumer fetch response |

`message.max.bytes` and `max.message.bytes` intentionally have similar but different names. The broker property supplies the cluster-wide default. A topic-level `max.message.bytes` override is sufficient when only a particular topic needs a different limit; it is not necessary to increase the broker default for every topic as well.

Do not set every limit to exactly the raw payload size. Serialization, keys, headers, record-batch framing, compression behavior, and the possibility of several batches in one request require headroom. For an intended maximum serialized payload near 10 MiB, an illustrative starting point might use a 12 MiB batch/request limit and then be verified by load testing:

```properties
# Producer
max.request.size=12582912

# Broker defaults when all relevant topics need the larger limit
message.max.bytes=12582912
replica.fetch.max.bytes=12582912
replica.fetch.response.max.bytes=52428800

# Consumer
max.partition.fetch.bytes=12582912
fetch.max.bytes=52428800
```

If only one topic should accept the larger batches, apply a dynamic topic override instead of widening the broker default:

```bash
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name large-documents \
  --alter \
  --add-config max.message.bytes=12582912
```

The exact safe value must be derived from the largest **serialized record and record batch**, not only the source file's nominal size. Test compressed and incompressible payloads because the producer request limit is effectively concerned with uncompressed batch size, while the broker batch limit is checked after compression when compression is enabled.

Modern Kafka fetch limits are not always absolute. If the first record batch in the first non-empty partition is larger than `max.partition.fetch.bytes`, `fetch.max.bytes`, `replica.fetch.max.bytes`, or the corresponding replica response target, Kafka can still return that batch so the consumer or follower can make progress. The slide's claim that a consumer necessarily crashes is therefore too strong. Aligning the values remains important for predictable memory usage, fetch efficiency, and replication behavior.

Large records increase resource use in several places:

- a producer must serialize and buffer the record and may retry the complete request;
- the leader must receive, validate, append, and replicate a large batch;
- every follower transfers and stores the batch according to the replication factor;
- each consumer fetches and decompresses the batch, potentially alongside data from several partitions;
- Kafka Connect, Kafka Streams, MirrorMaker, proxies, and schema-aware serializers may have their own producer, consumer, or HTTP limits;
- retention and replay multiply storage and network cost over the record's lifetime.

Monitor request size, rejected records, producer buffer pressure, request latency, broker network and disk utilization, replication lag, consumer memory, processing time, and retry volume. Avoid increasing timeouts or memory limits blindly: benchmark the worst expected payload under failure and retry conditions.

Use direct Kafka records when the payload genuinely belongs in the event stream, remains within a carefully tested bound, and consumers benefit from Kafka's atomic ordering and retention of that complete value. Prefer external object storage when payloads are very large, grow unpredictably, require range access, or are naturally files rather than events.

Official references: [Kafka 3.9 producer configurations](https://kafka.apache.org/39/configuration/producer-configs/), [broker configurations](https://kafka.apache.org/39/configuration/broker-configs/), [consumer configurations](https://kafka.apache.org/39/configuration/consumer-configs/), and [topic-level configurations](https://kafka.apache.org/39/configuration/topic-level-configs/).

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

### Choosing the partition count

There is no universal throughput value for one partition and no reliable rule such as “always use two or three partitions per broker.” A partition may handle several megabytes per second in one environment and much more or less in another. Measure with the real message sizes, serializers, compression, acknowledgement settings, replication factor, broker hardware, storage, network, and consumer logic planned for production.

A useful starting calculation is:

```text
partitions for ingress = ceil(target producer bytes/sec / measured bytes/sec per partition)
partitions for egress  = ceil(target consumer bytes/sec / measured bytes/sec per partition)

initial partition count = max(
    partitions for ingress,
    partitions for egress,
    required consumer parallelism
)
```

Add deliberate headroom for traffic growth and failures, then load-test the complete pipeline. For a consumer group reading one topic, at most one active consumer can own each partition, so ten consumers require at least ten partitions if all ten must process concurrently. Extra consumers remain idle until partitions become available. A consumer can own several partitions.

More partitions can provide:

- greater producer and consumer parallelism;
- more active consumers in a consumer group;
- better distribution of partition leaders and replicas across brokers;
- more Kafka Streams tasks for scaling a processing topology.

However, every additional partition and replica has a cost:

- more metadata for brokers and the KRaft controller quorum to manage;
- more log segments, index files, file descriptors, and page-cache pressure;
- more replication work and more partition leaders to recover or elect after failures;
- potentially longer rebalances, recovery, reassignment, and operational tasks;
- more per-partition producer batches, which can reduce batching efficiency at low traffic;
- more state stores, changelog partitions, and restoration work for stateful Kafka Streams applications.

Broker-count multipliers such as `3 × brokers` for a small cluster or `2 × brokers` for a large cluster are only rough historical intuitions. They do not account for message size, workload, hardware, replication, consumer processing speed, growth, or service-level objectives. Modern Kafka uses KRaft for metadata management; very high partition counts still increase controller and broker work even though ZooKeeper is no longer involved.

Choose with these constraints in mind:

1. Estimate peak ingress and egress throughput, including expected growth.
2. Benchmark per-partition throughput under realistic conditions.
3. Determine the maximum consumer and Kafka Streams parallelism required.
4. Verify that brokers can support the resulting leaders, replicas, storage, and recovery time.
5. Test failure scenarios, rebalances, and catch-up behavior—not only steady-state throughput.
6. Monitor partition skew because a single hot key can overload one partition even when total capacity looks sufficient.

It is possible to increase a topic's partition count later, but doing so can remap keyed records to different partitions and change per-key ordering across the expansion boundary. Kafka does not support simply decreasing a topic's partition count in place. This makes a modest amount of tested headroom useful, while excessive speculative partitioning should still be avoided.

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

### Partitions and log segments

A topic is divided into partitions, and each partition replica is stored on a broker as an ordered, append-only log. Kafka does not normally keep that entire log in one enormous file. It divides the partition into **segments**, which are manageable groups of files covering consecutive ranges of offsets.

```mermaid
flowchart LR
    S0["Closed segment<br/>base offset 0<br/>records 0–957"] --> S1["Closed segment<br/>base offset 958<br/>records 958–1675"]
    S1 --> S2["Closed segment<br/>base offset 1676<br/>records 1676–2453"]
    S2 --> S3["Active segment<br/>base offset 2454<br/>records 2454–…"]
    W["New record batches"] --> S3

    classDef closed fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef active fill:#6c4df5,color:#fff,stroke:#5034ce,stroke-width:3px;
    classDef input fill:#f5f7fa,color:#202a38,stroke:#687386,stroke-width:1px;
    class S0,S1,S2 closed;
    class S3 active;
    class W input;
```

Only the final segment is **active** for a given partition replica. The leader appends new record batches to its active segment, and followers fetch those batches into their replicas. When the active segment reaches a rolling condition, Kafka closes it and creates a new active segment. Closed segments are no longer appended to, although retention or compaction can later delete or rewrite them.

On disk, a segment is represented by files whose name starts with the segment's **base offset**, commonly zero-padded to 20 digits:

```text
00000000000000002454.log        record batches
00000000000000002454.index      offset-to-file-position index
00000000000000002454.timeindex  timestamp-to-offset index
00000000000000002454.txnindex   aborted-transaction metadata when needed
```

The `.log` file contains the actual record batches. Kafka's indexes are sparse rather than containing one entry for every record. To find an offset, Kafka uses the segment base offsets to choose a segment, consults the offset index for a nearby byte position, and scans forward in the log file. The time index supports timestamp-based offset lookup.

#### When Kafka rolls a segment

Kafka creates a new segment when a configured size or time limit is reached. Important broker defaults and their topic-level overrides include:

| Broker configuration | Topic override | Purpose |
|---|---|---|
| `log.segment.bytes` | `segment.bytes` | Approximate maximum segment file size; the Kafka 3.9 broker default is 1 GiB |
| `log.roll.ms` or `log.roll.hours` | `segment.ms` | Maximum time before Kafka rolls an active segment even if it is not full |
| `log.roll.jitter.ms` or `log.roll.jitter.hours` | `segment.jitter.ms` | Adds variation so many partitions do not roll simultaneously |

The size is approximate because record batches are appended atomically rather than split merely to hit the limit exactly. On a low-traffic topic, a time-based roll is important: without it, an active segment can remain open for a long time and delay cleanup of old records inside that segment.

#### Why segment size matters

Kafka applies deletion and compaction primarily to closed segments, not individual records in the active file. Segment settings therefore affect more than file organization:

- **smaller segments** provide finer retention granularity and make old data eligible for cleanup sooner, but create more files, indexes, open-file activity, and metadata work;
- **larger segments** reduce file-management overhead and may improve sequential I/O efficiency, but make cleanup less precise and can retain expired data longer;
- large numbers of partitions multiply the number of active segment files and indexes across every replica;
- compaction works on eligible closed segments and may rewrite several of them into cleaned segments.

Time retention is not a guarantee that each record disappears at the exact configured millisecond. Kafka periodically checks segment eligibility and normally deletes a segment only when the segment as a whole is old enough and is no longer active. Size-based retention is also evaluated per partition log, so a topic's total retained size is roughly the per-partition limit multiplied by its partition count and replica storage.

When old segments are deleted, Kafka does not renumber the surviving records. The partition's log-start offset advances, while later records retain their original offsets. A consumer requesting an offset older than the current log start receives an out-of-range condition and must follow its offset-reset or recovery policy.

Useful cleanup-related topic configurations include:

| Setting | Meaning |
|---|---|
| `cleanup.policy=delete` | Remove eligible old segments according to time or size retention |
| `cleanup.policy=compact` | Retain the latest value for each key over time |
| `cleanup.policy=compact,delete` | Apply both compaction and retention deletion |
| `retention.ms` | Time limit used by delete-based retention |
| `retention.bytes` | Approximate retained-byte limit per partition before old segments become eligible for deletion |
| `segment.bytes` | Topic-specific segment-size limit |
| `segment.ms` | Topic-specific time-based segment roll |

#### Understanding `log.retention.hours`

`log.retention.hours` is a **broker-level default** for how long Kafka keeps records in topics that use delete-based cleanup. In Kafka 3.9 its default is `168` hours, which is seven days:

```properties
log.retention.hours=168
```

Changing it to three days would look like:

```properties
log.retention.hours=72
```

The setting does not mean “delete every record exactly 72 hours after it was produced.” Kafka retention operates on log segments:

```text
record becomes older than retention period
                  ↓
its segment must be closed and eligible
                  ↓
Kafka's periodic retention check finds the segment
                  ↓
Kafka schedules the entire segment for deletion
```

An expired record can therefore remain temporarily when it shares a segment with newer records, when its segment is still active, or while Kafka is waiting for the next retention check. `segment.ms` can force low-traffic partitions to roll periodically so their old active segments eventually become eligible.

Kafka provides the same broker retention default in several units:

```properties
log.retention.hours=168
log.retention.minutes=10080
log.retention.ms=604800000
```

Do not normally configure all three. If multiple forms are set, the more precise setting takes precedence: `log.retention.ms`, then `log.retention.minutes`, then `log.retention.hours`. Milliseconds are useful for automation and testing, while hours are easier for humans to read.

The topic-level equivalent is `retention.ms`:

```bash
kafka-configs.sh --bootstrap-server localhost:9092 \
  --entity-type topics \
  --entity-name orders \
  --alter \
  --add-config retention.ms=259200000
```

That example gives the `orders` topic a three-day retention period and overrides the broker default for that topic. Topic-specific retention is useful because audit events, temporary telemetry, application events, and compacted state topics often need different lifetimes.

Time and size retention can both apply to a topic using `cleanup.policy=delete`. Kafka can remove old closed segments when they exceed the time limit or when the partition exceeds `retention.bytes`. Setting time retention to `-1` disables the time limit, but another applicable policy—such as `retention.bytes`—can still remove data.

Retention is independent of consumers:

- Kafka can delete a segment even when a slow or stopped consumer has not read it.
- Reading a record does not remove it or extend its lifetime.
- Committing an offset does not control retention.
- A consumer whose required offset was deleted must reset, recover from another source, or fail according to its configuration.

A rough storage estimate is:

```text
retained logical data ≈ ingress bytes/sec × retention seconds
broker storage        ≈ retained logical data × replication factor
```

Compression, indexes, transaction metadata, uneven partition traffic, replicas, and operational headroom affect the actual requirement. For example, a sustained 10 MB/s retained for seven days is about 6 TB of logical records; with replication factor three, the replicas require roughly 18 TB before overhead and safety margin.

Choose retention from the recovery requirement, not only available disk space. It should cover expected consumer outages, replay and incident-investigation windows, deployment rollback, and legal or privacy requirements. Kafka retention is not a backup: accidental production, deletion, corruption, or administrative mistakes can affect the retained log and its replicas.

Be especially careful when reducing retention on an existing busy topic. Large amounts of closed data may immediately become eligible during the next cleanup cycles, increasing disk and I/O activity and permanently removing history. Check topic overrides, consumer lag, segment ages, storage capacity, and backup requirements before applying the change.

#### Log cleanup policy: `delete`

With `cleanup.policy=delete`, Kafka treats a partition as a rolling history. New record batches are appended to the active segment on the right, while sufficiently old closed segments on the left become eligible for removal according to time or size limits.

```mermaid
flowchart LR
    OLD["Old closed segment<br/>eligible for deletion"] --> S1["Closed segment"]
    S1 --> S2["Closed segment"]
    S2 --> ACTIVE["Active segment<br/>new writes append here"]
    WRITE["New record batches"] --> ACTIVE
    OLD -.-> DELETE["Marked and later<br/>removed from disk"]

    classDef expired fill:#fff1f0,color:#9f1d20,stroke:#d9363e,stroke-width:2px,stroke-dasharray:5 5;
    classDef closed fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef active fill:#6c4df5,color:#fff,stroke:#5034ce,stroke-width:3px;
    classDef input fill:#f5f7fa,color:#202a38,stroke:#687386,stroke-width:1px;
    class OLD,DELETE expired;
    class S1,S2 closed;
    class ACTIVE active;
    class WRITE input;
```

The lifecycle is approximately:

1. Producers append record batches to the active segment.
2. Kafka rolls that segment because of `segment.bytes` or `segment.ms`.
3. A broker background task periodically checks closed segments against retention limits.
4. Kafka selects eligible segments starting from the oldest end of the log.
5. Selected files are marked for deletion and physically removed after the configured deletion delay.
6. The partition's log-start offset advances past the deleted records.

The active segment is not removed by normal retention cleanup. Deletion therefore has segment-level granularity and can temporarily retain more data than the configured limit.

##### Time-only retention

This broker-level configuration keeps approximately one week of history and places no size-based limit on an individual partition:

```properties
log.cleanup.policy=delete
log.retention.hours=168
log.retention.bytes=-1
```

The equivalent topic overrides are:

```properties
cleanup.policy=delete
retention.ms=604800000
retention.bytes=-1
```

`-1` disables that particular limit. Here it disables the size limit; time-based deletion still applies.

##### Size-only retention

This topic has no time limit but attempts to bound each partition to approximately 500 MiB:

```properties
cleanup.policy=delete
retention.ms=-1
retention.bytes=524288000
```

`retention.bytes` is a **per-partition** limit, not a whole-topic limit. For six partitions, `524288000` bytes permits approximately 3 GiB of leader data before segment granularity and overhead. With replication factor three, those partition replicas require roughly 9 GiB across the brokers, again before indexes, metadata, and safety margin.

Because Kafka deletes whole closed segments and keeps an active segment, the physical size can exceed the requested value. If `segment.bytes` is large compared with `retention.bytes`, the overshoot can be substantial. Size-only retention also means records may live indefinitely when traffic is low enough to remain below the byte limit.

##### Combined time and size retention

Most production topics use both limits:

```properties
cleanup.policy=delete
retention.ms=604800000
retention.bytes=107374182400
```

This means “retain up to roughly seven days, but also constrain each partition to roughly 100 GiB.” Kafka can delete old segments when either the time condition or the size condition requires cleanup. The smaller effective window wins during high traffic.

| Configuration | Result |
|---|---|
| `retention.ms=604800000`, `retention.bytes=-1` | Approximately seven days, regardless of size |
| `retention.ms=-1`, `retention.bytes=524288000` | Unlimited by time, approximately 500 MiB per partition |
| Both values positive | Bounded by both age and per-partition size |
| Both values `-1` | No time- or size-based deletion; disk usage can grow without bound |

`cleanup.policy=delete` is suitable for event histories, application logs, telemetry, and other data with a finite replay window. It should not be confused with deleting after consumption: the cleanup policy does not know whether every consumer has processed a record. Monitor disk usage, segment age, consumer lag, and the log-start offset so retention does not remove data that an important consumer still needs.

#### Log cleanup policy: `compact`

Log compaction keeps Kafka useful as a durable stream of the **latest known state for each key**. Instead of deleting records only because they are old, Kafka's log cleaner removes superseded values when a newer record with the same serialized key exists later in the same partition.

Suppose one partition contains:

| Offset | Key | Value |
|---:|---|---|
| 0 | `customer-1` | `{ "name": "Ana", "tier": "basic" }` |
| 1 | `customer-2` | `{ "name": "Sam", "tier": "basic" }` |
| 2 | `customer-1` | `{ "name": "Ana", "tier": "gold" }` |
| 3 | `customer-3` | `{ "name": "Lee", "tier": "basic" }` |
| 4 | `customer-2` | `{ "name": "Sam", "tier": "gold" }` |

After eligible segments are compacted, Kafka may retain:

| Offset | Key | Retained value |
|---:|---|---|
| 2 | `customer-1` | Latest state for `customer-1` |
| 3 | `customer-3` | Latest state for `customer-3` |
| 4 | `customer-2` | Latest state for `customer-2` |

Kafka does not move the surviving records or assign new offsets. Offsets `0` and `1` become gaps, while records at offsets `2`, `3`, and `4` keep their original positions. A consumer must therefore treat offsets as ordered positions, not assume that every numeric offset still corresponds to a readable record.

```mermaid
flowchart LR
    subgraph BEFORE["Before compaction"]
        A0["0: A=v1"] --> B1["1: B=v1"] --> A2["2: A=v2"] --> C3["3: C=v1"] --> B4["4: B=v2"]
    end

    CLEANER["Log cleaner removes<br/>superseded values"]

    subgraph AFTER["After compaction"]
        A2K["2: A=v2"] --> C3K["3: C=v1"] --> B4K["4: B=v2"]
    end

    BEFORE --> CLEANER --> AFTER

    classDef old fill:#fff1f0,color:#9f1d20,stroke:#d9363e,stroke-width:1px;
    classDef kept fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef cleaner fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    class A0,B1 old;
    class A2,C3,B4,A2K,C3K,B4K kept;
    class CLEANER cleaner;
```

Compaction is asynchronous. Producing a newer value does not immediately erase the older value. The active segment is not compacted, and closed segments become cleanable according to cleaner eligibility settings. Consumers can therefore observe several versions of a key before cleanup runs.

##### Keys and partitioning are essential

Compaction compares serialized key bytes. Records intended to represent versions of the same entity must use a stable, non-null key and must reach the same partition:

```java
new ProducerRecord<>("customer-state", "customer-1", customerJson);
```

A changing key, a random key, or a null key prevents Kafka from recognizing records as versions of the same state. Increasing a topic's partition count can also remap future records for a key. Old and new versions may then exist in different partitions, which are compacted independently.

##### Tombstones delete keys

A record with a non-null key and a `null` value is a **tombstone**:

```text
offset 10: customer-1 -> current customer state
offset 25: customer-1 -> null
```

During compaction, the tombstone causes older values for `customer-1` to be removed. Kafka retains the tombstone temporarily so consumers rebuilding state can observe the deletion. After `delete.retention.ms` and a later cleaning cycle, the tombstone itself can also disappear. Kafka 3.9's default `delete.retention.ms` is 24 hours.

This creates an important operational constraint: a consumer performing a complete rebuild should be able to scan the compacted log within the tombstone-retention window, or it may miss a deletion marker and incorrectly preserve deleted state.

##### Cleaner controls

Common topic-level compaction settings and their Kafka 3.9 defaults include:

| Setting | Kafka 3.9 default | Purpose |
|---|---:|---|
| `cleanup.policy` | `delete` | Must include `compact` to enable key-based compaction |
| `segment.bytes` | `1073741824` (1 GiB) | Rolls the active segment when it reaches approximately this size |
| `segment.ms` | `604800000` (7 days) | Ensures an active segment eventually closes even on a low-traffic partition |
| `min.compaction.lag.ms` | `0` | Minimum time a record must remain uncompacted |
| `max.compaction.lag.ms` | Effectively unlimited | Optional upper bound intended to prevent eligible records from waiting indefinitely |
| `delete.retention.ms` | `86400000` (24 hours) | How long deletion tombstones remain available to consumers |
| `min.cleanable.dirty.ratio` | `0.5` | Dirty-log proportion normally required before cleaning becomes worthwhile |

`delete.retention.ms` applies specifically to tombstones; it is not a general delay before Kafka removes every superseded record. `segment.ms` also does not run the cleaner directly. It closes the active segment, allowing that segment to become part of the cleanable region later.

##### How the cleaner rewrites segments

Kafka divides a compacted partition conceptually into:

- a **clean region** that has already been compacted;
- a **dirty region** of closed segments containing newer updates that have not yet been cleaned;
- the **active segment**, which continues receiving writes and is excluded from the current cleaning pass.

```mermaid
flowchart TB
    subgraph BEFORE["Before a cleaning pass"]
        S0["Closed segment<br/>offset range 0–99"] --> S1["Closed segment<br/>offset range 100–199"]
        S1 --> S2["Closed segment<br/>offset range 200–299"]
        S2 --> A["Active segment<br/>new writes continue"]
    end

    S0 --> CLEANER["Log cleaner builds a latest-offset map<br/>and copies only surviving records"]
    S1 --> CLEANER
    S2 --> CLEANER

    CLEANER --> OUT["Cleaned output segment files<br/>covering logical offsets 0–299"]
    OUT --> A2["Same active segment<br/>not rewritten by this pass"]
    A -.->|"continues independently"| A2

    classDef segment fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef active fill:#6c4df5,color:#fff,stroke:#5034ce,stroke-width:3px;
    classDef cleaner fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    class S0,S1,S2,OUT segment;
    class A,A2 active;
    class CLEANER cleaner;
```

The picture is logical: cleaned output may still consist of several physical files because Kafka respects segment-size limits. Kafka does not necessarily merge every input segment into one giant file.

A cleaning pass works approximately as follows:

1. The broker selects a partition whose closed dirty region is eligible for cleaning.
2. The cleaner scans the dirty records and builds an in-memory map from each serialized key to its latest offset.
3. It reads eligible closed segments in order and copies records that must survive into new segment files.
4. A superseded record is skipped when the map shows a newer offset for the same key.
5. Tombstones are retained or removed according to their age and `delete.retention.ms`.
6. Kafka atomically swaps the cleaned files into the log and removes the replaced files after the deletion delay.
7. The active segment continues accepting new writes throughout the process.

Offsets and relative ordering of surviving records do not change. The cleaner removes records but does not renumber or reorder the ones it keeps.

`min.cleanable.dirty.ratio=0.5` generally lets more dirty data accumulate before cleaning. Raising the ratio can make each cleaning pass more I/O-efficient but leaves duplicate values around longer. Lowering it can compact more aggressively but increases cleaner CPU and disk work. `min.compaction.lag.ms` protects very recent records from immediate compaction, while `max.compaction.lag.ms` can place an upper bound on waiting even if the dirty ratio remains low.

Compaction creates disk and I/O work because cleaned files are written before old files are removed. Monitor cleaner backlog, maximum compaction delay, cleaner throughput, disk utilization, and available free space on brokers that host busy compacted partitions.

##### `compact` versus `compact,delete`

The policies can be combined:

```properties
cleanup.policy=compact,delete
retention.ms=2592000000
```

With `compact` alone, Kafka aims to retain the latest known value for each key indefinitely, except for keys removed by tombstones. With `compact,delete`, Kafka still removes superseded values, but time or size retention can eventually delete even the remaining latest values when their segments become old enough. In this example, the topic is compacted and also bounded to approximately 30 days.

| Requirement | Suitable policy |
|---|---|
| Preserve every event for a finite replay period | `delete` |
| Reconstruct the latest state for every key | `compact` |
| Keep latest state while also enforcing a maximum history window | `compact,delete` |

Compacted topics are commonly used for database change streams, entity state, configuration, Kafka Streams changelog topics, and tables that consumers rebuild by replaying keyed updates. They are inappropriate when every historical transition is legally or operationally significant, because older versions are intentionally removed.

A compacted topic remains an ordered log—not an immediately consistent key-value database. Kafka does not provide random lookup by key through the broker API; consumers still scan the log or maintain their own local/materialized state.

## 9. Kafka ecosystem

Kafka's surrounding tools cover more than basic production and consumption:

- **Kafka Connect** moves data between Kafka and external systems using source and sink connectors;
- **Kafka Streams** is a Java library for stateful and stateless stream processing;
- **Schema Registry-style systems** manage event schemas and compatibility, often with Avro, Protobuf, or JSON Schema;
- **CDC connectors** publish database row changes as events;
- **monitoring tools** track broker health, throughput, consumer lag, replication, and storage.

### Why a schema registry is needed

Kafka brokers store record keys and values as byte arrays. The broker knows the topic, partition, offset, timestamp, headers, and raw bytes, but it does not inherently know whether a value represents valid JSON, an Avro record, a Protobuf message, an image, or arbitrary binary data.

```mermaid
flowchart LR
    P["Producer<br/>application"] --> S["Serializer"]
    S -->|"serialized bytes"| K[("Kafka topic<br/>application payload is opaque")]
    K -->|"the stored bytes"| C1["Consumer A<br/>deserializer"]
    K -->|"the stored bytes"| C2["Consumer B<br/>deserializer"]

    CHANGE["Producer changes a field name,<br/>type, or structure"] -.-> S
    C1 -->|"schema mismatch"| F1["Deserialization or<br/>processing failure"]
    C2 -->|"schema mismatch"| F2["Deserialization or<br/>processing failure"]

    classDef kafka fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    classDef application fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef consumer fill:#6c4df5,color:#fff,stroke:#5034ce,stroke-width:2px;
    classDef risk fill:#fff1f0,color:#9f1d20,stroke:#d9363e,stroke-width:2px;

    class K kafka;
    class P,S application;
    class C1,C2 consumer;
    class CHANGE,F1,F2 risk;
```

The broker transports the record but does not verify that the application payload still matches what each consumer expects. A field rename, incompatible type change, or malformed record can therefore reach every subscribed consumer and break their deserialization or processing logic.

Serialization and validation are therefore primarily client responsibilities. Without a shared data contract, one producer can change a field name, type, or structure while consumers still expect the previous format.

#### Pipeline without a Schema Registry

Without a Schema Registry, the producer and consumer usually keep separate assumptions about the record format in their own code or configuration:

```mermaid
flowchart LR
    SRC[("Source<br/>system")] --> P["Producer"]
    P -->|"serializes with its local format"| K[("Kafka<br/>topic")]
    K -->|"opaque record bytes"| C["Consumer"]
    C -->|"writes interpreted data"| TGT[("Target<br/>system")]

    CHANGE["Unchecked field rename,<br/>type change, or malformed value"] -.-> P
    C -->|"mismatch discovered late"| FAIL["Deserialization, processing,<br/>or target-write failure"]

    classDef source fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef kafka fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    classDef consumer fill:#6c4df5,color:#fff,stroke:#5034ce,stroke-width:2px;
    classDef risk fill:#fff1f0,color:#9f1d20,stroke:#d9363e,stroke-width:2px;

    class SRC,P source;
    class K kafka;
    class C,TGT consumer;
    class CHANGE,FAIL risk;
```

The source and target may be databases, APIs, files, search engines, or other applications. Kafka reliably transports and retains the producer's bytes, but it cannot determine whether those bytes still match the consumer's expectations. An incompatible change can therefore pass through Kafka successfully and fail only when the consumer deserializes the event, applies business logic, or writes it to the target.

Teams can manage formats manually with shared classes and documentation, but independently deployed applications can drift. A Schema Registry makes the contract explicit, versions it centrally, and checks evolution before an incompatible schema is adopted.

#### Pipeline with a Schema Registry

Adding a Schema Registry gives the producer and consumer a shared, versioned contract while leaving the main data path unchanged:

```mermaid
flowchart LR
    SRC[("Source<br/>system")] --> P["Producer<br/>schema-aware serializer"]
    P -->|"compact payload + schema ID"| K[("Kafka<br/>topic")]
    K -->|"compact payload + schema ID"| C["Consumer<br/>schema-aware deserializer"]
    C --> TGT[("Target<br/>system")]

    P -.->|"register or look up schema"| SR["Schema Registry<br/>schemas, versions, compatibility"]
    C -.->|"retrieve schema by ID"| SR

    classDef producer fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef kafka fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    classDef consumer fill:#6c4df5,color:#fff,stroke:#5034ce,stroke-width:2px;
    classDef registry fill:#299de0,color:#fff,stroke:#1578ad,stroke-width:2px;

    class SRC,P producer;
    class K kafka;
    class C,TGT consumer;
    class SR registry;
```

The sequence is:

1. The producer selects a schema and registers it or looks up its existing ID.
2. The registry accepts the schema only if it satisfies the configured backward, forward, or full compatibility policy.
3. The producer-side serializer validates and encodes the record, then writes the compact payload and schema ID to Kafka.
4. Kafka stores and transports those bytes without contacting the registry.
5. The consumer reads the schema ID and retrieves the corresponding schema, normally caching it for later records.
6. The consumer deserializes the event and writes the result to the target system.

The registry's main purposes are to store and retrieve versioned schemas and to control schema evolution. Smaller messages are a benefit of compact formats such as Avro combined with a small schema ID; the registry alone does not compress payloads. Because the complete schema is not repeated in every event, producers and consumers can share a precise contract without adding large schema definitions to each Kafka record.

For example, a consumer may expect:

```json
{
  "orderId": "order-42",
  "total": 49.90
}
```

A producer deployment could accidentally begin publishing:

```json
{
  "id": "order-42",
  "total": "49.90 USD"
}
```

Kafka accepts both values because both are just byte sequences to the broker. A consumer expecting `orderId` and a numeric `total` may then fail deserialization, reject the event, or—more dangerously—continue with missing or incorrectly interpreted data.

#### Self-describing records and the broker boundary

A durable event should carry enough metadata for a consumer to determine which contract produced it. "Self-describing" does not usually mean embedding the complete schema in every record. With registry-based serialization, a record commonly includes a schema identifier. The consumer uses that identifier to retrieve and cache the exact schema version. This allows different schema versions to coexist in a retained topic and makes old events reliably readable during replay.

Kafka deliberately treats application keys and values as opaque bytes. A broker understands the Kafka protocol and record-batch envelope, and it can enforce authorization, size limits, checksums, timestamps, quotas, and topic settings. However, it does not interpret a payload field as an integer, string, order ID, or customer object.

Validating application schemas inside every Kafka broker would:

- couple broker operation and upgrades to every data format and domain schema;
- use broker CPU to parse payloads instead of efficiently appending and serving record batches;
- add latency and new failure modes to shared infrastructure;
- make it harder for one cluster to carry Avro, Protobuf, JSON, text, images, and arbitrary binary data;
- blur responsibility between the Kafka platform and application data contracts.

Keeping brokers payload-agnostic also lets Kafka optimize storage and transfer. Kafka relies heavily on the operating system's page cache and can use zero-copy transfer paths such as `sendfile` when serving log data, reducing copies between kernel and user space. This does **not** mean Kafka uses no CPU or that data never enters memory: brokers still process requests, inspect record-batch metadata, manage replication, enforce quotas, and handle networking.

Schema-aware serializers and a registry place validation at the producer boundary, before incompatible data enters a topic. Consumer deserializers then resolve the correct schema version. Compatibility rules allow those contracts to evolve deliberately without unexpectedly breaking downstream consumers.

#### Schema Registry architecture and responsibilities

The Schema Registry is logically separate from the Kafka brokers. It may run as a standalone service, as several instances for high availability, or as part of a managed platform. Producers and consumers normally communicate with it indirectly through schema-aware serializers and deserializers:

- **Producers** register a schema or look up its existing identifier before publishing records.
- **Consumers** use the identifier carried by a record to retrieve the correct schema for deserialization.
- **The registry** stores schema definitions and versions and applies the configured evolution and compatibility rules.
- **Kafka brokers** continue storing and distributing the resulting bytes without understanding the application schema.

It is useful to distinguish two kinds of rejection. The registry rejects a **new incompatible schema** when someone tries to register it. The producer-side serializer rejects a **record that does not conform to its selected schema**, usually before the record reaches Kafka. The registry is not normally in the path of every message and does not inspect each record as Kafka transports it.

A team must also agree on a schema-capable data format and subject-naming strategy. Apache Avro is a common choice because it has a compact binary representation and explicit schema-evolution rules. Protobuf and JSON Schema are also widely supported. A lightweight wire format typically places only a small schema identifier beside the serialized payload rather than embedding the complete schema in every event.

A schema registry provides a central place to store and version the contracts used by producers and consumers. Common schema formats include Avro, Protobuf, and JSON Schema. The exact wire format and registry behavior depend on the chosen implementation, but the typical flow is:

1. A team defines a schema for an event type.
2. The producer's serializer registers the schema or looks up its existing registry ID.
3. The registry checks the new schema against the configured compatibility policy.
4. If accepted, the serializer encodes the record together with a schema identifier or equivalent metadata.
5. Kafka stores and replicates the resulting bytes as usual.
6. The consumer's deserializer reads the identifier, obtains and caches the corresponding schema, and reconstructs the consumer-side object.

```text
                         +-------------------+
producer serializer <--> | Schema Registry   | <--> consumer deserializer
        |                 | schemas + versions|
        v                 +-------------------+
      Kafka  ------------------------------------> consumer
      stores bytes containing schema reference
```

The registry is normally part of schema registration and lookup, not a proxy through which every Kafka record travels. Serializers and deserializers cache schemas so ordinary processing does not require a registry network request for every record.

#### Schema compatibility

Compatibility rules prevent a schema from changing in ways that would unexpectedly break existing data or applications. The precise checks depend on the schema format and registry, but common policies are:

- **Backward compatibility:** code using the new schema can read records written with the previous schema.
- **Forward compatibility:** code using the previous schema can read records written with the new schema.
- **Full compatibility:** both backward and forward compatibility are required.
- **None:** schema evolution is accepted without compatibility checks.

Adding an optional field with a suitable default is often compatible. Renaming a field, changing its type, making an optional field required, or removing a field can be incompatible depending on the format and compatibility policy.

The policy should match the deployment strategy and retention model. Kafka can retain old events for a long time, so a new consumer may need to read records produced by many older schema versions. Compatibility may be checked only against the latest version or transitively against every prior version, depending on registry configuration.

Registries usually organize schemas under **subjects** or another logical name. A common convention gives the key and value of a topic separate subjects because their schemas evolve independently:

```text
orders-key
orders-value
```

Subject naming is an architectural decision. Topic-based naming is simple, while record-based strategies can allow the same event type to be reused across topics. Producers and consumers must use compatible naming strategies or they may look up different subjects for the same records.

#### What a schema registry does—and does not—guarantee

A schema registry can provide:

- a discoverable contract for event fields and types;
- controlled schema evolution;
- version history and ownership visibility;
- generated classes for strongly typed producers and consumers;
- safer deserialization of historical records;
- earlier rejection of incompatible producer changes.

It does not automatically guarantee that every record is semantically correct. A schema can require `total` to be a number without proving that it is non-negative, that a referenced customer exists, or that an order's line items equal its total. Those business rules still belong in application validation or stream-processing logic.

A registry can also be bypassed by a producer that sends arbitrary bytes with a plain serializer. Teams must standardize serializers, permissions, CI checks, and deployment practices if schema enforcement is required. Registry availability, authentication, authorization, backup, and schema caching should also be treated as production concerns.

Use a schema registry when several independently deployed producers and consumers share durable Kafka events and need a controlled contract. For a small private topic with one tightly coupled application, the additional infrastructure may not always be necessary, but the data format should still be documented and versioned deliberately.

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

### Kafka Streams architecture

Kafka Streams is a Java library for building applications that continuously read records from Kafka, transform or combine them, and write results back to Kafka. It is useful when the application needs more processing logic than a normal source or sink connector should contain.

```text
input topics -> Kafka Streams application -> output topics
                         |
                         +-> local state stores
                             backed by Kafka changelog topics
```

Kafka Streams is not a separate server product and does not require a dedicated Streams cluster. The library runs inside an ordinary Java application. The application instances coordinate through Kafka, while the Kafka brokers continue to store the input records, output records, offsets, and replicated state changes.

Typical Kafka Streams use cases include:

- **data transformation**: clean, normalize, filter, route, or reshape events;
- **data enrichment**: join an event stream with reference data, such as adding customer or product information to an order;
- **fraud detection**: combine recent activity and state to identify suspicious behavior as events arrive;
- **monitoring and alerting**: calculate live metrics and emit alerts when a threshold or pattern is detected;
- **real-time aggregation**: continuously calculate counts, totals, rates, and time-windowed results.

The main operational characteristics are:

- it is embedded in a standard Java application rather than deployed to a special Streams service;
- it needs no separate processing cluster beyond the Kafka cluster that stores its records and internal state topics;
- it scales from one application instance to multiple cooperating instances by distributing partition-based tasks;
- it is fault tolerant because failed tasks can move to another instance and rebuild state from Kafka changelog topics;
- it offers exactly-once processing capabilities for Kafka input, output, offsets, and Kafka-backed state;
- topology operators process records one at a time conceptually, although the underlying consumers and producers still fetch, buffer, and send batches for efficiency.

“One record at a time” therefore describes the programming and processing model, not the network transport. It does not mean that Kafka Streams performs a separate network request for every record.

A Streams application defines a **topology**, which is a graph of processing steps:

- source processors read Kafka topics;
- operators filter, map, branch, join, group, aggregate, or window records;
- sink processors write results to Kafka topics;
- state stores retain data required by joins and aggregations.

A small topology can look like this:

```java
Properties properties = new Properties();
properties.put(StreamsConfig.APPLICATION_ID_CONFIG, "event-normalizer");
properties.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
properties.put(
        StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,
        Serdes.String().getClass()
);
properties.put(
        StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG,
        Serdes.String().getClass()
);

StreamsBuilder builder = new StreamsBuilder();

builder.<String, String>stream("raw-events")
        .filter((key, value) -> value != null)
        .mapValues(String::toUpperCase)
        .to("normalized-events");

KafkaStreams streams = new KafkaStreams(builder.build(), properties);
Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
streams.start();
```

`application.id` identifies one logical Streams application. Instances with the same application ID cooperate and divide the work. Kafka Streams creates internal topics whose names include this ID, so unrelated applications must use different IDs.

#### Streams, tables, and processing operations

Kafka Streams provides two main data abstractions:

- **`KStream`** represents an event stream. Every record is an independent fact, such as `OrderCreated` or `PageViewed`.
- **`KTable`** represents the latest value for each key. A later record with the same key updates the previous value, making it suitable for current state such as an account profile or product price.
- **`GlobalKTable`** replicates every partition of a table to every application instance. This can simplify lookups against small reference datasets, but each instance must store the complete table.

Operations are either stateless or stateful:

- stateless operations such as `filter`, `map`, `mapValues`, and `branch` process each record independently;
- stateful operations such as joins, counts, aggregations, and windowing must remember earlier records.

For stateful processing, Kafka Streams normally keeps a local state store close to the processing task. Changes are also written to Kafka changelog topics. If an application instance fails, another instance can reconstruct the store from the changelog and continue processing. Standby replicas can optionally reduce restoration time at the cost of additional storage and network traffic.

#### Partitioning and scaling

Kafka topic partitions determine the maximum useful parallelism of a topology stage. Kafka Streams converts input partitions into processing tasks and assigns those tasks across the running application instances.

```text
topic partition 0 -> task 0 -> application instance A
topic partition 1 -> task 1 -> application instance B
topic partition 2 -> task 2 -> application instance C
```

Starting another instance with the same `application.id` causes tasks to be redistributed. If there are more application processing threads than available tasks, some threads remain idle.

Keys are especially important for stateful operations. Records that must be joined or aggregated together need compatible keys and partitioning. Kafka Streams may create repartition topics when a topology changes keys before a grouping or join. Choosing stable, evenly distributed keys avoids incorrect grouping and hot partitions.

#### Time, windows, and late events

Streams often need to group events by time, for example counting page views in five-minute windows. Kafka Streams distinguishes record timestamps from the wall-clock time of the processing machine. Window definitions, grace periods, and timestamp extraction determine where records belong and how late-arriving records are handled.

Common window types include:

- tumbling windows: fixed, non-overlapping intervals;
- hopping windows: fixed intervals that can overlap;
- sliding windows: windows based on the time difference between related records;
- session windows: activity periods separated by inactivity gaps.

The chosen window and grace period are part of the business meaning of the result, not merely performance settings.

#### Processing guarantees

By default, a Streams application provides at-least-once processing, so failures can cause a record to be processed again. Kafka Streams can use `processing.guarantee=exactly_once_v2` to coordinate consumed offsets, Kafka output records, and Kafka-backed state updates in transactions.

Exactly-once processing applies to work coordinated through Kafka. It does not automatically make an arbitrary HTTP request, database update, email, or other external side effect exactly once. Integrations with external systems still need idempotency, transactions, deduplication, or another explicit consistency strategy.

#### Kafka Streams versus other Kafka APIs

The right API depends on whether the application is publishing events, consuming them with custom behavior, moving data between systems, or transforming streams already in Kafka:

```mermaid
flowchart LR
    APPS["Applications, devices,<br/>and services"] --> P["Producer API"]
    SDB[("Source<br/>database")] --> CS["Kafka Connect<br/>source connector"]

    P -->|"publish records"| K[("Kafka<br/>topics")]
    CS -->|"import records"| K

    K -->|"poll records"| C["Consumer API"]
    C --> OUT["Custom application,<br/>notification, or side effect"]

    K -->|"export records"| CK["Kafka Connect<br/>sink connector"]
    CK --> TDB[("Target<br/>database or service")]

    K -->|"read topics"| KS["Kafka Streams<br/>Java application"]
    KS -->|"write derived topics"| K

    K -->|"query streams and tables"| SQL["ksqlDB<br/>streaming SQL"]
    SQL -->|"write derived topics"| K

    classDef api fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef kafka fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    classDef stream fill:#299de0,color:#fff,stroke:#1578ad,stroke-width:2px;
    classDef external fill:#f5f7fa,color:#202a38,stroke:#687386,stroke-width:1px;

    class P,C,CS,CK api;
    class K kafka;
    class KS,SQL stream;
    class APPS,SDB,OUT,TDB external;
```

| Tool | Best fit |
|---|---|
| Producer API | Publishing events from a custom application, service, or device with direct control over keys, partitions, acknowledgements, batching, and retries |
| Consumer API | Reading events into custom application logic that needs direct control over polling, consumer groups, offset commits, retries, or external side effects |
| Kafka Connect | Moving data between Kafka and external systems using reusable source and sink connector plugins |
| Kafka Streams | Building Java applications for continuous transformations, joins, windows, aggregations, and Kafka-backed state |
| ksqlDB | Expressing stream and table transformations with SQL while a separate ksqlDB server runs and manages the queries |

Kafka Streams is a good choice when Kafka topics are the main inputs and outputs and the application needs real-time business logic. Kafka Connect is usually simpler when the requirement is only to copy data between Kafka and another system.

ksqlDB, formerly branded KSQL, belongs to the Confluent ecosystem rather than the core Apache Kafka distribution. It is useful when a transformation can be expressed naturally in streaming SQL. Kafka Streams provides more control and general-purpose Java code, whereas ksqlDB trades some of that flexibility for faster SQL-based development and an independently operated server layer.

Official reference: [Kafka 3.9 Streams documentation](https://kafka.apache.org/39/documentation/streams/).

### Kafka multi-cluster replication

A Kafka cluster can span several availability zones that have low-latency, reliable networking within one region. Stretching one cluster across distant geographic regions is usually a poor design: every produce request, replica acknowledgement, controller operation, leader election, and recovery is exposed to WAN latency and network partitions. Most global architectures therefore operate an independent Kafka cluster in each region and copy selected data asynchronously between them.

```mermaid
flowchart LR
    subgraph AMER["Americas region"]
        AA["Local applications"] --> KA[("Kafka cluster A")]
    end

    subgraph EUROPE["Europe region"]
        EA["Local applications"] --> KE[("Kafka cluster B")]
    end

    subgraph APAC["Asia-Pacific region"]
        PA["Local applications"] --> KP[("Kafka cluster C")]
    end

    subgraph CENTRAL["Analytics or recovery region"]
        KD[("Kafka cluster D")]
        DA["Analytics, archive,<br/>or standby applications"]
        KD --> DA
    end

    KA -.->|"asynchronous replication<br/>of selected topics"| KD
    KE -.->|"asynchronous replication<br/>of selected topics"| KD
    KP -.->|"asynchronous replication<br/>of selected topics"| KD

    classDef app fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef kafka fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    class AA,EA,PA,DA app;
    class KA,KE,KP,KD kafka;
```

Applications normally connect to their local cluster. Replication runs between clusters in the background, so remote data arrives after some delay. This provides regional isolation but creates a non-zero **recovery point objective (RPO)**: records that have not reached the remote cluster can be unavailable or lost if the source region fails permanently.

Common multi-cluster patterns include:

| Pattern | Description | Main concern |
|---|---|---|
| Active/passive disaster recovery | One cluster serves production traffic and replicates to a standby cluster | Test failover, offset translation, write fencing, and failback |
| Active/active by region | Applications write locally and consume replicated events from other regions | Avoid conflicting writes and replication loops |
| Hub and spoke | Regional clusters replicate selected data to a central cluster | The hub needs enough WAN, storage, and processing capacity |
| Aggregation | Many edge or departmental clusters feed analytics into one cluster | Define topic ownership, naming, filtering, and retention |
| Migration | Data is mirrored temporarily while clients move to a new cluster | Decide the cutover point and stop duplicate writers safely |

Apache Kafka provides **MirrorMaker 2**, which is built on Kafka Connect. Its main connector roles are:

- `MirrorSourceConnector`: reads source topics and writes their records to the target cluster;
- `MirrorCheckpointConnector`: creates consumer-offset checkpoints and can synchronize offsets for failover workflows;
- `MirrorHeartbeatConnector`: emits heartbeats used to observe connectivity and replication paths.

#### Replication mechanics and offsets

At its core, most replication software is a specialized Kafka consumer connected to the source cluster plus a Kafka producer connected to the target cluster:

```mermaid
flowchart LR
    ST[("Source cluster<br/>topic partition")] -->|"consume source records"| RC["Replication consumer"]
    RC --> CP["Checkpoint, filtering,<br/>topic mapping, and retries"]
    CP --> RP["Replication producer"]
    RP -->|"produce copied records"| TT[("Target cluster<br/>topic partition")]

    RC -.-> OM["Source-to-target<br/>offset mappings"]
    RP -.-> OM

    classDef kafka fill:#2f3b4d,color:#fff,stroke:#202a38,stroke-width:2px;
    classDef process fill:#247bf2,color:#fff,stroke:#145ec0,stroke-width:2px;
    classDef metadata fill:#f5f7fa,color:#202a38,stroke:#687386,stroke-width:1px;
    class ST,TT kafka;
    class RC,RP process;
    class CP,OM metadata;
```

With a normal consumer-producer pipeline, the target broker assigns new offsets as records arrive. Source offset `42` therefore does not inherently become target offset `42`, and the record at offset `42` in two clusters is not guaranteed to be the same. Filtering, retries, pre-existing target data, retention, transaction markers, and independent writes can all make the offset spaces diverge.

This does not mean failover must start from an arbitrary position. MirrorMaker 2 emits **offset-sync** records that map source offsets to target offsets and **checkpoint** records that associate consumer-group positions with those mappings. It can periodically synchronize translated group offsets to the target cluster when configured and when the target group is not actively consuming. The mapping can lag, so failover procedures still need testing and an explicit decision about possible replay or skipped records.

Offset behavior depends on the replication technology. A basic replicator normally creates new target offsets; MirrorMaker 2 translates positions using checkpoints; some vendor-specific technologies, such as Confluent Cluster Linking mirror topics, can preserve offsets. Never assume offset preservation—verify the selected tool, topology, configuration, and failover procedure.

#### Choosing a replication tool

Evaluate existing, supported replication technology before building a custom consumer-producer service. Replication must handle topic discovery, partition changes, retries, duplicates, backpressure, security, metrics, checkpoints, configuration synchronization, and recovery after partial failure.

| Tool or approach | Model | Guidance |
|---|---|---|
| [Apache MirrorMaker 2](https://kafka.apache.org/39/operations/geo-replication-cross-cluster-data-mirroring/) | Open-source Kafka Connect connectors shipped with Kafka | The normal starting point for Apache Kafka 3.9. The original MirrorMaker 1 is deprecated. |
| [Confluent Cluster Linking](https://docs.confluent.io/platform/current/multi-dc-deployments/cluster-linking/) | Commercial, broker-integrated mirror topics | Does not require Connect and can provide byte-for-byte, offset-preserving replication where the supported Confluent deployment permits it. |
| [Confluent Replicator](https://docs.confluent.io/platform/current/multi-dc-deployments/) | Commercial Kafka Connect-based replication | Useful in supported Confluent environments; licensing and feature behavior must be included in the design. |
| [Uber uReplicator](https://github.com/uber/uReplicator) | Open-source replication system originally built to improve MirrorMaker 1 operations | A historically important alternative. Its architecture and documentation include older ZooKeeper-era dependencies, so verify maintenance and compatibility before adopting it for Kafka 3.9/KRaft. |
| [Salesforce Mirus](https://github.com/salesforce/mirus) | Open-source, Kafka Connect-based cross-cluster replication | Designed for high-volume multi-cluster operation; evaluate its current release activity, Kafka compatibility, and operational fit. |
| Custom Kafka, Flink, or stream-processing application | Application-specific consumer and producer | Consider only when requirements cannot be met by a supported replicator and the team is prepared to own all failure, offset, scaling, and upgrade behavior. |
| Managed-cloud replication | Provider-specific service | Can reduce operational work, but verify supported sources and targets, offset behavior, networking, cost, security, and portability. |

Company-specific tools are useful case studies, not automatic recommendations. Many were created to solve limitations of MirrorMaker 1 at a particular scale and time. For a new Kafka 3.9 design, compare the current MirrorMaker 2 implementation and supported platform-native options against measured requirements before selecting an older project or writing a new replicator.

MirrorMaker 2 uses cluster aliases and, by default, names a remote topic using its source, such as `us.orders`. This makes provenance visible and helps prevent a record from being copied endlessly around a bidirectional topology. Replacing this policy with identical topic names requires careful loop prevention and clear ownership rules.

Multi-cluster replication is not the same as partition replication inside one Kafka cluster:

- in-cluster replicas share one partition identity and participate in leader election;
- remote clusters have independent brokers, cluster IDs, partition logs, and offsets;
- cross-cluster copying is normally asynchronous and consumer-producer replicators assign target-cluster offsets unless the selected technology explicitly preserves them;
- Kafka transactions and exactly-once guarantees do not automatically span clusters;
- consumer positions may require checkpointing and offset translation during failover.

Topic data alone is not a complete platform recovery plan. Verify which topic configurations are synchronized and manage ACLs, users, certificates, quotas, Schema Registry subjects, connector configurations, secrets, application state, and external databases separately when the replication tool does not copy them.

For active/active deployments, a safer design gives each region ownership of distinct topics or keys and treats replicated topics as read-only remote views. Allowing two regions to modify the same logical record independently creates conflict-resolution and split-brain problems that Kafka does not solve automatically.

Secure inter-cluster links with TLS and authentication, budget for WAN bandwidth and egress cost, and monitor replication lag, checkpoint freshness, throughput, errors, and heartbeats. Disaster-recovery exercises should measure both **RPO**—how much recent data may be missing—and **recovery time objective (RTO)**—how long applications take to resume safely in the target region.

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
