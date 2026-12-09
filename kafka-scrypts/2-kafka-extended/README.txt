Kafka Connect OpenSearch example
================================

Versions:
- Apache Kafka and Kafka Connect: 3.9.1
- Aiven OpenSearch Sink Connector: 1.0.1
- OpenSearch and OpenSearch Dashboards: 1.2.4 / 1.2.0

The connector version is intentionally from the OpenSearch 1.x line so it
matches the course's existing OpenSearch 1.2.4 container.

Install the OpenSearch connector into Kafka 3.9.1:

    ./install-opensearch-connector.sh

Start the existing OpenSearch stack from this directory:

    docker compose -f ../../kafka-consumer-opensearch/docker-compose.yml up -d

Start the sink connector with Kafka Connect 3.9.1:

    ./1-kafka-connect-opensearch.sh

Do not invoke the bare `connect-standalone.sh` command. Your current PATH points
that command to Kafka Connect 4.4.0. The launch scripts above use the full path
to Kafka Connect 3.9.1.

OpenSearch is available at http://localhost:9200.
OpenSearch Dashboards is available at http://localhost:5601.

To inspect the indexed records in OpenSearch Dashboards Dev Tools:

    GET wikimedia.recentchange/_search
    {
      "query": {
        "match_all": {}
      }
    }
