#!/usr/bin/env bash
set -euo pipefail

CONNECTOR_VERSION="1.0.1"
KAFKA_391_HOME="${KAFKA_391_HOME:-/home/user/kafka_2.13-3.9.1}"
PLUGIN_DIR="${KAFKA_391_HOME}/connectors/opensearch-connector-for-apache-kafka"
DOWNLOAD_URL="https://github.com/Aiven-Open/opensearch-connector-for-apache-kafka/releases/download/v${CONNECTOR_VERSION}/opensearch-connector-for-apache-kafka-${CONNECTOR_VERSION}.tar"

if [[ ! -x "${KAFKA_391_HOME}/bin/connect-standalone.sh" ]]; then
  echo "Kafka Connect 3.9.1 was not found at ${KAFKA_391_HOME}." >&2
  echo "Set KAFKA_391_HOME to the Kafka 3.9.1 installation directory." >&2
  exit 1
fi

if [[ -e "${PLUGIN_DIR}" ]]; then
  echo "OpenSearch connector directory already exists: ${PLUGIN_DIR}" >&2
  echo "Remove or rename it manually before reinstalling." >&2
  exit 1
fi

ARCHIVE="$(mktemp)"
trap 'rm -f "${ARCHIVE}"' EXIT

curl --fail --location "${DOWNLOAD_URL}" --output "${ARCHIVE}"
mkdir -p "${PLUGIN_DIR}"
tar --extract --file "${ARCHIVE}" --directory "${PLUGIN_DIR}" --strip-components=1

echo "Installed OpenSearch connector ${CONNECTOR_VERSION} in ${PLUGIN_DIR}"
