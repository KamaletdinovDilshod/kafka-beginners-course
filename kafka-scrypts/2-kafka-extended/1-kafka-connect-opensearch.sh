#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "${SCRIPT_DIR}"

exec /home/user/kafka_2.13-3.9.1/bin/connect-standalone.sh \
  config/connect-standalone.properties \
  config/opensearch.properties
