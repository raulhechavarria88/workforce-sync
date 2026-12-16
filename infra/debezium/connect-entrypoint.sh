#!/bin/bash
# Starts a single-node Kafka Connect worker. BOOTSTRAP_SERVERS is required.
set -euo pipefail

: "${BOOTSTRAP_SERVERS:?BOOTSTRAP_SERVERS must be set}"
CONFIG=/tmp/connect-distributed.properties

cat > "$CONFIG" <<PROPS
bootstrap.servers=${BOOTSTRAP_SERVERS}
group.id=${CONNECT_GROUP_ID:-workforce-sync-connect}
listeners=http://0.0.0.0:8083
plugin.path=/opt/connect-plugins
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
config.storage.topic=_connect-configs
offset.storage.topic=_connect-offsets
status.storage.topic=_connect-status
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
offset.flush.interval.ms=1000
PROPS

exec /opt/kafka/bin/connect-distributed.sh "$CONFIG"
