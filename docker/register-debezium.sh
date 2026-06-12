#!/bin/bash
# Register Debezium Postgres CDC connector
# Run after kafka-connect is healthy: docker compose up -d && sleep 30 && ./register-debezium.sh

CONNECT_URL="http://localhost:8083/connectors"

curl -s -X POST "$CONNECT_URL" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "orders-cdc-connector",
    "config": {
      "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
      "database.hostname": "postgres",
      "database.port": "5432",
      "database.user": "app",
      "database.password": "secret",
      "database.dbname": "orders_db",
      "database.server.name": "orders_db",
      "topic.prefix": "cdc",
      "table.include.list": "public.orders,public.order_line_items",
      "plugin.name": "pgoutput",
      "slot.name": "debezium_slot",
      "publication.name": "debezium_pub",
      "key.converter": "org.apache.kafka.connect.json.JsonConverter",
      "value.converter": "org.apache.kafka.connect.json.JsonConverter",
      "key.converter.schemas.enable": "false",
      "value.converter.schemas.enable": "false",
      "decimal.handling.mode": "double",
      "time.precision.mode": "connect",
      "tombstones.on.delete": "true",
      "snapshot.mode": "initial",
      "transforms": "unwrap,route",
      "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
      "transforms.unwrap.drop.tombstones": "false",
      "transforms.unwrap.delete.handling.mode": "rewrite",
      "transforms.route.type": "org.apache.kafka.connect.transforms.ReplaceField$Value",
      "errors.tolerance": "all",
      "errors.deadletterqueue.topic.name": "cdc.DLT",
      "errors.deadletterqueue.topic.replication.factor": "3"
    }
  }' | jq .

echo "Connector registered. Check status:"
curl -s "$CONNECT_URL/orders-cdc-connector/status" | jq .
