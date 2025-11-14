#!/bin/bash

# Wait for Kafka Connect to be ready
echo "Waiting for Kafka Connect to be ready..."
until curl -s http://localhost:8083/connectors > /dev/null 2>&1; do
    echo "Kafka Connect is not ready yet. Waiting..."
    sleep 5
done

echo "Kafka Connect is ready!"

# Delete existing connector if it exists
echo "Checking for existing connector..."
curl -X DELETE http://localhost:8083/connectors/postgres-connector 2>/dev/null

sleep 2

# Create the Debezium PostgreSQL connector
echo "Creating Debezium PostgreSQL connector..."
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @debezium-connector.json

echo ""
echo "Connector created! Checking status..."
sleep 3

# Check connector status
curl -s http://localhost:8083/connectors/postgres-connector/status | jq '.'

echo ""
echo "Listing all connectors:"
curl -s http://localhost:8083/connectors | jq '.'
