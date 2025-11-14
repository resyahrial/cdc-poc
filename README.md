# CDC POC with Debezium, PostgreSQL, Kafka, and Avro

This is a complete Proof of Concept (POC) for implementing Change Data Capture (CDC) using:
- **Debezium** - for capturing database changes
- **PostgreSQL** - source database with logical replication
- **Apache Kafka** - message broker for streaming events
- **Avro** - serialization format for data
- **Confluent Schema Registry** - for managing Avro schemas

## Architecture

```
PostgreSQL (with logical replication)
    ↓
Debezium Connector (Kafka Connect)
    ↓
Kafka Topics (with Avro serialization)
    ↓
Schema Registry (Avro schemas)
    ↓
Consumer Applications (Node.js / Python)
```

## Components

1. **PostgreSQL** - Database with sample tables (customers, orders, order_items)
2. **Zookeeper** - Coordination service for Kafka
3. **Kafka** - Message broker
4. **Schema Registry** - Manages Avro schemas
5. **Kafka Connect** - Runs Debezium PostgreSQL connector
6. **Kafka UI** - Web interface for monitoring
7. **Consumer Applications** - Example consumers in Node.js and Python

## Prerequisites

- Docker and Docker Compose
- Node.js (for Node.js consumer)
- Python 3.x (for Python consumer)
- curl and jq (for setup script)

## Quick Start

### 1. Start the Infrastructure

```bash
# Start all services
docker-compose up -d

# Check if all services are running
docker-compose ps
```

Wait for all services to be healthy (approximately 30-60 seconds).

### 2. Set Up the Debezium Connector

```bash
# Make the script executable
chmod +x setup-connector.sh

# Run the setup script
./setup-connector.sh
```

This will create a Debezium connector that captures changes from PostgreSQL tables.

### 3. Verify the Setup

#### Check Kafka Topics

```bash
# List all topics
docker exec cdc-kafka kafka-topics --bootstrap-server localhost:9092 --list
```

You should see topics like:
- `cdc.public.customers`
- `cdc.public.orders`
- `cdc.public.order_items`

#### Check Schema Registry

```bash
# List all schemas
curl http://localhost:8081/subjects
```

#### Access Kafka UI

Open http://localhost:8080 in your browser to view:
- Topics and messages
- Consumer groups
- Kafka Connect connectors
- Schema Registry schemas

### 4. Run a Consumer

#### Node.js Consumer

```bash
cd consumer
npm install
npm start
```

#### Python Consumer

```bash
cd consumer
pip install -r requirements.txt
python consumer.py
```

### 5. Test CDC

Open a PostgreSQL connection and make changes:

```bash
# Connect to PostgreSQL
docker exec -it cdc-postgres psql -U postgres -d cdc_demo
```

Try these SQL commands:

```sql
-- Insert a new customer
INSERT INTO customers (name, email) 
VALUES ('Alice Williams', 'alice@example.com');

-- Update a customer
UPDATE customers 
SET name = 'John Doe Updated' 
WHERE id = 1;

-- Delete a customer
DELETE FROM customers WHERE id = 3;

-- Insert an order
INSERT INTO orders (customer_id, total_amount, status) 
VALUES (1, 299.99, 'pending');
```

Watch the consumer output to see CDC events in real-time!

## Understanding the CDC Events

Each CDC event contains:

- **Key**: The primary key of the changed record
- **Value**: The full record data plus metadata
- **Operation Type** (`__op`):
  - `c` - CREATE (INSERT)
  - `u` - UPDATE
  - `d` - DELETE
  - `r` - READ (initial snapshot)

Example event structure:

```json
{
  "id": 1,
  "name": "John Doe",
  "email": "john.doe@example.com",
  "created_at": "2025-11-14T10:00:00Z",
  "updated_at": "2025-11-14T10:00:00Z",
  "__op": "c",
  "__db": "cdc_demo",
  "__table": "customers",
  "__ts_ms": 1699963200000
}
```

## Debezium Connector Configuration

The connector is configured to:
- Capture changes from `customers`, `orders`, and `order_items` tables
- Use Avro format for both keys and values
- Store schemas in Schema Registry
- Use PostgreSQL's native `pgoutput` plugin
- Transform events to extract the new record state
- Include operation metadata in the output

Key configuration options in `debezium-connector.json`:

```json
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "plugin.name": "pgoutput",
  "key.converter": "io.confluent.connect.avro.AvroConverter",
  "value.converter": "io.confluent.connect.avro.AvroConverter",
  "transforms": "unwrap",
  "snapshot.mode": "initial"
}
```

## Avro Schema Management

Schemas are automatically registered to the Schema Registry when Debezium produces messages. You can view them:

```bash
# List all subjects
curl http://localhost:8081/subjects

# Get schema for a specific topic
curl http://localhost:8081/subjects/cdc.public.customers-value/versions/latest
```

## Monitoring and Troubleshooting

### Check Connector Status

```bash
curl http://localhost:8083/connectors/postgres-connector/status | jq
```

### View Connector Logs

```bash
docker logs cdc-kafka-connect -f
```

### Check PostgreSQL Replication Slot

```bash
docker exec -it cdc-postgres psql -U postgres -d cdc_demo -c "SELECT * FROM pg_replication_slots;"
```

### View Kafka Messages Directly

```bash
# Consume from a topic
docker exec cdc-kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic cdc.public.customers \
  --from-beginning
```

## Stopping the Infrastructure

```bash
# Stop all services
docker-compose down

# Stop and remove volumes (clears all data)
docker-compose down -v
```

## Project Structure

```
cdc-poc/
├── docker-compose.yml          # Infrastructure definition
├── init-db.sql                 # PostgreSQL schema and sample data
├── debezium-connector.json     # Debezium connector configuration
├── setup-connector.sh          # Script to deploy connector
├── consumer/
│   ├── consumer.js             # Node.js consumer
│   ├── consumer.py             # Python consumer
│   ├── package.json            # Node.js dependencies
│   └── requirements.txt        # Python dependencies
└── README.md                   # This file
```

## Key Features Demonstrated

1. **Logical Replication**: PostgreSQL configured with `wal_level=logical`
2. **Avro Serialization**: Efficient binary format with schema evolution support
3. **Schema Registry**: Centralized schema management
4. **Event Transformation**: Extracting new record state with metadata
5. **Initial Snapshot**: Capturing existing data on connector start
6. **Real-time CDC**: Capturing INSERT, UPDATE, DELETE operations
7. **Multiple Consumers**: Examples in both Node.js and Python

## Common Use Cases

- **Data Synchronization**: Keep multiple databases in sync
- **Event-Driven Architecture**: Trigger actions based on data changes
- **Audit Logging**: Track all changes to critical tables
- **Cache Invalidation**: Update caches when database changes
- **Analytics**: Stream changes to data warehouses
- **Search Index Updates**: Keep search indexes synchronized

## Advanced Configuration

### Filtering Tables

Edit `debezium-connector.json` to change which tables are captured:

```json
"table.include.list": "public.customers,public.orders"
```

### Handling Deletes

Configure how deletes are handled:

```json
"transforms.unwrap.delete.handling.mode": "rewrite|drop|none"
```

### Snapshot Mode

Configure initial snapshot behavior:

```json
"snapshot.mode": "initial|never|always|exported|custom"
```

## Performance Considerations

1. **Replication Slots**: Monitor slot lag to prevent WAL growth
2. **Kafka Partitioning**: Use proper partition keys for scalability
3. **Consumer Groups**: Scale consumers horizontally
4. **Schema Caching**: Schema Registry caches schemas in clients
5. **Batch Size**: Tune Kafka producer/consumer batch sizes

## References

- [Debezium Documentation](https://debezium.io/documentation/)
- [PostgreSQL Logical Replication](https://www.postgresql.org/docs/current/logical-replication.html)
- [Apache Avro](https://avro.apache.org/)
- [Confluent Schema Registry](https://docs.confluent.io/platform/current/schema-registry/)

## License

MIT
