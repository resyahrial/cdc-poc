# CDC POC with Debezium, PostgreSQL, Strimzi Kafka & Apicurio Registry

Change Data Capture (CDC) implementation using Debezium, PostgreSQL, Strimzi Kafka, and Apicurio Registry with a Go consumer.

## What This Does

Captures database changes in real-time:
- **INSERT** → CREATE event
- **UPDATE** → UPDATE event  
- **DELETE** → DELETE event

Events are serialized as Avro and consumed by a Go application.

## Architecture

```
PostgreSQL (with logical replication)
    ↓
Debezium Connector (Kafka Connect)
    ↓
Strimzi Kafka Topics (with Avro serialization)
    ↓
Apicurio Registry (Avro schemas)
    ↓
Consumer Applications (Go with Sarama)
```

## Quick Start

```bash
make up          # Start all services
make setup       # Setup Debezium (wait 30s after 'up')
make consumer    # Run consumer
make test-insert # Test CDC in another terminal
```

## Components

- **PostgreSQL** (port 54320) - Source database with logical replication
- **Strimzi Kafka** (port 29092) - Event streaming (Apache Kafka distribution)
- **Zookeeper** (port 2181) - Kafka coordination
- **Apicurio Registry** (port 8081) - Avro schema management
- **Kafka Connect** (port 8083) - Debezium connector with Apicurio support
- **Kafka UI** (port 8080) - Web monitoring at http://localhost:8080

## Key Technologies

- **Strimzi**: Production-ready Kafka distribution for Kubernetes and Docker
- **Apicurio Registry**: Open-source schema registry with full Avro support
- **Debezium**: Enterprise-grade CDC platform
- **Sarama**: Pure Go Kafka client library
- **goavro**: Avro serialization/deserialization for Go

## How to Test

```bash
make test-insert   # Insert a customer
make test-update   # Update a customer
make test-delete   # Delete a customer
make psql          # Connect to PostgreSQL for manual testing
```

Watch the consumer terminal to see CDC events appear!

## Example Output

```
================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.customers
Partition: 0
Offset:    16
Timestamp: 2026-01-27 16:15:24

🔑 Key:
{
  "id": 18
}

📦 Value:
{
  "__db": {
    "string": "cdc_demo"
  },
  "__deleted": {
    "string": "false"
  },
  "__op": {
    "string": "c"
  },
  "__table": {
    "string": "customers"
  },
  "__ts_ms": {
    "long": 1769505324168
  },
  "created_at": {
    "long.timestamp-millis": "2026-01-27T09:15:24.093Z"
  },
  "email": "direct1769505323@example.com",
  "id": 18,
  "name": "Direct Avro",
  "updated_at": {
    "long.timestamp-millis": "2026-01-27T09:15:24.093Z"
  }
}

⚡ Operation: ➕ CREATE
================================================================================
```

## How Apicurio Registry Works

Unlike Confluent Schema Registry which embeds schema IDs in message payloads, **Apicurio Registry stores schema IDs in Kafka message headers**:

- **Header**: `apicurio.key.globalId` (8-byte big-endian integer)
- **Header**: `apicurio.value.globalId` (8-byte big-endian integer)
- **Payload**: Pure Avro binary data (no schema ID prefix)

The consumer extracts the global ID from headers and fetches the schema from Apicurio Registry on-demand, with caching for performance.

## Consumer Implementation

The Go consumer is built from scratch using:
- **Sarama**: Low-level Kafka client (no heavy frameworks)
- **goavro/v2**: Avro deserialization library
- **Direct HTTP**: Schema fetching from Apicurio Registry

Key features:
1. Reads schema IDs from Kafka message headers
2. Fetches schemas from Apicurio Registry API (`/apis/registry/v2/ids/globalIds/{id}`)
3. Caches schemas in memory for performance
4. Deserializes pure Avro binary data
5. Displays CDC events with operation types (CREATE/UPDATE/DELETE)

## Available Commands

```bash
# Infrastructure
make up              # Start all services
make down            # Stop all services
make down-volumes    # Stop and remove data
make logs            # View all logs

# Setup & Run
make setup           # Setup Debezium connector
make consumer        # Run consumer

# Testing
make test-insert     # Insert test data
make test-update     # Update test data
make test-delete     # Delete test data
make psql            # Connect to PostgreSQL

# Monitoring
make status          # Check service status
make topics          # List Kafka topics
make schemas         # List schemas in Apicurio Registry
make ui              # Open Kafka UI
```

## Project Structure

```
cdc-poc/
├── docker-compose.yml              # All services (Strimzi Kafka, Apicurio, etc.)
├── Dockerfile.connect              # Custom Kafka Connect image with Apicurio support
├── debezium-connector.json         # CDC configuration (Apicurio converters)
├── init-db.sql                     # Sample database
├── setup-connector.sh              # Deploy connector
├── Makefile                        # Convenience commands
└── consumer/
    ├── main.go                     # Go consumer (Sarama + goavro)
    └── go.mod                      # Go dependencies
```

## Troubleshooting

**Consumer fails to start:**
```bash
cd consumer
go mod download
go run main.go
```

**No schemas in Apicurio Registry:**
```bash
# Ensure connector is running
curl http://localhost:8083/connectors/postgres-connector/status

# Trigger a change to create schemas
make test-insert

# Check schemas in Apicurio
curl http://localhost:8081/apis/registry/v2/search/artifacts
```

**Check Apicurio Registry health:**
```bash
curl http://localhost:8081/apis/registry/v2/system/info
```

**View schemas by global ID:**
```bash
# Get schema with global ID 1
curl http://localhost:8081/apis/registry/v2/ids/globalIds/1
```

## Cleanup

```bash
make down           # Stop services
make down-volumes   # Stop and remove all data
```

## Message Keys and Idempotency

Each CDC message includes a **key** containing the primary key of the database record. This ensures:

1. **Idempotency**: The same record change always has the same key
2. **Ordering**: Changes to the same record go to the same Kafka partition (ordered)
3. **Deduplication**: Consumers can use the key to detect/skip duplicate messages
4. **Compaction**: Kafka topic compaction keeps only the latest state per key

**Example:**
- Key: `{"id": 123}` 
- Value: Full record with all fields

If you insert, update, or delete customer ID=123, all events will have the same key `{"id": 123}`, ensuring they're processed in order on the same partition.

## References

- [Debezium](https://debezium.io/) - CDC platform
- [Strimzi](https://strimzi.io/) - Kafka on Kubernetes and Docker
- [Apicurio Registry](https://www.apicur.io/registry/) - Open-source schema registry
- [Sarama](https://github.com/Shopify/sarama) - Go Kafka client
- [goavro](https://github.com/linkedin/goavro) - Avro for Go

## Architecture

```
PostgreSQL (with logical replication)
    ↓
Debezium Connector (Kafka Connect)
    ↓
Strimzi Kafka Topics (with Avro serialization)
    ↓
Apicurio Registry (Avro schemas stored with global IDs)
    ↓
Consumer Applications (Go with Sarama)
```

## Components

1. **PostgreSQL** - Database with sample tables (customers, orders, order_items)
2. **Zookeeper** - Coordination service for Kafka
3. **Strimzi Kafka** - Open-source Kafka distribution optimized for containers
4. **Apicurio Registry** - Schema registry with REST API and UI
5. **Kafka Connect** - Runs Debezium PostgreSQL connector with Apicurio converters
6. **Kafka UI** - Web interface for monitoring
7. **Consumer Application** - Go-based consumer with Sarama and goavro

## Prerequisites

- Docker and Docker Compose
- Go 1.21 or higher (for running the consumer)
- curl and jq (for setup script)

### Installing Go Dependencies

```bash
cd consumer
go mod download
```

## Quick Start

### Using Makefile (Recommended)

```bash
# Start everything and run consumer in one command
make all

# Or step by step:
make up          # Start Docker services
make setup       # Setup Debezium connector
make consumer    # Run consumer

# Test CDC
make test-insert  # Insert test data
make test-update  # Update test data
make test-delete  # Delete test data

# View help
make help
```

### Manual Setup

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
curl http://localhost:8081/apis/registry/v2/search/artifacts

# Get specific schema
curl http://localhost:8081/apis/registry/v2/ids/globalIds/1
```

#### Access Kafka UI

Open http://localhost:8080 in your browser to view:
- Topics and messages
- Consumer groups
- Kafka Connect connectors
- Schema Registry schemas

### 4. Run the Consumer

```bash
cd consumer

# Install Go dependencies
go mod download

# Run the consumer
go run main.go
```

The consumer will connect to Kafka and start displaying CDC events in real-time.

The consumer automatically:
1. Extracts schema global IDs from Kafka message headers
2. Fetches schemas from Apicurio Registry
3. Caches schemas in memory
4. Deserializes Avro binary data
5. Displays formatted CDC events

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

The connector is configured to work with Apicurio Registry:
- Capture changes from `customers`, `orders`, and `order_items` tables
- Use Avro format for both keys and values
- Store schemas in Apicurio Registry
- Store schema IDs in Kafka message headers (Apicurio approach)
- Use PostgreSQL's native `pgoutput` plugin
- Transform events to extract the new record state
- Include operation metadata in the output

Key configuration options in `debezium-connector.json`:

```json
{
  "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
  "plugin.name": "pgoutput",
  "key.converter": "io.apicurio.registry.utils.converter.AvroConverter",
  "key.converter.apicurio.registry.url": "http://schema-registry:8080/apis/registry/v2",
  "key.converter.apicurio.registry.auto-register": "true",
  "key.converter.apicurio.registry.as-confluent": "true",
  "value.converter": "io.apicurio.registry.utils.converter.AvroConverter",
  "value.converter.apicurio.registry.url": "http://schema-registry:8080/apis/registry/v2",
  "value.converter.apicurio.registry.auto-register": "true",
  "value.converter.apicurio.registry.as-confluent": "true",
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
curl http://localhost:8081/subjects/cdc.public.customers-value/versions/latest | jq '.schema | fromjson'
```

### Generating Go Code from Avro Schemas

The consumer uses strongly-typed Go structs generated from Avro schemas for better type safety and performance.

#### Automatic Schema Fetching

When the database schema changes, Debezium automatically registers the new Avro schema to Schema Registry. Your consumer can then automatically fetch and generate code:

```bash
cd consumer

# Fetch schemas from Registry and generate Go code
./fetch-and-generate.sh
```

**This will:**
1. Connect to Schema Registry
2. Fetch latest schemas for all CDC topics
3. Save schemas to `consumer/schemas/` directory
4. Generate type-safe Go code in `consumer/generated/`

#### Watch for Automatic Regeneration

For development, you can watch for schema changes and auto-regenerate:

```bash
cd consumer
./watch-schemas.sh
```

This monitors Schema Registry every 30 seconds and regenerates Go code when schemas change.

#### Workflow Example

```bash
# Terminal 1: Watch for changes
cd consumer && ./watch-schemas.sh

# Terminal 2: Change database schema
docker exec -it cdc-postgres psql -U postgres -d cdc_demo
ALTER TABLE customers ADD COLUMN phone VARCHAR(20);
INSERT INTO customers (name, email, phone) VALUES ('Test', 'test@test.com', '123-456');

# Terminal 1 will automatically:
# - Detect new schema in Registry
# - Fetch the updated schema
# - Regenerate Go code with the new 'phone' field
# - Your consumer now has access to the new field!
```

#### 1. Avro Schema Files

Schemas are automatically fetched from Schema Registry and saved to `consumer/schemas/`:
- `customer.avsc` - Customer table schema
- `order.avsc` - Order table schema  
- `order_item.avsc` - OrderItem table schema

These schemas match the structure of CDC events from Debezium, including metadata fields (`__op`, `__db`, `__table`, `__ts_ms`).

#### 2. Generate Go Structs

```bash
cd consumer
./fetch-and-generate.sh
```

This generates type-safe Go code in the `consumer/generated/` directory using `gogen-avro`.

#### 3. Fetch Schemas from Registry Manually

You can also extract schemas directly from the Schema Registry:

```bash
# Get customer schema
curl -s http://localhost:8081/subjects/cdc.public.customers-value/versions/latest | \
  jq -r '.schema' | jq '.' > consumer/schemas/customer_from_registry.avsc

# Get order schema  
curl -s http://localhost:8081/subjects/cdc.public.orders-value/versions/latest | \
  jq -r '.schema' | jq '.' > consumer/schemas/order_from_registry.avsc

# Get order_items schema
curl -s http://localhost:8081/subjects/cdc.public.order_items-value/versions/latest | \
  jq -r '.schema' | jq '.' > consumer/schemas/order_item_from_registry.avsc
```

#### 4. Benefits of Code Generation

- **Type Safety**: Compile-time type checking
- **Performance**: No reflection overhead
- **IDE Support**: Autocomplete and refactoring
- **Documentation**: Self-documenting struct fields
- **Schema Evolution**: Easy to track schema changes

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
│   ├── main.go                 # Go consumer application (Watermill-based)
│   ├── go.mod                  # Go module dependencies
│   ├── generate.sh             # Script to generate Go code from Avro schemas
│   ├── schemas/                # Avro schema definitions
│   │   ├── customer.avsc
│   │   ├── order.avsc
│   │   └── order_item.avsc
│   ├── generated/              # Generated Go code (created by generate.sh)
│   └── README.md               # Consumer documentation
├── test-queries.sql            # Sample SQL queries for testing
└── README.md                   # This file
```

## Key Features Demonstrated

1. **Logical Replication**: PostgreSQL configured with `wal_level=logical`
2. **Avro Serialization**: Efficient binary format with schema evolution support
3. **Schema Registry**: Centralized schema management
4. **Code Generation**: Type-safe Go structs from Avro schemas
5. **Watermill**: Production-ready message streaming library
6. **Event Transformation**: Extracting new record state with metadata
7. **Initial Snapshot**: Capturing existing data on connector start
8. **Real-time CDC**: Capturing INSERT, UPDATE, DELETE operations
9. **Type-safe Deserialization**: Using generated structs instead of generic maps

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
- [Watermill](https://watermill.io/)
- [gogen-avro](https://github.com/actgardner/gogen-avro)

## License

MIT
