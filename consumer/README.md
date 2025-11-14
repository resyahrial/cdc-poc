# CDC Consumer

A Go-based consumer for Debezium CDC events with Avro deserialization support using Watermill.

## Prerequisites

- Go 1.21 or higher
- gogen-avro (for generating Go code from Avro schemas)

### Installing gogen-avro

```bash
go install github.com/actgardner/gogen-avro/v10/cmd/...@latest
```

## Avro Schema Generation

This consumer uses strongly-typed Go structs generated from Avro schemas instead of generic deserialization.

### Automatic Schema Fetching from Schema Registry

The schemas are **automatically fetched from the Schema Registry** (populated by Debezium), not manually defined. This ensures your consumer always stays in sync with the actual database schema.

### 1. How It Works

```
Database Schema Changes
    ↓
Debezium captures changes
    ↓
Debezium registers Avro schema to Schema Registry
    ↓
fetch-and-generate.sh pulls schema from Registry
    ↓
gogen-avro generates Go code
    ↓
Consumer uses type-safe structs
```

### 2. Generate Go Code from Live Schemas

After Debezium is running and has captured at least one change:

```bash
./fetch-and-generate.sh
```

This script will:
1. ✅ Connect to Schema Registry at `http://localhost:8081`
2. ✅ Fetch schemas for `customers`, `orders`, and `order_items` topics
3. ✅ Save schemas to `schemas/` directory
4. ✅ Install `gogen-avro` if needed
5. ✅ Generate type-safe Go code in `generated/` directory

### 3. Watch for Schema Changes (Auto-regenerate)

For continuous development where schemas might change:

```bash
./watch-schemas.sh
```

This will:
- Monitor Schema Registry every 30 seconds
- Automatically regenerate Go code when schemas change
- Keep your code in sync with database changes

**Workflow:**
```bash
# Terminal 1: Watch for schema changes
cd consumer
./watch-schemas.sh

# Terminal 2: Make database changes
docker exec -it cdc-postgres psql -U postgres -d cdc_demo
ALTER TABLE customers ADD COLUMN phone VARCHAR(20);

# Terminal 1 will detect the change and regenerate code automatically!
```

### 4. Manual Schema Definition (Optional)

If you want to define schemas manually (not recommended), you can create `.avsc` files in `schemas/`:

**Example: `schemas/customer.avsc`**
```json
{
  "namespace": "cdc.public.customers",
  "type": "record",
  "name": "Customer",
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": "string"},
    {"name": "email", "type": "string"}
  ]
}
```

Then run the old generate script that uses local files.

## Installation

```bash
# Install dependencies
go mod download

# Generate Go code from Avro schemas
./generate.sh
```

## Running the Consumer

```bash
# Build and run
go run main.go

# Or build and execute
go build -o cdc-consumer
./cdc-consumer
```

## Configuration

The consumer connects to:
- Kafka Broker: `localhost:29092`
- Schema Registry: `http://localhost:8081`
- Consumer Group: `cdc-go-consumer`

Topics monitored:
- `cdc.public.customers`
- `cdc.public.orders`
- `cdc.public.order_items`

To modify these settings, edit the constants in `main.go`.

## Features

- ✅ **Watermill** - Production-ready message router with middleware support
- ✅ **Type-safe Avro** - Generated Go structs from Avro schemas
- ✅ **Schema Registry** - Automatic schema resolution and caching
- ✅ **Specific Deserializers** - Uses generated types instead of generic maps
- ✅ **Pretty Output** - Structured display of CDC events
- ✅ **Operation Detection** - CREATE, UPDATE, DELETE type indicators
- ✅ **Graceful Shutdown** - Clean shutdown on SIGINT/SIGTERM
- ✅ **Error Handling** - Comprehensive error logging

## Architecture

```
Kafka Topic (Avro messages)
    ↓
Watermill Subscriber
    ↓
Message Router
    ↓
Message Handler
    ↓
Schema Registry Client (fetch schema by ID)
    ↓
goavro Codec (deserialize to map)
    ↓
Type Parser (map → generated structs)
    ↓
Display (Customer/Order/OrderItem)
```

## Output Format

The consumer displays CDC events with:
- Topic, partition, and offset information
- Message UUID
- Deserialized key (primary key)
- Deserialized value (structured as Customer/Order/OrderItem)
- Operation type indicator (CREATE/UPDATE/DELETE/READ)

Example output:
```
================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.customers
Partition: 0
Offset:    12
UUID:      abc-123-def

🔑 Key:
{
  "id": 4
}

📦 Value:
Customer {
  ID:         4
  Name:       Alice Williams
  Email:      alice@example.com
  Created At: 1699963200000000
  Updated At: 1699963200000000
}

⚡ Operation: ➕ CREATE
================================================================================
```

## Stopping the Consumer

Press `Ctrl+C` to gracefully shut down the consumer.
