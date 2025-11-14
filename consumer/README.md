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

### 1. Define Avro Schemas

Avro schemas are defined in `schemas/` directory:
- `schemas/customer.avsc` - Customer table schema
- `schemas/order.avsc` - Order table schema
- `schemas/order_item.avsc` - OrderItem table schema

### 2. Generate Go Code from Avro Schemas

Run the generation script:

```bash
./generate.sh
```

This will:
1. Install `gogen-avro` if not already installed
2. Generate Go structs from Avro schemas into the `generated/` directory
3. Create type-safe Go code with proper Avro serialization/deserialization

The generated code will be in `generated/` and includes:
- `customer.go` - Customer struct and methods
- `order.go` - Order struct and methods
- `order_item.go` - OrderItem struct and methods

### 3. Update Schemas

If you need to modify the schemas:

1. Edit the `.avsc` files in `schemas/` directory
2. Re-run `./generate.sh` to regenerate Go code
3. Update the parsing logic in `main.go` if field names/types changed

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
