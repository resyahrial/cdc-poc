# CDC POC - Implementation Summary

## What Was Built

A complete Change Data Capture (CDC) proof of concept using:
- **Debezium** - CDC connector for PostgreSQL
- **PostgreSQL** - Source database with logical replication
- **Apache Kafka** - Event streaming platform
- **Confluent Schema Registry** - Avro schema management
- **Watermill** - Go message routing library
- **Type-safe Avro** - Generated Go structs from schemas

## Key Components

### 1. Infrastructure (Docker Compose)
- PostgreSQL with logical replication enabled
- Kafka + Zookeeper
- Schema Registry
- Kafka Connect with Debezium
- Kafka UI (monitoring at http://localhost:8080)

### 2. Avro Schemas (`consumer/schemas/`)
- `customer.avsc` - Customer table schema
- `order.avsc` - Order table schema
- `order_item.avsc` - OrderItem table schema

Each schema includes:
- Database fields (id, name, email, etc.)
- CDC metadata fields (`__op`, `__db`, `__table`, `__ts_ms`)
- Nullable fields with union types
- Timestamp fields with logical types

### 3. Go Consumer with Watermill

**Technologies:**
- **Watermill** - Message router with pub/sub abstraction
- **gogen-avro** - Code generation from Avro schemas
- **goavro** - Avro deserialization runtime
- **srclient** - Schema Registry client

**Features:**
- Type-safe deserialization using generated structs
- Schema caching for performance
- Automatic schema resolution from Registry
- Graceful shutdown handling
- Structured logging

## Architecture Flow

```
PostgreSQL (WAL) 
    ↓ [Logical Replication]
Debezium Connector
    ↓ [Avro Serialization]
Kafka Topics
    ↓ [Schema Registry]
Watermill Consumer
    ↓ [Type-safe Deserialization]
Generated Go Structs (Customer/Order/OrderItem)
    ↓
Business Logic
```

## How It Works

### 1. Data Capture
- PostgreSQL writes changes to WAL (Write-Ahead Log)
- Debezium reads WAL using logical replication
- Changes are converted to Avro format
- Messages published to Kafka topics

### 2. Schema Management
- Debezium registers Avro schemas to Schema Registry
- Each message includes schema ID (first 5 bytes)
- Consumer fetches schema by ID
- Schema cached for performance

### 3. Message Consumption
- Watermill subscribes to Kafka topics
- Messages routed to appropriate handlers
- Avro payload deserialized using goavro
- Generic map converted to typed structs
- Structured display of events

### 4. Type Safety
- Avro schemas define data structure
- gogen-avro generates Go code
- Compile-time type checking
- No reflection overhead

## Setup & Usage

### Quick Start
```bash
# 1. Start infrastructure
docker-compose up -d

# 2. Setup Debezium connector
./setup-connector.sh

# 3. Generate Go code from schemas
cd consumer
./generate.sh

# 4. Run consumer
go mod download
go run main.go

# 5. Test with database changes
docker exec -it cdc-postgres psql -U postgres -d cdc_demo
INSERT INTO customers (name, email) VALUES ('Test', 'test@example.com');
```

### Schema Generation Workflow
```bash
# 1. Define schema
vim consumer/schemas/customer.avsc

# 2. Generate Go code
cd consumer && ./generate.sh

# 3. Use in code
import "cdc-consumer/generated"
customer := &generated.Customer{...}
```

### Monitoring
- Kafka UI: http://localhost:8080
- Schema Registry: http://localhost:8081
- Kafka Connect: http://localhost:8083

## File Structure

```
cdc-poc/
├── docker-compose.yml           # All services
├── init-db.sql                  # Sample database
├── debezium-connector.json      # CDC config
├── setup-connector.sh           # Deployment script
├── test-queries.sql             # Test queries
├── AVRO_GUIDE.md               # Avro workflow guide
├── README.md                    # Main documentation
└── consumer/
    ├── main.go                  # Watermill consumer
    ├── go.mod                   # Dependencies
    ├── generate.sh              # Code generation script
    ├── schemas/                 # Avro schemas (.avsc)
    │   ├── customer.avsc
    │   ├── order.avsc
    │   └── order_item.avsc
    ├── generated/               # Generated Go code (gitignored)
    └── README.md                # Consumer docs
```

## Key Innovations

1. **Watermill Integration** - Production-ready message routing
2. **Type-Safe Avro** - Generated structs instead of generic maps
3. **Schema Evolution** - Easy to track and manage changes
4. **Specific Deserializers** - Performance benefits over generic
5. **Comprehensive Docs** - Easy to understand and extend

## Benefits Over Generic Approach

| Aspect | Generic (map[string]interface{}) | Type-Safe (Generated Structs) |
|--------|----------------------------------|------------------------------|
| Type Safety | ❌ Runtime errors | ✅ Compile-time errors |
| Performance | ❌ Reflection overhead | ✅ Direct field access |
| IDE Support | ❌ No autocomplete | ✅ Full autocomplete |
| Refactoring | ❌ Manual search | ✅ Automatic updates |
| Documentation | ❌ External docs | ✅ Self-documenting |
| Schema Evolution | ❌ Hard to track | ✅ Git diff on .avsc |

## Testing

### 1. Insert Test
```sql
INSERT INTO customers (name, email) VALUES ('Alice', 'alice@test.com');
```
**Expected Output:**
```
⚡ Operation: ➕ CREATE
Customer {
  ID:    4
  Name:  Alice
  Email: alice@test.com
}
```

### 2. Update Test
```sql
UPDATE customers SET name = 'Alice Updated' WHERE id = 4;
```
**Expected Output:**
```
⚡ Operation: ✏️ UPDATE
Customer {
  ID:    4
  Name:  Alice Updated
  Email: alice@test.com
}
```

### 3. Delete Test
```sql
DELETE FROM customers WHERE id = 4;
```
**Expected Output:**
```
⚡ Operation: 🗑️ DELETE
```

## Next Steps

Possible enhancements:
1. Add database sink connector (consume and write to another DB)
2. Implement custom transformations
3. Add metrics and monitoring (Prometheus/Grafana)
4. Implement error handling and retry logic
5. Add integration tests
6. Deploy to production environment

## Resources

- [Watermill Docs](https://watermill.io/)
- [gogen-avro](https://github.com/actgardner/gogen-avro)
- [Debezium PostgreSQL Connector](https://debezium.io/documentation/reference/connectors/postgresql.html)
- [Schema Registry API](https://docs.confluent.io/platform/current/schema-registry/develop/api.html)
