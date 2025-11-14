# Quick Reference: Avro Schema Workflow

## Overview

This CDC consumer uses **type-safe Avro deserialization** by generating Go code from Avro schemas.

## Workflow

```
1. Define Avro Schema (.avsc)
        ↓
2. Generate Go Code (gogen-avro)
        ↓
3. Use Generated Structs in Consumer
        ↓
4. Compile & Run
```

## Step-by-Step Guide

### 1. Create/Update Avro Schema

Edit schema files in `consumer/schemas/`:

**Example: customer.avsc**
```json
{
  "namespace": "cdc.public.customers",
  "type": "record",
  "name": "Customer",
  "fields": [
    {"name": "id", "type": "int"},
    {"name": "name", "type": "string"},
    {"name": "email", "type": "string"},
    {"name": "created_at", "type": ["null", "long"], "default": null},
    {"name": "__op", "type": ["null", "string"], "default": null}
  ]
}
```

### 2. Generate Go Code

```bash
cd consumer
./generate.sh
```

This creates files in `generated/`:
- `customer.go` - Customer struct with Avro methods
- `order.go` - Order struct with Avro methods
- `order_item.go` - OrderItem struct with Avro methods

### 3. Use Generated Types

**In main.go:**
```go
import "cdc-consumer/generated"

func parseCustomer(data map[string]interface{}) *generated.Customer {
    customer := &generated.Customer{
        Id:    data["id"].(int32),
        Name:  data["name"].(string),
        Email: data["email"].(string),
    }
    return customer
}
```

### 4. Display Typed Data

```go
func printCustomer(c *generated.Customer) {
    fmt.Printf("Customer {\n")
    fmt.Printf("  ID:    %d\n", c.Id)
    fmt.Printf("  Name:  %s\n", c.Name)
    fmt.Printf("  Email: %s\n", c.Email)
    fmt.Printf("}\n")
}
```

## Fetching Schemas from Registry

Get actual schemas from running Schema Registry:

```bash
# List all subjects
curl http://localhost:8081/subjects

# Get customer schema in readable format
curl -s http://localhost:8081/subjects/cdc.public.customers-value/versions/latest | \
  jq -r '.schema' | jq '.' > schemas/customer_actual.avsc

# Get all schemas
for topic in customers orders order_items; do
  curl -s "http://localhost:8081/subjects/cdc.public.${topic}-value/versions/latest" | \
    jq -r '.schema' | jq '.' > "schemas/${topic}_actual.avsc"
done
```

## Schema Evolution

When schemas change:

1. Update `.avsc` file with new fields
2. Re-run `./generate.sh`
3. Update parsing logic in `main.go`
4. Recompile and deploy

**Example: Adding a new field**
```json
{
  "name": "phone",
  "type": ["null", "string"],
  "default": null
}
```

Then regenerate:
```bash
./generate.sh
```

## Avro Union Types

Nullable fields use union types:

**Schema:**
```json
{"name": "email", "type": ["null", "string"], "default": null}
```

**Generated Go:**
```go
type UnionNullString struct {
    UnionType UnionNullStringType
    String    string
    Null      interface{}
}
```

**Usage:**
```go
if customer.Email.UnionType == generated.UnionNullStringTypeString {
    fmt.Println(customer.Email.String)
}
```

## Debugging

### Verify Generated Code
```bash
ls -la consumer/generated/
```

### Check Schema Registry
```bash
# View all schemas
curl http://localhost:8081/subjects | jq

# Get specific schema
curl http://localhost:8081/subjects/cdc.public.customers-value/versions/1 | jq
```

### Test Deserialization
Run consumer with verbose logging to see deserialization in action.

## Best Practices

1. ✅ **Version Control**: Commit `.avsc` files, ignore `generated/`
2. ✅ **Documentation**: Add comments to schema fields
3. ✅ **Naming**: Use consistent naming (snake_case in Avro, camelCase in Go)
4. ✅ **Defaults**: Always provide defaults for nullable fields
5. ✅ **Namespaces**: Use meaningful namespaces matching your data structure
6. ✅ **Regeneration**: Run `generate.sh` after any schema change

## Tools

- **gogen-avro**: Generates Go code from Avro schemas
- **goavro**: Runtime library for Avro deserialization
- **srclient**: Schema Registry client for Go
- **watermill**: Message router for Kafka

## Common Issues

**Issue: Generated code not found**
```bash
# Solution: Run code generation
cd consumer && ./generate.sh
```

**Issue: Type mismatch errors**
```bash
# Solution: Check if schema matches actual data
curl http://localhost:8081/subjects/cdc.public.customers-value/versions/latest | jq -r '.schema'
```

**Issue: Schema ID not found**
```bash
# Solution: Ensure Schema Registry is running and connector is active
curl http://localhost:8081/subjects
```
