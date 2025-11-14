# Example Output

This document shows example outputs from the CDC consumer.

## Consumer Startup

```
🚀 Starting CDC Consumer (Go with Watermill)...
📡 Kafka Broker: localhost:29092
📋 Schema Registry: http://localhost:8081
👥 Consumer Group: cdc-go-consumer
📌 Topics: cdc.public.customers, cdc.public.orders, cdc.public.order_items

✅ Subscribed to topics: cdc.public.customers, cdc.public.orders, cdc.public.order_items
```

## CREATE Event (INSERT)

**SQL:**
```sql
INSERT INTO customers (name, email) VALUES ('Alice Williams', 'alice@example.com');
```

**Consumer Output:**
```
================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.customers
Partition: 0
Offset:    12
UUID:      a1b2c3d4-e5f6-7890-abcd-ef1234567890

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

## UPDATE Event

**SQL:**
```sql
UPDATE customers SET name = 'Alice Williams-Smith' WHERE id = 4;
```

**Consumer Output:**
```
================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.customers
Partition: 0
Offset:    13
UUID:      b2c3d4e5-f6a7-8901-bcde-f12345678901

🔑 Key:
{
  "id": 4
}

📦 Value:
Customer {
  ID:         4
  Name:       Alice Williams-Smith
  Email:      alice@example.com
  Created At: 1699963200000000
  Updated At: 1699963205000000
}

⚡ Operation: ✏️  UPDATE
================================================================================
```

## DELETE Event

**SQL:**
```sql
DELETE FROM customers WHERE id = 4;
```

**Consumer Output:**
```
================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.customers
Partition: 0
Offset:    14
UUID:      c3d4e5f6-a7b8-9012-cdef-123456789012

🔑 Key:
{
  "id": 4
}

📦 Value:
Customer {
  ID:         4
  Name:       Alice Williams-Smith
  Email:      alice@example.com
  Created At: 1699963200000000
  Updated At: 1699963205000000
}

⚡ Operation: 🗑️  DELETE
================================================================================
```

## Order Event

**SQL:**
```sql
INSERT INTO orders (customer_id, total_amount, status) 
VALUES (1, 299.99, 'pending');
```

**Consumer Output:**
```
================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.orders
Partition: 0
Offset:    5
UUID:      d4e5f6a7-b8c9-0123-def1-234567890123

🔑 Key:
{
  "id": 4
}

📦 Value:
Order {
  ID:           4
  Customer ID:  1
  Total Amount: 299.99
  Status:       pending
  Created At:   1699963210000000
  Updated At:   1699963210000000
}

⚡ Operation: ➕ CREATE
================================================================================
```

## OrderItem Event

**SQL:**
```sql
INSERT INTO order_items (order_id, product_name, quantity, price) 
VALUES (4, 'Premium Widget', 2, 149.99);
```

**Consumer Output:**
```
================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.order_items
Partition: 0
Offset:    8
UUID:      e5f6a7b8-c9d0-1234-ef12-345678901234

🔑 Key:
{
  "id": 6
}

📦 Value:
OrderItem {
  ID:           6
  Order ID:     4
  Product Name: Premium Widget
  Quantity:     2
  Price:        149.99
  Created At:   1699963215000000
}

⚡ Operation: ➕ CREATE
================================================================================
```

## Initial Snapshot Events (READ)

When the connector first starts, it performs an initial snapshot of existing data:

```
================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.customers
Partition: 0
Offset:    0
UUID:      f6a7b8c9-d0e1-2345-f123-456789012345

🔑 Key:
{
  "id": 1
}

📦 Value:
Customer {
  ID:         1
  Name:       John Doe
  Email:      john.doe@example.com
  Created At: 1699960000000000
  Updated At: 1699960000000000
}

⚡ Operation: 📖 READ (snapshot)
================================================================================
```

## Generic Fallback (when parsing fails)

If the consumer can't parse into specific types, it shows JSON:

```
📦 Value:
{
  "__db": "cdc_demo",
  "__op": "c",
  "__table": "customers",
  "__ts_ms": 1699963200000,
  "created_at": 1699963200000000,
  "email": "alice@example.com",
  "id": 4,
  "name": "Alice Williams",
  "updated_at": 1699963200000000
}

⚡ Operation: ➕ CREATE
```

## Batch Operations

Multiple changes in a transaction:

```sql
BEGIN;
INSERT INTO customers (name, email) VALUES ('User 1', 'user1@test.com');
INSERT INTO customers (name, email) VALUES ('User 2', 'user2@test.com');
INSERT INTO customers (name, email) VALUES ('User 3', 'user3@test.com');
COMMIT;
```

Results in 3 separate CDC events:

```
================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.customers
...
Customer { ID: 5, Name: User 1, Email: user1@test.com }
⚡ Operation: ➕ CREATE
================================================================================

================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.customers
...
Customer { ID: 6, Name: User 2, Email: user2@test.com }
⚡ Operation: ➕ CREATE
================================================================================

================================================================================
📨 Received CDC Event
================================================================================
Topic:     cdc.public.customers
...
Customer { ID: 7, Name: User 3, Email: user3@test.com }
⚡ Operation: ➕ CREATE
================================================================================
```

## Error Handling

**Invalid Avro data:**
```
❌ Failed to deserialize value: message too short
Raw message - Topic: cdc.public.customers, Key: 00000001, Value: invalid
```

**Schema not found:**
```
⚠️  Failed to deserialize key: failed to get schema: schema not found
```

## Graceful Shutdown

**Pressing Ctrl+C:**
```
^C
👋 Shutting down consumer...
✅ Consumer closed
```
