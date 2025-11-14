# Automated Schema Generation Workflow

## Problem: Keeping Consumer in Sync with Database Changes

When your database schema changes (new columns, tables, etc.), your CDC consumer needs to be updated to handle the new schema. This guide shows how to **automate** this process.

## Solution: Auto-fetch Schemas from Schema Registry

Instead of manually defining Avro schemas, we automatically fetch them from the Schema Registry, which Debezium keeps updated.

## How It Works

```
┌─────────────────────────────────────────────────────────────┐
│  1. Database Schema Change                                  │
│     ALTER TABLE customers ADD COLUMN phone VARCHAR(20);     │
└────────────────────┬────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────┐
│  2. Debezium Captures Change                                │
│     - Reads from PostgreSQL WAL                             │
│     - Detects new schema                                    │
└────────────────────┬────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────┐
│  3. Debezium Registers Schema to Schema Registry            │
│     POST /subjects/cdc.public.customers-value/versions      │
│     Schema ID: 5 (new version with 'phone' field)           │
└────────────────────┬────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────┐
│  4. fetch-and-generate.sh Fetches Schema                    │
│     GET /subjects/cdc.public.customers-value/versions/latest│
│     Saves to: schemas/customer.avsc                         │
└────────────────────┬────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────┐
│  5. gogen-avro Generates Go Code                            │
│     Input:  schemas/customer.avsc                           │
│     Output: generated/customer.go                           │
│     Now has: Customer.Phone field!                          │
└────────────────────┬────────────────────────────────────────┘
                     │
                     ▼
┌─────────────────────────────────────────────────────────────┐
│  6. Consumer Can Access New Field                           │
│     customer.Phone  // New field available!                 │
└─────────────────────────────────────────────────────────────┘
```

## Scripts

### 1. `fetch-and-generate.sh` - One-time Generation

**Purpose:** Fetch current schemas and generate Go code

**Usage:**
```bash
cd consumer
./fetch-and-generate.sh
```

**What it does:**
1. ✅ Connects to Schema Registry
2. ✅ Fetches schemas for all CDC topics
3. ✅ Saves schemas as `.avsc` files
4. ✅ Installs `gogen-avro` if needed
5. ✅ Generates Go structs in `generated/`

**When to use:**
- Initial setup
- After adding new tables
- Manual regeneration needed

### 2. `watch-schemas.sh` - Continuous Monitoring

**Purpose:** Auto-regenerate when schemas change

**Usage:**
```bash
cd consumer
./watch-schemas.sh
```

**What it does:**
1. ✅ Runs initial generation
2. ✅ Monitors Schema Registry every 30s
3. ✅ Detects schema changes
4. ✅ Auto-regenerates Go code
5. ✅ Logs all changes

**When to use:**
- Active development
- Frequent schema changes
- CI/CD pipelines

**Output example:**
```
👀 Watching Schema Registry for schema changes...
   Press Ctrl+C to stop

🔍 Initial check...
📥 Fetching schema for cdc.public.customers-value...
   ✅ Saved to schemas/customer.avsc
...

✅ Watching for changes (checking every 30s)...

⏱️  18:45:00 - No changes detected
⏱️  18:45:30 - No changes detected
🔔 Schema change detected at 2025-11-14 18:46:00
   Regenerating Go code...
   
📥 Fetching schema for cdc.public.customers-value...
   ✅ Saved to schemas/customer.avsc
🔨 Generating code for customer...
   ✅ Generated code for customer
   
✅ Regeneration complete. Continuing to watch...
```

## Complete Workflow Example

### Scenario: Adding a Phone Column

**Step 1: Start watching for changes**
```bash
# Terminal 1
cd consumer
./watch-schemas.sh
```

**Step 2: Change database schema**
```bash
# Terminal 2
docker exec -it cdc-postgres psql -U postgres -d cdc_demo

-- Add new column
ALTER TABLE customers ADD COLUMN phone VARCHAR(20);

-- Insert data with new column
INSERT INTO customers (name, email, phone) 
VALUES ('Jane Doe', 'jane@example.com', '555-1234');
```

**Step 3: Watch automatic regeneration**
Terminal 1 will show:
```
🔔 Schema change detected at 2025-11-14 18:46:15
   Regenerating Go code...
📥 Fetching schema for cdc.public.customers-value...
   ✅ Saved to schemas/customer.avsc
🔨 Generating code for customer...
   ✅ Generated code for customer
✅ Regeneration complete!
```

**Step 4: Use new field in code**
```go
// generated/customer.go now has:
type Customer struct {
    Id    int32
    Name  string
    Email string
    Phone *UnionNullString  // NEW FIELD!
    // ... other fields
}
```

**Step 5: Restart consumer**
```bash
# Terminal 3
cd consumer
go run main.go
```

Now your consumer can access the new `phone` field!

## Integration with CI/CD

### GitHub Actions Example

```yaml
name: Update Consumer Schemas

on:
  schedule:
    - cron: '*/5 * * * *'  # Every 5 minutes
  workflow_dispatch:

jobs:
  update-schemas:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      
      - name: Fetch schemas from Schema Registry
        run: |
          cd consumer
          ./fetch-and-generate.sh
        env:
          SCHEMA_REGISTRY_URL: ${{ secrets.SCHEMA_REGISTRY_URL }}
      
      - name: Commit changes
        run: |
          git config user.name "Schema Bot"
          git config user.email "bot@example.com"
          git add consumer/schemas/*.avsc
          git add consumer/generated/*.go
          git diff --staged --quiet || git commit -m "chore: update schemas from registry"
          git push
```

## Makefile Integration

```bash
# Fetch schemas and generate once
make generate

# Watch for continuous updates
make watch-schemas

# Run consumer (auto-generates if needed)
make consumer
```

## Advantages

| Approach | Manual Schema Definition | Auto Schema Fetching |
|----------|-------------------------|---------------------|
| **Sync with DB** | ❌ Manual updates needed | ✅ Always in sync |
| **New Tables** | ❌ Must manually define | ✅ Auto-detected |
| **Schema Changes** | ❌ Must manually update | ✅ Auto-updated |
| **Team Collaboration** | ❌ Schema files in git | ✅ Single source of truth (Registry) |
| **Error Prone** | ❌ High (typos, missing fields) | ✅ Low (generated from actual schema) |
| **Setup Time** | ❌ Slow | ✅ Fast |

## Troubleshooting

### "Schema Registry is not accessible"

**Problem:** Cannot connect to Schema Registry

**Solution:**
```bash
# Check if Schema Registry is running
docker ps | grep schema-registry

# Check if accessible
curl http://localhost:8081/subjects

# Restart if needed
docker-compose restart schema-registry
```

### "No schemas were fetched"

**Problem:** Schema Registry has no schemas yet

**Solution:**
```bash
# 1. Ensure Debezium connector is running
./setup-connector.sh

# 2. Trigger some data changes
docker exec -it cdc-postgres psql -U postgres -d cdc_demo
INSERT INTO customers (name, email) VALUES ('Test', 'test@test.com');

# 3. Check Schema Registry
curl http://localhost:8081/subjects

# 4. Retry generation
cd consumer && ./fetch-and-generate.sh
```

### "Generated code has compile errors"

**Problem:** Schema changed but code wasn't regenerated

**Solution:**
```bash
# Clean and regenerate
cd consumer
rm -rf generated/*
./fetch-and-generate.sh

# Rebuild
go mod tidy
go build
```

## Best Practices

1. ✅ **Use watch mode during development**
   ```bash
   make watch-schemas
   ```

2. ✅ **Commit schemas to git** (for documentation)
   ```bash
   git add consumer/schemas/*.avsc
   ```

3. ✅ **Don't commit generated code** (regenerate on deploy)
   - Already in `.gitignore`
   - Regenerate in CI/CD

4. ✅ **Test schema changes in staging first**
   - Point to staging Schema Registry
   - Test consumer with new schema
   - Deploy to production

5. ✅ **Monitor schema versions**
   ```bash
   curl http://localhost:8081/subjects/cdc.public.customers-value/versions
   ```

## Summary

**Without automation:**
1. Database changes
2. Manually update `.avsc` files
3. Manually run generate
4. Hope you didn't make mistakes
5. Repeat for each change

**With automation:**
1. Database changes
2. ✨ Everything happens automatically ✨

The schemas stay in sync, your Go code is always up-to-date, and you can focus on business logic instead of schema management!
