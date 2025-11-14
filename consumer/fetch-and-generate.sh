#!/bin/bash

set -e

echo "🔄 Fetching Avro schemas from Schema Registry and generating Go code..."
echo ""

SCHEMA_REGISTRY_URL="http://localhost:8081"
SCHEMAS_DIR="schemas"
GENERATED_DIR="generated"

# Check if Schema Registry is accessible
if ! curl -s "${SCHEMA_REGISTRY_URL}/subjects" > /dev/null 2>&1; then
    echo "❌ Error: Schema Registry is not accessible at ${SCHEMA_REGISTRY_URL}"
    echo "   Make sure the infrastructure is running: docker-compose up -d"
    exit 1
fi

# Create directories
mkdir -p "${SCHEMAS_DIR}"
mkdir -p "${GENERATED_DIR}"

# Function to fetch and save schema
fetch_schema() {
    local subject=$1
    local output_file=$2
    local entity_name=$3
    
    echo "📥 Fetching schema for ${subject}..."
    
    # Get the latest schema
    schema_data=$(curl -s "${SCHEMA_REGISTRY_URL}/subjects/${subject}/versions/latest")
    
    if echo "$schema_data" | jq -e . >/dev/null 2>&1; then
        # Extract and format the schema
        echo "$schema_data" | jq -r '.schema' | jq '.' > "${output_file}"
        echo "   ✅ Saved to ${output_file}"
        return 0
    else
        echo "   ⚠️  Schema not found for ${subject}"
        return 1
    fi
}

# Fetch schemas for all CDC topics
echo "Step 1: Fetching schemas from Schema Registry"
echo "=============================================="

fetch_schema "cdc.public.customers-value" "${SCHEMAS_DIR}/customer.avsc" "Customer" || true
fetch_schema "cdc.public.orders-value" "${SCHEMAS_DIR}/order.avsc" "Order" || true
fetch_schema "cdc.public.order_items-value" "${SCHEMAS_DIR}/order_item.avsc" "OrderItem" || true

echo ""

# Count how many schemas were fetched
schema_count=$(ls -1 "${SCHEMAS_DIR}"/*.avsc 2>/dev/null | wc -l | tr -d ' ')

if [ "$schema_count" -eq 0 ]; then
    echo "❌ No schemas were fetched from Schema Registry"
    echo ""
    echo "Possible reasons:"
    echo "  1. Debezium connector is not set up yet"
    echo "  2. No data has been captured yet (run: make setup)"
    echo "  3. Schema Registry is not running"
    echo ""
    echo "Try running: ./setup-connector.sh"
    exit 1
fi

echo "✅ Fetched ${schema_count} schema(s)"
echo ""

# Install gogen-avro if not available
echo "Step 2: Checking for gogen-avro"
echo "================================"

if ! command -v gogen-avro &> /dev/null; then
    echo "📦 Installing gogen-avro..."
    go install github.com/actgardner/gogen-avro/v10/cmd/...@latest
    echo "   ✅ Installed gogen-avro"
else
    echo "   ✅ gogen-avro already installed"
fi

echo ""

# Generate Go code from schemas
echo "Step 3: Generating Go code from Avro schemas"
echo "============================================="

# Clean generated directory
rm -rf "${GENERATED_DIR}"/*

# Generate code for each schema
for schema_file in "${SCHEMAS_DIR}"/*.avsc; do
    if [ -f "$schema_file" ]; then
        schema_name=$(basename "$schema_file" .avsc)
        echo "🔨 Generating code for ${schema_name}..."
        
        gogen-avro --package=generated "${GENERATED_DIR}" "$schema_file"
        
        if [ $? -eq 0 ]; then
            echo "   ✅ Generated code for ${schema_name}"
        else
            echo "   ❌ Failed to generate code for ${schema_name}"
        fi
    fi
done

echo ""
echo "============================================="
echo "✅ Schema fetch and code generation complete!"
echo ""
echo "Generated files:"
ls -lh "${GENERATED_DIR}"/*.go 2>/dev/null || echo "  No Go files generated"
echo ""
echo "You can now run: go run main.go"
