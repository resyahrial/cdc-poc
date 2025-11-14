#!/bin/bash

# Install gogen-avro if not already installed
if ! command -v gogen-avro &> /dev/null; then
    echo "📦 Installing gogen-avro..."
    go install github.com/actgardner/gogen-avro/v10/cmd/...@latest
fi

# Create generated directory
mkdir -p generated

# Generate Go code from Avro schemas
echo "🔄 Generating Go code from Avro schemas..."

gogen-avro --package=generated generated schemas/customer.avsc
gogen-avro --package=generated generated schemas/order.avsc
gogen-avro --package=generated generated schemas/order_item.avsc

echo "✅ Code generation completed!"
echo "📁 Generated files are in the 'generated' directory"
