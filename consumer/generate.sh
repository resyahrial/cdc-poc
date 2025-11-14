#!/bin/bash

# This script now calls the fetch-and-generate script
# which automatically pulls schemas from Schema Registry

echo "🔄 Fetching schemas from Schema Registry and generating Go code..."
echo ""

./fetch-and-generate.sh
