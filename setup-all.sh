#!/bin/bash

set -e

echo "🚀 CDC POC - Complete Setup Script"
echo "=================================="
echo ""

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Step 1: Start Docker services
echo -e "${YELLOW}Step 1: Starting Docker services...${NC}"
docker-compose up -d
echo -e "${GREEN}✅ Docker services started${NC}"
echo ""

# Step 2: Wait for services
echo -e "${YELLOW}Step 2: Waiting for services to be ready (30 seconds)...${NC}"
for i in {30..1}; do
    echo -ne "⏳ $i seconds remaining...\r"
    sleep 1
done
echo -e "${GREEN}✅ Services should be ready${NC}"
echo ""

# Step 3: Setup Debezium connector
echo -e "${YELLOW}Step 3: Setting up Debezium connector...${NC}"
./setup-connector.sh
echo -e "${GREEN}✅ Debezium connector configured${NC}"
echo ""

# Step 4: Generate Go code
echo -e "${YELLOW}Step 4: Generating Go code from Avro schemas...${NC}"
cd consumer
./generate.sh
cd ..
echo -e "${GREEN}✅ Go code generated${NC}"
echo ""

# Step 5: Install Go dependencies
echo -e "${YELLOW}Step 5: Installing Go dependencies...${NC}"
cd consumer
go mod download
cd ..
echo -e "${GREEN}✅ Dependencies installed${NC}"
echo ""

# Done
echo "=================================="
echo -e "${GREEN}🎉 Setup complete!${NC}"
echo ""
echo "Next steps:"
echo "  1. Run the consumer:"
echo "     cd consumer && go run main.go"
echo ""
echo "  2. In another terminal, test CDC:"
echo "     make test-insert"
echo "     make test-update"
echo "     make test-delete"
echo ""
echo "  3. Or connect to PostgreSQL directly:"
echo "     docker exec -it cdc-postgres psql -U postgres -d cdc_demo"
echo ""
echo "  4. Monitor with Kafka UI:"
echo "     http://localhost:8080"
echo ""
echo "  5. View available commands:"
echo "     make help"
echo ""
