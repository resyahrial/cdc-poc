.PHONY: help up down setup consumer generate clean logs test

help: ## Show this help message
	@echo 'Usage: make [target]'
	@echo ''
	@echo 'Available targets:'
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "  %-15s %s\n", $$1, $$2}' $(MAKEFILE_LIST)

up: ## Start all Docker services
	docker-compose up -d
	@echo "✅ Services started. Wait 30 seconds for initialization..."

down: ## Stop all Docker services
	docker-compose down

down-volumes: ## Stop services and remove volumes (clears all data)
	docker-compose down -v

setup: ## Setup Debezium connector
	@echo "⏳ Waiting for services to be ready..."
	@sleep 30
	./setup-connector.sh

generate: ## Generate Go code from Avro schemas
	cd consumer && ./fetch-and-generate.sh

watch-schemas: ## Watch Schema Registry and auto-regenerate on changes
	cd consumer && ./watch-schemas.sh

consumer: ## Run the consumer (will fetch schemas if needed)
	@if [ ! -d "consumer/generated" ] || [ -z "$$(ls -A consumer/generated 2>/dev/null)" ]; then \
		echo "📦 Generated code not found. Fetching schemas..."; \
		cd consumer && ./fetch-and-generate.sh; \
	fi
	cd consumer && go run main.go

build-consumer: generate ## Build the consumer binary
	cd consumer && go build -o cdc-consumer

deps: ## Install Go dependencies
	cd consumer && go mod download

clean: ## Clean generated files
	rm -rf consumer/generated/
	rm -f consumer/cdc-consumer

logs: ## Show logs from all services
	docker-compose logs -f

logs-kafka: ## Show Kafka logs
	docker logs cdc-kafka -f

logs-connect: ## Show Kafka Connect logs
	docker logs cdc-kafka-connect -f

logs-postgres: ## Show PostgreSQL logs
	docker logs cdc-postgres -f

status: ## Check status of all services
	docker-compose ps

connector-status: ## Check Debezium connector status
	curl -s http://localhost:8083/connectors/postgres-connector/status | jq

topics: ## List Kafka topics
	docker exec cdc-kafka kafka-topics --bootstrap-server localhost:9092 --list

schemas: ## List Schema Registry subjects
	curl -s http://localhost:8081/subjects | jq

test-insert: ## Test by inserting a customer
	docker exec -it cdc-postgres psql -U postgres -d cdc_demo -c \
		"INSERT INTO customers (name, email) VALUES ('Test User', 'test@example.com');"

test-update: ## Test by updating a customer
	docker exec -it cdc-postgres psql -U postgres -d cdc_demo -c \
		"UPDATE customers SET name = 'Updated Name' WHERE id = 1;"

test-delete: ## Test by deleting a customer
	docker exec -it cdc-postgres psql -U postgres -d cdc_demo -c \
		"DELETE FROM customers WHERE id = 3;"

migrate: ## Run migration to add new fields
	@echo "🔄 Running migration..."
	docker exec -i cdc-postgres psql -U postgres -d cdc_demo < migration-add-fields.sql
	@echo "✅ Migration completed. Check schema registry for updates."

psql: ## Connect to PostgreSQL
	docker exec -it cdc-postgres psql -U postgres -d cdc_demo

ui: ## Open Kafka UI in browser
	@echo "Opening Kafka UI at http://localhost:8080"
	@open http://localhost:8080 || xdg-open http://localhost:8080 || echo "Please open http://localhost:8080 in your browser"

all: up setup generate consumer ## Start everything and run consumer
