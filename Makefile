# DataSync - Market Data Layer

.PHONY: help up down down-v logs ps test lint smoke

SOURCES = api alt_data common ingest kafka_producer normalize store tests

help:
	@echo ""
	@echo "  DataSync - Market Data Layer"
	@echo "  -----------------------------------------------------"
	@echo "  make up        Start the full stack"
	@echo "  make down      Stop containers"
	@echo "  make down-v    Stop and wipe all volumes"
	@echo "  make logs      Tail all logs"
	@echo "  make test      Run test suite"
	@echo "  make lint      Run formatting and lint checks"
	@echo "  make smoke     Check a running stack end to end"
	@echo ""
	@echo "  Services after 'make up':"
	@echo "    API:         http://localhost:8000/docs"
	@echo "    Prometheus:  http://localhost:9090"
	@echo "    TimescaleDB: localhost:5432"
	@echo ""

up:
	@./start.sh

down:
	docker compose down

down-v:
	docker compose down -v

logs:
	docker compose logs -f

logs-%:
	docker compose logs -f $*

ps:
	docker compose ps

# Integration tests run when TEST_DATABASE_URL and TEST_REDIS_URL are set.
test:
	pip install -q -r requirements-dev.txt
	pytest -v --tb=short

lint:
	black --check .
	autoflake --check --recursive --remove-all-unused-imports --remove-unused-variables $(SOURCES)
	pyflakes $(SOURCES)

smoke:
	@bash scripts/smoke_test.sh

build-%:
	docker compose up -d --build $*
