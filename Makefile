.DEFAULT_GOAL := help
.PHONY: help install dev down logs migrate test test-unit test-integration lint format type-check run simulate-incident seed-data clean

PYTHON := python3
PIP    := pip3
DC     := docker compose

# -----------------------------------------------------------------------------
# Help
# -----------------------------------------------------------------------------
help:
	@echo ""
	@echo "  AI SRE Copilot — Available Targets"
	@echo "  ====================================="
	@echo ""
	@echo "  Setup"
	@echo "    install              Install all Python dependencies (dev included)"
	@echo "    seed-data            Seed vector store with runbooks and historical incidents"
	@echo ""
	@echo "  Infrastructure"
	@echo "    dev                  Start all infrastructure services via Docker Compose"
	@echo "    down                 Stop and remove all containers"
	@echo "    logs                 Follow Docker Compose logs"
	@echo "    migrate              Run Alembic database migrations"
	@echo ""
	@echo "  Application"
	@echo "    run                  Start API server in development mode (hot reload)"
	@echo "    simulate-incident    Publish a synthetic incident to Kafka"
	@echo ""
	@echo "  Quality"
	@echo "    test                 Run all tests"
	@echo "    test-unit            Run unit tests only"
	@echo "    test-integration     Run integration tests only"
	@echo "    lint                 Lint with ruff"
	@echo "    format               Format with ruff"
	@echo "    type-check           Type-check with mypy"
	@echo ""
	@echo "  Housekeeping"
	@echo "    clean                Remove build artifacts and caches"
	@echo ""

# -----------------------------------------------------------------------------
# Setup
# -----------------------------------------------------------------------------
install:
	$(PIP) install --upgrade pip
	$(PIP) install -e ".[dev]"

# -----------------------------------------------------------------------------
# Infrastructure
# -----------------------------------------------------------------------------
dev:
	$(DC) up -d zookeeper kafka kafka-init kafka-ui postgres redis \
	           flink-jobmanager flink-taskmanager \
	           prometheus grafana otel-collector
	@echo ""
	@echo "  Services running:"
	@echo "    Kafka UI   → http://localhost:8080"
	@echo "    Flink UI   → http://localhost:8081"
	@echo "    Prometheus → http://localhost:9090"
	@echo "    Grafana    → http://localhost:3000  (admin/admin)"
	@echo "    PostgreSQL → localhost:5432"
	@echo "    Redis      → localhost:6379"
	@echo ""

down:
	$(DC) down --remove-orphans

logs:
	$(DC) logs -f

# -----------------------------------------------------------------------------
# Database
# -----------------------------------------------------------------------------
migrate:
	alembic upgrade head

# -----------------------------------------------------------------------------
# Application
# -----------------------------------------------------------------------------
run:
	uvicorn src.api.main:app --reload --host 0.0.0.0 --port 8000 --log-level debug

simulate-incident:
	$(PYTHON) scripts/simulate_incident.py

seed-data:
	$(PYTHON) scripts/seed_data.py

# -----------------------------------------------------------------------------
# Quality
# -----------------------------------------------------------------------------
test:
	pytest tests/ -v --tb=short

test-unit:
	pytest tests/unit/ -v --tb=short

test-integration:
	pytest tests/integration/ -v --tb=short

lint:
	ruff check src/ tests/

format:
	ruff format src/ tests/

type-check:
	mypy src/

# -----------------------------------------------------------------------------
# Housekeeping
# -----------------------------------------------------------------------------
clean:
	find . -type d -name "__pycache__" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".pytest_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "dist" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name "*.egg-info" -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name ".mypy_cache" -exec rm -rf {} + 2>/dev/null || true
	find . -name ".coverage" -delete 2>/dev/null || true
	find . -name "coverage.xml" -delete 2>/dev/null || true
	find . -type d -name "htmlcov" -exec rm -rf {} + 2>/dev/null || true
	@echo "Clean complete."
