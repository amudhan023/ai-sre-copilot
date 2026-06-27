#!/usr/bin/env bash
# =============================================================================
# AI SRE Copilot — Setup Script
# =============================================================================
set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; BLUE='\033[0;34m'; NC='\033[0m'
info()    { echo -e "${BLUE}[INFO]${NC}  $*"; }
success() { echo -e "${GREEN}[OK]${NC}    $*"; }
warn()    { echo -e "${YELLOW}[WARN]${NC}  $*"; }
error()   { echo -e "${RED}[ERROR]${NC} $*" >&2; exit 1; }

echo ""
echo "  ╔══════════════════════════════════════════╗"
echo "  ║     AI SRE Copilot — Setup              ║"
echo "  ╚══════════════════════════════════════════╝"
echo ""

# ---------------------------------------------------------------------------
# 1. Check prerequisites
# ---------------------------------------------------------------------------
info "Checking prerequisites..."

command -v docker >/dev/null 2>&1 || error "Docker not found. Install from https://docs.docker.com/get-docker/"
success "Docker found: $(docker --version)"

command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1 \
  || error "Docker Compose not found. Install Docker Desktop or docker-compose-plugin."
success "Docker Compose found"

PYTHON_VERSION=$(python3 --version 2>&1 | awk '{print $2}')
PYTHON_MAJOR=$(echo "$PYTHON_VERSION" | cut -d. -f1)
PYTHON_MINOR=$(echo "$PYTHON_VERSION" | cut -d. -f2)
if [[ "$PYTHON_MAJOR" -lt 3 || ("$PYTHON_MAJOR" -eq 3 && "$PYTHON_MINOR" -lt 12) ]]; then
  error "Python 3.12+ required (found $PYTHON_VERSION). Install from https://python.org"
fi
success "Python $PYTHON_VERSION found"

# ---------------------------------------------------------------------------
# 2. Environment file
# ---------------------------------------------------------------------------
info "Setting up environment file..."

if [[ ! -f .env ]]; then
  cp .env.example .env
  warn ".env file created from .env.example. EDIT IT NOW with your API keys before proceeding!"
  echo ""
  echo "  Required settings to fill in:"
  echo "    OPENAI_API_KEY=sk-..."
  echo "    LANGCHAIN_API_KEY=ls__...  (optional, for LangSmith tracing)"
  echo ""
  read -rp "  Press Enter when .env is configured (or Ctrl+C to abort)..."
else
  success ".env already exists"
fi

# ---------------------------------------------------------------------------
# 3. Install Python dependencies
# ---------------------------------------------------------------------------
info "Installing Python dependencies..."
pip3 install --upgrade pip -q
pip3 install -e ".[dev]" -q
success "Python dependencies installed"

# ---------------------------------------------------------------------------
# 4. Start Docker infrastructure (excluding the app itself)
# ---------------------------------------------------------------------------
info "Starting infrastructure services..."
docker compose up -d \
  zookeeper kafka kafka-init kafka-ui \
  postgres redis \
  flink-jobmanager flink-taskmanager \
  prometheus grafana otel-collector
success "Infrastructure containers started"

# ---------------------------------------------------------------------------
# 5. Wait for PostgreSQL to be healthy
# ---------------------------------------------------------------------------
info "Waiting for PostgreSQL to be ready..."
attempt=0
max=30
until docker compose exec -T postgres pg_isready -U sre_user -d sre_copilot >/dev/null 2>&1; do
  attempt=$((attempt + 1))
  [[ $attempt -ge $max ]] && error "PostgreSQL not ready after ${max} attempts"
  echo -n "."
  sleep 2
done
echo ""
success "PostgreSQL is ready"

# ---------------------------------------------------------------------------
# 6. Wait for Redis to be healthy
# ---------------------------------------------------------------------------
info "Waiting for Redis to be ready..."
attempt=0
until docker compose exec -T redis redis-cli ping >/dev/null 2>&1; do
  attempt=$((attempt + 1))
  [[ $attempt -ge $max ]] && error "Redis not ready after ${max} attempts"
  echo -n "."
  sleep 2
done
echo ""
success "Redis is ready"

# ---------------------------------------------------------------------------
# 7. Run database migrations
# ---------------------------------------------------------------------------
info "Running database migrations..."
alembic upgrade head
success "Database migrations complete"

# ---------------------------------------------------------------------------
# 8. Seed vector store
# ---------------------------------------------------------------------------
info "Seeding vector store with runbooks and historical incidents..."
python3 scripts/seed_data.py
success "Vector store seeded"

# ---------------------------------------------------------------------------
# Done
# ---------------------------------------------------------------------------
echo ""
echo "  ╔══════════════════════════════════════════╗"
echo "  ║         Setup Complete!                 ║"
echo "  ╚══════════════════════════════════════════╝"
echo ""
echo "  Available services:"
echo "    Kafka UI   → http://localhost:8080"
echo "    Flink UI   → http://localhost:8081"
echo "    Prometheus → http://localhost:9090"
echo "    Grafana    → http://localhost:3000  (admin/admin)"
echo ""
echo "  To start the API:"
echo "    make run"
echo ""
echo "  To simulate an incident:"
echo "    make simulate-incident"
echo ""
