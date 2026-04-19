.PHONY: up down logs test lint build clean

up:
	docker compose up -d --build
	@echo ""
	@echo "Stack is up. Useful endpoints:"
	@echo "  Detector metrics:  http://localhost:8000/metrics"
	@echo "  Alerter metrics:   http://localhost:8001/metrics"
	@echo "  Prometheus:        http://localhost:9090"
	@echo "  Grafana:           http://localhost:3000 (admin / admin)"
	@echo ""
	@echo "Tail detector logs:  make logs"

down:
	docker compose down -v

logs:
	docker compose logs -f detector

logs-all:
	docker compose logs -f

build:
	docker compose build

test:
	cd services/detector && python -m pip install -q -r requirements.txt -r ../../tests/requirements.txt && cd ../.. && PYTHONPATH=services/detector python -m pytest tests/ -v

lint:
	python -m pip install -q ruff
	ruff check services/ tests/

clean:
	docker compose down -v --rmi local
	find . -type d -name __pycache__ -exec rm -rf {} + 2>/dev/null || true
	find . -type d -name .pytest_cache -exec rm -rf {} + 2>/dev/null || true
