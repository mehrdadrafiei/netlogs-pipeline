# Convenience targets, run from the repo root. Set DATABASE_URL (and optionally NETLOGS_SCHEMA) first.
export PYTHONPATH := src
PY ?= python
FILE ?= data/network_logs_dirty.csv

.PHONY: db-up db-wait init run report analytics test bench reset

db-up:
	docker run --name netlogs-pg -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=netlogs -p 5432:5432 -d postgres:14

db-wait:
	until docker exec netlogs-pg pg_isready -h 127.0.0.1 -U postgres -d netlogs; do sleep 1; done

init:
	$(PY) -m netlogs.cli init-db

run:
	$(PY) -m netlogs.cli run --file $(FILE)

report:
	$(PY) -m netlogs.cli report --file $(FILE) --out reports/dq_report.md

analytics:
	PGOPTIONS="$${NETLOGS_SCHEMA:+-c search_path=$$NETLOGS_SCHEMA}" psql "$$DATABASE_URL" -f sql/analytics.sql

test:
	$(PY) -m netlogs.cli test

bench:
	$(PY) scripts/benchmark.py --replay --out reports/benchmark.md

# Development only. Refuses to run without a dedicated schema.
reset:
	@test -n "$(NETLOGS_SCHEMA)" && test "$(NETLOGS_SCHEMA)" != public || { echo "set NETLOGS_SCHEMA to a dedicated schema first"; exit 1; }
	psql "$$DATABASE_URL" -c "DROP SCHEMA IF EXISTS $(NETLOGS_SCHEMA) CASCADE"
