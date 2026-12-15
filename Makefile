# Helpers for what the CLI does not cover: database in Docker, analytics through psql, benchmark, dev reset.
# The pipeline itself is run with `python -m netlogs.cli` (see README). Needs DATABASE_URL, optionally NETLOGS_SCHEMA.
.PHONY: db-up analytics bench reset

db-up:        # PostgreSQL 14 in Docker: starts the container if it exists, creates it otherwise
	docker start netlogs-pg 2>/dev/null || docker run --name netlogs-pg -e POSTGRES_USER=postgres -e POSTGRES_PASSWORD=postgres -e POSTGRES_DB=netlogs -p 5432:5432 -d postgres:14
	until docker exec netlogs-pg pg_isready -h 127.0.0.1 -U postgres -d netlogs; do sleep 1; done

analytics:    # Q1, Q2, Q3 in the pipeline schema
	PGOPTIONS="$${NETLOGS_SCHEMA:+-c search_path=$$NETLOGS_SCHEMA}" psql "$$DATABASE_URL" -f sql/analytics.sql

bench:        # 1.03M synthetic rows, writes reports/benchmark.md (uses its own schema)
	python scripts/benchmark.py --replay --out reports/benchmark.md

reset:        # development only, refuses to run without a dedicated schema
	@test -n "$(NETLOGS_SCHEMA)" && test "$(NETLOGS_SCHEMA)" != public || { echo "set NETLOGS_SCHEMA to a dedicated schema first"; exit 1; }
	psql "$$DATABASE_URL" -c "DROP SCHEMA IF EXISTS $(NETLOGS_SCHEMA) CASCADE"
