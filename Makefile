.PHONY: install unhide test lint typecheck cov-branch-hotpaths run-local dbt all clean airflow-up airflow-down airflow-logs airflow-ps cube-up cube-down cube-logs polaris-up polaris-down polaris-env

INTERVAL_START ?= 2026-08-06
INTERVAL_END ?=

# Absolute: this path is baked into the persisted bronze view, so a relative one
# would only resolve for clients whose working directory is dbt/.
export DET_LAKE_PATH ?= $(CURDIR)/data/lake

POLARIS_COMPOSE := docker/polaris-minio/docker-compose.yml

install:
	uv pip install -e ".[dev,dbt,mcp,postgres,iceberg,examples,duckdb,scaffold,s3,scout]"
	@$(MAKE) --no-print-directory unhide

# Python 3.12+ silently ignores .pth files carrying the macOS UF_HIDDEN flag, which
# breaks the editable install with a bare "No module named 'det'" (also breaks det-mcp).
# Only clear flags on the editable .pth files — recursive chflags on .venv hits SIP/perms noise.
unhide:
	@command -v chflags >/dev/null && \
		find .venv/lib -name '__editable__*.pth' -exec chflags nohidden {} + 2>/dev/null || true

test:
	uv run pytest -q --cov=det --cov-report=term-missing:skip-covered

lint:
	uv run ruff check .

typecheck:
	uvx --from basedpyright basedpyright

# Scoped branch coverage for lease + silver_catchup (report-only; does not
# change global CI ``branch = false`` / fail_under). Omit Postgres lease
# backends — those stay on the postgres extra / soak path.
cov-branch-hotpaths:
	uv run pytest -q \
		tests/unit/test_lease.py \
		tests/unit/test_lease_resolve.py \
		tests/unit/test_silver_catchup.py \
		--cov \
		--cov-config=tests/cov_branch_hotpaths.coveragerc \
		--cov-report=term-missing:skip-covered \
		-m 'not lakehouse and not minio and not polaris and not gcs'

# Same pipeline config as production, pointed at local fixtures via --set.
# thin cannot Iceberg — opt in to JSONL for this smoke path.
run-local:
	uv run det run \
		--pipeline noaa.storm_events \
		--interval-start $(INTERVAL_START) $(if $(INTERVAL_END),--interval-end $(INTERVAL_END)) \
		--set source.overrides.local_csv_dir=fixtures/storm_events \
		--set source.overrides.filename_substr=details \
		--set ingestion.library=thin \
		--set destination.type=filesystem

# dbt reads bronze in place; det dbt sets DET_LAKE_PATH.
dbt:
	uv run det dbt

all: run-local dbt

clean:
	rm -rf data dbt/target dbt/logs

# Local Airflow UI (LocalExecutor). http://localhost:8080 — airflow / airflow
airflow-up:
	@test -f airflow/.env || cp airflow/.env.example airflow/.env
	cd airflow && docker compose up -d --build

airflow-down:
	cd airflow && docker compose down

airflow-logs:
	cd airflow && docker compose logs -f

airflow-ps:
	cd airflow && docker compose ps

# Local Cube Core (semantic layer). http://localhost:4000
# Needs data/analytics.duckdb and/or data/det_ops.duckdb from det dbt.
cube-up:
	@test -f cube/.env || cp cube/.env.example cube/.env
	mkdir -p data
	cd cube && docker compose up -d

cube-down:
	cd cube && docker compose down

cube-logs:
	cd cube && docker compose logs -f

# Local Polaris REST catalog + MinIO (docker/polaris-minio).
# --wait only on daemons; one-shot setup_bucket/polaris-setup exit 0 and make
# compose --wait fail on current Docker Compose even when bootstrap succeeded.
polaris-up:
	docker compose -f $(POLARIS_COMPOSE) up -d --wait minio polaris
	docker compose -f $(POLARIS_COMPOSE) run --rm --no-deps polaris-setup
	@echo "Polaris REST http://127.0.0.1:8181/api/catalog warehouse=det_lake"
	@echo "MinIO API http://127.0.0.1:9000 (minioadmin/minioadmin)"
	@$(MAKE) --no-print-directory polaris-env

polaris-down:
	docker compose -f $(POLARIS_COMPOSE) down -v

polaris-env:
	@echo "export DET_LAKE_MODE=cloud"
	@echo "export AWS_ENDPOINT_URL=http://127.0.0.1:9000"
	@echo "export AWS_ACCESS_KEY_ID=minioadmin"
	@echo "export AWS_SECRET_ACCESS_KEY=minioadmin"
	@echo "export AWS_REGION=us-east-1"
	@echo "export DET_MINIO_BUCKET=det-ci"
	@echo "export DET_ICEBERG_CATALOG=rest"
	@echo "export DET_ICEBERG_REST_URI=http://127.0.0.1:8181/api/catalog"
	@echo "export DET_ICEBERG_REST_WAREHOUSE=det_lake"
	@echo "export DET_ICEBERG_REST_CREDENTIAL=root:s3cr3t"
	@echo "export DET_ICEBERG_REST_SCOPE=PRINCIPAL_ROLE:ALL"
	@echo "export DET_ICEBERG_REST_REALM=POLARIS"