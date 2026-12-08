# SmartHire shortcuts. Usage: make <target> [s=<service>]   e.g. make logs s=identity
# NOTE: recipe lines must start with a TAB, not spaces.

.DEFAULT_GOAL := help

# Targets are actions, not files: always run them even if a file/folder of that name exists
.PHONY: help up down ps logs migrate test test-gateway test-workflows test-e2e test-contracts load-setup load-test load-verify chaos api-walkthrough code-flows keys check-s

# Where a service's code lives: s=common is the shared library, anything else is services/<s>
SERVICE_DIR = $(if $(filter common,$(s)),libs/smarthire_common,services/$(s))

help: ## Show this help
	@grep -hE '^[a-z-]+:.*## ' $(MAKEFILE_LIST) | awk 'BEGIN {FS = ":.*## "} {printf "  make %-9s %s\n", $$1, $$2}'

up: ## Build and start everything in the background
	docker compose up -d --build

down: ## Stop everything (data volumes are kept)
	docker compose down

ps: ## Show container status
	docker compose ps

logs: check-s ## Follow a service's logs:    make logs s=identity
	docker compose logs -f --tail=100 $(s)

migrate: check-s ## Run DB migrations inside the running container:  make migrate s=identity
	docker compose exec $(s) alembic upgrade head

test: check-s ## Run a service's tests on the host:  make test s=identity  (s=common for the library)
	cd $(SERVICE_DIR) && uv run pytest

test-gateway: ## Check the gateway (APISIX) config against the RUNNING stack (make up first)
	uv run --no-project --with pytest --with httpx --with pyjwt pytest tests/gateway -q

test-workflows: ## Check workflows end to end against the RUNNING stack (make up first)
	uv run --no-project --with pytest --with httpx --with pypdf --with python-docx pytest tests/workflows -q

test-contracts: ## Every activity a workflow calls is registered; every workflow a service starts exists (no stack)
	uv run --no-project --with pytest pytest tests/contracts -q

test-e2e: ## The whole journey through the gateway, assistant included (RUNNING stack)
	uv run --no-project --with pytest --with httpx --with pypdf --with python-docx pytest tests/e2e -q

LOAD = uv run --no-project --with httpx --with locust
load-setup: ## Load test data: n candidates (default 500) with parsed resumes + 5 jobs (Step 14.4)
	$(LOAD) python tests/load/setup_data.py $(or $(n),500) 5

load-test: ## Load test through the gateway: u users (default 500) for t (default 3m); run load-setup first
	$(LOAD) locust -f tests/load/locustfile.py --headless -u $(or $(u),500) -r 50 -t $(or $(t),3m) \
		--host http://localhost:8000 --only-summary --csv tests/load/.results/locust

load-verify: ## After a load test: nothing lost or duplicated, everything converged (Step 14.4)
	$(LOAD) python tests/load/verify.py

chaos: ## During a load test: stop/start Scoring, Notification, Analytics, Candidate, the orchestrator (Step 14.5)
	uv run --no-project python tests/load/chaos.py

api-walkthrough: ## Regenerate docs/api-walkthrough.{md,html} from the Postman collection
	python3 postman/walkthrough.py

code-flows: ## Regenerate docs/code-flows.md (every flow as ordered links into the code)
	python3 scripts/code_flows.py

keys: ## Generate dev keys: Identity's JWT key and the Temporal payload key (secrets/, gitignored)
	@# Identity's script refuses to replace an existing key (that would log everyone out): don't stop on it
	-cd services/identity && uv run python scripts/generate_dev_keys.py
	cd services/orchestrator && uv run python scripts/generate_dev_keys.py

# Internal: fail early with a clear message when s=... is missing
check-s:
	@test -n "$(s)" || { echo "Missing service name. Usage: make $(MAKECMDGOALS) s=<service>  (e.g. s=identity)"; exit 1; }
