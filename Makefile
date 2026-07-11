# Convenience targets.
#
# The eval scenarios (smoke/baseline/burst/offline/adversarial) are Python 3.10+
# stdlib only, no pip dependencies. The service itself is Go, and its REST layer
# is generated from service/api/openapi.yaml.

PYTHON ?= python3
SERVICE_URL ?= http://localhost:8080
DEVICES ?= 50

SERVICE_DIR := service
OPENAPI := $(SERVICE_DIR)/api/openapi.yaml
REST_OUT := $(SERVICE_DIR)/gen/rest/rest.gen.go

.PHONY: help
help:
	@echo "Service:"
	@echo "  run            run the service locally on :8080 (go run)"
	@echo "  build          build the service binary to service/bin/service"
	@echo "  test           go test with the race detector"
	@echo "  lint           golangci-lint (includes staticcheck)"
	@echo "  fmt            format Go code (gofumpt via golangci-lint)"
	@echo "  generate       regenerate REST stubs from service/api/openapi.yaml"
	@echo "  check          fmt-check + lint + vet + test (the pre-push gate)"
	@echo
	@echo "Docker:"
	@echo "  up             build image + run the service detached on :8080"
	@echo "  down           stop and remove the service container"
	@echo "  restart        restart the container, keeping the data volume"
	@echo "                 (this is the restart-recovery path: state is replayed from the WAL)"
	@echo "  logs           tail the running service's logs"
	@echo "  clean          down + delete the data volume (wipes WAL + alarms)"
	@echo
	@echo "Eval scenarios (run against \$$SERVICE_URL, default $(SERVICE_URL)):"
	@echo "  smoke          30s baseline run + scorecard"
	@echo "  baseline       60s baseline"
	@echo "  burst          3min run with two 10x bursts"
	@echo "  offline        2min run with 20% of devices going offline + replaying"
	@echo "  adversarial    4min run combining burst + offline + clock skew"
	@echo "  example        run the original Python stub service (not our service)"
	@echo
	@echo "Override SERVICE_URL=... or DEVICES=... as needed."

# ---- service ---------------------------------------------------------------

.PHONY: run
run:
	cd $(SERVICE_DIR) && go run .

.PHONY: build
build:
	cd $(SERVICE_DIR) && go build -o bin/service .

.PHONY: test
test:
	cd $(SERVICE_DIR) && go test ./... -race -count=1

.PHONY: lint
lint:
	cd $(SERVICE_DIR) && golangci-lint run ./...

.PHONY: vet
vet:
	cd $(SERVICE_DIR) && go vet ./...

.PHONY: fmt
fmt:
	cd $(SERVICE_DIR) && golangci-lint fmt ./...

# The gate to run before pushing: formatting, linters, vet, and race tests.
.PHONY: check
check:
	cd $(SERVICE_DIR) && golangci-lint fmt --diff ./...
	cd $(SERVICE_DIR) && golangci-lint run ./...
	cd $(SERVICE_DIR) && go vet ./...
	cd $(SERVICE_DIR) && go test ./... -race -count=1

# ---- code generation -------------------------------------------------------

# Regenerate the Echo handlers + models. The output is committed, so this only
# needs running when api/openapi.yaml changes.
.PHONY: generate
generate:
	cd $(SERVICE_DIR) && oapi-codegen -config oapi-codegen.yaml api/openapi.yaml
	@echo "generated $(REST_OUT)"

# ---- docker ----------------------------------------------------------------

# Build the image and bring the service up (detached) on :8080. Depends on
# `down` so re-running is idempotent.
.PHONY: up
up: down
	docker compose up --build --detach
	@echo "up: http://localhost:8080  (health: /healthz, metrics: /metrics)"
	@echo "    logs: make logs   |   stop: make down"

.PHONY: down
down:
	docker compose down

# Restart the process while KEEPING the data volume. This is the recovery path:
# the service comes back up and replays the WAL to rebuild health, occupancy and
# alarm state. Use `make clean` instead to start from nothing.
.PHONY: restart
restart:
	docker compose restart service
	@echo "restarted: state replayed from the WAL in the data volume"

.PHONY: logs
logs:
	docker compose logs -f

# Tear down AND wipe the data volume. The next `make up` starts with no WAL,
# no alarm log, and therefore no history.
.PHONY: clean
clean:
	docker compose down --volumes
	@echo "cleaned: data volume removed (WAL + alarm log wiped)"

# ---- eval scenarios --------------------------------------------------------

.PHONY: example smoke baseline burst offline adversarial

example:
	$(PYTHON) example_solution/service.py

smoke:
	$(PYTHON) eval/check.py smoke --target $(SERVICE_URL) --devices $(DEVICES)

baseline:
	$(PYTHON) eval/check.py baseline --target $(SERVICE_URL) --devices $(DEVICES)

burst:
	$(PYTHON) eval/check.py burst --target $(SERVICE_URL) --devices $(DEVICES)

offline:
	$(PYTHON) eval/check.py offline --target $(SERVICE_URL) --devices $(DEVICES)

adversarial:
	$(PYTHON) eval/check.py adversarial --target $(SERVICE_URL) --devices $(DEVICES)
