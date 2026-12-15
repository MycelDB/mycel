SHELL := /bin/sh

.PHONY: generate-proto generate-gql-parser generate-gql-parser-docker validate-gql-grammar antlr-jar check-daemon-only check-public-surface check-phase12-removed-surfaces test test-verbose test-watch docs-check test-integration-cluster-identity test-integration-daemon-cluster test-integration-raft-subsystems test-integration-routing test-integration-client-admin test-integration-graph-consistency test-cluster-identity test-phase-a test-phase-d test-phase-e test-phase-f test-phase-g test-cluster-release-gate test-cluster-raft-sensitive-gate test-compose-cluster test-k3s-cluster test-k3s-raft-disruption-smoke test-k3s-raft-disruption test-k3s-raft-disruption-edges test-k3s-raft-restart-soak test-k3s-raft-restart-hard-soak test-k3s-system-backup-restore test-cluster-soak coverage coverage-html daemon-coverage daemon-coverage-html coverage-clean build build-cli build-daemon run-cli run-daemon start stop reset api-info

CLI_BINARY ?= mycel
DAEMON_BINARY ?= myceld
COVERAGE_DIR ?= coverage
COVERAGE_OUT ?= $(COVERAGE_DIR)/coverage.out
COVERAGE_HTML ?= $(COVERAGE_DIR)/coverage.html
DAEMON_COVERAGE_OUT ?= $(COVERAGE_DIR)/daemon-coverage.out
DAEMON_COVERAGE_HTML ?= $(COVERAGE_DIR)/daemon-coverage.html
MYCELD_DATA_DIR = $(HOME)/mycel_data
MYCELD_GRPC_ADDR = 127.0.0.1:9091
MYCELD_PID_FILE = $(MYCELD_DATA_DIR)/myceld.pid
MYCELD_STDOUT_LOG = $(MYCELD_DATA_DIR)/log/myceld.stdout.log
MYCEL_COMPOSE_IMAGE ?= local/mycel:dev
MYCEL_COMPOSE_FILE ?= $(CURDIR)/tests/compose/cluster/compose.yml
MYCEL_COMPOSE_ROOT ?= $(CURDIR)/tests/compose/cluster
MYCEL_COMPOSE_SERVICES ?= myceld-a,myceld-b,myceld-c
MYCEL_COMPOSE_SERVICE_ARGS ?= myceld-a myceld-b myceld-c
MYCEL_RAFT_DISRUPT_IMAGE ?= myceldb/mycel:raft-disrupt-local
MYCEL_SYSTEM_BACKUP_RESTORE_IMAGE ?= myceldb/mycel:system-backup-restore-local
MYCEL_LAB_ROOT ?= $(CURDIR)/../mycel-lab
RAFT_TEST_PACKAGE_PARALLELISM ?= 1
ANTLR_VERSION ?= 4.13.1
ANTLR_JAR ?= bin/antlr-$(ANTLR_VERSION)-complete.jar
ANTLR_DOCKER_IMAGE ?= eclipse-temurin:17-jre
GQL_GRAMMAR_DIR = internal/query/gql/antlr
GQL_GENERATED_DIR = $(GQL_GRAMMAR_DIR)/generated

api-info:
	@echo "Protobuf definitions live in github.com/myceldb/mycel-api; daemon Go stubs are generated locally under internal/gen/."

generate-proto:
	./scripts/generate-proto.sh

antlr-jar:
	@mkdir -p bin
	@test -f $(ANTLR_JAR) || curl -L -o $(ANTLR_JAR) https://www.antlr.org/download/antlr-$(ANTLR_VERSION)-complete.jar

validate-gql-grammar: antlr-jar
	@command -v java >/dev/null 2>&1 || (echo "java is required to run ANTLR. Install a JRE/JDK and retry." && exit 1)
	@tmpdir=$$(mktemp -d); \
	cd $(GQL_GRAMMAR_DIR) && java -jar ../../../../$(ANTLR_JAR) -Dlanguage=Go -Werror -o $$tmpdir MycelGQL.g4; \
	rm -rf $$tmpdir

generate-gql-parser: antlr-jar
	@set -eu; \
	rm -rf $(GQL_GENERATED_DIR); \
	mkdir -p $(GQL_GENERATED_DIR); \
	if command -v java >/dev/null 2>&1 && java -version >/dev/null 2>&1; then \
		cd $(GQL_GRAMMAR_DIR) && java -jar ../../../../$(ANTLR_JAR) -Dlanguage=Go -visitor -no-listener -package generated -o generated MycelGQL.g4; \
	elif command -v docker >/dev/null 2>&1; then \
		docker run --rm -u "$$(id -u):$$(id -g)" -v "$$(pwd):/work" -w /work $(ANTLR_DOCKER_IMAGE) sh -c 'cd $(GQL_GRAMMAR_DIR) && java -jar ../../../../$(ANTLR_JAR) -Dlanguage=Go -visitor -no-listener -package generated -o generated MycelGQL.g4'; \
	else \
		echo "java or docker is required to run ANTLR. Install a JRE/JDK or Docker and retry."; \
		exit 1; \
	fi
	gofmt -w $(GQL_GENERATED_DIR)

generate-gql-parser-docker: antlr-jar
	@command -v docker >/dev/null 2>&1 || (echo "docker is required to run ANTLR generation without local Java." && exit 1)
	rm -rf $(GQL_GENERATED_DIR)
	mkdir -p $(GQL_GENERATED_DIR)
	docker run --rm -u "$$(id -u):$$(id -g)" -v "$$(pwd):/work" -w /work $(ANTLR_DOCKER_IMAGE) sh -c 'cd $(GQL_GRAMMAR_DIR) && java -jar ../../../../$(ANTLR_JAR) -Dlanguage=Go -visitor -no-listener -package generated -o generated MycelGQL.g4'
	gofmt -w $(GQL_GENERATED_DIR)

check-daemon-only:
	scripts/check-daemon-only.sh

check-public-surface:
	scripts/check-public-surface.sh

check-phase12-removed-surfaces:
	scripts/check-phase12-removed-surfaces.sh

test: generate-proto generate-gql-parser check-daemon-only check-public-surface check-phase12-removed-surfaces
	go test -p $(RAFT_TEST_PACKAGE_PARALLELISM) ./...

test-verbose: generate-proto generate-gql-parser check-daemon-only check-public-surface check-phase12-removed-surfaces
	go test -p $(RAFT_TEST_PACKAGE_PARALLELISM) -v -count=1 -cover -coverprofile=coverage.out ./...
	go tool cover -func=coverage.out

test-watch:
	@command -v watchexec >/dev/null 2>&1 || (echo "watchexec is required. Install with: brew install watchexec" && exit 1)
	watchexec -e go,sh -- "make generate-proto generate-gql-parser && scripts/check-daemon-only.sh && scripts/check-public-surface.sh && scripts/check-phase12-removed-surfaces.sh && go test -v -count=1 -cover -coverprofile=coverage.out ./... && go tool cover -func=coverage.out"

docs-check:
	python3 scripts/checkDocs.py

test-integration-cluster-identity: generate-proto generate-gql-parser
	go test ./internal/clustering ./internal/clustering/consensus ./internal/daemon/app ./internal/daemon/api/admin ./internal/cli/cmd -count=1

test-integration-daemon-cluster: generate-proto generate-gql-parser
	go test ./internal/clustering ./internal/clustering/consensus ./internal/daemon/app ./internal/daemon/api/admin ./internal/daemon/api/client ./internal/daemon/config ./internal/daemon/runtime ./internal/daemon/server ./internal/graph/service ./internal/cli/cmd -count=1

test-integration-raft-subsystems: generate-proto generate-gql-parser
	# Serialize raft-heavy packages by default to avoid host scheduler contention
	# causing false no-leader/proposal-timeout flakes under release-gate load.
	go test -p $(RAFT_TEST_PACKAGE_PARALLELISM) ./internal/clustering/consensus ./internal/daemon/app ./internal/space/service ./internal/schema/service ./internal/graph/service ./internal/blob/service ./internal/semantic/service ./internal/backup/service ./internal/automation/service ./internal/graph/notification -count=1

test-integration-routing: generate-proto generate-gql-parser
	go test -p $(RAFT_TEST_PACKAGE_PARALLELISM) ./internal/clustering/routing ./internal/session/service ./internal/clustering/backend ./internal/daemon/api/client ./internal/graph/service -count=1

test-integration-client-admin: generate-proto generate-gql-parser
	go test -p $(RAFT_TEST_PACKAGE_PARALLELISM) ./internal/clustering/consensus ./internal/clustering/backend ./internal/graph/service ./internal/daemon/api/client ./internal/daemon/api/admin ./internal/cli/cmd -count=1

test-integration-graph-consistency: generate-proto generate-gql-parser
	go test -p $(RAFT_TEST_PACKAGE_PARALLELISM) ./internal/graph/service ./internal/daemon/api/admin ./internal/clustering/backend ./internal/daemon/server ./internal/cli/cmd -count=1
	bash -n scripts/validateComposeClusterDataPlane.sh scripts/validateK3sClusterDataPlane.sh scripts/testK3sCluster.sh scripts/testClusterSoak.sh scripts/testComposeUserBackupRestore.sh scripts/planGraphRepairWorkflow.sh
	@set -e; tmp="$$(mktemp)"; \
	printf '%s\n' '{"node_summary":{"only_in_left":1,"only_in_right":0,"differing":0},"edge_summary":{"only_in_left":0,"only_in_right":0,"differing":0},"warnings":["one or both exports are truncated; diff only covers included entities"],"truncated":false}' > "$$tmp"; \
	scripts/planGraphRepairWorkflow.sh --workflow classify-diff --i-have-snapshots --source-node pinned-good --diff "$$tmp" --authoritative-side left | grep -q incomplete_evidence; \
	printf '%s\n' '{"node_summary":{"only_in_left":1,"only_in_right":0,"differing":0},"edge_summary":{"only_in_left":0,"only_in_right":0,"differing":0},"truncated":false}' > "$$tmp"; \
	scripts/planGraphRepairWorkflow.sh --workflow classify-diff --i-have-snapshots --source-node pinned-good --diff "$$tmp" --authoritative-side left | grep -q authoritative_source_strict_superset; \
	if scripts/planGraphRepairWorkflow.sh --workflow fresh-cluster-import --source-node pinned-good >/tmp/mycel-g7-no-snap.out 2>&1; then rm -f "$$tmp" /tmp/mycel-g7-no-snap.out; exit 1; fi; \
	grep -q -- --i-have-snapshots /tmp/mycel-g7-no-snap.out; \
	rm -f "$$tmp" /tmp/mycel-g7-no-snap.out

# Backward-compatible aliases for historical phase-era target names.
test-cluster-identity: test-integration-cluster-identity
test-phase-a: test-integration-daemon-cluster
test-phase-d: test-integration-raft-subsystems
test-phase-e: test-integration-routing
test-phase-f: test-integration-client-admin
test-phase-g: test-integration-graph-consistency

test-cluster-release-gate: test test-integration-raft-subsystems test-integration-routing test-integration-client-admin test-integration-graph-consistency test-compose-cluster test-k3s-cluster test-k3s-system-backup-restore

test-cluster-raft-sensitive-gate: test test-integration-raft-subsystems test-integration-routing test-integration-client-admin test-integration-graph-consistency test-k3s-raft-disruption-smoke test-k3s-raft-disruption-edges

test-compose-cluster:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run the legacy scripts manually" >&2; exit 1; fi
	docker build -f Dockerfile -t $(MYCEL_COMPOSE_IMAGE) ..
	cd $(MYCEL_LAB_ROOT) && MYCEL_IMAGE=$(MYCEL_COMPOSE_IMAGE) MYCEL_PULL_POLICY=never MYCELD_CLUSTER_BACKEND_AUTH_TOKEN="$${MYCELD_CLUSTER_BACKEND_AUTH_TOKEN:-mycel-compose-cluster-token}" go run ./cmd/mycel-lab run suite compose-cluster-validation --confirm-destructive

test-k3s-cluster:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run ./scripts/testK3sCluster.sh manually for the legacy path" >&2; exit 1; fi
	@echo "Delegating migrated k3d identity/data-plane/rolling-restart validation to Mycel Lab."
	@echo "Note: legacy one-PVC replacement/rejoin coverage remains in scripts/testK3sCluster.sh until Mycel Lab gains volume-replacement support."
	docker build -f Dockerfile -t myceldb/mycel:latest ..
	cd $(MYCEL_LAB_ROOT) && go run ./cmd/mycel-lab run suite k3d-cluster-validation --confirm-destructive

test-k3s-raft-disruption-smoke:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run the legacy harness manually" >&2; exit 1; fi
	docker build -f Dockerfile -t myceldb/mycel:latest ..
	cd $(MYCEL_LAB_ROOT) && go run ./cmd/mycel-lab run scenario k3d-raft-disruption-smoke --confirm-destructive

test-k3s-raft-disruption:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run the legacy harness manually" >&2; exit 1; fi
	docker build -f Dockerfile -t myceldb/mycel:latest ..
	cd $(MYCEL_LAB_ROOT) && go run ./cmd/mycel-lab run scenario k3d-raft-disruption-all-nodes --confirm-destructive

test-k3s-raft-disruption-edges:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run the legacy harness manually" >&2; exit 1; fi
	docker build -f Dockerfile -t myceldb/mycel:latest ..
	cd $(MYCEL_LAB_ROOT) && go run ./cmd/mycel-lab run scenario k3d-raft-disruption-edges --confirm-destructive

test-k3s-raft-restart-soak:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run the legacy harness manually" >&2; exit 1; fi
	docker build -f Dockerfile -t myceldb/mycel:latest ..
	cd $(MYCEL_LAB_ROOT) && go run ./cmd/mycel-lab run suite k3d-raft-restart-soak --confirm-destructive

test-k3s-raft-restart-hard-soak:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run the legacy harness manually" >&2; exit 1; fi
	docker build -f Dockerfile -t myceldb/mycel:latest ..
	cd $(MYCEL_LAB_ROOT) && go run ./cmd/mycel-lab run suite k3d-raft-restart-hard-soak --confirm-destructive

test-k3s-system-backup-restore:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run the legacy harness manually" >&2; exit 1; fi
	docker build -f Dockerfile -t $(MYCEL_SYSTEM_BACKUP_RESTORE_IMAGE) ..
	cd $(MYCEL_LAB_ROOT) && go run ./cmd/mycel-lab run suite k3d-system-backup-restore --confirm-destructive

test-compose-user-backup-restore:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run ./scripts/testComposeUserBackupRestore.sh manually" >&2; exit 1; fi
	cd $(MYCEL_LAB_ROOT) && go run ./cmd/mycel-lab run suite compose-user-backup-restore --confirm-destructive

test-cluster-soak:
	@if [ ! -d "$(MYCEL_LAB_ROOT)" ]; then echo "Mycel Lab checkout not found at $(MYCEL_LAB_ROOT); set MYCEL_LAB_ROOT or run ./scripts/testClusterSoak.sh manually" >&2; exit 1; fi
	cd $(MYCEL_LAB_ROOT) && go run ./cmd/mycel-lab run suite compose-cluster-soak --confirm-destructive

coverage: generate-proto generate-gql-parser check-daemon-only check-public-surface check-phase12-removed-surfaces
	mkdir -p $(COVERAGE_DIR)
	go test -p $(RAFT_TEST_PACKAGE_PARALLELISM) ./... -coverprofile=$(COVERAGE_OUT)
	go tool cover -func=$(COVERAGE_OUT)

coverage-html: coverage
	go tool cover -html=$(COVERAGE_OUT) -o $(COVERAGE_HTML)
	@echo "Coverage HTML written to $(COVERAGE_HTML)"

daemon-coverage: generate-proto generate-gql-parser
	mkdir -p $(COVERAGE_DIR)
	go test ./internal/daemon/... -coverprofile=$(DAEMON_COVERAGE_OUT)
	go tool cover -func=$(DAEMON_COVERAGE_OUT)

daemon-coverage-html: daemon-coverage
	go tool cover -html=$(DAEMON_COVERAGE_OUT) -o $(DAEMON_COVERAGE_HTML)
	@echo "Daemon coverage HTML written to $(DAEMON_COVERAGE_HTML)"

coverage-clean:
	rm -rf $(COVERAGE_DIR)

build: generate-proto generate-gql-parser check-daemon-only check-public-surface check-phase12-removed-surfaces build-cli build-daemon

build-cli:
	go build -o bin/$(CLI_BINARY) ./cmd/mycel

build-daemon:
	go build -o bin/$(DAEMON_BINARY) ./cmd/myceld

run-cli: generate-proto
	go run ./cmd/mycel

run-daemon: generate-proto
	go run ./cmd/myceld

start: build-daemon
	@set -eu; \
	datadir="$(MYCELD_DATA_DIR)"; \
	grpc_addr="$(MYCELD_GRPC_ADDR)"; \
	pidfile="$(MYCELD_PID_FILE)"; \
	stdout_log="$(MYCELD_STDOUT_LOG)"; \
	mkdir -p "$$datadir/log"; \
	if [ -f "$$pidfile" ]; then \
		pid=""; \
		read pid < "$$pidfile" || true; \
		if [ -n "$$pid" ] && kill -0 "$$pid" 2>/dev/null; then \
			echo "myceld is already running with PID $$pid"; \
			exit 1; \
		fi; \
	fi; \
	rm -f "$$pidfile"; \
	MYCELD_DATA_DIR="$$datadir" MYCELD_GRPC_ADDR="$$grpc_addr" nohup bin/$(DAEMON_BINARY) > "$$stdout_log" 2>&1 & \
	pid="$$!"; \
	echo "$$pid" > "$$pidfile"; \
	sleep 0.2; \
	if ! kill -0 "$$pid" 2>/dev/null; then \
		echo "myceld failed to start; see $$stdout_log"; \
		rm -f "$$pidfile"; \
		exit 1; \
	fi; \
	echo "myceld started with PID $$pid"; \
	echo "data dir: $$datadir"; \
	echo "gRPC addr: $$grpc_addr"; \
	echo "stdout log: $$stdout_log"; \
	echo "daemon log: $$datadir/log/myceld.log"

stop:
	@set -u; \
	pidfile="$(MYCELD_PID_FILE)"; \
	if [ ! -f "$$pidfile" ]; then \
		echo "myceld is not running (missing PID file $$pidfile)"; \
		exit 0; \
	fi; \
	pid=""; \
	read pid < "$$pidfile" || true; \
	if [ -z "$$pid" ] || ! kill -0 "$$pid" 2>/dev/null; then \
		echo "removing stale PID file for $$pid"; \
		rm -f "$$pidfile"; \
		exit 0; \
	fi; \
	echo "stopping myceld PID $$pid"; \
	kill "$$pid"; \
	for i in $$(seq 1 50); do \
		if ! kill -0 "$$pid" 2>/dev/null; then \
			rm -f "$$pidfile"; \
			echo "myceld stopped"; \
			exit 0; \
		fi; \
		sleep 0.1; \
	done; \
	echo "myceld did not stop after 5s; sending SIGKILL"; \
	kill -9 "$$pid" 2>/dev/null || true; \
	rm -f "$$pidfile"; \
	echo "myceld stopped"

reset: stop
	@set -eu; \
	datadir="$(MYCELD_DATA_DIR)"; \
	if [ -z "$$datadir" ] || [ "$$datadir" = "/" ]; then \
		echo "refusing to remove unsafe data dir: $$datadir"; \
		exit 1; \
	fi; \
	rm -rf "$$datadir"; \
	echo "removed data dir: $$datadir"
