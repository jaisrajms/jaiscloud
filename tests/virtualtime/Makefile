# Test-only virtual-time fixture harness Makefile (tests/virtualtime).
#
# Scope separation:
#   conformance-mock-authority : mock authority + protocol client fixture
#                                conformance to the frozen v1 workload protocol
#                                and conformance-vector catalog (NOT JaisCloud
#                                emulator conformance).
#   fixture-contract           : test-only fixture/companion-contract checks
#                                (mock authority shell control-drive + test-only
#                                mock JVM agent smoke against a synthetic fixture).
#   emulator-conformance       : runs JaisCloud emulator-side tests owned by
#                                internal/* suites (separate from fixtures).
#   quartz-fixture             : external pre-existing Quartz microservice check;
#                                requires QUARTZ_DIR and QUARTZ_CMD; prints a
#                                clear SKIPPED message when absent (the service is
#                                not in this repository and is never rebuilt here).

SHELL := /bin/bash
REPO_ROOT := $(abspath ../..)
BIN_DIR ?= $(CURDIR)/build
GO ?= go
JAVAC ?= javac
JAVA_RELEASE ?= 8

.PHONY: help all test conformance-mock-authority conformance-client \
        m3 m3-heavy bench-m3 fixture-contract stress stress-light \
        build-tools build-authority build-agent build-smoke control-drive \
        smoke-agent emulator-conformance quartz-fixture quartz-matrix \
        k8s-render k8s-validate clean

help:
	@echo "tests/virtualtime targets:"
	@echo "  test-mock-authority / conformance-mock-authority  mock authority vector/protocol fixture tests (Go)"
	@echo "  conformance-client    real internal/virtualtime client vs independent mock authority vectors"
	@echo "  stress / stress-light heavy (§6.2) / lightweight stress + measurements (out/stress)"
	@echo "  m3 / m3-heavy         M3 reliability/lifecycle/isolation fixture tests / + heavy stress"
	@echo "  bench-m3              M3 Go benchmarks (slot advance, durable fixture journal)"
	@echo "  fixture-contract      control-drive + mock JVM agent smoke (test-only fixtures)"
	@echo "  control-drive         shell freeze/seed/step/advance/run-until-idle/inject/measure harness"
	@echo "  smoke-agent           test-only mock JVM agent + synthetic fixture (needs JDK + ASM)"
	@echo "  emulator-conformance  JaisCloud emulator-side tests (separate from fixtures)"
	@echo "  quartz-fixture        external pre-existing Quartz service (QUARTZ_DIR, QUARTZ_CMD)"
	@echo "  quartz-matrix         run the external Quartz fixture scenario matrix"
	@echo "  k8s-render            render test-only Kubernetes validation manifests (no cluster)"
	@echo "  k8s-validate          run test-only Kubernetes validation (needs cluster context/images)"
	@echo "  clean                 remove build/ and out/ artifacts"

all: test fixture-contract

test: conformance-mock-authority conformance-client stress-light m3

build-tools:
	mkdir -p $(BIN_DIR)
	cd $(REPO_ROOT) && $(GO) build -o $(BIN_DIR)/vt-authority ./tests/virtualtime/cmd/vt-authority \
		&& $(GO) build -o $(BIN_DIR)/vt-participant ./tests/virtualtime/cmd/vt-participant \
		&& $(GO) build -o $(BIN_DIR)/vt-measure ./tests/virtualtime/cmd/vt-measure

build-authority:
	mkdir -p $(BIN_DIR)
	cd $(REPO_ROOT) && $(GO) build -o $(BIN_DIR)/vt-authority ./tests/virtualtime/cmd/vt-authority

build-agent:
	$(CURDIR)/jvm-agent/build.sh

build-smoke: build-agent
	rm -rf $(CURDIR)/jvm-agent/build/smoke-classes
	mkdir -p $(CURDIR)/jvm-agent/build/smoke-classes
	$(JAVAC) --release $(JAVA_RELEASE) -Xlint:-options -d $(CURDIR)/jvm-agent/build/smoke-classes \
		$$(find $(CURDIR)/jvm-agent/smoke/src -name '*.java' | sort)

# Mock authority + protocol client conformance to the frozen protocol vectors.
# This is independent fixture conformance, NOT JaisCloud emulator conformance.
test-mock-authority:
	cd $(REPO_ROOT) && $(GO) test ./tests/virtualtime/freeze/ ./tests/virtualtime/authority/ ./tests/virtualtime/protocolclient/ -count=1

conformance-mock-authority: test-mock-authority
	@echo "NOTE: conformance-mock-authority validates the independent mock-authority fixture"
	@echo "      against docs/virtual-time-protocol.v1.vectors.json; it does not run"
	@echo "      JaisCloud emulator conformance (use emulator-conformance for that)."

# Cross-implementation conformance: the real JaisCloud internal/virtualtime client
# against the independent mock authority test double (not the client package's
# internal httptest mock). Covers 34/35 frozen vectors; Q2 is build/lint owned.
conformance-client:
	cd $(REPO_ROOT) && $(GO) test ./tests/virtualtime/conformance/ -count=1

# Plan §6.2 performance/reliability stress harness (heavy: 72h catch-up, 10k
# synthetic catch-up, 3k timers). Writes out/stress/measurements.json.
stress:
	mkdir -p $(CURDIR)/out/stress
	cd $(REPO_ROOT) && VT_STRESS_HEAVY=1 VT_STRESS_OUT=$(CURDIR)/out/stress \
		$(GO) test ./tests/virtualtime/stress/ -count=1 -v -timeout 180s
	@echo "stress measurements: $(CURDIR)/out/stress/measurements.json"

stress-light:
	cd $(REPO_ROOT) && $(GO) test ./tests/virtualtime/stress/ -count=1 -timeout 60s

# M3 reliability/lifecycle/security fixture tests (lightweight; writes
# out/m3/measurements.json). See M3_ANALYSIS.md.
m3:
	mkdir -p $(CURDIR)/out/m3
	cd $(REPO_ROOT) && VT_M3_OUT=$(CURDIR)/out/m3 \
		$(GO) test ./tests/virtualtime/m3/ -count=1 -v -timeout 120s
	@echo "m3 measurements: $(CURDIR)/out/m3/measurements.json"

# M3 validation plus the heavy §6.2 stress suite.
m3-heavy: m3 stress
	@echo "m3-heavy complete (M3 measurements + heavy stress measurements)"

bench-m3:
	cd $(REPO_ROOT) && $(GO) test ./tests/virtualtime/m3/ -run '^$$' -bench 'BenchmarkM3' -benchmem -benchtime=100ms

# Test-only fixture/companion contract checks (mock authority + mock JVM agent).
fixture-contract: control-drive smoke-agent
	@echo "fixture-contract PASS (test-only fixtures; production companion components are not built or validated here)"

control-drive: build-tools
	VT_BIN_DIR=$(BIN_DIR) $(CURDIR)/harness/control-drive.sh

smoke-agent: build-tools build-smoke
	VT_BIN_DIR=$(BIN_DIR) $(CURDIR)/harness/smoke-agent.sh

# JaisCloud emulator conformance tests are owned by the emulator test suites
# (internal/*), not by tests/virtualtime fixtures. Override EMULATOR_CONFORMANCE_CMD
# to select the exact suite for your change.
EMULATOR_CONFORMANCE_CMD ?= cd $(REPO_ROOT) && $(GO) test ./internal/clock/... -count=1
emulator-conformance:
	@echo "Running JaisCloud emulator-side conformance (separate from fixture tests):"
	$(EMULATOR_CONFORMANCE_CMD)

# External pre-existing Quartz microservice. The service is not in this repo.
quartz-fixture: build-tools build-agent
	@if [ -z "$$QUARTZ_DIR" ] || [ -z "$$QUARTZ_CMD" ]; then \
		echo "SKIPPED: no pre-existing Quartz microservice supplied."; \
		echo "Set QUARTZ_DIR and QUARTZ_CMD (see tests/virtualtime/README.md fixture contract), then run:"; \
		echo "  make -C tests/virtualtime quartz-fixture QUARTZ_DIR=/path/to/service QUARTZ_CMD='./start.sh'"; \
	else \
		VT_BIN_DIR=$(BIN_DIR) $(CURDIR)/harness/run-quartz-fixture.sh; \
	fi

# External matrix runs. Each scenario uses a fresh authority and out directory.
QUARTZ_SCENARIOS ?= default duplicate-wake reconnect crash-restart clock-rollback
quartz-matrix: build-tools build-agent
	@if [ -z "$$QUARTZ_DIR" ] || [ -z "$$QUARTZ_CMD" ]; then \
		echo "SKIPPED: set QUARTZ_DIR and QUARTZ_CMD to run the external Quartz matrix."; \
		exit 0; \
	fi
	@set -e; for scenario in $(QUARTZ_SCENARIOS); do \
		echo "=== quartz matrix scenario: $$scenario ==="; \
		VT_BIN_DIR=$(BIN_DIR) VT_SCENARIO="$$scenario" VT_OUT_DIR="$(CURDIR)/out/quartz-$$scenario" \
			$(CURDIR)/harness/run-quartz-fixture.sh \
			--quartz-dir "$$QUARTZ_DIR" --command "$$QUARTZ_CMD" --scenario "$$scenario" \
			--out "$(CURDIR)/out/quartz-$$scenario"; \
	done

k8s-render:
	VT_RENDER_ONLY=1 $(CURDIR)/k8s/harness/run-k8s-validation.sh

k8s-validate: build-tools build-agent
	$(CURDIR)/k8s/harness/run-k8s-validation.sh

clean:
	rm -rf $(CURDIR)/build $(CURDIR)/out $(CURDIR)/jvm-agent/build
