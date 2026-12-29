# ─── Defaults ─────────────────────────────────────────────────────────────────
.DEFAULT_GOAL := help

# Python interpreter used to build the client-conformance venv (see
# test-gcp-python-conformance). Override with `make ... PYTHON=python3.12`.
PYTHON ?= python3

# Plan families in priority order for `make gcp-status-next` (comma-separated);
# other families sort after these, alphabetically. dataproc-gke (the
# Dataproc-on-GKE completion work: W5.2/W5.3 plus DPG35) is the current priority
# and runs ahead of everything else, then ga-fidelity (the GA-fidelity wave plan:
# closing the tractable fidelity-matrix gaps), then functions-docker-executor
# (FDF1/FDF2: the GCP Functions docker-executor consistency fixes), then the GCP
# console UI effort — both families: console-ui (the UI wave plan) and
# console-project-discovery (UI80–UI83, the only UI rows still open) — then
# ledger-integrity (it repairs merge-link accuracy so the planned list can be
# trusted), then the Java-compat effort owns waves W1–W3. The AWS-parity families
# run next; the BigQuery engine decision (bigquery-ga) is deliberately
# deprioritized behind them. The audit family (gcp-audit-wave-plan.md: evidence
# coverage, cross-transport parity, convention invariants) runs after the service
# families and immediately before demo-spikes, so the emulator is verified before
# the demo is de-risked.
SERIES ?= defect-coverage,dataproc-gke,ga-fidelity,functions-docker-executor,console-ui,console-project-discovery,ledger-integrity,java-compat,functions-parity,metastore-parity,bigquery-ga,bigquery-load-jobs,audit,test-coverage,test-depth,demo-spikes

# Include non-ga fidelity-matrix cells in the ledger (informational, kind=matrix).
# Set MATRIX= to disable.
MATRIX ?= 1

# Ledger resolution overlay: rows whose implementing PR merged but whose source
# doc (gitignored plan_docs/ scratch) was never updated. A row is closed only
# when the referenced PR is actually merged. Set RESOLVED= to disable.
RESOLVED ?= docs/gcpstatus-resolved.yaml

# ─── Version ──────────────────────────────────────────────────────────────────
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || \
             grep -oP 'const version = "\K[^"]+' cmd/jaiscloud-aws/main.go 2>/dev/null || \
             echo "dev")

CLOUDS := aws azure gcp

# Port EXPOSEd by the image (docker build --build-arg PORT), i.e. metadata
# only: the listener comes from the binary's --port. aws/azure expose 4566,
# gcp exposes 8080.
DOCKER_PORT_aws   ?= 4566
DOCKER_PORT_azure ?= 4566
DOCKER_PORT_gcp   ?= 8080

REGISTRY ?=

# ─── Container images ─────────────────────────────────────────────────────────
# Matches const DefaultImage in internal/executor/spark/config.go
SPARK_IMAGE             ?= apache/spark:3.5.0
# Matches python3.12 entry in internal/executor/awslambda/profile.go runtimeImages
LAMBDA_IMAGE            ?= public.ecr.aws/lambda/python:3.12
# Runtime-interface-client-only test image (no RIE) for the hosted Runtime API e2e.
LAMBDA_RIC_IMAGE        ?= jaiscloud-lambda-ric-e2e:latest
# Immediately-exiting image for the Runtime API fast-failure e2e.
LAMBDA_EXIT_IMAGE       ?= jaiscloud-lambda-exit-e2e:latest
# Functions-Framework image for the Cloud Functions native-executor e2e gates
# (built from tests/persistent_mode/gcp/functions/ff-image).
FUNCTIONS_FF_IMAGE       ?= jaiscloud-functions-framework-python:latest
FUNCTIONS_FF_IMAGE_K8S   ?= $(GCP_REGISTRY)/jaiscloud-functions-framework-python:latest
# Custom Iceberg-enabled Spark image (must be built locally before use)
SPARK_E2E_ICEBERG_IMAGE ?= spark-iceberg-test
# GCP variant: apache/spark:3.5.0 + iceberg-spark-runtime + gcs-connector (hadoop3);
# the data path is HadoopFileIO, so the iceberg-gcp-bundle is intentionally absent.
SPARK_E2E_ICEBERG_GCP_IMAGE ?= spark-iceberg-gcp-test

# GCP emulator image deployed to the k3d cluster (deploy/k8s/jaiscloud-gcp.yaml).
# `test-e2e-lakehouse-k3d` rebuilds + pushes it before every run so the pipeline
# is never validated against a stale emulator binary.
GCP_REGISTRY   ?= 10.0.100.21:5050
GCP_IMAGE      ?= $(GCP_REGISTRY)/jaiscloud-gcp:compat
# k3d's registry is plain HTTP. Real Docker reaches it when the daemon lists it
# under insecure-registries (see deploy/k8s/istio/README.md or the workflow notes) and
# then needs no push flag; a podman/buildah client instead needs
# --tls-verify=false. Override on the command line for such a client:
#   make <target> GCP_PUSH_FLAGS=--tls-verify=false
GCP_PUSH_FLAGS ?=
# Seed size for the k3d Lakehouse pipeline e2e. Rendered into the pipeline Job's
# RECORDS env and asserted by the test, so override on the command line:
#   make test-e2e-lakehouse-k3d LAKEHOUSE_RECORDS=1000000
LAKEHOUSE_RECORDS ?= 100

# Spring Cloud GCP sample applications (deploy/k8s/gcp-samples) used by the
# application-level emulator e2e. The manifest hardcodes
# <registry>/jaiscloud-sample-<svc>:<tag>; keep GCP_SAMPLES_TAG in sync with it
# when bumping the upstream release.
GCP_SAMPLES_REGISTRY ?= $(GCP_REGISTRY)
GCP_SAMPLES_TAG      ?= 8.2.1
GCP_SAMPLES_MODULES  := pubsub:spring-cloud-gcp-pubsub-sample \
                        firestore:spring-cloud-gcp-data-firestore-sample \
                        datastore:spring-cloud-gcp-data-datastore-basic-sample

# Optional Java interoperability smoke suite (scratch checkout; runs its
# suite against the deployed k3d emulator through the in-cluster portmux). This
# is corroborating evidence, not a compliance gate — real GCP (Discovery +
# official SDKs) is the authority (see AGENTS.md). CloudRunTest asserts the
# synthesized authority is ".<location>.run.example:4588" when execution is
# enabled, so the Java target overrides the emulator's URL suffix and port to
# those values for the duration of the run.
COMPAT_DIR           ?= $(HOME)/code/compat-tests
CLOUDRUN_URL_SUFFIX  ?= run.example
CLOUDRUN_URL_PORT    ?= 4588
# SPK4 browser reachability: a browser cannot set a Host header, so the demo
# synthesizes the invocation authority under a *.localhost suffix (the OS/Go
# resolver maps any *.localhost name to loopback) and forwards the emulator's
# REST port to the host. The gate dials the synthesized hostname directly.
CLOUDRUN_BROWSER_SUFFIX ?= run.localhost
CLOUDRUN_BROWSER_PORT   ?= 18080
# SPK7 LAN capture path: serve the demo URL on the emulator host's LAN address
# under a nip.io wildcard authority (run.<lan-ip>.nip.io) so a *remote* recording
# browser can resolve the synthesized host. A *.localhost authority (SPK4) only
# resolves to loopback on the emulator host itself.
CLOUDRUN_BROWSER_LAN_IP   ?= $(shell hostname -I 2>/dev/null | awk '{print $$1}')
CLOUDRUN_BROWSER_LAN_PORT ?= 8080
# SPK7 recording take length (seconds); scripts/demo-record.sh also verifies the
# result with ffprobe.
DEMO_RECORD_DURATION ?= 20
# Bound the full Java suite so a hung test cannot wedge the target.
CLOUDRUN_JAVA_TIMEOUT ?= 2400

# ─── K8s configuration ────────────────────────────────────────────────────────
# One namespace per concern (deploy/k8s/namespace-*.yaml): the AWS substrate
# (default, unchanged), the GCP substrate, and the shared PostgreSQL server.
# AWS-side targets use K8S_NAMESPACE; anything that drives the jaiscloud-gcp
# deployment/Service must use K8S_NAMESPACE_GCP and the Postgres-side rows use
# K8S_NAMESPACE_DATA, so an AWS reset never has to touch the other two.
K8S_NAMESPACE           ?= jaiscloud
K8S_NAMESPACE_AWS       ?= $(K8S_NAMESPACE)
K8S_NAMESPACE_GCP       ?= jaiscloud-gcp
K8S_NAMESPACE_DATA      ?= jaiscloud-data
# Per-substrate RBAC: the ClusterRoles are shared by both substrates, while each
# substrate's ServiceAccount and bindings live in its own file, so a
# single-substrate install creates no object for the other cloud.
K8S_RBAC_SHARED         ?= deploy/k8s/rbac-shared.yaml
K8S_RBAC_AWS            ?= deploy/k8s/rbac-aws.yaml
K8S_RBAC_GCP            ?= deploy/k8s/rbac-gcp.yaml
JAISCLOUD_K8S_APISERVER ?= $(shell kubectl config view --context docker-desktop --minify -o jsonpath='{.clusters[0].cluster.server}' 2>/dev/null)
JAISCLOUD_K8S_CA_FILE           ?=
JAISCLOUD_K8S_CLIENT_CERT_FILE  ?=
JAISCLOUD_K8S_CLIENT_KEY_FILE   ?=

# ─── Server knobs ─────────────────────────────────────────────────────────────
JAISCLOUD_DSN  ?= postgres://jaiscloud:jaiscloud@localhost:5432/jaiscloud
JAISCLOUD_PORT ?= 4566
JAISCLOUD_HOST ?= http://localhost:$(JAISCLOUD_PORT)

# Per-mode ports for test-integration — allows ephemeral and postgres suites to run in parallel
JAISCLOUD_PORT_EPHEMERAL ?= 4566
JAISCLOUD_PORT_POSTGRES  ?= 4566
_INTEGRATION_MODE        := $(shell printf '%s' '$(MODE)' | tr '[:upper:]' '[:lower:]')
_INTEGRATION_PORT        := $(if $(filter postgres,$(_INTEGRATION_MODE)),$(JAISCLOUD_PORT_POSTGRES),$(JAISCLOUD_PORT_EPHEMERAL))
_INTEGRATION_HOST        := http://localhost:$(_INTEGRATION_PORT)

# ─── Local Postgres container ─────────────────────────────────────────────────
PG_CONTAINER ?= jaiscloud-postgres
PG_VOLUME    ?= jaiscloud-postgres-data
PG_PORT      ?= 5432
PG_USER      ?= jaiscloud
PG_PASSWORD  ?= jaiscloud
PG_DB        ?= jaiscloud

# Narrow any test target to a single test: make test-e2e-emrcontainers-k8s TEST_RUN=TestSparkJob_K8s_CancelJobRun
TEST_RUN ?= .

IMAGE             := jaiscloud-aws
# Public image used by up-docker and up-k8s. Override with a locally built image
# (make docker first) by passing JAISCLOUD_IMAGE=jaiscloud-aws:latest to make.
JAISCLOUD_IMAGE   ?= jaisraj/jaiscloud-aws:latest

.PHONY: build-plugins build-plugins-release build-plugins-aws build-plugins-gcp plugin plugin-example sdk-tag check-sdk-tag test-sdk test-plugins lint lint-gcp lint-pagination help build build-all build-ui build-ui-gcp test-ui-smoke test-ui-smoke-aws test-ui-alloydb-shared ui-smoke-install docker docker-all docker-gcp-samples test test-aws test-gcp test-gcp-tools test-release test-gcp-coverage test-gcp-coverage-update clean \
        server-memory server-ephemeral server-postgres server-docker server-k8s server-postgres-all \
        server-gcp server-gcp-ephemeral server-gcp-postgres \
        server-ui server-ui-gcp stop-server up-docker down-docker up-k8s up-k8s-gcp down-k8s \
        postgres-up postgres-reset postgres-down postgres-gcp-db \
        test-dual-substrate-k8s test-rbac-isolation-k8s test-lifecycle-k8s test-istio-smoke _use-gcp-image check-deploy-images \
        gen-integration-contract check-integration-contract integration-preflight test-integration-preflight test-custom-names-render \
        test-integration test-integration-gcp test-lro-async-gcp test-throttle-gcp test-gcp-load test-gcp-mutation test-gcp-mutation-ratchet test-gcp-mutation-update \
        test-e2e-emr-docker test-e2e-emrcontainers-k8s test-e2e-eventbridge \
        test-e2e-dpc-docker test-e2e-dpc-k8s \
        test-e2e-lambda-docker test-e2e-lambda-k8s \
        test-e2e-cloudformation test-e2e-kms test-e2e-ssm test-e2e-dynamodb test-e2e-persistence \
        test-e2e-s3-streaming test-e2e-kinesis test-e2e-ecr test-e2e-sfn \
        test-e2e-gcp-persistence test-export-import test-e2e-iceberg test-e2e-iceberg-gcp \
        test-e2e-iceberg-k3d \
        test-e2e-iceberg-streaming-k3d \
        test-e2e-lakehouse-k3d \
        test-e2e-gcp-samples-k3d \
        test-dataproc-streaming-k8s test-dataproc-streaming-kafka \
        test-dataproc-namespace-k8s test-dataproc-refs-k8s \
        test-managedkafka-broker-k8s \
        test-managedkafka-broker-docker \
        test-e2e-cloudrun-k8s test-e2e-cloudrun-java test-e2e-cloudrun-docker \
        test-e2e-cloudrun-browser test-e2e-cloudrun-browser-lan \
        demo-browser-lan record-gcp-demo \
        demo-crypto-jars demo-crypto-provision demo-crypto-bridge demo-crypto-process \
        demo-crypto-rollup demo-crypto-serve demo-crypto-observe demo-crypto-automate \
        demo-crypto-up demo-crypto-status demo-crypto-preflight demo-crypto-take \
        demo-crypto-take-split demo-crypto-reset \
        test-e2e-dataproc-docker \
        test-e2e-eventarc-k8s \
        test-e2e-scheduler-k8s \
        test-e2e-dpgke-demo-k3d test-dpgke-demo-terraform \
        test-e2e-demo-spine-k3d \
        test-e2e-docker-all test-e2e-k8s-all test-e2e test-all test-all-gcp \
        _build-for-e2e _restart-server-memory _wait-docker _wait-postgres \
        _start-k8s _stop-k8s \
        _check-docker-prereq _check-k8s-prereq _check-iceberg-prereq _check-iceberg-gcp-prereq _check-dataproc-docker-prereq \
        _check-lakehouse-k3d-prereq _check-gcp-samples-prereq _check-dataproc-streaming-k8s-prereq _check-dataproc-namespace-k8s-prereq _check-managedkafka-broker-k8s-prereq _refresh-gcp-image \
        _check-iceberg-k3d-prereq _check-dpgke-demo-k3d-prereq \
        test-gcp-wire-conformance record-gcp-wire-conformance test-gcp-grpc-conformance \
        test-gcp-routing \
        test-gcp-error-mapping \
        test-gcp-persistence-parity \
        test-gcp-rest-grpc-parity \
        test-gcp-gcloud-conformance test-gcp-python-conformance \
        demo-sdk-tour \
        demo-sdk-tour-errors \
        demo-sdk-tour-streaming \
        test-gcp-differential record-gcp-differential record-gcp-differential-grpc \
        test-gcp-differential-bigquery record-gcp-differential-bigquery \
        test-aws-terraform test-aws-seed aws-iamdata aws-iamdata-check aws-iam-coverage aws-iam-coverage-check test-aws-iam-enforcement test-aws-default-off \
        test-gcp-terraform test-gcp-terraform-all test-gcp-terraform-lifecycle test-gcp-terraform-patterns test-gcp-terraform-pattern test-gcp-opentofu test-gcp-terraform-pubsub test-gcp-terraform-pubsub-topic test-gcp-terraform-storage test-gcp-terraform-memorystore test-gcp-terraform-functions test-gcp-terraform-clouddns test-gcp-terraform-cloud-operations test-gcp-terraform-kms test-gcp-terraform-firestore test-gcp-terraform-cloudrun test-gcp-terraform-bigquery test-gcp-terraform-secret-manager test-gcp-terraform-workflows test-gcp-terraform-scheduler test-gcp-terraform-tasks test-gcp-terraform-dataproc test-gcp-terraform-service-accounts test-gcp-terraform-iam test-gcp-terraform-sql-db test-gcp-terraform-gke test-gcp-terraform-datastore test-gcp-terraform-plan-only \
        gen-gcp-fidelity-matrix check-gcp-fidelity-matrix ga-check \
        gen-gcp-field-coverage gen-gcp-reference-coverage check-gcp-field-coverage \
        gen-gcp-terraform-coverage check-gcp-terraform-coverage gen-gcp-terraform-provider-schema-full \
        check-gcp-terraform-differential record-gcp-terraform-differential test-gcp-terraform-differential \
        test-gcp-terraform-corpus gen-gcp-terraform-corpus gcp-terraform-endpoints tf-series-gate \
        security-scan security-scan-go security-scan-ui security-scan-python security-scan-images security-tool-trivy \
        gcp-session-start gcp-status gcp-status-audit gcp-status-coverage gcp-status-behavioral-gate gcp-status-depth-gate gcp-status-evidence gcp-status-lint-plans gcp-status-next gcp-status-check gcp-plan-new gcp-status-finalize gcp-matrix-diff gcp-ci-preflight gcp-ci-wait

# ─── Help ─────────────────────────────────────────────────────────────────────
# NOTE: 'make --help' and 'make -h' show GNU Make's own flags (cannot be overridden).
#       Use 'make help' or bare 'make' to see JaisCloud targets.

help: ## Show this help  (tip: bare 'make' also works)
	@echo ""
	@echo "\033[1mJaisCloud — available targets\033[0m"
	@echo "  Override variables inline, e.g.:  make test-e2e-emr-docker SPARK_IMAGE=my/spark:4.0"
	@echo ""
	@printf "  \033[1m%-30s  %s\033[0m\n" "Target" "Description"
	@printf "  %-30s  %s\n"  "------------------------------" "---------------------------------------------------"
	@awk 'BEGIN { FS = "##" } \
	  /^##@/ { printf "\n  \033[4m%s\033[0m\n", substr($$0, 5) } \
	  /^[a-zA-Z_-][a-zA-Z0-9_-]*:.*##/ { \
	    t = $$1; sub(/:.*/, "", t); gsub(/[[:space:]]/, "", t); \
	    printf "  \033[36m%-30s\033[0m  %s\n", t, $$2 \
	  }' $(MAKEFILE_LIST)
	@echo ""
	@printf "  \033[1m%-30s  %s\033[0m\n" "Variable" "Default / purpose"
	@printf "  %-30s  %s\n"  "------------------------------" "---------------------------------------------------"
	@printf "  %-30s  %s\n"  "SPARK_IMAGE"   "apache/spark:3.5.0  — Spark container image"
	@printf "  %-30s  %s\n"  "LAMBDA_IMAGE"  "public.ecr.aws/lambda/python:3.12  — Lambda image"
	@printf "  %-30s  %s\n"  "JAISCLOUD_DSN" "postgres://jaiscloud:jaiscloud@localhost:5432/jaiscloud"
	@printf "  %-30s  %s\n"  "K8S_NAMESPACE" "jaiscloud  — AWS substrate ns (Spark/Lambda jobs + deploy)"
	@printf "  %-30s  %s\n"  "K8S_NAMESPACE_AWS" "jaiscloud  — AWS substrate namespace (defaults to K8S_NAMESPACE)"
	@printf "  %-30s  %s\n"  "K8S_NAMESPACE_GCP" "jaiscloud-gcp  — GCP substrate namespace"
	@printf "  %-30s  %s\n"  "K8S_NAMESPACE_DATA" "jaiscloud-data  — PostgreSQL namespace"
	@printf "  %-30s  %s\n"  "TEST_RUN"      ".  — go test -run filter (any e2e target)"
	@printf "  %-30s  %s\n"  "PG_CONTAINER"  "jaiscloud-postgres  — docker container name"
	@printf "  %-30s  %s\n"  "PG_VOLUME"     "jaiscloud-postgres-data  — named volume for persistence"
	@printf "  %-30s  %s\n"  "PG_PORT"       "5432  — host port mapped to Postgres 5432"
	@echo ""

##@ Build

build: build-aws  ## Compile jaiscloud-aws (default)

build-all: $(addprefix build-,$(CLOUDS))  ## Compile all cloud binaries (aws, azure, gcp)

build-%:  ## Compile jaiscloud-<cloud>
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o jaiscloud-$* ./cmd/jaiscloud-$*/

build-ui: ## Build frontend assets then compile jaiscloud-aws with embedded UI (-tags ui)
	pnpm --dir ui run build
	CGO_ENABLED=0 go build -tags ui -trimpath -ldflags="-s -w" -o jaiscloud-aws ./cmd/jaiscloud-aws/

build-ui-gcp: ## Build frontend assets then compile jaiscloud-gcp with embedded UI (-tags ui)
	pnpm --dir ui run build
	CGO_ENABLED=0 go build -tags ui -trimpath -ldflags="-s -w" -o jaiscloud-gcp ./cmd/jaiscloud-gcp/

ui-smoke-install: ## Install the Playwright browser the console smoke suite drives (once per machine)
	pnpm --dir ui run test:e2e:install

test-ui-smoke: build-ui-gcp ## Playwright smoke over every static GCP console route (needs ui-smoke-install once)
	pnpm --dir ui run test:e2e

test-ui-smoke-aws: build-ui ## Playwright smoke/CRUD for the AWS console (RDS) (needs ui-smoke-install once)
	pnpm --dir ui run test:e2e:aws

test-ui-alloydb-shared: build-ui-gcp ## Playwright shared AlloyDB data-plane console e2e (needs Docker + Playwright browser)
	pnpm --dir ui run test:e2e:alloydb-shared

# In-process plugins (Go plugins, --plugin so:<path>). Go loads a plugin only into a
# binary built by the same toolchain, with the same flags and the same source for every
# package they share, and only with cgo (linux, darwin). The emulator and every plugin
# therefore use PLUGIN_FLAGS; `jaiscloud-<cloud> version` prints the result. Build tags
# do not have to match for a plugin that imports only the standard library and the SDK
# (a plugin built without -tags ui loads into an emulator built with it), so PLUGIN_TAGS
# applies to the emulator only.
PLUGIN_FLAGS = -trimpath
PLUGIN_TAGS ?=

build-plugins: build-plugins-aws build-plugins-gcp  ## Compile jaiscloud-aws and jaiscloud-gcp that can load in-process plugins (needs cgo)

# The emulator you publish must see the SDK the way a plugin author does: as the versioned
# module their go.mod requires, not through this repository's `replace => ./sdk`. Go treats
# the two as different packages even when the source is equal, so a plugin built with
# `require .../sdk v0.1.0` would be refused by an emulator built through the replace.
# build-plugins-release builds both clouds pinned to the SDK version in sdk/version.go; the tag
# sdk/<version> must already be published (`make sdk-tag`, then push it). Builds from a checkout
# (make build-plugins, the tests, Dockerfile.plugins) keep the replace, and so do the plugins
# built against that checkout (make plugin, make plugin-example).
PLUGIN_CLOUDS ?= aws gcp
PLUGIN_OUT ?= .
SDK_VERSION := $(shell sed -n 's/^const Version = "\(.*\)"$$/\1/p' sdk/version.go)

build-plugins-release:  ## Plugin-capable emulators pinned to the published SDK tag: what an author who requires sdk <version> matches
	@test -n "$(SDK_VERSION)" || { echo "cannot read the version from sdk/version.go"; exit 2; }
	@d=$$(mktemp -d) && \
		sed -e '/^replace github.com\/jaisrajms\/jaiscloud\/sdk /d' -e 's#\(github.com/jaisrajms/jaiscloud/sdk\) v0.0.0.*#\1 $(SDK_VERSION)#' go.mod > $$d/go.mod && \
		cp go.sum $$d/go.sum && \
		for c in $(PLUGIN_CLOUDS); do \
			GOFLAGS=-mod=mod CGO_ENABLED=1 go build -modfile=$$d/go.mod $(PLUGIN_FLAGS) $(if $(PLUGIN_TAGS),-tags $(PLUGIN_TAGS)) -o $(PLUGIN_OUT)/jaiscloud-$$c-plugins ./cmd/jaiscloud-$$c/ || { rm -rf $$d; exit 1; }; \
		done; rm -rf $$d

# Explicit rules, not a pattern: the build-% rule above would otherwise win on make 3.81.
build-plugins-aws build-plugins-gcp:  ## Compile jaiscloud-<aws|gcp>-plugins, the variant that loads so: plugins
	CGO_ENABLED=1 go build $(PLUGIN_FLAGS) $(if $(PLUGIN_TAGS),-tags $(PLUGIN_TAGS)) -o jaiscloud-$(patsubst build-plugins-%,%,$@)-plugins ./cmd/jaiscloud-$(patsubst build-plugins-%,%,$@)/

plugin:  ## Build an in-process plugin that the build-plugins binaries can load: make plugin SRC=./my-plugin OUT=my-plugin.so
	@test -n "$(SRC)" -a -n "$(OUT)" || { echo "usage: make plugin SRC=<plugin module directory> OUT=<file.so>"; exit 2; }
	@cd $(SRC) && if [ "$$(go list -m 2>/dev/null)" = "github.com/jaisrajms/jaiscloud/sdk" ]; then \
		echo "a plugin must be a module of its own that requires the SDK; built inside the SDK module its SDK package differs from the emulator's (see 'make plugin-example')"; exit 2; fi
	cd $(SRC) && CGO_ENABLED=1 go build -buildmode=plugin $(PLUGIN_FLAGS) -o $(abspath $(OUT)) .

sdk-tag:  ## Create the git tag sdk/<version in sdk/version.go> on origin/main (does not push); plugin authors require that version
	@v=$$(sed -n 's/^const Version = "\(.*\)"$$/\1/p' sdk/version.go); test -n "$$v" || { echo "cannot read the version from sdk/version.go"; exit 2; }; \
	 tag=sdk/$$v; \
	 { git diff --quiet && git diff --cached --quiet; } || { echo "the working tree is not clean"; exit 2; }; \
	 git fetch -q origin main || exit 2; \
	 test "$$(git rev-parse HEAD)" = "$$(git rev-parse origin/main)" || { echo "HEAD is not origin/main: tag a merged commit"; exit 2; }; \
	 if git rev-parse -q --verify "refs/tags/$$tag" >/dev/null; then echo "$$tag already exists: bump Version in sdk/version.go (a published tag is never moved)"; exit 2; fi; \
	 git tag -a "$$tag" -m "sdk $$v" && echo "created $$tag; publish it with: git push origin $$tag"

check-sdk-tag:  ## Fail unless the tag sdk/<version> exists and sdk/ is identical to it (what an in-process plugin built against the tag needs)
	@v=$$(sed -n 's/^const Version = "\(.*\)"$$/\1/p' sdk/version.go); tag=sdk/$$v; \
	 git rev-parse -q --verify "refs/tags/$$tag" >/dev/null || { echo "$$tag does not exist: run make sdk-tag on the release commit"; exit 1; }; \
	 git diff --quiet "$$tag" HEAD -- sdk || { echo "sdk/ differs from $$tag: a plugin built against the tag will not load; bump Version and tag again"; exit 1; }; \
	 echo "$$tag matches sdk/"

plugin-example:  ## Build sdk/examples/inprocess as a plugin the build-plugins binaries can load: make plugin-example OUT=inprocess.so
	@test -n "$(OUT)" || { echo "usage: make plugin-example OUT=<file.so>"; exit 2; }
	@d=$$(mktemp -d) && cp sdk/examples/inprocess/main.go $$d/ && \
		printf 'module example.com/inprocess\n\ngo 1.26.8\n\nrequire github.com/jaisrajms/jaiscloud/sdk v0.0.0\n\nreplace github.com/jaisrajms/jaiscloud/sdk => %s\n' "$(CURDIR)/sdk" > $$d/go.mod && \
		(cd $$d && CGO_ENABLED=1 go build -buildmode=plugin $(PLUGIN_FLAGS) -o $(abspath $(OUT)) .); rc=$$?; rm -rf $$d; exit $$rc

docker: docker-aws  ## Build jaiscloud-aws Docker image (default)

docker-all: $(addprefix docker-,$(CLOUDS))  ## Build all cloud Docker images

docker-%:  ## Build jaiscloud-<cloud> Docker image
	docker build \
		--build-arg VERSION=$(VERSION) \
		--build-arg COMMIT=$(shell git rev-parse --short HEAD 2>/dev/null || echo none) \
		--build-arg DATE=$(shell date -u +%Y-%m-%dT%H:%M:%SZ) \
		--build-arg CLOUD=$* \
		--build-arg PORT=$(or $(DOCKER_PORT_$*),4566) \
		--tag jaiscloud-$*:$(VERSION) \
		--tag jaiscloud-$*:latest \
		--file Dockerfile .
ifdef REGISTRY
	docker tag jaiscloud-$*:$(VERSION) $(REGISTRY)/jaiscloud-$*:$(VERSION)
	docker tag jaiscloud-$*:latest     $(REGISTRY)/jaiscloud-$*:latest
endif

docker-gcp-samples: ## Build+push the Spring Cloud GCP sample images (pin: GCP_SAMPLES_TAG)
	@for pair in $(GCP_SAMPLES_MODULES); do \
	  name=$${pair%%:*}; mod=$${pair#*:}; \
	  echo "== build jaiscloud-sample-$$name:$(GCP_SAMPLES_TAG) ($$mod) =="; \
	  docker build --build-arg MODULE=$$mod \
	    -t jaiscloud-sample-$$name:$(GCP_SAMPLES_TAG) \
	    -f deploy/docker/gcp-samples/Dockerfile deploy/docker/gcp-samples || exit 1; \
	  docker tag jaiscloud-sample-$$name:$(GCP_SAMPLES_TAG) \
	    $(GCP_SAMPLES_REGISTRY)/jaiscloud-sample-$$name:$(GCP_SAMPLES_TAG); \
	  docker push $(GCP_PUSH_FLAGS) \
	    $(GCP_SAMPLES_REGISTRY)/jaiscloud-sample-$$name:$(GCP_SAMPLES_TAG) || exit 1; \
	done

clean: ## Remove compiled binaries
	rm -f jaiscloud-aws jaiscloud-azure jaiscloud-gcp

lint: ## Run ARN lint guard + GCP convention lint + go vet
	@rc=0; \
	bash scripts/check_no_hardcoded_arn.sh || rc=1; \
	go run ./tools/lint/gcplint ./internal/gcp/... ./cmd/jaiscloud-gcp || rc=1; \
	go vet ./... || rc=1; \
	exit $$rc

lint-gcp: ## GCP convention lint (clock, resource formatters, store sentinels, unsafe assertions, Reset registration)
	@go run ./tools/lint/gcplint ./internal/gcp/... ./cmd/jaiscloud-gcp

lint-pagination: ## Heuristic check that List*/Describe* provider methods use pagination
	@go run tools/lint/paginationcheck/main.go ./internal/aws/provider/... ./internal/gcp/provider/...

##@ Security scans  (dependency + image advisories)

# One gate over the four supply chains the released artifacts pull from: the Go
# module graph of both cloud binaries, the console's pnpm lockfile (dev deps
# included — they compile the assets embedded in the binaries), the Python
# client-suite pins, and the OS/library packages of the built runtime images.
#
# Every scanner fails the target on a finding: no `|| true`, no `continue-on-error`,
# no skip. The single exception mechanism is the cited govulncheck allowlist
# below, and it is enforced in both directions (see VULN_ALLOWLIST).
#
# Tool versions are pinned so a red check means a new advisory, not a new
# scanner. Each scanner refreshes its advisory data over the network on first
# use (govulncheck: vuln.go.dev, pnpm audit: the npm registry, pip-audit:
# PyPI/OSV, trivy: its vuln DB). With SECURITY_OFFLINE=1 trivy reuses its warm
# cache (`--skip-db-update`) and govulncheck uses the module cache, so a
# pre-warmed runner can gate without egress.
GOVULNCHECK_VERSION ?= v1.9.0
PIP_AUDIT_VERSION   ?= 2.10.1
TRIVY_VERSION       ?= 0.76.1
TRIVY               ?= $(if $(wildcard bin/trivy),bin/trivy,trivy)
DOCKER              ?= docker
SECURITY_IMAGES     ?= gcp aws
SECURITY_PY_RUNNER  ?= $(PYTHON)
# Cited exceptions. govulncheck has no ignore flag, so tools/vulnallow enforces
# the list: an advisory missing from the file fails the target, and an entry
# that no longer matches a finding fails it too. Every entry carries the
# advisory id, module, reason and upstream URL and is mirrored in the SEC1 row
# of the wave plan.
VULN_ALLOWLIST ?= docs/security/govulncheck-allowlist.yaml
SECURITY_TRIVY_FLAGS := --scanners vuln --exit-code 1 --ignore-unfixed=false
ifeq ($(SECURITY_OFFLINE),1)
SECURITY_TRIVY_FLAGS += --skip-db-update
endif

security-scan: security-scan-go security-scan-ui security-scan-python security-scan-images ## Run all four advisory scanners (fails on any finding)

# govulncheck exits 3 when it reports findings; the JSON is still complete, so
# the allowlist check below (not the exit code) decides.
security-scan-go: ## govulncheck over the whole main module, gated by the cited allowlist
	@set -e; tmp=$$(mktemp); trap 'rm -f "$$tmp"' EXIT; \
	rc=0; \
	go run golang.org/x/vuln/cmd/govulncheck@$(GOVULNCHECK_VERSION) -format json ./... > "$$tmp" || rc=$$?; \
	if [ $$rc -ne 0 ] && [ $$rc -ne 3 ]; then echo "govulncheck failed (exit $$rc)"; exit $$rc; fi; \
	go run ./tools/vulnallow -allowlist $(VULN_ALLOWLIST) < "$$tmp"

security-scan-ui: ## pnpm audit against the committed ui/pnpm-lock.yaml (every finding must be cited in docs/security/pnpm-audit-allowlist.json)
	@audit=$$(mktemp); \
	  (cd ui && corepack pnpm audit --audit-level=low --json > "$$audit" || true); \
	  python3 scripts/pnpm_audit_allowlist.py "$$audit" docs/security/pnpm-audit-allowlist.json; \
	  status=$$?; rm -f "$$audit"; exit $$status

# pip-audit resolves the pins into a throwaway --target tree and audits that,
# which needs no venv (and therefore no ensurepip) on the runner.
security-scan-python: ## pip-audit against tests/clients/python/requirements.txt
	@tmp=$$(mktemp -d); rc=0; \
	trap 'rm -rf "$$tmp"' EXIT; \
	$(SECURITY_PY_RUNNER) -m pip install --quiet --target "$$tmp/tool" pip-audit==$(PIP_AUDIT_VERSION) || rc=1; \
	$(SECURITY_PY_RUNNER) -m pip install --quiet --target "$$tmp/site" -r tests/clients/python/requirements.txt || rc=1; \
	if [ $$rc -eq 0 ]; then \
	  PYTHONPATH="$$tmp/tool" $(SECURITY_PY_RUNNER) -m pip_audit --path "$$tmp/site" || rc=1; \
	fi; \
	exit $$rc

security-tool-trivy: ## Install the pinned trivy release into bin/ (sha256-verified)
	@mkdir -p bin
	@set -e; \
	ver=$(TRIVY_VERSION); tmp=$$(mktemp -d); trap 'rm -rf "$$tmp"' EXIT; \
	asset="trivy_$${ver}_Linux-64bit.tar.gz"; \
	base="https://github.com/aquasecurity/trivy/releases/download/v$$ver"; \
	curl -sSfL -o "$$tmp/$$asset" "$$base/$$asset"; \
	curl -sSfL -o "$$tmp/trivy_$${ver}_checksums.txt" "$$base/trivy_$${ver}_checksums.txt"; \
	(cd "$$tmp" && grep " $$asset$$" "trivy_$${ver}_checksums.txt" | sha256sum -c -); \
	tar xzf "$$tmp/$$asset" -C bin trivy; \
	./bin/trivy --version | head -1

security-scan-images: ## trivy scan of the built jaiscloud-gcp/jaiscloud-aws runtime images
	@set -e; \
	for cloud in $(SECURITY_IMAGES); do \
	  port=$$( [ "$$cloud" = gcp ] && echo $(DOCKER_PORT_gcp) || echo 4566 ); \
	  echo "== trivy: jaiscloud-$$cloud =="; \
	  $(DOCKER) build --build-arg CLOUD=$$cloud --build-arg PORT=$$port \
	    -t jaiscloud-$$cloud:security-scan -f Dockerfile . ; \
	  $(TRIVY) image $(SECURITY_TRIVY_FLAGS) jaiscloud-$$cloud:security-scan ; \
	done

##@ Unit tests

test: ## Run all unit tests with the race detector  (no server needed)
	go clean -testcache
	go test -race ./internal/...

test-aws: ## Run AWS + shared unit tests (excludes internal/gcp; CI test-aws also runs plugin, integration and IAM acceptance/coverage gates)
	go test -race $$(go list ./internal/... | grep -v '/internal/gcp/')

aws-conformance: ## Regenerate docs/aws/conformance/{inventory.csv,gap-report.md} from the AWS tree
	go run ./tools/awsconformance

test-aws-conformance: ## Run the AWS conformance scanner unit tests
	go test -race ./tools/awsconformance/

aws-iamdata: ## Regenerate embedded AWS IAM data tables from pinned AWS sources (network)
	python3 tools/aws/iamdata/generate.py

aws-iamdata-check: ## Validate embedded AWS IAM data tables, generator tests and Go loader tests (offline)
	python3 -B tools/aws/iamdata/generate.py --check
	python3 -B -m unittest discover -s tools/aws/iamdata -p 'test_*.py'
	go test ./internal/aws/authz/data/ -count=1

aws-iam-coverage: ## Regenerate docs/aws/iam-enforcement-coverage.md from registration, inventory and authz tables
	go run ./tools/awsiamcoverage

aws-iam-coverage-check: ## Fail if registered services or inventory operations lack mapped/known-unmapped IAM authz coverage or the matrix is stale
	go test -count=1 ./tools/awsiamcoverage/
	go run ./tools/awsiamcoverage -check

test-aws-iam-enforcement: aws-iam-coverage-check ## Standalone AWS IAM enforcement acceptance suite (flags off/on, soft mode, cross-account, service calls)
	go test -count=1 -timeout 600s ./tests/integration/aws/iam/

test-aws-default-off: ## Focused AWS no-enforcement/default-off regression and compatibility suite
	go test -race -count=1 -run 'TestDefaultOff|TestAWSAuthFlagsRegistered|TestAWSAuthStatusBanner' ./cmd/jaiscloud-aws ./internal/aws/adapter
	go test -count=1 -timeout 600s -run 'TestDefaultOff' ./tests/integration/aws/iam/

test-sdk: ## Plugin SDK (nested module sdk/): vet + race tests
	cd sdk && go vet ./... && go test -race -count=1 ./...

test-plugins: test-sdk ## Plugin layer: SDK tests + end-to-end against the real jaiscloud-aws (tag: plugin_e2e)
	go test -race -tags plugin_e2e -count=1 -timeout 900s ./tests/plugins/

test-gcp: ## Run GCP unit tests incl. the shared Spark/K8s engine (mirrors CI test-gcp)
	go test -race ./internal/gcp/... ./internal/sparkhelpers/... ./internal/k8shelpers/... ./internal/platform/... ./internal/executor/...

test-dataproc-streaming: ## Dataproc streaming/restart contract tests (scheduling, long-running lifecycle, restart loop, jarFileUris)
	go test -race -count=1 -timeout 120s -run '(?i)(Scheduling|LongRunning|RestartPolicy|Restartable|NonRestartable|JarFileUri)' \
	  ./internal/gcp/service/dataproc/ ./internal/sparkhelpers/ ./internal/gcp/transport/rest/dataproc/ ./internal/gcp/transport/grpc/dataproc/

test-gcp-tools: ## Unit tests for the dev tools (gcpstatus, paginationcheck, vulnallow, terraform)
	go test -race -count=1 . ./tools/gcpstatus/... ./tools/lint/... ./tools/vulnallow/... ./tools/tfcapture/... ./tools/providerschema/... ./tools/integrationcontract/... ./tools/tfdifferential/...

test-release: ## Release artifact smoke tests for jaiscloud-gcp (needs a goreleaser snapshot in dist/)
	go test -count=1 -tags release ./tests/release/...

gcp-iam-coverage: ## Regenerate GCP IAM operation/resource/permission coverage matrix
	go run ./tools/gcpiamcoverage

gcp-iam-coverage-check: ## Fail if any served GCP operation lacks IAM mapping or coverage doc is stale
	go test -count=1 ./tools/gcpiamcoverage/
	go run ./tools/gcpiamcoverage -check

test-gcp-coverage: ## GCP statement-coverage measurement + per-package ratchet (internal/gcp/...)
	@mkdir -p bin
	go test -count=1 -covermode=set -coverprofile=bin/gcp-coverage.out ./internal/gcp/...
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -coverage-ratchet -coverage-profile bin/gcp-coverage.out -coverage-floor docs/gcp-coverage-floor.yaml

test-gcp-coverage-update: ## Rewrite docs/gcp-coverage-floor.yaml from a fresh profile (ratchet up; ALLOW_LOWER=1 to drop)
	@mkdir -p bin
	go test -count=1 -covermode=set -coverprofile=bin/gcp-coverage.out ./internal/gcp/...
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -coverage-floor-update -coverage-profile bin/gcp-coverage.out -coverage-floor docs/gcp-coverage-floor.yaml $(if $(ALLOW_LOWER),-allow-lower,)

##@ Server — foreground (Ctrl-C to stop)

server-ui: build-ui ## Build with embedded UI and start with --ui --ui-open (opens browser)
	JAISCLOUD_PORT=$(JAISCLOUD_PORT) \
	  ./jaiscloud-aws start --ui --ui-open

server-ui-gcp: build-ui-gcp ## Build jaiscloud-gcp with embedded UI and start with --ui --ui-open (opens browser)
	./jaiscloud-gcp start --ui --ui-open

server-memory: build ## Default mode: memory stores + periodic state.json saves, mock executors
	JAISCLOUD_PORT=$(JAISCLOUD_PORT) \
	  ./jaiscloud-aws start

server-ephemeral: build ## Ephemeral mode: no persistence, clean slate on every start (CI/tests)
	JAISCLOUD_PORT=$(JAISCLOUD_PORT) \
	  ./jaiscloud-aws start --ephemeral

server-postgres: build ## Postgres backend, mock executors — requires JAISCLOUD_DSN
	JAISCLOUD_PORT=$(JAISCLOUD_PORT) \
	  ./jaiscloud-aws start --dsn "$(JAISCLOUD_DSN)"

server-gcp: build-gcp ## GCP default mode: memory stores + periodic state.json saves
	JAISCLOUD_PORT=$(JAISCLOUD_PORT) \
	  ./jaiscloud-gcp start

server-gcp-ephemeral: build-gcp ## GCP ephemeral mode: no persistence (CI/tests)
	JAISCLOUD_PORT=$(JAISCLOUD_PORT) \
	  ./jaiscloud-gcp start --ephemeral

server-gcp-postgres: build-gcp ## GCP Postgres backend — requires JAISCLOUD_DSN
	JAISCLOUD_PORT=$(JAISCLOUD_PORT) \
	  ./jaiscloud-gcp start --dsn "$(JAISCLOUD_DSN)"

server-docker: _check-docker-prereq docker ## Persistent mode + Spark and Lambda via Docker (docker-compose, Ctrl-C to stop)
	JAISCLOUD_EXECUTOR_MODE=$(or $(JAISCLOUD_EXECUTOR_MODE),docker) \
	  JAISCLOUD_SPARK_IMAGE=$(SPARK_IMAGE) \
	  JAISCLOUD_LAMBDA_IMAGE=$(LAMBDA_IMAGE) \
	  docker-compose up

server-k8s: _check-k8s-prereq up-k8s ## Persistent mode + Spark and Lambda via K8s  (requires docker-desktop K8s)
	kubectl port-forward -n $(K8S_NAMESPACE_AWS) svc/jaiscloud $(JAISCLOUD_PORT):4566

server-postgres-all: server-k8s ## Alias for server-k8s (postgres backend, all executors via K8s)

stop-server: ## Stop background jaiscloud-aws process and clean up Lambda/Spark resources
	@pkill -f "jaiscloud-aws start" 2>/dev/null && echo "jaiscloud-aws stopped" || echo "jaiscloud-aws was not running"
	@kubectl delete pods -l app=jaiscloud-lambda -n $(K8S_NAMESPACE_AWS) --ignore-not-found 2>/dev/null || true
	@kubectl delete svc -l app=jaiscloud-lambda -n $(K8S_NAMESPACE_AWS) --ignore-not-found 2>/dev/null || true
	@kubectl delete jobs -l app=jaiscloud-spark -n $(K8S_NAMESPACE_AWS) --ignore-not-found 2>/dev/null || true

##@ Containerized server lifecycle

up-docker: _check-docker-prereq ## Start JaisCloud + Postgres via docker-compose (detached)
	JAISCLOUD_IMAGE=$(JAISCLOUD_IMAGE) \
	  JAISCLOUD_EXECUTOR_MODE=$(or $(JAISCLOUD_EXECUTOR_MODE),docker) \
	  JAISCLOUD_SPARK_IMAGE=$(SPARK_IMAGE) \
	  JAISCLOUD_LAMBDA_IMAGE=$(LAMBDA_IMAGE) \
	  docker-compose up -d
	$(MAKE) _wait-docker

down-docker: ## Stop and remove docker-compose services
	docker-compose down --remove-orphans

# The up-k8s* targets apply the default manifests directly: they install the
# shipped names (jaiscloud / jaiscloud-gcp / jaiscloud-data). For a custom
# namespace/ServiceAccount layout use deploy/deploy.sh with NS_AWS/NS_GCP/NS_DATA/
# SA_AWS/SA_GCP — it renders a kustomize overlay from the same base.
up-k8s: _check-k8s-prereq ## Deploy the AWS substrate (JaisCloud + Postgres) to K8s  (docker-desktop; defaults only — custom names via deploy.sh)
	kubectl apply -f deploy/k8s/namespace-data.yaml
	kubectl apply -f deploy/k8s/postgres.yaml
	kubectl apply -f deploy/k8s/namespace-aws.yaml
	kubectl apply -f $(K8S_RBAC_SHARED)
	kubectl apply -f $(K8S_RBAC_AWS)
	kubectl apply -f deploy/k8s/jaiscloud.yaml
	@echo "Waiting for postgres and jaiscloud deployments..."
	@kubectl rollout status deployment/postgres -n $(K8S_NAMESPACE_DATA) --timeout=120s
	@kubectl rollout status deployment/jaiscloud -n $(K8S_NAMESPACE_AWS) --timeout=120s
	$(MAKE) _wait-docker

up-k8s-gcp: _check-k8s-prereq ## Deploy the GCP substrate (jaiscloud-gcp) to K8s; creates jaiscloud_gcp on an existing Postgres volume (defaults only — custom names via deploy.sh)
	kubectl apply -f deploy/k8s/namespace-data.yaml
	kubectl apply -f deploy/k8s/postgres.yaml
	kubectl apply -f deploy/k8s/namespace-gcp.yaml
	kubectl apply -f $(K8S_RBAC_SHARED)
	kubectl apply -f $(K8S_RBAC_GCP)
	@kubectl rollout status deployment/postgres -n $(K8S_NAMESPACE_DATA) --timeout=120s
	$(MAKE) postgres-gcp-db
	kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml
	@echo "Waiting for jaiscloud-gcp deployment..."
	@kubectl rollout status deployment/jaiscloud-gcp -n $(K8S_NAMESPACE_GCP) --timeout=180s
	@echo "GCP substrate ready in namespace $(K8S_NAMESPACE_GCP)"
	@echo "  kubectl port-forward -n $(K8S_NAMESPACE_GCP) svc/jaiscloud-gcp 8080:8080"

# postgres.yaml creates the `jaiscloud` database via POSTGRES_DB on a FRESH
# volume; `jaiscloud_gcp` is not created by the manifest at all (no initdb
# script), so it must be created explicitly before the GCP pod starts. This
# idempotent target does that (up-k8s-gcp and deploy.sh --gcp run it).
postgres-gcp-db: ## Create the jaiscloud_gcp database on the shared store (postgres.yaml only creates `jaiscloud`)
	@kubectl -n $(K8S_NAMESPACE_DATA) exec deploy/postgres -- \
	  psql -U jaiscloud -d postgres -tAc "SELECT 1 FROM pg_database WHERE datname='jaiscloud_gcp'" | grep -q 1 || \
	  kubectl -n $(K8S_NAMESPACE_DATA) exec deploy/postgres -- \
	    psql -U jaiscloud -d postgres -c 'CREATE DATABASE jaiscloud_gcp OWNER jaiscloud'

down-k8s: ## Remove the AWS substrate workloads (keeps every PVC) and clean up its Lambda/Spark resources
	@kubectl -n $(K8S_NAMESPACE_AWS) delete deployment jaiscloud --ignore-not-found 2>/dev/null || true
	@kubectl -n $(K8S_NAMESPACE_AWS) delete service jaiscloud --ignore-not-found 2>/dev/null || true
	@kubectl -n $(K8S_NAMESPACE_AWS) delete configmap jaiscloud-config --ignore-not-found 2>/dev/null || true
	@kubectl -n $(K8S_NAMESPACE_AWS) delete secret jaiscloud-dsn --ignore-not-found 2>/dev/null || true
	@kubectl delete pods -l app=jaiscloud-lambda -n $(K8S_NAMESPACE_AWS) --ignore-not-found 2>/dev/null || true
	@kubectl delete svc -l app=jaiscloud-lambda -n $(K8S_NAMESPACE_AWS) --ignore-not-found 2>/dev/null || true
	@kubectl delete jobs -l app=jaiscloud-spark -n $(K8S_NAMESPACE_AWS) --ignore-not-found 2>/dev/null || true

##@ Local Postgres  (standalone container, independent of docker-compose)

postgres-up: _check-docker-prereq ## Start a local Postgres 16 container on port 5432 — creates the jaiscloud db; data persists across restarts
	@if docker ps -q -f name=^/$(PG_CONTAINER)$$ | grep -q . 2>/dev/null; then \
	  echo "$(PG_CONTAINER) is already running on port $(PG_PORT)"; \
	else \
	  docker rm -f $(PG_CONTAINER) > /dev/null 2>&1 || true; \
	  docker volume create $(PG_VOLUME) > /dev/null; \
	  docker run -d \
	    --name $(PG_CONTAINER) \
	    -e POSTGRES_USER=$(PG_USER) \
	    -e POSTGRES_PASSWORD=$(PG_PASSWORD) \
	    -e POSTGRES_DB=$(PG_DB) \
	    -p $(PG_PORT):5432 \
	    -v $(PG_VOLUME):/var/lib/postgresql/data \
	    postgres:16-alpine > /dev/null; \
	  $(MAKE) _wait-postgres; \
	fi

postgres-reset: _check-docker-prereq ## Wipe all Postgres data and start fresh — WARNING: all data is destroyed
	@echo "Resetting $(PG_CONTAINER): stopping container and removing volume $(PG_VOLUME)"
	@docker rm -f $(PG_CONTAINER) > /dev/null 2>&1 || true
	@docker volume rm $(PG_VOLUME) > /dev/null 2>&1 || true
	@$(MAKE) postgres-up

postgres-down: ## Stop and remove the local Postgres container  (volume is kept — data survives)
	@docker rm -f $(PG_CONTAINER) > /dev/null 2>&1 && \
	  echo "$(PG_CONTAINER) stopped (data preserved in volume $(PG_VOLUME))" || \
	  echo "$(PG_CONTAINER) was not running"

##@ Integration tests

# MODE controls the store backend. The value is case-insensitive (postgres/Postgres/POSTGRES all work).
# Note: the variable NAME must be uppercase MODE — Make variable names are case-sensitive.

test-integration: ## Run tests/integration/ — MODE=ephemeral|postgres required; TEST_RUN=TestSQS to target one service
	@if [ -z "$(MODE)" ]; then \
	  printf "\n\033[1mUsage:\033[0m\n"; \
	  printf "  make test-integration \033[36mMODE=ephemeral\033[0m               run against ephemeral in-memory stores (no postgres)\n"; \
	  printf "  make test-integration \033[36mMODE=postgres\033[0m                run against postgres (resets data)\n"; \
	  printf "  make test-integration \033[36mMODE=postgres TEST_RUN=TestS3\033[0m  target a single service\n\n"; \
	  printf "\033[33mMODE is required.\033[0m\n\n"; \
	  exit 1; \
	fi
	@_mode=$$(printf '%s' "$(MODE)" | tr '[:upper:]' '[:lower:]'); \
	if [ "$$_mode" != "ephemeral" ] && [ "$$_mode" != "postgres" ]; then \
	  printf "\033[31mERROR: MODE must be 'ephemeral' or 'postgres', got '$(MODE)'\033[0m\n"; \
	  exit 1; \
	fi; \
	if [ "$$_mode" = "postgres" ]; then \
	  docker info > /dev/null 2>&1 || { printf "\033[31mERROR: Docker is not running\033[0m\n"; exit 1; }; \
	  printf "\n\033[1m┌──────────────────────────────────────────────────────┐\033[0m\n"; \
	  printf   "\033[1m│   JaisCloud Integration Suite — Postgres Backend     │\033[0m\n"; \
	  printf   "\033[1m└──────────────────────────────────────────────────────┘\033[0m\n\n"; \
	  printf "\033[1m[1/4]\033[0m Stopping any running jaiscloud-aws on port $(_INTEGRATION_PORT)...\n"; \
	  lsof -ti tcp:$(_INTEGRATION_PORT) | xargs kill 2>/dev/null || true; \
	  printf "\033[1m[2/4]\033[0m Building jaiscloud-aws... "; \
	  go build -o jaiscloud-aws ./cmd/jaiscloud-aws/ \
	    && printf "\033[32m✓ OK\033[0m\n" \
	    || { printf "\033[31m✗ build failed\033[0m\n"; exit 1; }; \
	  printf "\033[1m[3/4]\033[0m Setting up Postgres...\n"; \
	  if docker ps -q -f name=^/$(PG_CONTAINER)$$ | grep -q . 2>/dev/null; then \
	    printf "  Postgres running — resetting data\n"; \
	    $(MAKE) postgres-reset; \
	  else \
	    printf "  Postgres not running — starting\n"; \
	    $(MAKE) postgres-up; \
	  fi; \
	  printf "\033[1m[4/4]\033[0m Starting jaiscloud-aws with postgres backend...\n"; \
	  printf "  \033[2m$ JAISCLOUD_PORT=$(_INTEGRATION_PORT) ./jaiscloud-aws start --dsn \"$(JAISCLOUD_DSN)\"\033[0m\n"; \
	  JAISCLOUD_PORT=$(_INTEGRATION_PORT) \
	    ./jaiscloud-aws start --dsn "$(JAISCLOUD_DSN)" \
	    > /tmp/jaiscloud-postgres.log 2>&1 & \
	  n=0; until curl -sf $(_INTEGRATION_HOST)/_jaiscloud/health > /dev/null 2>&1; do \
	    n=$$((n+1)); \
	    if [ $$n -ge 30 ]; then \
	      printf "\033[31m  ✗ jaiscloud-aws not healthy — check /tmp/jaiscloud-postgres.log\033[0m\n"; \
	      lsof -ti tcp:$(_INTEGRATION_PORT) | xargs kill 2>/dev/null || true; \
	      exit 1; \
	    fi; \
	    sleep 1; \
	  done; \
	  printf "\033[32m  ✓ Ready → $(_INTEGRATION_HOST)  (log: /tmp/jaiscloud-postgres.log)\033[0m\n"; \
	else \
	  printf "\n\033[1m┌──────────────────────────────────────────────────────┐\033[0m\n"; \
	  printf   "\033[1m│  JaisCloud Integration Suite — Ephemeral (in-memory) │\033[0m\n"; \
	  printf   "\033[1m└──────────────────────────────────────────────────────┘\033[0m\n\n"; \
	  printf "\033[1m[1/3]\033[0m Stopping any running jaiscloud-aws on port $(_INTEGRATION_PORT)...\n"; \
	  lsof -ti tcp:$(_INTEGRATION_PORT) | xargs kill 2>/dev/null || true; \
	  printf "\033[1m[2/3]\033[0m Building jaiscloud-aws... "; \
	  go build -o jaiscloud-aws ./cmd/jaiscloud-aws/ \
	    && printf "\033[32m✓ OK\033[0m\n" \
	    || { printf "\033[31m✗ build failed\033[0m\n"; exit 1; }; \
	  printf "\033[1m[3/3]\033[0m Starting jaiscloud-aws in ephemeral mode...\n"; \
	  printf "  \033[2m$ JAISCLOUD_PORT=$(_INTEGRATION_PORT) ./jaiscloud-aws start --ephemeral\033[0m\n"; \
	  JAISCLOUD_PORT=$(_INTEGRATION_PORT) \
	    ./jaiscloud-aws start --ephemeral \
	    > /tmp/jaiscloud-ephemeral.log 2>&1 & \
	  n=0; until curl -sf $(_INTEGRATION_HOST)/_jaiscloud/health > /dev/null 2>&1; do \
	    n=$$((n+1)); \
	    if [ $$n -ge 30 ]; then \
	      printf "\033[31m  ✗ jaiscloud-aws not healthy — check /tmp/jaiscloud-ephemeral.log\033[0m\n"; \
	      lsof -ti tcp:$(_INTEGRATION_PORT) | xargs kill 2>/dev/null || true; \
	      exit 1; \
	    fi; \
	    sleep 1; \
	  done; \
	  printf "\033[32m  ✓ Ready → $(_INTEGRATION_HOST)  (log: /tmp/jaiscloud-ephemeral.log)\033[0m\n"; \
	fi
	@printf "\n\033[1mRunning integration tests...\033[0m\n\n"
	@go clean -testcache
	@JAISCLOUD_HOST=$(_INTEGRATION_HOST) \
	  go test -v -race -timeout 15m -p 1 -run "$(TEST_RUN)" ./tests/integration/ ./tests/integration/multiaccount/ \
	  > /tmp/integration-results.txt 2>&1; \
	echo $$? > /tmp/integration-exit.txt; \
	awk '\
	  /^=== /       { next } \
	  /^--- PASS:/  { printf "  \033[32m✓ %s\033[0m\n", $$0; n_pass++; next } \
	  /^--- FAIL:/  { printf "  \033[31m✗ %s\033[0m\n", $$0; fails[++n_fail]=$$0; in_fail=1; next } \
	  /^--- /       { in_fail=0; next } \
	  /^    /       { if (in_fail) printf "  \033[33m%s\033[0m\n", $$0; next } \
	  /^(FAIL|ok )/ { next } \
	  { print } \
	  END { \
	    print ""; \
	    print "\033[1m══════════════════════════════════════════════════════\033[0m"; \
	    printf "\033[1mResults:\033[0m  \033[32m%d passed\033[0m", n_pass+0; \
	    if (n_fail+0 > 0) { \
	      printf "  \033[31;1m%d failed\033[0m\n\n", n_fail; \
	      printf "\033[1;31mFailed tests:\033[0m\n"; \
	      for (i=1; i<=n_fail; i++) printf "  \033[31m✗  %s\033[0m\n", fails[i]; \
	    } else { \
	      printf "  \033[32m0 failed  ✓  All tests passed!\033[0m\n"; \
	    } \
	    print "\033[1m══════════════════════════════════════════════════════\033[0m"; \
	  } \
	' /tmp/integration-results.txt; \
	lsof -ti tcp:$(_INTEGRATION_PORT) 2>/dev/null | xargs kill 2>/dev/null || true; \
	exit $$(cat /tmp/integration-exit.txt)

##@ Persistent-mode e2e tests  (start server, run suite, stop server)

test-e2e-emr-docker: _check-docker-prereq ## EMR Docker Spark tests — tests/persistent_mode/aws/emr/ (tag: spark_e2e)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=docker JAISCLOUD_SPARK_IMAGE=$(SPARK_IMAGE)
	go clean -testcache
	SPARK_E2E_DOCKER_IMAGE=$(SPARK_IMAGE) JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags spark_e2e -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/emr/
	$(MAKE) down-docker

test-e2e-emrcontainers-k8s: _check-k8s-prereq ## EMR Containers K8s tests — tests/persistent_mode/aws/emrcontainers/ (tag: spark_e2e)
	# Individual tests via TEST_RUN:
	#   TestSparkJob_K8s_StartJobRun_And_Complete
	#   TestSparkJob_K8s_CancelJobRun
	#   TestSparkJob_K8s_MultipleJobRuns_Concurrent
	#   TestSparkJob_K8s_FailedJobRun_ReportsFailure
	$(MAKE) _start-k8s
	go clean -testcache
	SPARK_E2E_SPARK_IMAGE=$(SPARK_IMAGE) SPARK_E2E_K8S_NAMESPACE=$(K8S_NAMESPACE) JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags spark_e2e -timeout 15m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/emrcontainers/
	$(MAKE) _stop-k8s

test-e2e-eventbridge: ## EventBridge notification tests — tests/persistent_mode/aws/eventbridge/ (no Docker/K8s)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=mock
	go clean -testcache
	JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags spark_e2e -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/eventbridge/
	$(MAKE) down-docker

test-e2e-dpc-docker: _check-docker-prereq ## DPC Spark tests via Docker — tests/persistent_mode/aws/dpc/ (tag: spark_e2e)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=docker JAISCLOUD_SPARK_IMAGE=$(SPARK_IMAGE)
	go clean -testcache
	SPARK_E2E_DOCKER_IMAGE=$(SPARK_IMAGE) JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags spark_e2e -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/dpc/
	$(MAKE) down-docker

test-e2e-dpc-k8s: _check-k8s-prereq ## DPC Spark tests via K8s — tests/persistent_mode/aws/dpc/ (tag: spark_e2e)
	$(MAKE) _start-k8s
	go clean -testcache
	SPARK_E2E_SPARK_IMAGE=$(SPARK_IMAGE) SPARK_E2E_K8S_NAMESPACE=$(K8S_NAMESPACE) JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags spark_e2e -timeout 15m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/dpc/
	$(MAKE) _stop-k8s

test-e2e-lambda-docker: _check-docker-prereq ## Lambda Docker tests — tests/persistent_mode/aws/lambda/ (tag: lambda_e2e)
	docker --context default build -t $(LAMBDA_RIC_IMAGE) tests/persistent_mode/aws/lambda/testdata/ric-image
	docker --context default build -t $(LAMBDA_EXIT_IMAGE) tests/persistent_mode/aws/lambda/testdata/exit-image
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=docker JAISCLOUD_LAMBDA_IMAGE=$(LAMBDA_IMAGE)
	go clean -testcache
	LAMBDA_E2E_DOCKER_IMAGE=$(LAMBDA_IMAGE) LAMBDA_E2E_RIC_IMAGE=$(LAMBDA_RIC_IMAGE) LAMBDA_E2E_EXIT_IMAGE=$(LAMBDA_EXIT_IMAGE) JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags lambda_e2e -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/lambda/
	$(MAKE) down-docker

test-e2e-lambda-k8s: _check-k8s-prereq ## Lambda K8s tests — tests/persistent_mode/aws/lambda/ (tag: lambda_e2e)
	docker --context default build -t $(LAMBDA_RIC_IMAGE) tests/persistent_mode/aws/lambda/testdata/ric-image
	docker --context default build -t $(LAMBDA_EXIT_IMAGE) tests/persistent_mode/aws/lambda/testdata/exit-image
	$(MAKE) _start-k8s
	go clean -testcache
	LAMBDA_E2E_K8S_IMAGE=$(LAMBDA_IMAGE) LAMBDA_E2E_RIC_IMAGE=$(LAMBDA_RIC_IMAGE) LAMBDA_E2E_EXIT_IMAGE=$(LAMBDA_EXIT_IMAGE) SPARK_E2E_K8S_NAMESPACE=$(K8S_NAMESPACE) JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags lambda_e2e -timeout 15m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/lambda/
	$(MAKE) _stop-k8s

test-e2e-cloudformation: ## CloudFormation e2e tests — tests/persistent_mode/aws/cloudformation/ (tag: cfn_fullmode)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=mock
	go clean -testcache
	JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags cfn_fullmode -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/cloudformation/
	$(MAKE) down-docker

test-e2e-dynamodb: ## DynamoDB GSI/LSI e2e tests — tests/persistent_mode/aws/dynamodb/ (tag: dynamo_fullmode)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=mock
	go clean -testcache
	JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags dynamo_fullmode -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/dynamodb/
	$(MAKE) down-docker

test-e2e-kms: ## KMS/SecretsManager/SSM e2e tests — tests/persistent_mode/aws/kms/ (tag: kms_fullmode)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=mock
	go clean -testcache
	JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags kms_fullmode -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/kms/
	$(MAKE) down-docker

test-e2e-ssm: ## SSM label persistence e2e tests — tests/persistent_mode/aws/ssm/ (tag: ssm_fullmode)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=mock
	go clean -testcache
	JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags ssm_fullmode -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/ssm/
	$(MAKE) down-docker

test-e2e-s3-streaming: ## S3 streaming upload/download e2e tests — tests/persistent_mode/aws/s3/ (tag: s3_fullmode)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=mock
	go clean -testcache
	JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags s3_fullmode -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/s3/
	$(MAKE) down-docker

test-e2e-kinesis: ## Kinesis persistent mode e2e tests — tests/persistent_mode/aws/kinesis/ (tag: kinesis_e2e, requires kinesis-mock binary)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=mock
	go clean -testcache
	JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags kinesis_e2e -timeout 10m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/kinesis/
	$(MAKE) down-docker

test-e2e-ecr: ## ECR persistent mode e2e tests — tests/persistent_mode/aws/ecr/ (tag: ecr_e2e, requires K8s cluster + crane)
	go clean -testcache
	JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -race -tags ecr_e2e -timeout 15m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/ecr/

test-e2e-sfn: ## Step Functions persistent mode e2e tests — tests/persistent_mode/aws/stepfunctions/ (tag: sfn_e2e)
	go clean -testcache
	JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -race -tags sfn_e2e -timeout 5m -run "$(TEST_RUN)" ./tests/persistent_mode/aws/stepfunctions/

test-e2e-persistence: test-e2e-cloudformation test-e2e-kms ## CloudFormation + KMS persistence tests

test-e2e-gcp-persistence: postgres-up build-gcp ## GCP Postgres persistence tests (requires Docker for Postgres)
	JAISCLOUD_DSN=$(JAISCLOUD_DSN) JAISCLOUD_GCP_PERSIST_PORT=8099 \
	  go test -tags gcp_persistence -p 1 -count=1 -timeout 5m ./tests/persistent_mode/gcp/...
	JAISCLOUD_DSN=$(JAISCLOUD_DSN) \
	  go test -tags gcp_persistence -p 1 -count=1 -timeout 5m \
	    ./internal/gcp/store/... ./internal/gcp/service/resourcemanager/... \
	    ./internal/gcp/service/iamcredentials/... \
	    ./internal/gcp/provider/bigquery/... ./internal/gcp/provider/iam/...
	cd tests/persistent_mode/gcp/parity-grpc && JAISCLOUD_DSN=$(JAISCLOUD_DSN) \
	  go test -tags gcp_persistence -p 1 -count=1 -timeout 5m ./...
	cd tests/persistent_mode/gcp/hms && JAISCLOUD_DSN=$(JAISCLOUD_DSN) \
	  go test -tags gcp_persistence -p 1 -count=1 -timeout 5m ./...

test-export-import: build build-gcp postgres-up ## Full export/import matrix: AWS + GCP across memory, file and Postgres backends (WARNING: drops aws/gcp schemas in JAISCLOUD_DSN)
	JAISCLOUD_DSN=$(JAISCLOUD_DSN) \
	JAISCLOUD_AWS_BINARY=$(CURDIR)/jaiscloud-aws \
	JAISCLOUD_GCP_BINARY=$(CURDIR)/jaiscloud-gcp \
	  go test -count=1 -timeout 10m -run "$(TEST_RUN)" ./tests/exportimport/
	JAISCLOUD_DSN=$(JAISCLOUD_DSN) go test -p 1 -count=1 \
	  ./internal/aws/key/... ./internal/aws/parameter/... ./internal/aws/sts/... ./internal/aws/store/s3/...

test-e2e-functions-docker: _check-docker-prereq build-gcp ## Cloud Functions source execution under Docker — tests/persistent_mode/gcp/functions/ (tag: functions_e2e)
	@docker --context default pull $(LAMBDA_IMAGE) > /dev/null
	@docker --context default network inspect jaiscloud-net > /dev/null 2>&1 || docker --context default network create jaiscloud-net > /dev/null
	@set -e; \
	  JAISCLOUD_EXECUTOR_MODE=docker JAISCLOUD_FUNCTIONS_EXECUTOR=lambda JAISCLOUD_FUNCTIONS_IMAGE=$(LAMBDA_IMAGE) \
	    ./jaiscloud-gcp start --port 8080 --ephemeral > /tmp/jaiscloud-gcp-functions.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { kill "$$pid" 2>/dev/null || true; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-functions.log; exit 1; fi; sleep 1; \
	  done; \
	  FUNCTIONS_E2E_DOCKER_IMAGE=$(LAMBDA_IMAGE) JAISCLOUD_HOST=http://localhost:8080 \
	    go test -v -tags functions_e2e -timeout 5m ./tests/persistent_mode/gcp/functions/

test-e2e-functions-k8s: _check-gcp-samples-prereq ## Cloud Functions source execution under K8s — tests/persistent_mode/gcp/functions/ (tag: functions_e2e)
	@echo "Rebuilding $(GCP_IMAGE) from $$(git rev-parse --short HEAD) ..."
	docker build --build-arg CLOUD=gcp -t $(GCP_IMAGE) -f Dockerfile .
	docker push $(GCP_PUSH_FLAGS) $(GCP_IMAGE)
	@kubectl -n $(K8S_NAMESPACE_GCP) set env deployment/jaiscloud-gcp \
	  JAISCLOUD_FUNCTIONS_EXECUTOR_MODE=k8s \
	  JAISCLOUD_FUNCTIONS_EXECUTOR=lambda \
	  JAISCLOUD_FUNCTIONS_CODE_URL=http://jaiscloud-gcp.$(K8S_NAMESPACE_GCP).svc.cluster.local:8080/_jaiscloud
	@kubectl -n $(K8S_NAMESPACE_GCP) rollout status deployment/jaiscloud-gcp --timeout=180s
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) JAISCLOUD_HOST=$(JAISCLOUD_HOST) FUNCTIONS_E2E_K8S=1 \
	  go test -v -tags functions_e2e -timeout 15m -run TestFunctionSourceCodeMountK8s ./tests/persistent_mode/gcp/functions/

test-e2e-functions-framework-docker: _check-docker-prereq build-gcp ## Cloud Functions native Functions-Framework execution under Docker — tests/persistent_mode/gcp/functions/ (tag: functions_e2e)
	@docker --context default image inspect $(FUNCTIONS_FF_IMAGE) > /dev/null 2>&1 || \
	  docker --context default build -t $(FUNCTIONS_FF_IMAGE) tests/persistent_mode/gcp/functions/ff-image
	@docker --context default network inspect jaiscloud-net > /dev/null 2>&1 || docker --context default network create jaiscloud-net > /dev/null
	@set -e; \
	  JAISCLOUD_EXECUTOR_MODE=docker JAISCLOUD_FUNCTIONS_IMAGE=$(FUNCTIONS_FF_IMAGE) \
	    ./jaiscloud-gcp start --port 8080 --ephemeral > /tmp/jaiscloud-gcp-functions-ff.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { kill "$$pid" 2>/dev/null || true; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-functions-ff.log; exit 1; fi; sleep 1; \
	  done; \
	  FUNCTIONS_E2E_FF_IMAGE=$(FUNCTIONS_FF_IMAGE) JAISCLOUD_HOST=http://localhost:8080 \
	    go test -v -tags functions_e2e -timeout 10m -run TestFunctionsFramework ./tests/persistent_mode/gcp/functions/

test-e2e-functions-framework-k8s: _check-gcp-samples-prereq ## Cloud Functions native Functions-Framework execution under K8s — tests/persistent_mode/gcp/functions/ (tag: functions_e2e)
	@docker build -t $(FUNCTIONS_FF_IMAGE) tests/persistent_mode/gcp/functions/ff-image
	docker tag $(FUNCTIONS_FF_IMAGE) $(FUNCTIONS_FF_IMAGE_K8S)
	docker push $(GCP_PUSH_FLAGS) $(FUNCTIONS_FF_IMAGE_K8S)
	@echo "Rebuilding $(GCP_IMAGE) from $$(git rev-parse --short HEAD) ..."
	docker build --build-arg CLOUD=gcp -t $(GCP_IMAGE) -f Dockerfile .
	docker push $(GCP_PUSH_FLAGS) $(GCP_IMAGE)
	@kubectl -n $(K8S_NAMESPACE_GCP) set env deployment/jaiscloud-gcp \
	  JAISCLOUD_FUNCTIONS_EXECUTOR_MODE=k8s \
	  JAISCLOUD_FUNCTIONS_EXECUTOR=functions-framework \
	  JAISCLOUD_FUNCTIONS_CODE_URL=http://jaiscloud-gcp.$(K8S_NAMESPACE_GCP).svc.cluster.local:8080/_jaiscloud \
	  JAISCLOUD_FUNCTIONS_IMAGE=$(FUNCTIONS_FF_IMAGE_K8S)
	@kubectl -n $(K8S_NAMESPACE_GCP) rollout status deployment/jaiscloud-gcp --timeout=180s
	@set -e; \
	  kubectl -n $(K8S_NAMESPACE_GCP) port-forward deployment/jaiscloud-gcp $(JAISCLOUD_PORT):8080 > /tmp/jaiscloud-gcp-ff-port-forward.log 2>&1 & \
	  pf=$$!; \
	  trap 'kill $$pf 2>/dev/null || true' EXIT INT TERM; \
	  n=0; until curl -sf $(JAISCLOUD_HOST)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: port-forward not ready"; cat /tmp/jaiscloud-gcp-ff-port-forward.log; exit 1; fi; sleep 1; \
	  done; \
	  K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) JAISCLOUD_HOST=$(JAISCLOUD_HOST) FUNCTIONS_E2E_FF_IMAGE=$(FUNCTIONS_FF_IMAGE_K8S) \
	    go test -v -tags functions_e2e -timeout 15m -run TestFunctionsFramework ./tests/persistent_mode/gcp/functions/

##@ GCP integration tests

test-integration-gcp: build-gcp ## Run GCP integration + SDK suites against an ephemeral server (REST :8080 + gRPC :8081)
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  JAISCLOUD_DATAPROC_EVENTS_TOPIC=jaiscloud-dataproc-events \
	  ./jaiscloud-gcp start --port 8080 --grpc-port 8081 --ephemeral > /tmp/jaiscloud-gcp.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:8080 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :8080, gRPC :8081)"; \
	  echo "Running raw-HTTP integration tests..."; \
	  go test -race -count=1 -timeout 120s ./tests/integration/gcp/; \
	  echo "Running depth-test kit unit tests..."; \
	  ( cd tests/integration/gcp/testdepth && go test -race -count=1 -timeout 120s ./... ); \
	  echo "Running REST SDK suites..."; \
	  ( cd tests/integration/gcp/sdk && STORAGE_EMULATOR_HOST=http://localhost:8080 go test -count=1 -timeout 120s ./... ); \
	  ( cd tests/integration/gcp/sdk-rest && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-workflows && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-dataproc && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ JAISCLOUD_DATAPROC_EVENTS_TOPIC=jaiscloud-dataproc-events go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-bigquery && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-metastore && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ JAISCLOUD_GCP_HMS_PORT=9083 go test -race -count=1 -timeout 300s ./... ); \
	  ( cd tests/integration/gcp/sdk-managed-kafka && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ GCP_EMULATOR_ENDPOINT_GRPC=localhost:8081 GCP_EMULATOR_PROJECT=test-project go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-clouddns && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -count=1 -timeout 120s ./... ); \
	  ( cd tests/integration/gcp/sdk-scheduler && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-tasks && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-memorystore && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -count=1 -timeout 120s ./... ); \
	  ( cd tests/integration/gcp/sdk-compute && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-container && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-run && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ go test -race -count=1 -timeout 180s ./... ); \
	  echo "Running gRPC SDK suites..."; \
	  ( cd tests/integration/gcp/sdk-firestore && FIRESTORE_EMULATOR_HOST=localhost:8081 go test -count=1 -timeout 120s ./... ); \
	  ( cd tests/integration/gcp/sdk-firestoreadmin && GCP_EMULATOR_ENDPOINT_GRPC=localhost:8081 go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-monitoring && MONITORING_EMULATOR_HOST=localhost:8081 go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-datastore && DATASTORE_EMULATOR_HOST=localhost:8081 GCP_EMULATOR_PROJECT=test-project go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-logging && LOGGING_EMULATOR_HOST=localhost:8081 GCP_EMULATOR_PROJECT=test-project go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-gcs-grpc && STORAGE_EMULATOR_HOST_GRPC=localhost:8081 GCP_EMULATOR_PROJECT=test-project go test -race -count=1 -timeout 180s ./... ); \
	  ( cd tests/integration/gcp/sdk-pubsub && PUBSUB_EMULATOR_HOST=localhost:8081 GCP_EMULATOR_PROJECT=test-project go test -race -count=1 -timeout 180s ./... )

test-lro-async-gcp: build-gcp ## Run the opt-in async-LRO live e2e gate (JAISCLOUD_LRO_MODE=async, delay 2s)
	@echo "Starting jaiscloud-gcp (ephemeral, async LROs)..."
	@set -e; \
	  JAISCLOUD_LRO_MODE=async JAISCLOUD_LRO_DELAY=2s JAISCLOUD_GCP_PROJECT_ID=proj \
	  ./jaiscloud-gcp start --port 8080 --grpc-port 8081 --ephemeral > /tmp/jaiscloud-gcp-lro.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:8080 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-lro.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :8080, gRPC :8081, async LRO delay 2s)"; \
	  JAISCLOUD_LRO_ASYNC=1 go test -race -count=1 -timeout 120s ./tests/integration/gcp/ -run TestLROAsync; \
	  ( cd tests/integration/gcp/sdk-run && GCP_EMULATOR_ENDPOINT=http://localhost:8080/ JAISCLOUD_LRO_ASYNC=1 go test -race -count=1 -timeout 240s ./... )

test-throttle-gcp: build-gcp ## Run the opt-in throttle/quota injection live e2e gate (fault mode, storage-scoped)
	@echo "Starting jaiscloud-gcp (ephemeral, throttle fault injection)..."
	@set -e; \
	  JAISCLOUD_GCP_THROTTLE=fault JAISCLOUD_GCP_THROTTLE_FAIL_FIRST=1 \
	  JAISCLOUD_GCP_THROTTLE_SERVICES=storage JAISCLOUD_GCP_PROJECT_ID=throttle-proj \
	  ./jaiscloud-gcp start --port 8080 --grpc-port 8081 --ephemeral > /tmp/jaiscloud-gcp-throttle.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:8080 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-throttle.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :8080, gRPC :8081, throttle fault injection scoped to storage)"; \
	  JAISCLOUD_THROTTLE=1 go test -race -count=1 -timeout 120s ./tests/integration/gcp/ -run TestThrottle

LOAD_CONCURRENCY ?= 100
LOAD_WINDOW      ?= 5s
LOAD_RACE        ?= 0
LOAD_LOG         ?= /tmp/jaiscloud-gcp-load.log

test-gcp-load: build-gcp ## GCP load/concurrency gate: hot paths at -c 100 (no 5xx, bounded goroutine/memory growth; LOAD_RACE=1 for a race-instrumented emulator) — local + nightly, not PR CI
	@if [ "$(LOAD_RACE)" = "1" ]; then \
	  echo "Building race-instrumented jaiscloud-gcp..."; \
	  CGO_ENABLED=1 go build -race -o bin/jaiscloud-gcp-load-race ./cmd/jaiscloud-gcp/ || exit 1; \
	fi
	@echo "Running GCP load/concurrency gate (concurrency=$(LOAD_CONCURRENCY), window=$(LOAD_WINDOW), race=$(LOAD_RACE))..."
	@set -e; \
	  JAISCLOUD_LOAD=1 \
	  JAISCLOUD_LOAD_CONCURRENCY=$(LOAD_CONCURRENCY) \
	  JAISCLOUD_LOAD_WINDOW=$(LOAD_WINDOW) \
	  JAISCLOUD_LOAD_LOG=$(LOAD_LOG) \
	  JAISCLOUD_GCP_BINARY=$(if $(filter 1,$(LOAD_RACE)),$(CURDIR)/bin/jaiscloud-gcp-load-race,) \
	  go test -v -count=1 -timeout 10m ./tests/integration/gcp/loadtest/; \
	  if [ "$(LOAD_RACE)" = "1" ] && grep -q "WARNING: DATA RACE" "$(LOAD_LOG)" 2>/dev/null; then \
	    echo "ERROR: the race detector reported a data race in jaiscloud-gcp:"; \
	    grep -n -A25 "WARNING: DATA RACE" "$(LOAD_LOG)"; \
	    exit 1; \
	  fi

# ─── GCP mutation testing (assertion strength; local, no CI gate) ────────────
# go-mutesting (the avito-tech fork of zimmski/go-mutesting) rewrites one target
# file at a time IN PLACE, runs the target package's own tests against the
# mutant, and restores the file. It must therefore not run while PKG is being
# edited: the target refuses to start when PKG has uncommitted tracked changes
# (override with MUTATION_FORCE=1). The built-in exec keeps the pre-mutation
# file as "<file>.tmp" while the mutant is in place, so on error or SIGINT/SIGTERM
# the target restores every leftover "*.tmp" (never `git checkout`, which would
# discard a developer's own edits) before exiting. report.json is written to the
# CWD and moved to bin/ on success. Pinned for a reproducible invocation.
#
# Local only: a full package run is minutes, not a PR-CI budget — TD13 (the
# test-depth wave) is a measurement/ratchet seed, not a gate.
GOMUTESTING_VERSION ?= v0.0.0-20261002081621-9ce5f731e321
MUTESTING_BIN       ?= $(CURDIR)/bin/go-mutesting
MUTESTING_STAMP     ?= $(CURDIR)/bin/.go-mutesting-$(GOMUTESTING_VERSION)
PKG                 ?= ./internal/gcp/service/datastore
MUTATION_EXTRA      ?=
MUTATION_TIMEOUT    ?= 60
MUTATION_FORCE      ?=
MUTATION_REPORT     ?= bin/gcp-mutation-report.json
MUTATION_FLOOR      ?= docs/gcp-mutation-floor.yaml

$(MUTESTING_STAMP):
	@mkdir -p bin
	@echo "Installing go-mutesting@$(GOMUTESTING_VERSION) into bin/ ..."
	@GOBIN=$(CURDIR)/bin go install github.com/avito-tech/go-mutesting/cmd/go-mutesting@$(GOMUTESTING_VERSION)
	@touch $@

test-gcp-mutation: $(MUTESTING_STAMP) ## GCP mutation-testing spike: score one target's assertion strength (PKG=… a package or a file; local, not PR CI)
	@test -n "$(PKG)" || { echo "PKG must name a package or file (e.g. PKG=./internal/gcp/service/datastore)"; exit 2; }
	@if [ -z "$(MUTATION_FORCE)" ] && [ -n "$$(git status --porcelain -- $(PKG) | grep -v '^??')" ]; then \
	  echo "refusing: uncommitted tracked changes under $(PKG) — go-mutesting rewrites files in place."; \
	  echo "commit or stash them first, or pass MUTATION_FORCE=1 to override."; exit 1; \
	fi
	@rm -f report.json
	@rc=0; \
	restore() { for f in $$(find $(PKG) -name '*.tmp' 2>/dev/null); do echo ">> restoring $$f"; mv -f "$$f" "$${f%.tmp}"; done; }; \
	trap 'echo "interrupted; restoring in-place edits"; restore; exit 130' INT TERM; \
	$(MUTESTING_BIN) --exec-timeout=$(MUTATION_TIMEOUT) $(MUTATION_EXTRA) $(PKG) || rc=$$?; \
	restore; \
	if [ $$rc -ne 0 ]; then echo "go-mutesting exited $$rc (no report written)"; exit $$rc; fi
	@mkdir -p bin
	@mv -f report.json bin/gcp-mutation-report.json
	@echo "Mutation report: bin/gcp-mutation-report.json"

test-gcp-mutation-ratchet: ## Gate one target's mutation score (MSI) against its recorded floor (PKG=…)
	$(MAKE) --no-print-directory test-gcp-mutation PKG=$(PKG)
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -mutation-ratchet -mutation-report bin/gcp-mutation-report.json -mutation-floor $(MUTATION_FLOOR) -mutation-target "$(PKG)"

test-gcp-mutation-update: ## Raise one target's recorded mutation floor from a fresh run (PKG=…; ALLOW_LOWER=1 to drop)
	$(MAKE) --no-print-directory test-gcp-mutation PKG=$(PKG)
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -mutation-floor-update -mutation-report bin/gcp-mutation-report.json -mutation-floor $(MUTATION_FLOOR) -mutation-target "$(PKG)" $(if $(ALLOW_LOWER),-allow-lower,)

gcp-mutation: $(MUTESTING_STAMP) ## Diff-scoped mutation over internal/gcp/provider + internal/gcp/grpc (local/dispatch-only, not PR CI)
	@set -e; \
	  pkgs="$(PKG)"; \
	  base="$(MUTATION_BASE)"; \
	  if [ -z "$$pkgs" ]; then \
	    if ! git rev-parse --verify -q "$$base" >/dev/null; then base=HEAD~1; fi; \
	    echo "gcp-mutation: changed packages under $(MUTATION_SCOPE) since $$base"; \
	    pkgs=$$(git diff --name-only "$$base"...HEAD -- $(MUTATION_SCOPE) \
	      | grep -E '\.go$$' | xargs -r -n1 dirname | sort -u \
	      | while read -r d; do \
	          case "$$d" in *pb) continue;; esac; \
	          ls "$$d"/*_test.go >/dev/null 2>&1 && echo "$$d"; \
	        done); \
	  fi; \
	  if [ -z "$$pkgs" ]; then echo "gcp-mutation: nothing to mutate"; exit 0; fi; \
	  for pkg in $$pkgs; do \
	    pkg="$${pkg#./}"; \
	    [ -d "$$pkg" ] || continue; \
	    if [ -z "$(MUTATION_FORCE)" ] && [ -n "$$(git status --porcelain -- "$$pkg" | grep -v '^??')" ]; then \
	      echo "refusing: uncommitted tracked changes under $$pkg (go-mutesting rewrites files in place; commit/stash or MUTATION_FORCE=1)"; exit 1; \
	    fi; \
	  done; \
	  mkdir -p bin; rc=0; \
	  restore() { for f in $$(find $$pkgs -name '*.tmp' 2>/dev/null); do echo ">> restoring $$f"; mv -f "$$f" "$${f%.tmp}"; done; }; \
	  trap 'restore; exit 130' INT TERM; \
	  for pkg in $$pkgs; do \
	    pkg="$${pkg#./}"; \
	    [ -d "$$pkg" ] || { echo "  skip (no such package): $$pkg"; continue; }; \
	    echo "== mutation: $$pkg"; \
	    rm -f report.json; \
	    if $(MUTESTING_BIN) --exec-timeout=$(MUTATION_TIMEOUT) $(MUTATION_EXTRA) "./$$pkg"; then \
	      restore; \
	      name=$$(echo "$$pkg" | tr '/' '-'); \
	      mv -f report.json "bin/gcp-mutation-$$name.json"; \
	      echo "  report: bin/gcp-mutation-$$name.json"; \
	      if grep -qE "^[[:space:]]*- package: $$pkg$$" docs/gcp-mutation-floor.yaml 2>/dev/null; then \
	        go build -o bin/gcpstatus ./tools/gcpstatus; \
	        bin/gcpstatus -mutation-ratchet -mutation-report "bin/gcp-mutation-$$name.json" -mutation-floor docs/gcp-mutation-floor.yaml -mutation-target "$$pkg" || rc=1; \
	      else \
	        echo "  no mutation floor for $$pkg (FC6-3); reported only"; \
	      fi; \
	    else \
	      echo "  mutation run failed for $$pkg"; restore; rc=1; \
	    fi; \
	  done; \
	  exit $$rc

test-gcp-provider-capture: ## FC6 capture-gate self-test (parser, empty-label fixture, mapping/catalog join)
	go test -race -count=1 ./tools/tfcapture/... ./tools/providerschema/...

test-gcp-wire-conformance: ## Offline GCP wire-conformance harness (Discovery snapshots + recorder; tag: gcp_conformance)
	go test -count=1 -tags gcp_conformance ./tests/gcpconformance/
	go test -count=1 -tags gcp_conformance ./tools/fidelitygen/

# The offline REST routing matrix: asserts every request shape a real client
# emits (the curated flows + one Discovery-synthesized probe per registered
# operation) resolves to its owning provider, with the intentional single-origin
# shared-path owners documented as exemptions. Offline; also part of
# test-gcp-wire-conformance (hence ga-check + CI check-gcp-fidelity-matrix).
test-gcp-routing: ## Offline REST routing matrix: every registered op routes to its owning provider (tag: gcp_conformance)
	go test -count=1 -tags gcp_conformance -run TestRESTRoutingMatrix -v ./tests/gcpconformance/

# The offline error-mapping audit (AUD8): every registered REST codec's
# EncodeError is driven through the canonical provider-error matrix and its
# envelope checked against the shared gRPC mapping, and every NewProviderError /
# model.ProviderError literal under internal/gcp is asserted to resolve to a
# canonical google.rpc status valid for its HTTP status. The live dual-transport
# half rides test-gcp-rest-grpc-parity (tests/gcpparity/errors_test.go).
test-gcp-error-mapping: ## Offline error-envelope ↔ gRPC-status mapping audit (codec matrix + code-universe scan)
	go test -count=1 -run 'TestCanonicalErrorMapping|TestDatastoreProtoErrorMapping|TestErrorCode' -v ./internal/gcp/adapter/
	go test -count=1 -run 'TestResolve|TestGRPCCodeForStatus|TestStatusForHTTP|TestHTTPForStatus' -v ./internal/gcp/gcperr/

# The offline persistence-parity coverage gate (AUD9): every wire service the
# adapter knows must be exercised by a persistence round-trip probe (or carry a
# documented sibling-suite/exemption classification), so a new service cannot
# land without proving — or explicitly disclaiming — its snapshot/reset/
# export-import round-trip. The live round-trip itself (restart, reset,
# export→import) rides test-e2e-gcp-persistence (Docker Postgres).
test-gcp-persistence-parity: ## Offline coverage gate: every GCP wire service has a persistence round-trip probe (tag: gcp_persistence)
	go test -count=1 -tags gcp_persistence -run TestPersistenceProbeCoverage -v ./tests/persistent_mode/gcp/parity/

record-gcp-wire-conformance: ## Record a fresh transcript against an ephemeral emulator, then stop it
	@echo "Building jaiscloud-gcp..."
	@go build -o jaiscloud-gcp ./cmd/jaiscloud-gcp/
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  ./jaiscloud-gcp start --port 8080 --grpc-port 8081 --ephemeral > /tmp/jaiscloud-gcp-conformance.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:8080 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-conformance.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :8080, gRPC :8081)"; \
	  GCP_CONFORMANCE_RECORD=1 GCP_CONFORMANCE_ENDPOINT=http://localhost:8080 go test -tags gcp_conformance -count=1 -v -run TestRecord ./tests/gcpconformance/

# Differential (record/replay) harness: commit goldens captured from REAL GCP,
# then replay them offline against the emulator and report divergences.
#
# Capture requires Application Default Credentials (`gcloud auth
# application-default login`) and a real project with the relevant APIs enabled.
# Override the project with:
#   GCP_DIFFERENTIAL_PROJECT=<project>  (default: parity-diff-jaiscloud)
#   GCP_DIFFERENTIAL_PROJECT_NUMBER=<number>
# All operations are global or multi-region (KMS location=global, BigQuery US,
# Cloud DNS global, Cloud Workflows us-central1), so no region override is
# needed. Dataproc is intentionally excluded. The recorder cleans up every
# created resource except a single fixed KMS keyring/key, which GCP cannot
# delete.
#
# The curated scenario list may grow ahead of a recording: any scenario without
# a committed golden is reported as "pending recording" and skipped by the
# offline replay, so `make test-gcp-differential` stays green until the next
# capture folds it into a golden. Run this target to record (or refresh) all of
# them at once.
record-gcp-differential: ## Capture differential goldens from REAL GCP (needs ADC; see comment for project env)
	@echo "Recording differential goldens from real GCP (project: $${GCP_DIFFERENTIAL_PROJECT:-parity-diff-jaiscloud})..."
	go test -tags gcp_differential -count=1 -v -run TestRecord ./tests/gcpdifferential/ -record

# AUD6-1: the gRPC differential records via the OFFICIAL Google clients against
# the real-GCP gRPC endpoints (Cloud Datastore, Firestore, Logging, Monitoring;
# google.longrunning.Operations is the AUD6-4 deferral) and replays against the
# emulator's single gRPC listener. It needs ADC and a project with those APIs
# enabled (the same parity project the REST recorder uses).
record-gcp-differential-grpc: ## Capture gRPC differential goldens from REAL GCP (needs ADC)
	@echo "Recording gRPC differential goldens from real GCP (project: $${GCP_DIFFERENTIAL_PROJECT:-parity-diff-jaiscloud})..."
	go test -tags gcp_differential -count=1 -v -run TestRecordGRPC ./tests/gcpdifferential/ -record

# SDK-tour differential (demo/sdk-tour): records the exact operations the
# official Go client tour issues against real GCP into testdata/golden-tour and
# replays them offline against the emulator. Needs ADC and a project with the
# Storage/BigQuery/Pub/Sub/KMS APIs enabled (the same parity project the curated
# recorders use). The tour's KMS keys are fixed reusable names (non-deletable).
record-gcp-differential-tour: ## Capture SDK-tour goldens from REAL GCP (needs ADC)
	@echo "Recording SDK-tour goldens from real GCP (project: $${GCP_DIFFERENTIAL_PROJECT:-parity-diff-jaiscloud})..."
	go test -tags gcp_differential -count=1 -v -run TestRecordTour ./tests/gcpdifferential/ -record

record-gcp-differential-errors: ## Capture SDK error/retry tour goldens from REAL GCP (needs ADC)
	@echo "Recording SDK error/retry tour goldens from real GCP (project: $${GCP_DIFFERENTIAL_PROJECT:-parity-diff-jaiscloud})..."
	go test -tags gcp_differential -count=1 -v -run TestRecordErrors ./tests/gcpdifferential/ -record

test-gcp-differential: ## Offline differential replay vs an ephemeral emulator (REST + gRPC; no credentials; tag: gcp_differential)
	@echo "Building jaiscloud-gcp..."
	@go build -o /tmp/jc-differential ./cmd/jaiscloud-gcp/
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  /tmp/jc-differential start --port 8080 --grpc-port 8081 --ephemeral > /tmp/jaiscloud-gcp-differential.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp (REST :8080)..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:8080 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-differential.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :8080)"; \
	  n=0; until bash -c 'exec 3<>/dev/tcp/127.0.0.1/8081' >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp gRPC not ready"; cat /tmp/jaiscloud-gcp-differential.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (gRPC :8081)"; \
	  go test -tags gcp_differential -count=1 -v -run 'TestReplay|TestGoldensAreClean|TestGoldenManifest|TestTourGoldensAreClean|TestTourGoldenManifest|TestReplayGRPC|TestGRPCGoldensAreClean|TestGRPCGoldensAreMarked|TestGRPCGoldenManifest|TestGRPCScenariosValid|TestGRPCNormalizerFoldsVolatile|TestReplayTourGRPC|TestTourGRPCGoldensAreClean|TestReplayErrors|TestErrorGoldensAreClean|TestErrorGoldenManifest|TestErrorScenariosValid|TestReplayBQSQL|TestBQSQLGoldensAreClean|TestBQSQLGoldenManifest|TestBQSQLScenariosValid' ./tests/gcpdifferential/

test-gcp-differential-tour: ## Offline SDK-tour replay vs an ephemeral emulator (no credentials; tag: gcp_differential)
	@echo "Building jaiscloud-gcp..."
	@go build -o /tmp/jc-differential-tour ./cmd/jaiscloud-gcp/
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  /tmp/jc-differential-tour start --port 8080 --grpc-port 8081 --ephemeral > /tmp/jaiscloud-gcp-differential-tour.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp (REST :8080)..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:8080 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-differential-tour.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :8080)"; \
	  n=0; until bash -c 'exec 3<>/dev/tcp/127.0.0.1/8081' >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp gRPC not ready"; cat /tmp/jaiscloud-gcp-differential-tour.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (gRPC :8081)"; \
	  GCP_DIFFERENTIAL_STRICT=1 go test -tags gcp_differential -count=1 -v -run 'TestReplayTour|TestTourGoldensAreClean|TestTourGoldenManifest|TestTourScenariosValid|TestReplayTourGRPC|TestTourGRPCGoldensAreClean|TestTourGRPCScenariosValid' ./tests/gcpdifferential/

test-gcp-differential-errors: ## Offline SDK error/retry replay vs an ephemeral emulator (no credentials; tag: gcp_differential)
	@echo "Building jaiscloud-gcp..."
	@go build -o /tmp/jc-differential-errors ./cmd/jaiscloud-gcp/
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  /tmp/jc-differential-errors start --port 8080 --grpc-port 8081 --ephemeral > /tmp/jaiscloud-gcp-differential-errors.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp (REST :8080)..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:8080 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-differential-errors.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :8080)"; \
	  GCP_DIFFERENTIAL_STRICT=1 go test -tags gcp_differential -count=1 -v -run 'TestReplayErrors|TestErrorGoldensAreClean|TestErrorGoldenManifest|TestErrorScenariosValid' ./tests/gcpdifferential/

# BigQuery SQL differential corpus (PLAN 5): records a curated corpus of
# Standard SQL jobs.query requests from REAL GCP into testdata/golden-bigquery
# and replays them offline against the emulator, diffing rows, schema and error
# envelopes. Needs ADC and a BigQuery-enabled project (the same parity project).
# The fixture dataset is created and deleted by the target itself.
record-gcp-differential-bigquery: ## Capture BigQuery SQL corpus goldens from REAL GCP (needs ADC)
	@echo "Recording BigQuery SQL corpus goldens from real GCP (project: $${GCP_DIFFERENTIAL_PROJECT:-parity-diff-jaiscloud})..."
	go test -tags gcp_differential -count=1 -v -run TestRecordBQSQL ./tests/gcpdifferential/ -record

# The replay classifies each query against its declared expectation (match /
# gap / bug): a known subset gap or engine bug is reported with real-vs-emulator
# evidence and does not fail, while an unexpected regression to a previously
# matching query does. No credentials; no external network.
test-gcp-differential-bigquery: ## Offline BigQuery SQL corpus replay vs an ephemeral emulator (no credentials; tag: gcp_differential)
	@echo "Building jaiscloud-gcp..."
	@go build -o /tmp/jc-differential-bigquery ./cmd/jaiscloud-gcp/
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  /tmp/jc-differential-bigquery start --port 8080 --grpc-port 8081 --ephemeral > /tmp/jaiscloud-gcp-differential-bigquery.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp (REST :8080)..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:8080 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-differential-bigquery.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :8080)"; \
	  go test -tags gcp_differential -count=1 -v -run 'TestReplayBQSQL|TestBQSQLGoldensAreClean|TestBQSQLGoldenManifest|TestBQSQLScenariosValid' ./tests/gcpdifferential/

# Opt-in Terraform compatibility suite for AWS — drives the real hashicorp/aws
# provider against the emulator (tests/integration/aws/terraform/) and fails on
# read-after-write drift (a refresh plan that reports changes). Skipped when
# terraform is absent, so it is safe to invoke unconditionally.
AWS_TF_PORT ?= 4599
test-aws-terraform: ## Opt-in AWS Terraform compat suite (requires terraform; skips if absent)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if command -v lsof >/dev/null 2>&1 && lsof -ti tcp:$(AWS_TF_PORT) >/dev/null 2>&1; then \
	    echo "ERROR: port $(AWS_TF_PORT) is already in use; set AWS_TF_PORT to a free port"; exit 1; \
	  fi; \
	  tmpdir=$$(mktemp -d); \
	  bin="$$tmpdir/jaiscloud-aws"; \
	  log="/tmp/jaiscloud-aws-terraform-$(AWS_TF_PORT).log"; \
	  cleanup() { echo "Stopping jaiscloud-aws..."; kill "$$pid" 2>/dev/null || true; wait "$$pid" 2>/dev/null || true; rm -rf "$$tmpdir"; }; \
	  trap cleanup EXIT INT TERM; \
	  echo "Building jaiscloud-aws..."; \
	  go build -o "$$bin" ./cmd/jaiscloud-aws/; \
	  echo "Starting jaiscloud-aws (ephemeral)..."; \
	  "$$bin" start --port $(AWS_TF_PORT) --ephemeral > "$$log" 2>&1 & \
	  pid=$$!; \
	  n=0; until curl -sf http://localhost:$(AWS_TF_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-aws not healthy"; cat "$$log"; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(AWS_TF_PORT))"; \
	  TF_BIN=terraform tests/integration/aws/terraform/run.sh http://localhost:$(AWS_TF_PORT)

# Opt-in Terraform seed export/verify end-to-end gate. Builds a seed from a
# Terraform-created fixture plus runtime data, checks runtime payloads are
# removed, then runs `seed verify` (disposable emulator import + real
# `terraform plan -detailed-exitcode`). Skipped when terraform is absent.
test-aws-seed: ## Opt-in AWS Terraform seed export/verify gate (requires terraform; skips if absent)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  tmpdir=$$(mktemp -d); \
	  trap 'rm -rf "$$tmpdir"' EXIT INT TERM; \
	  echo "Building jaiscloud-aws..."; \
	  go build -o "$$tmpdir/jaiscloud-aws" ./cmd/jaiscloud-aws/; \
	  TF_BIN=terraform tests/integration/aws/seed/run.sh "$$tmpdir/jaiscloud-aws"

# Opt-in Terraform / OpenTofu compatibility suites — drive the real
# hashicorp/google provider against the emulator (tests/integration/gcp/terraform/).
# Skipped when the toolchain is absent, so they are safe to invoke unconditionally.
test-gcp-terraform: ## Opt-in GCP Terraform compat suite (requires terraform; skips if absent)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_BIN=terraform tests/integration/gcp/terraform/run.sh http://localhost:$(GCP_HTTP_PORT) test-project

# Aggregate entry point for the baseline/nightly: one emulator, then the fixture
# and every pinned module case (tests/integration/gcp/terraform/run-all.sh).
# Per-case targets below remain the developer entry point. TF_BIN=tofu runs the
# same set under OpenTofu; STRICT=1 makes a SKIP (missing tool or module
# checkout) a failure, which is what CI wants and a local run does not. The
# per-case logs and summary land in /tmp/jaiscloud-gcp-terraform-all/.
TF_BIN ?= terraform
# The emulator listener every Terraform gate starts for itself. Parallel
# worktrees must pick a distinct pair and pass the same pair to every gate in
# that worktree, e.g.
#   GCP_HTTP_PORT=18080 GCP_GRPC_PORT=18081 make tf-series-gate SERVICES=kms
# CI keeps the defaults. The log file name carries the REST port, so two
# worktrees never overwrite each other's emulator log.
GCP_HTTP_PORT ?= 8080
GCP_GRPC_PORT ?= 8081
STRICT ?=
test-gcp-terraform-all: ## Run the Terraform fixture + every pinned module case (TF_BIN=tofu, STRICT=1)
	@set -e; \
	  command -v "$(TF_BIN)" >/dev/null 2>&1 || { echo "SKIP: $(TF_BIN) not installed"; [ -n "$(STRICT)" ] && exit 1; exit 0; }; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-all-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-all-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_BIN="$(TF_BIN)" STRICT="$(STRICT)" tests/integration/gcp/terraform/run-all.sh http://localhost:$(GCP_HTTP_PORT) test-project

# Lifecycle depth (TF5): import, refresh-only, -replace, out-of-band drift,
# negative paths and parallel IAM, one representative case per service plus the
# Terraform-native `.tftest.hcl` assertions. A full apply/destroy run, so it is
# nightly-only (not in gcp-ci-preflight). Pass STRICT=1 in CI: a SKIP is a
# broken gate, not a pass. TF_BIN=tofu runs the same cases under OpenTofu.
test-gcp-terraform-lifecycle: ## Lifecycle gate: import/refresh/replace/drift/negative/parallel (TF_BIN=tofu, STRICT=1)
	@set -e; \
	  command -v "$(TF_BIN)" >/dev/null 2>&1 || { echo "SKIP: $(TF_BIN) not installed"; [ -n "$(STRICT)" ] && exit 1; exit 0; }; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-lifecycle-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-lifecycle-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_BIN="$(TF_BIN)" STRICT="$(STRICT)" tests/integration/gcp/terraform/run-lifecycle.sh http://localhost:$(GCP_HTTP_PORT) test-project

# Composition patterns (TF4): the canonical provisioning stacks — a project
# bootstrap (project + billing + APIs + IAM + storage + pubsub + secret + KMS),
# CMEK everywhere (KMS + GCS + BigQuery + Secret Manager), an event-driven
# chain (Scheduler jobs.run -> Pub/Sub -> push sink + function, plus an Eventarc
# GCS trigger), a data lake (buckets -> BigQuery -> Dataproc-on-GKE job +
# Metastore) and a multi-environment stack (one module, two workspaces, an
# aliased provider for the shared project). A full apply/deliver/destroy run, so
# this is nightly-only (not in gcp-ci-preflight). Pass STRICT=1 in CI: a SKIP is
# a broken gate, not a pass.
# TF_BIN=tofu runs the same patterns under OpenTofu; per-pattern logs land in
# /tmp/jaiscloud-gcp-terraform-patterns/.
test-gcp-terraform-patterns: ## Composition patterns: bootstrap + CMEK + event chain + data lake + multi-env (TF_BIN=tofu, STRICT=1)
	@set -e; \
	  command -v "$(TF_BIN)" >/dev/null 2>&1 || { echo "SKIP: $(TF_BIN) not installed"; [ -n "$(STRICT)" ] && exit 1; exit 0; }; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-patterns-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-patterns-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_BIN="$(TF_BIN)" STRICT="$(STRICT)" tests/integration/gcp/terraform/run-patterns.sh http://localhost:$(GCP_HTTP_PORT) test-project

# One composition pattern (a developer entry point like the per-case module
# targets). PATTERN is the directory name under patterns/, e.g. 00-bootstrap.
PATTERN ?=
test-gcp-terraform-pattern: ## Run one composition pattern (PATTERN=00-bootstrap|01-cmek|02-events|03-datalake|04-multienv)
	@set -e; \
	  [ -n "$(PATTERN)" ] || { echo "ERROR: set PATTERN=<dir> (e.g. PATTERN=00-bootstrap)"; exit 2; }; \
	  [ -x "tests/integration/gcp/terraform/patterns/$(PATTERN)/run.sh" ] || { echo "ERROR: no pattern '$(PATTERN)'"; exit 2; }; \
	  command -v "$(TF_BIN)" >/dev/null 2>&1 || { echo "SKIP: $(TF_BIN) not installed"; [ -n "$(STRICT)" ] && exit 1; exit 0; }; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-pattern-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-pattern-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_BIN="$(TF_BIN)" STRICT="$(STRICT)" tests/integration/gcp/terraform/patterns/$(PATTERN)/run.sh http://localhost:$(GCP_HTTP_PORT) test-project

# ── Terraform differential (TF6) ───────────────────────────────────────────
# tools/tfdifferential records a curated corpus against REAL GCP and replays it
# against the emulator. The recording is credentialed and manual; the replay is
# offline and runs in the nightly. `check` is the no-Terraform hygiene gate that
# also runs in gcp-ci-preflight.
check-gcp-terraform-differential: ## Offline check: TF6 corpus, goldens, manifest and classifications (no Terraform)
	go test -count=1 ./tools/tfdifferential/
	go run ./tools/tfdifferential -mode check

record-gcp-terraform-differential: ## Record the TF6 corpus from REAL GCP (needs ADC + gcloud; PROJECT=..., CASES=...)
	@command -v terraform >/dev/null 2>&1 || { echo "ERROR: terraform is required to record"; exit 1; }; \
	command -v gcloud >/dev/null 2>&1 || { echo "ERROR: gcloud is required to resolve the project number"; exit 1; }; \
	echo "Recording the Terraform differential from real GCP (project: $${PROJECT:-$${GCP_DIFFERENTIAL_PROJECT:-parity-diff-jaiscloud}})"; \
	go run ./tools/tfdifferential -mode record \
	  -project "$${PROJECT:-$${GCP_DIFFERENTIAL_PROJECT:-parity-diff-jaiscloud}}" \
	  $(if $(CASES),-cases "$(CASES)")

test-gcp-terraform-differential: ## Replay the TF6 real-GCP goldens against an ephemeral emulator (TF_BIN=tofu, STRICT=1, CASES=...)
	@set -e; \
	  command -v "$(TF_BIN)" >/dev/null 2>&1 || { echo "SKIP: $(TF_BIN) not installed"; [ -n "$(STRICT)" ] && exit 1; exit 0; }; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-differential-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-differential-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  go run ./tools/tfcorpus -emit-tfvars /tmp/jaiscloud-gcp-terraform-differential-endpoints.auto.tfvars.json \
	    -endpoint http://localhost:$(GCP_HTTP_PORT) >/dev/null; \
	  TF_BIN="$(TF_BIN)" go run ./tools/tfdifferential -mode compare \
	    -endpoint http://localhost:$(GCP_HTTP_PORT) -project test-project -tf-bin "$(TF_BIN)" \
	    -endpoints-tfvars /tmp/jaiscloud-gcp-terraform-differential-endpoints.auto.tfvars.json \
	    $(if $(CASES),-cases "$(CASES)")

# The demo module's own gate (../demo/dpgke-lifecycle/terraform/run.sh): apply,
# re-plan for permadiffs, the provider's job submit/read, destroy ordering and
# "nothing left". Kept separate from the k3d lifecycle so a developer can iterate
# on the module against a local emulator without a cluster. Skips when
# terraform is absent.
DPGKE_TF_ENDPOINT ?= http://localhost:$(GCP_HTTP_PORT)
test-dpgke-demo-terraform: ## Dataproc-on-GKE Terraform module gate (apply/re-plan/destroy; skips without terraform)
	./demo/dpgke-lifecycle/terraform/run.sh $(DPGKE_TF_ENDPOINT)

# The pinned *consumer* module gate: drives a third-party Terraform module
# (terraform-google-pubsub) against the emulator instead of our own fixture, so
# the supported surface is proven by a real consumer. Opt-in because the module
# has to be cloned once (network); TF_MODULE_DIR points at that checkout and the
# script SKIPs cleanly when it is absent. Skips when terraform is absent too.
TF_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-pubsub
test-gcp-terraform-pubsub: ## Opt-in terraform-google-pubsub module gate (needs TF_MODULE_DIR; skips if absent)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-pubsub-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-pubsub-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh pubsub http://localhost:$(GCP_HTTP_PORT) test-project

# PTF2: the topic half of the same module — the full apply -> change -> re-apply
# -> clear lifecycle, with `plan -detailed-exitcode` = 0 after every step. Before
# the topic update masks landed the re-applies 400'd on messageStoragePolicy /
# schemaSettings and the plan stayed "2 to change".
test-gcp-terraform-pubsub-topic: ## Opt-in terraform-google-pubsub topic-field update gate (needs TF_MODULE_DIR; skips if absent)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-pubsub \"$(TF_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_MODULE_DIR)\" checkout 6cf1860"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-pubsub-topic-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-pubsub-topic-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh pubsub-topic http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-cloud-storage case (TGM1): buckets
# created by the module carry autoclass/hierarchicalNamespace on every bucket
# plus optional website/logging/custom_placement_config/ip_filter, which the
# emulator used to drop. Opt-in for the same reasons (one-time module clone,
# provider from the registry) and SKIPs cleanly when either is missing.
TF_STORAGE_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-cloud-storage
test-gcp-terraform-storage: ## Opt-in terraform-google-cloud-storage module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_STORAGE_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_STORAGE_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-cloud-storage \"$(TF_STORAGE_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_STORAGE_MODULE_DIR)\" checkout c7effc0be0f4"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-storage-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-storage-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_STORAGE_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh storage http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-memorystore case (TGM2): the module
# always sends auth_enabled/connect_mode/transit_encryption_mode/
# read_replicas_mode and can send maintenance_policy/persistence_config, which
# the emulator used to drop (ForceNew replacement / permadiff) and whose update
# masks it rejected with 400. Opt-in for the same reasons (one-time module
# clone, provider from the registry) and SKIPs cleanly when either is missing.
TF_MEMORYSTORE_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-memorystore
test-gcp-terraform-memorystore: ## Opt-in terraform-google-memorystore module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_MEMORYSTORE_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_MEMORYSTORE_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-memorystore \"$(TF_MEMORYSTORE_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_MEMORYSTORE_MODULE_DIR)\" checkout 5415d5ccca28"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-memorystore-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-memorystore-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_MEMORYSTORE_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh memorystore http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-event-function case (TGM3): the v1
# module always sends ingress_settings (ALLOW_ALL) and an event_trigger with
# failure_policy.retry, and can send vpc/secret/docker fields, which the
# emulator used to drop (permadiff) and whose update masks it rejected with 501.
# Opt-in for the same reasons (one-time module clone, provider from the
# registry) and SKIPs cleanly when either is missing.
TF_FUNCTIONS_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-event-function
test-gcp-terraform-functions: ## Opt-in terraform-google-event-function module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_FUNCTIONS_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_FUNCTIONS_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-event-function \"$(TF_FUNCTIONS_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_FUNCTIONS_MODULE_DIR)\" checkout 9f2e26ae3b73"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-functions-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-functions-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_FUNCTIONS_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh functions http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-cloud-dns case (TGM4): the module
# defaults to a private zone and emits private_visibility_config (VPC networks /
# GKE clusters), and it emits forwarding_config, peering_config and
# dnssec_config for the other zone types. The emulator used to store none of
# them, so GET omitted them and every configured zone permadiffed. Opt-in for
# the same reasons (one-time module clone, provider from the registry) and
# SKIPs cleanly when either is missing.
TF_CLOUDDNS_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-cloud-dns
test-gcp-terraform-clouddns: ## Opt-in terraform-google-cloud-dns module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_CLOUDDNS_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_CLOUDDNS_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-cloud-dns \"$(TF_CLOUDDNS_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_CLOUDDNS_MODULE_DIR)\" checkout 35cd6de8e647"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-clouddns-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-clouddns-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_CLOUDDNS_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh clouddns http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-cloud-operations
# (modules/simple-uptime-check) case (TGM5): the module emits the alert
# policy's `alert_strategy` whenever auto_close / notification_rate_limit_period
# / notification_channel_strategy is set. The emulator used to store neither
# alertStrategy nor severity, so GET omitted the block (permadiff) and the
# re-apply PATCHed it with updateMask=alertStrategy and got a 501. Opt-in for
# the same reasons (one-time module clone, provider from the registry) and
# SKIPs cleanly when either is missing.
TF_CLOUD_OPERATIONS_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-cloud-operations
test-gcp-terraform-cloud-operations: ## Opt-in terraform-google-cloud-operations uptime-check module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_CLOUD_OPERATIONS_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_CLOUD_OPERATIONS_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-cloud-operations \"$(TF_CLOUD_OPERATIONS_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_CLOUD_OPERATIONS_MODULE_DIR)\" checkout 8c3e37951bb4"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-cloud-operations-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-cloud-operations-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_CLOUD_OPERATIONS_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh cloud-operations http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-kms case (TGM6): the module always
# emits the crypto key's `version_template`, so changing `key_algorithm` sends
# updateMask=versionTemplate.algorithm. The emulator used to reject every path
# outside labels/rotation_period/next_rotation_time with a 400, so an in-place
# algorithm change never converged. Opt-in for the same reasons (one-time module
# clone, provider from the registry) and SKIPs cleanly when either is missing.
TF_KMS_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-kms
test-gcp-terraform-kms: ## Opt-in terraform-google-kms module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_KMS_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_KMS_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-kms \"$(TF_KMS_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_KMS_MODULE_DIR)\" checkout ef6e0eda7032"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-kms-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-kms-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_KMS_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh kms http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-firestore case (TGM11): that CFT
# module emits the database's `cmek_config` block whenever `kms_key_name` is set.
# The emulator did not model Database.cmek_config, so the provider's Read lost it
# and every plan forced a replacement (cmek_config and kms_key_name are
# ForceNew). Opt-in for the same reasons (one-time module clone, provider from
# the registry) and SKIPs cleanly when either is missing.
TF_FIRESTORE_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-firestore
test-gcp-terraform-firestore: ## Opt-in terraform-google-firestore module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_FIRESTORE_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_FIRESTORE_MODULE_DIR)"; \
	    echo "      git clone https://github.com/GoogleCloudPlatform/terraform-google-firestore \"$(TF_FIRESTORE_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_FIRESTORE_MODULE_DIR)\" checkout 50d170b9ebfc"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-firestore-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-firestore-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_FIRESTORE_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh firestore http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-cloud-run case (TF3-1). The repo's
# root module is the v1 service, which the emulator does not serve (TF1-6), so
# the case pins the `modules/v2` submodule: service + revision control plane,
# a module-created service account and the invoker IAM member. Opt-in for the
# same reasons (one-time module clone, provider from the registry) and SKIPs
# cleanly when either is missing.
TF_CLOUD_RUN_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-cloud-run
test-gcp-terraform-cloudrun: ## Opt-in terraform-google-cloud-run (modules/v2) module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_CLOUD_RUN_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_CLOUD_RUN_MODULE_DIR)"; \
	    echo "      git clone https://github.com/GoogleCloudPlatform/terraform-google-cloud-run \"$(TF_CLOUD_RUN_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_CLOUD_RUN_MODULE_DIR)\" checkout 4ce640a2a519"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-cloudrun-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-cloudrun-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_CLOUD_RUN_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh cloudrun http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-bigquery case (TF3-2). The CFT
# blueprint's root module creates the served control plane (dataset + tables),
# while dataset/table IAM is a recorded gap (TF1-1), so the case drives the
# served dataset ACL (`access`) instead. Opt-in for the same reasons (one-time
# module clone, provider from the registry) and SKIPs cleanly when either is
# missing.
TF_BIGQUERY_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-bigquery
test-gcp-terraform-bigquery: ## Opt-in terraform-google-bigquery module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_BIGQUERY_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_BIGQUERY_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-bigquery \"$(TF_BIGQUERY_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_BIGQUERY_MODULE_DIR)\" checkout e11db0dcd597"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-bigquery-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-bigquery-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_BIGQUERY_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh bigquery http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-secret-manager case (TF3-3). The CFT
# blueprint's root module creates the served global secret surface (secrets,
# versions, authoritative IAM binding) with automatic and user-managed
# replication, CMEK and a rotation schedule. Regional secrets are a recorded gap
# (TF1-4). Opt-in for the same reasons (one-time module clone, provider from the
# registry) and SKIPs cleanly when either is missing.
TF_SECRET_MANAGER_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-secret-manager
test-gcp-terraform-secret-manager: ## Opt-in terraform-google-secret-manager module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_SECRET_MANAGER_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_SECRET_MANAGER_MODULE_DIR)"; \
	    echo "      git clone https://github.com/GoogleCloudPlatform/terraform-google-secret-manager \"$(TF_SECRET_MANAGER_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_SECRET_MANAGER_MODULE_DIR)\" checkout 77fca80ccd6a"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-secret-manager-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-secret-manager-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_SECRET_MANAGER_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh secret-manager http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-cloud-workflows case (TF3-3). The
# module's ROOT blueprint always creates a Scheduler or Eventarc trigger, so the
# case drives its `modules/simple_workflow` submodule (the workflow resource
# alone) and the generated root module supplies the service account and the
# project `roles/workflows.invoker` grant. The module pins google < 7.0, so this
# case resolves 6.49.3 and scopes the FC6 capture to google_workflows_workflow.
# Opt-in for the same reasons (one-time module clone, provider from the
# registry) and SKIPs cleanly when either is missing.
TF_WORKFLOWS_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-cloud-workflows
test-gcp-terraform-workflows: ## Opt-in terraform-google-cloud-workflows module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_WORKFLOWS_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_WORKFLOWS_MODULE_DIR)"; \
	    echo "      git clone https://github.com/GoogleCloudPlatform/terraform-google-cloud-workflows \"$(TF_WORKFLOWS_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_WORKFLOWS_MODULE_DIR)\" checkout 4c431381b5d8"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-workflows-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-workflows-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_WORKFLOWS_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh workflows http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-cloud-scheduler case (TF3-4). The
# CFT blueprint creates one google_cloud_scheduler_job (its null_resource is a
# client-side one-of guard) and exposes schedule/time_zone/paused/
# attempt_deadline/retry_config plus the three targets; the case drives the HTTP
# target, paused, and both :pause and :resume transitions. The module pins
# google < 7.0, so this case resolves 6.49.3 (and the null provider) and scopes
# the FC6 capture to google_cloud_scheduler_job. Opt-in for the same reasons
# (one-time module clone, provider from the registry) and SKIPs cleanly when
# either is missing.
TF_SCHEDULER_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-cloud-scheduler
test-gcp-terraform-scheduler: ## Opt-in terraform-google-cloud-scheduler module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_SCHEDULER_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_SCHEDULER_MODULE_DIR)"; \
	    echo "      git clone https://github.com/GoogleCloudPlatform/terraform-google-cloud-scheduler \"$(TF_SCHEDULER_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_SCHEDULER_MODULE_DIR)\" checkout ece5c3e87412"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-scheduler-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-scheduler-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_SCHEDULER_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh scheduler http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-cloud-tasks case (TF3-4). The CFT
# blueprint creates one google_cloud_tasks_queue (rate limits, retry config,
# stackdriver logging) and one queue IAM member; the case changes a rate limit,
# a retry limit and the IAM member, and never enqueues a task, so no dispatch
# engine runs. The module pins google < 7.0, so this case resolves 6.49.3 and
# scopes the FC6 capture to the queue and its IAM member. Opt-in for the same
# reasons (one-time module clone, provider from the registry) and SKIPs cleanly
# when either is missing.
TF_TASKS_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-cloud-tasks
test-gcp-terraform-tasks: ## Opt-in terraform-google-cloud-tasks module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_TASKS_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_TASKS_MODULE_DIR)"; \
	    echo "      git clone https://github.com/GoogleCloudPlatform/terraform-google-cloud-tasks \"$(TF_TASKS_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_TASKS_MODULE_DIR)\" checkout ba7dbc000bfb"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-tasks-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-tasks-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_TASKS_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh tasks http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-dataproc case (TF3-5). The CFT
# blueprint renders a GCE-shaped cluster, and the generated root module adds a
# pyspark job in it; the case asserts the cluster/job read-back, a label +
# worker-count update, plan No changes and the 404s after destroy. The module's
# internal default-service-account data source and its project IAM grant are
# served (Compute projects.get by TF2-1, the Google-managed default account by
# TF2-1-1), so they run as part of the measured surface. Opt-in for the same
# reasons (one-time module clone, provider from the registry) and SKIPs cleanly
# when either is missing.
TF_DATAPROC_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-dataproc
test-gcp-terraform-dataproc: ## Opt-in terraform-google-dataproc module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_DATAPROC_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_DATAPROC_MODULE_DIR)"; \
	    echo "      git clone https://github.com/GoogleCloudPlatform/terraform-google-dataproc \"$(TF_DATAPROC_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_DATAPROC_MODULE_DIR)\" checkout 56c7c7ed630f"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-dataproc-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-dataproc-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_DATAPROC_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh dataproc http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-service-accounts case (TF3-5). The
# CFT module creates three service accounts and a project binding per
# (account, role); the case changes the role set, runs every phase with
# -parallelism=10 and asserts the project policy keeps every member (the etag
# OCC path). Opt-in for the same reasons (one-time module clone, provider from
# the registry) and SKIPs cleanly when either is missing.
TF_SERVICE_ACCOUNTS_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-service-accounts
test-gcp-terraform-service-accounts: ## Opt-in terraform-google-service-accounts module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_SERVICE_ACCOUNTS_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_SERVICE_ACCOUNTS_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-service-accounts \"$(TF_SERVICE_ACCOUNTS_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_SERVICE_ACCOUNTS_MODULE_DIR)\" checkout 570caafff32d"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-service-accounts-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-service-accounts-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_SERVICE_ACCOUNTS_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh service-accounts http://localhost:$(GCP_HTTP_PORT) test-project

# The same driver with the terraform-google-iam case (TF3-5). The repo is a
# collection of IAM submodules, so the case pins modules/projects_iam and drives
# the project, bucket and topic submodules in additive mode with multiple
# members per role. Every phase runs with -parallelism=10, and the role-set
# change asserts no lost updates on the project/bucket/topic policies. The
# submodules reference ../helper, so the case uses git::file module sources
# over the existing checkout (a plain local path would escape the package). The
# checkout directory is the repo root; the case sets MODULE_SUBDIR itself.
# Opt-in for the same reasons (one-time module clone, provider from the
# registry) and SKIPs cleanly when either is missing.
TF_IAM_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-iam
test-gcp-terraform-iam: ## Opt-in terraform-google-iam module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_IAM_MODULE_DIR)/modules/projects_iam" ]; then \
	    echo "SKIP: module checkout not found at $(TF_IAM_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-iam \"$(TF_IAM_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_IAM_MODULE_DIR)\" checkout 9b9eacfa2b4f"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-iam-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-iam-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_IAM_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh iam http://localhost:$(GCP_HTTP_PORT) test-project

# The plan-only tier (TF3-6). Cloud SQL's module applies (so its default target
# runs the full lifecycle), but the same case can be measured without applying
# when a change is being triaged. GKE and Datastore are plan-only by
# construction: GKE's control plane is metadata-only, and the Datastore module
# shells out to `gcloud` instead of using a provider resource. A plan-only run
# is init -> validate -> plan: no apply, no destroy, no capture.
TF_SQLDB_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-sql-db
test-gcp-terraform-sql-db: ## Opt-in terraform-google-sql-db (postgresql) module gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_SQLDB_MODULE_DIR)/modules/postgresql" ]; then \
	    echo "SKIP: module checkout not found at $(TF_SQLDB_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-sql-db \"$(TF_SQLDB_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_SQLDB_MODULE_DIR)\" checkout 75b57dc6838e"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-sql-db-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-sql-db-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_SQLDB_MODULE_DIR)" TF_BIN=terraform PLAN_ONLY="$(PLAN_ONLY)" tests/integration/gcp/terraform/run-module.sh sql-db http://localhost:$(GCP_HTTP_PORT) test-project

TF_GKE_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-kubernetes-engine
test-gcp-terraform-gke: ## Opt-in terraform-google-kubernetes-engine plan-only gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_GKE_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_GKE_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-kubernetes-engine \"$(TF_GKE_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_GKE_MODULE_DIR)\" checkout a19597ac18ad"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-gke-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-gke-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_GKE_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh gke http://localhost:$(GCP_HTTP_PORT) test-project

TF_DATASTORE_MODULE_DIR ?= $(HOME)/.cache/terraform-modules/terraform-google-cloud-datastore
test-gcp-terraform-datastore: ## Opt-in terraform-google-cloud-datastore plan-only gate (skips without terraform/module)
	@set -e; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  if [ ! -d "$(TF_DATASTORE_MODULE_DIR)" ]; then \
	    echo "SKIP: module checkout not found at $(TF_DATASTORE_MODULE_DIR)"; \
	    echo "      git clone https://github.com/terraform-google-modules/terraform-google-cloud-datastore \"$(TF_DATASTORE_MODULE_DIR)\""; \
	    echo "      git -C \"$(TF_DATASTORE_MODULE_DIR)\" checkout 1616a282bbf4"; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-datastore-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-datastore-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$(TF_DATASTORE_MODULE_DIR)" TF_BIN=terraform tests/integration/gcp/terraform/run-module.sh datastore http://localhost:$(GCP_HTTP_PORT) test-project

# Generic plan-only entry point: measure any pinned module case without applying.
# CASE names a module-cases/*.sh file; its MODULE_REPO decides the default
# checkout, and TF_MODULE_DIR overrides it. GKE and Datastore are already
# plan-only; sql-db is the case the tier was added for (its default target
# applies). A missing checkout/tool SKIPs; in CI a SKIP is a failure.
CASE ?=
test-gcp-terraform-plan-only: ## Plan-only tier: make test-gcp-terraform-plan-only CASE=<case> (no apply/destroy)
	@set -e; \
	  case_name="$(CASE)"; \
	  [ -n "$$case_name" ] || { echo "usage: make test-gcp-terraform-plan-only CASE=<module case>"; echo "cases: $$(ls tests/integration/gcp/terraform/module-cases/*.sh | xargs -n1 basename | sed 's/\.sh$$//' | paste -sd' ' -)"; exit 2; }; \
	  case_file="tests/integration/gcp/terraform/module-cases/$$case_name.sh"; \
	  [ -f "$$case_file" ] || { echo "ERROR: unknown case '$$case_name'"; exit 2; }; \
	  command -v terraform >/dev/null 2>&1 || { echo "SKIP: terraform not installed"; exit 0; }; \
	  repo="$$(sed -n 's/^MODULE_REPO="\([^"]*\)".*/\1/p' "$$case_file" | head -1)"; \
	  dir="$${TF_MODULE_DIR:-$$HOME/.cache/terraform-modules/$$repo}"; \
	  if [ ! -d "$$dir" ]; then \
	    echo "SKIP: module checkout not found at $$dir"; \
	    echo "      git clone https://github.com/terraform-google-modules/$$repo \"$$dir\""; \
	    exit 0; \
	  fi; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-plan-only-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-plan-only-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_MODULE_DIR="$$dir" TF_BIN=terraform PLAN_ONLY=1 tests/integration/gcp/terraform/run-module.sh "$$case_name" http://localhost:$(GCP_HTTP_PORT) test-project

test-gcp-opentofu: ## Opt-in GCP OpenTofu compat suite (requires tofu; skips if absent)
	@set -e; \
	  command -v tofu >/dev/null 2>&1 || { echo "SKIP: tofu not installed"; exit 0; }; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-opentofu-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-opentofu-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  TF_BIN=tofu tests/integration/gcp/terraform/run.sh http://localhost:$(GCP_HTTP_PORT) test-project

test-gcp-grpc-conformance: build-gcp ## gRPC message-level conformance suite via the official Google clients (tests/gcpconformance/grpc)
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-grpc-conformance-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_GRPC_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-grpc-conformance-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT), gRPC :$(GCP_GRPC_PORT))"; \
	  ( cd tests/gcpconformance/grpc && GCP_EMULATOR_ENDPOINT_GRPC=localhost:$(GCP_GRPC_PORT) go test -count=1 -v -timeout 180s ./... )

test-gcp-rest-grpc-parity: build-gcp ## REST<->gRPC cross-transport parity suite (tags: gcp_parity,gcp_differential,gcp_conformance)
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-parity-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-parity-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT), gRPC :$(GCP_GRPC_PORT))"; \
	  GCP_EMULATOR_ENDPOINT_REST=http://localhost:$(GCP_HTTP_PORT) GCP_EMULATOR_ENDPOINT_GRPC=localhost:$(GCP_GRPC_PORT) \
	    go test -count=1 -tags gcp_conformance,gcp_differential,gcp_parity -v -timeout 300s ./tests/gcpparity/

test-gcp-gcloud-conformance: ## gcloud CLI client-conformance smoke suite vs ephemeral emulator (tag: gcloud_conformance)
	@echo "Building jaiscloud-gcp -> /tmp/jc-gcloud ..."
	@go build -o /tmp/jc-gcloud ./cmd/jaiscloud-gcp/
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  /tmp/jc-gcloud start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-gcloud-conformance-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp (REST :$(GCP_HTTP_PORT))..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-gcloud-conformance-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  ( cd tests/gcpconformance/gcloud && GCP_EMULATOR_ENDPOINT=http://localhost:$(GCP_HTTP_PORT) go test -tags gcloud_conformance -count=1 -v -timeout 600s ./... )

test-gcp-python-conformance: ## Python google-cloud-* client-conformance suite vs ephemeral emulator (tests/clients/python)
	@echo "Creating Python venv -> tests/clients/python/.venv ..."
	@rm -rf tests/clients/python/.venv
	@$(PYTHON) -m venv tests/clients/python/.venv >/dev/null 2>&1 && [ -x tests/clients/python/.venv/bin/pip ] \
	  || (echo "  ensurepip unavailable; falling back to virtualenv"; rm -rf tests/clients/python/.venv; virtualenv -q tests/clients/python/.venv)
	@tests/clients/python/.venv/bin/python -m pip install -q --upgrade pip
	@tests/clients/python/.venv/bin/python -m pip install -q -r tests/clients/python/requirements.txt
	@echo "Building jaiscloud-gcp -> /tmp/jc-py ..."
	@go build -o /tmp/jc-py ./cmd/jaiscloud-gcp/
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@set -e; \
	  /tmp/jc-py start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-python-conformance-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp (REST :$(GCP_HTTP_PORT))..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-python-conformance-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT), gRPC :$(GCP_GRPC_PORT))"; \
	  tests/clients/python/.venv/bin/python -m pytest -v tests/clients/python

demo-sdk-tour: ## Official-client SDK tour (Go/Python/Java/Node) vs ephemeral jaiscloud-gcp -> PASS/FAIL matrix (demo/sdk-tour)
	@demo/sdk-tour/run.sh

demo-sdk-tour-errors: ## Official-client SDK error/retry/idempotency tour (Go/Python/Java/Node) -> PASS/FAIL matrix (demo/sdk-tour)
	@demo/sdk-tour/run-errors.sh

demo-sdk-tour-streaming: ## Official-client SDK streaming-semantics tour (Go/Python/Java/Node) -> PASS/FAIL matrix (demo/sdk-tour)
	@demo/sdk-tour/run-streaming.sh

gen-gcp-fidelity-matrix: ## Regenerate docs/fidelity/* (fidelity matrix) from the registry + conformance evidence
	go run -tags gcp_conformance ./tools/fidelitygen -out docs/fidelity

check-gcp-fidelity-matrix: test-gcp-wire-conformance ## Fail if the committed fidelity matrix is stale (regenerate + git diff)
	$(MAKE) gen-gcp-fidelity-matrix
	@git diff --exit-code -- docs/fidelity || \
	  (echo "ERROR: docs/fidelity is stale — run 'make gen-gcp-fidelity-matrix' and commit the result"; exit 1)

gen-gcp-field-coverage: ## Regenerate docs/fidelity/field-coverage.csv + the generated field scenarios from the API definitions (preserves classifications)
	go run -tags gcp_conformance ./tools/fieldgen -gen

gen-gcp-reference-coverage: ## Regenerate docs/fidelity/reference-coverage.csv from the annotated reference fields (preserves classifications)
	go run -tags gcp_conformance ./tools/fieldgen -gen -references docs/fidelity/reference-coverage.csv

# The check re-derives the field universe (row set + definition behavior) from the
# definitions itself, so unlike check-gcp-fidelity-matrix it does not need a
# regenerate-and-diff step: a missing/stale row or behavior drift is reported by
# name. The coverage/evidence/reason columns are hand-authored by design.
check-gcp-field-coverage: ## Fail if a definition field/reference is unclassified/stale, the generated scenarios are stale, or a row lacks evidence/reason
	go test -count=1 -tags gcp_conformance ./tools/fieldgen/
	go run -tags gcp_conformance ./tools/fieldgen -check

# ── Terraform provider coverage inventory (wave plan TF1) ────────────────────
# tools/tfcoverage/scope.yaml maps provider resource types to emulated services;
# this target joins it with the committed provider-schema snapshot and the
# resources the fixture / pinned module cases declare. The check is fully
# offline: it reads only committed files.
gen-gcp-terraform-coverage: ## Regenerate docs/fidelity/terraform-coverage.csv (TF1)
	go run ./tools/tfcoverage -init

check-gcp-terraform-coverage: ## Fail if the Terraform coverage inventory is stale or a row rule is violated (TF1)
	go test -count=1 ./tools/tfcoverage/
	go run ./tools/tfcoverage -check

# TF2: the provider-docs / Google-samples web corpus. Nothing here clones from
# the network: point TF_PROVIDER_DOCS (and optionally TF_SAMPLES_DIR) at local
# checkouts. Without them the targets SKIP, and STRICT=1 makes a SKIP fatal (CI).
# -max-per-service caps per service *and corpus source*, so the samples subset
# never pushes the provider-docs cases out of the triage.
TF_PROVIDER_DOCS ?=
TF_SAMPLES_DIR ?=
TF_CORPUS_MAX_PER_SERVICE ?= 5
CORPUS_SERVICES ?=
CORPUS_CASES ?=
# `$(comma)` keeps the samples source inside the `then` branch of $(if).
comma := ,
CORPUS_SOURCES ?= provider-docs$(if $(TF_SAMPLES_DIR),$(comma)docs-samples)
gen-gcp-terraform-corpus: ## Extract the corpus manifest from a pinned provider-docs checkout (TF2)
	@test -n "$(TF_PROVIDER_DOCS)" || { echo "ERROR: set TF_PROVIDER_DOCS=/path/to/terraform-provider-google"; exit 1; }
	TF_PROVIDER_DOCS="$(TF_PROVIDER_DOCS)" TF_SAMPLES_DIR="$(TF_SAMPLES_DIR)" go run ./tools/tfcorpus -discover

test-gcp-terraform-corpus: ## Plan-only web-corpus triage (provider-docs + docs-samples) + curated apply allowlist (TF2; needs TF_PROVIDER_DOCS)
	@set -e; \
	  command -v "$(TF_BIN)" >/dev/null 2>&1 || { echo "SKIP: $(TF_BIN) not installed"; [ -n "$(STRICT)" ] && exit 1; exit 0; }; \
	  [ -n "$(TF_PROVIDER_DOCS)" ] || { echo "SKIP: TF_PROVIDER_DOCS is not set (clone hashicorp/terraform-provider-google and pass it)"; [ -n "$(STRICT)" ] && exit 1; exit 0; }; \
	  [ -n "$(TF_SAMPLES_DIR)" ] || { echo "SKIP: TF_SAMPLES_DIR is not set (clone terraform-google-modules/terraform-docs-samples and pass it; docs-samples candidates would not run)"; [ -n "$(STRICT)" ] && exit 1; }; \
	  echo "Building jaiscloud-gcp..."; \
	  go build -o ./jaiscloud-gcp ./cmd/jaiscloud-gcp/; \
	  echo "Starting jaiscloud-gcp (ephemeral)..."; \
	  ./jaiscloud-gcp start --port $(GCP_HTTP_PORT) --grpc-port $(GCP_GRPC_PORT) --ephemeral > /tmp/jaiscloud-gcp-terraform-corpus-$(GCP_HTTP_PORT).log 2>&1 & \
	  pid=$$!; \
	  cleanup() { echo "Stopping jaiscloud-gcp..."; kill "$$pid" 2>/dev/null || true; p=$$(lsof -ti tcp:$(GCP_HTTP_PORT) 2>/dev/null || true); if [ -n "$$p" ]; then kill $$p 2>/dev/null || true; fi; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:$(GCP_HTTP_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-terraform-corpus-$(GCP_HTTP_PORT).log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :$(GCP_HTTP_PORT))"; \
	  for source in $$(echo "$(CORPUS_SOURCES)" | tr ',' ' '); do \
	    echo "  corpus source: $$source"; \
	    TF_ENDPOINT="http://localhost:$(GCP_HTTP_PORT)" TF_BIN="$(TF_BIN)" TF_PROVIDER_DOCS="$(TF_PROVIDER_DOCS)" TF_SAMPLES_DIR="$(TF_SAMPLES_DIR)" \
	      go run ./tools/tfcorpus -run -source "$$source" -max-per-service "$(TF_CORPUS_MAX_PER_SERVICE)" \
	        $(if $(CORPUS_SERVICES),-service "$(CORPUS_SERVICES)",) $(if $(CORPUS_CASES),-case "$(CORPUS_CASES)",); \
	  done; \
	  TF_ENDPOINT="http://localhost:$(GCP_HTTP_PORT)" TF_BIN="$(TF_BIN)" TF_PROVIDER_DOCS="$(TF_PROVIDER_DOCS)" TF_SAMPLES_DIR="$(TF_SAMPLES_DIR)" \
	    go run ./tools/tfcorpus -apply \
	      $(if $(CORPUS_SERVICES),-service "$(CORPUS_SERVICES)",) $(if $(CORPUS_CASES),-case "$(CORPUS_CASES)",)

gcp-terraform-endpoints: ## Print the provider snippet generated from terraform-endpoints.yaml (TF2)
	@go run ./tools/tfcorpus -print-endpoints

# The per-item gate for the TF confidence series (tf_series): build + vet +
# unit, the Terraform fixture, every consumer-module case that covers the
# service, and the corpus restricted to it. A SKIP is a setup failure.
SERVICES ?=
tf-series-gate: ## Per-item TF-series gate: fixture + module case(s) + corpus for SERVICES="kms scheduler" (TF_BIN=tofu, GCP_HTTP_PORT=18080)
	@test -n "$(SERVICES)" || { echo "ERROR: set SERVICES=<service[,service...]>"; exit 1; }
	@TF_BIN="$(TF_BIN)" GCP_HTTP_PORT="$(GCP_HTTP_PORT)" GCP_GRPC_PORT="$(GCP_GRPC_PORT)" \
	  TF_PROVIDER_DOCS="$(TF_PROVIDER_DOCS)" TF_SAMPLES_DIR="$(TF_SAMPLES_DIR)" \
	  tests/integration/gcp/terraform/series-gate.sh $(SERVICES)

# The full snapshot is committed so the gate never downloads a provider. The
# weekly drift workflow regenerates it against the newest hashicorp/google
# release below 9.0; this target resolves the same range by default, so acting
# on the alarm is one command. Set TF_PROVIDER_VERSION to pin an exact version
# instead. Locally, an existing plugin cache (TF_SCHEMA_PLUGIN_DIR) keeps it
# offline.
TF_SCHEMA_DIR ?= /tmp/jaiscloud-tf-provider-schema
TF_PROVIDER_VERSION ?=
PROVIDER_VERSION_CONSTRAINT = $(if $(TF_PROVIDER_VERSION),= $(TF_PROVIDER_VERSION),>= 6.2, < 9)
TF_SCHEMA_PLUGIN_DIR ?= $(HOME)/.terraform.d/plugin-cache
gen-gcp-terraform-provider-schema-full: ## Regenerate the full provider-schema snapshot (needs terraform + a provider; newest <9 unless TF_PROVIDER_VERSION pins one)
	@command -v terraform >/dev/null 2>&1 || { echo "ERROR: terraform is required to regenerate the snapshot"; exit 1; }
	rm -rf "$(TF_SCHEMA_DIR)" && mkdir -p "$(TF_SCHEMA_DIR)"
	printf 'terraform {\n  required_providers {\n    google = { source = "hashicorp/google", version = "%s" }\n  }\n}\n' "$(PROVIDER_VERSION_CONSTRAINT)" > "$(TF_SCHEMA_DIR)/main.tf"
	cd "$(TF_SCHEMA_DIR)" && terraform init -backend=false -input=false $(if $(wildcard $(TF_SCHEMA_PLUGIN_DIR)),-plugin-dir=$(TF_SCHEMA_PLUGIN_DIR),)
	cd "$(TF_SCHEMA_DIR)" && terraform providers schema -json > schema.json
	go run ./tools/tfcoverage -raw-schema "$(TF_SCHEMA_DIR)/schema.json" -write-snapshot docs/fidelity/terraform-provider-schema-full.json

gcp-session-start: ## Guard the checkout, fast-forward the session base from upstream (create it if new), rebuild the ledger (used by /gcp/new; GCP_SESSION_BASE=<branch> for a series)
	@bash tools/gcp-session-start.sh
	@$(MAKE) --no-print-directory gcp-status

gcp-status: ## Rebuild the GCP parity status ledger (plan_docs/STATUS.md + status.json) from all plan docs + git/GitHub state
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -docs plan_docs -out plan_docs/STATUS.md -json plan_docs/status.json -series "$(SERIES)" -resolved "$(RESOLVED)" $(if $(MATRIX),-from-matrix,)

gcp-status-check: ## Assess a proposed change against known state: Q="<keywords>" [SERVICE=<svc>] [include-archive=1]; exit 2 = already done, 3 = in flight
	@test -n "$(Q)$(SERVICE)" || { echo 'usage: make gcp-status-check Q="<keywords>" [SERVICE=<svc>]'; exit 2; }
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -docs plan_docs -query "$(Q)" -service "$(SERVICE)" -resolved "$(RESOLVED)" -check $(if $(include-archive),-include-archive,)

gcp-status-audit: ## Classify not-done items: oversight? / unowned / stale-doc / abandoned / claimed-done / unscheduled / scheduled / intentional
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -docs plan_docs -audit -resolved "$(RESOLVED)" -matrix docs/fidelity/fidelity-matrix.json $(if $(MATRIX),-from-matrix,) $(if $(include-archive),-include-archive,)

gcp-status-coverage: ## Fail if any plan_docs file has status markers but produced no ledger rows (audit blind spots)
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -docs plan_docs -coverage -resolved "$(RESOLVED)" $(if $(include-archive),-include-archive,)

gcp-status-behavioral-gate: ## Fail if any `ga` service has no official-client behavioral suite and no reasoned exemption (GTC9)
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -coverage-gate -matrix docs/fidelity/fidelity-matrix.json -coverage-exemptions docs/gcpstatus-coverage-exemptions.yaml

gcp-status-depth-gate: ## Fail if any `ga` service has no behavioural-depth record (TD1: each p2–p5 present or dated-exempt)
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -depth-gate -matrix docs/fidelity/fidelity-matrix.json -depth-dir docs/test-depth

gcp-status-evidence: ## Report per-operation conformance evidence (verified vs unverified) from the fidelity matrix (report-only)
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -evidence -matrix docs/fidelity/fidelity-matrix.json

gcp-status-next: ## Print the next actionable items in priority order (N=5, BY=wave|pri, SERIES=a,b)
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -docs plan_docs -next -n $(if $(N),$(N),5) -by $(if $(BY),$(BY),wave) -series "$(SERIES)" -resolved "$(RESOLVED)" $(if $(include-archive),-include-archive,)

gcp-status-lint-plans: ## Fail if any plan-shaped file under plan_docs has no parseable index/detail (skipped the template)
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -docs plan_docs -lint-plans $(if $(include-archive),-include-archive,)

gcp-matrix-diff: ## Fail if the fidelity matrix regressed vs REF (default upstream/main)
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -matrix-diff "$(if $(REF),$(REF),upstream/main)" -matrix docs/fidelity/fidelity-matrix.json

gcp-plan-new: ## Scaffold a preview->GA wave plan from the fidelity matrix: SERVICE=<svc> [EFFORT=ga] [FORCE=1]
	@test -n "$(SERVICE)" || { echo 'usage: make gcp-plan-new SERVICE=<service> [EFFORT=ga]'; exit 2; }
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -new-plan "$(SERVICE)" -effort "$(if $(EFFORT),$(EFFORT),ga)" $(if $(FORCE),-force,)

gcp-status-finalize: ## Finalize a completed plan doc: PLAN=plan_docs/<doc>.md ID=<J-id> [PR=<n>] [SLUG=...] [DRY=1] [OPS=1]
	@test -n "$(PLAN)" || { echo 'usage: make gcp-status-finalize PLAN=plan_docs/<doc>.md ID=<J-id> [PR=<n>] [SLUG=...]'; exit 2; }
	@test -n "$(ID)" || { echo 'usage: make gcp-status-finalize PLAN=plan_docs/<doc>.md ID=<J-id> [PR=<n>]'; exit 2; }
	@mkdir -p bin
	@go build -o bin/gcpstatus ./tools/gcpstatus
	@bin/gcpstatus -finalize "$(PLAN)" -id "$(ID)" -finalize-pr "$(if $(PR),$(PR),0)" $(if $(SLUG),-slug "$(SLUG)",) $(if $(DRY),-dry,)
	@if [ -z "$(DRY)" ]; then \
	  $(MAKE) --no-print-directory gcp-status gcp-status-lint-plans gcp-status-coverage; \
	  if [ -n "$(OPS)" ]; then $(MAKE) --no-print-directory gcp-matrix-diff REF=upstream/main; fi; \
	fi

# Pre-push mirror of the gates the `test-gcp-unit` and `test-gcp-conformance` CI
# jobs run offline (no Docker, no booted emulator; the client/conformance jobs
# are `ga-check`). Run it before `git push` on a GCP session — a stale
# `docs/fidelity` (any change to a conformance check or an operation's evidence)
# is the most common red-CI cause and `check-gcp-fidelity-matrix` catches it
# locally, after regenerating the matrix to be committed.
test-gcp-lifecycle: ## FC5 lifecycle + ownership harness (both transports, in-process state oracle)
	go test -race -count=1 ./tests/gcplifecycle/...

gcp-ci-preflight: ## Mirror CI's offline GCP gates before pushing (unit+race, lint, coverage, ledger, fidelity)
	$(MAKE) --no-print-directory check-deploy-images check-integration-contract test-integration-preflight test-custom-names-render
	go test -race -count=1 ./internal/gcp/... ./internal/sparkhelpers/... ./internal/k8shelpers/... ./internal/platform/... ./internal/executor/...
	$(MAKE) --no-print-directory test-gcp-lifecycle test-gcp-provider-capture
	$(MAKE) --no-print-directory test-gcp-coverage
	$(MAKE) --no-print-directory gcp-status-behavioral-gate gcp-status-depth-gate
	go test -race -count=1 . ./tools/gcpstatus/... ./tools/lint/... ./tools/vulnallow/... ./tools/tfcapture/... ./tools/providerschema/... ./tools/tfcoverage/... ./tools/tfcorpus/... ./tools/integrationcontract/... ./tools/tfdifferential/...
	go run ./tools/lint/gcplint ./internal/gcp/... ./cmd/jaiscloud-gcp
	$(MAKE) --no-print-directory check-gcp-field-coverage
	$(MAKE) --no-print-directory check-gcp-terraform-coverage
	$(MAKE) --no-print-directory check-gcp-fidelity-matrix
	$(MAKE) --no-print-directory gcp-iam-coverage-check

# Block until a PR's checks settle; on a red check, print the failing jobs and
# their `--log-failed` tail (minus the runner's cache-restore tar noise) so the
# next fix is obvious. A session is not finished while this exits non-zero.
gcp-ci-wait: ## Wait for PR=<n>'s checks; on failure print the failing logs and exit 1
	@test -n "$(PR)" || { echo 'usage: make gcp-ci-wait PR=<number>  (repo: GCP_REPO=<owner>/<repo>)'; exit 2; }
	@set -e; repo="$${GCP_REPO:-jaisrajms/jaiscloud}"; \
	echo "gcp-ci-wait: waiting for checks on PR $(PR) (new PRs report none for ~30s)"; \
	for i in $$(seq 1 20); do \
	  n=$$(gh pr checks "$(PR)" --repo "$$repo" --json name --jq 'length' 2>/dev/null || echo 0); \
	  [ "$${n:-0}" -gt 0 ] && break; \
	  [ "$$i" -eq 20 ] && { echo "gcp-ci-wait: no checks reported on PR $(PR)"; exit 1; }; \
	  sleep 15; \
	done; \
	if gh pr checks "$(PR)" --repo "$$repo" --watch --fail-fast --interval 20; then \
	  echo "gcp-ci-wait: all checks passed on PR $(PR)"; exit 0; \
	fi; \
	echo; echo "gcp-ci-wait: failing checks on PR $(PR):"; \
	gh pr checks "$(PR)" --repo "$$repo" --json name,state,link \
	  --jq '.[] | select(.state=="FAILURE" or .state=="CANCELLED" or .state=="TIMED_OUT") | "  \(.name)  \(.link)"'; \
	for run in $$(gh pr checks "$(PR)" --repo "$$repo" --json link \
	    --jq '.[] | select(.state=="FAILURE") | .link' | grep -oE '/runs/[0-9]+' | cut -d/ -f3 | sort -u); do \
	  echo; echo "--- run $$run (failing steps) ---"; \
	  gh run view "$$run" --repo "$$repo" --log-failed 2>/dev/null \
	    | grep -vE 'Cannot open: File exists|^##\[group\]|^##\[endgroup\]' | tail -40 || true; \
	done; \
	echo; echo "gcp-ci-wait: fix the failures, push, and run this again"; \
	exit 1

# One aggregate GA gate: the deterministic, infrastructure-free checks that back docs/gcp/wire-contract.md.
# The gRPC and gcloud targets each build + boot an ephemeral emulator on :8080/:8081 and stop it;
# gcloud self-skips when it is not on PATH. The offline persistence coverage gate
# (test-gcp-persistence-parity) is included; the Docker/Postgres-backed persistence
# round-trip and the e2e targets are intentionally excluded.
ga-check: check-gcp-fidelity-matrix check-gcp-field-coverage test-gcp-wire-conformance test-gcp-grpc-conformance test-gcp-error-mapping test-gcp-persistence-parity test-gcp-rest-grpc-parity test-gcp-gcloud-conformance ## One aggregate GA gate: fidelity drift + REST/gRPC/gcloud client conformance (no Docker/Postgres/k8s)
	@echo ""
	@echo "GA gate: offline + client conformance passed"
	@echo "  (grpc/gcloud targets build + boot an ephemeral emulator; this can take a few minutes)"
	@echo "  (persistence/e2e need Docker/Postgres/k8s: make test-e2e-gcp-persistence / test-e2e-lakehouse-k3d)"

test-e2e-iceberg: _check-iceberg-prereq ## Iceberg Glue Catalog tests — tests/persistent_mode/aws/iceberg/ (tag: iceberg_e2e)
	$(MAKE) up-docker JAISCLOUD_EXECUTOR_MODE=mock
	go clean -testcache
	SPARK_E2E_ICEBERG_IMAGE=$(SPARK_E2E_ICEBERG_IMAGE) JAISCLOUD_HOST=$(JAISCLOUD_HOST) \
	  go test -v -tags iceberg_e2e -timeout 30m ./tests/persistent_mode/aws/iceberg/
	$(MAKE) down-docker

# Iceberg-on-Dataproc E2E — external Docker Spark against the emulator's Hive
# Metastore Thrift listener (:9083) + GCS (:8080). The tests run under the
# iceberg_e2e tag and use the legacy shared catalog on the base port (each
# Dataproc Metastore Service also has its own catalog on its own port). Works
# against a remote Docker daemon too: SQL is passed via spark-sql -e, not a bind
# mount.
test-e2e-iceberg-gcp: _check-iceberg-gcp-prereq build-gcp ## Iceberg-on-Hive tests — tests/persistent_mode/gcp/iceberg/ (tag: iceberg_e2e)
	@echo "Starting jaiscloud-gcp (ephemeral)..."
	@./jaiscloud-gcp start --port 8080 --grpc-port 8081 --ephemeral > /tmp/jaiscloud-gcp-iceberg.log 2>&1 & \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-iceberg.log; exit 1; fi; sleep 1; \
	  done; echo "  ready (REST :8080)"
	go clean -testcache
	SPARK_E2E_ICEBERG_GCP_IMAGE=$(SPARK_E2E_ICEBERG_GCP_IMAGE) JAISCLOUD_HOST=http://localhost:8080 \
	  go test -v -tags iceberg_e2e -timeout 30m ./tests/persistent_mode/gcp/iceberg/
	@echo "Stopping jaiscloud-gcp..."
	@pkill -f "jaiscloud-gcp start" 2>/dev/null || true

##@ k3d (Kubernetes) e2e

test-e2e-lakehouse-k3d: _check-lakehouse-k3d-prereq _refresh-gcp-image ## Medallion ELT pipeline e2e on k3d — rebuilds the emulator image first (tag: lakehouse_e2e)
	go clean -testcache
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) LAKEHOUSE_RECORDS=$(LAKEHOUSE_RECORDS) \
	  go test -v -tags lakehouse_e2e -timeout 20m ./tests/persistent_mode/gcp/lakehouse/

# Dataproc Iceberg-on-HMS gate (SPK1): a Dataproc-submitted Spark job uses the
# emulator's Hive Metastore as its Iceberg catalog and writes a real table to
# GCS. The manifest is re-applied so the Service exposes the HMS thrift port
# (:9083) and the deployment injects the pod-reachable
# JAISCLOUD_DATAPROC_HMS_ENDPOINT. Rebuild the emulator only when code changed
# (SKIP_GCP_IMAGE_REBUILD=1).
test-e2e-iceberg-k3d: _check-iceberg-k3d-prereq _refresh-gcp-image ## Dataproc Iceberg-on-HMS batch e2e on k3d — applies deploy/k8s/jaiscloud-gcp.yaml (HMS thrift port) (tag: iceberg_k3d_e2e; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml
	@$(MAKE) --no-print-directory _use-gcp-image
	go clean -testcache
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) \
	  go test -v -tags iceberg_k3d_e2e -run '^TestDataprocIcebergK3d$$' -timeout 25m ./tests/persistent_mode/gcp/iceberg-k3d/

test-e2e-iceberg-streaming-k3d: _check-iceberg-k3d-prereq _refresh-gcp-image ## Dataproc Iceberg streaming-sink e2e on k3d: Kafka source -> Iceberg table via HMS catalog (SPK2; applies deploy/k8s/jaiscloud-gcp.yaml; needs JAISCLOUD_KAFKA_BROKER_MODE=k8s; tag: iceberg_k3d_e2e; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml
	@$(MAKE) --no-print-directory _use-gcp-image
	go clean -testcache
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) \
	  go test -v -tags iceberg_k3d_e2e -run '^TestDataprocIcebergStreamingK3d$$' -timeout 35m ./tests/persistent_mode/gcp/iceberg-k3d/

test-e2e-gcp-samples-k3d: _check-gcp-samples-prereq _refresh-gcp-image ## Spring Cloud GCP sample apps e2e on k3d (tag: gcpsamples_e2e; run `make docker-gcp-samples` first; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	go clean -testcache
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) \
	  go test -v -tags gcpsamples_e2e -timeout 15m ./tests/persistent_mode/gcp/gcpsamples/

test-dataproc-streaming-k8s: _check-dataproc-streaming-k8s-prereq _refresh-gcp-image ## Real-K8s Dataproc Structured Streaming smoke on k3d (tag: dataproc_streaming_e2e; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	go clean -testcache
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) \
	  go test -v -tags dataproc_streaming_e2e -run '^TestDataprocStreamingK3d$$' -timeout 20m ./tests/persistent_mode/gcp/dataproc-streaming/

test-dataproc-streaming-kafka: _check-dataproc-streaming-k8s-prereq _refresh-gcp-image ## Real-K8s Dataproc Kafka-source streaming e2e on k3d (tag: dataproc_streaming_e2e; needs JAISCLOUD_KAFKA_BROKER_MODE=k8s; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	go clean -testcache
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) \
	  go test -v -tags dataproc_streaming_e2e -run '^TestDataprocKafkaStreamingK3d$$' -timeout 25m ./tests/persistent_mode/gcp/dataproc-streaming/

test-dataproc-namespace-k8s: _check-dataproc-namespace-k8s-prereq _refresh-gcp-image ## Real-K8s Dataproc per-cluster namespace isolation + teardown e2e on k3d (tag: dataproc_namespace_e2e; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator). Applies $(K8S_RBAC_SHARED) + $(K8S_RBAC_GCP) because namespace create/delete needs the jaiscloud-namespace-admin-gcp ClusterRoleBinding.
	go clean -testcache
	kubectl apply -f $(K8S_RBAC_SHARED)
	kubectl apply -f $(K8S_RBAC_GCP)
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) DATAPROC_NAMESPACE_E2E=1 \
	  go test -v -tags dataproc_namespace_e2e -run '^TestDataprocNamespaceIsolationK3d$$' -timeout 30m ./tests/persistent_mode/gcp/dataproc/

test-dataproc-refs-k8s: _check-dataproc-namespace-k8s-prereq _refresh-gcp-image ## Real-K8s Dataproc platform-reference replication e2e on k3d (tag: dataproc_namespace_e2e; rolls the emulator with TLS on + a Secret volume; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator). Applies $(K8S_RBAC_SHARED) + $(K8S_RBAC_GCP) for the replicator ClusterRole/bindings.
	go clean -testcache
	kubectl apply -f $(K8S_RBAC_SHARED)
	kubectl apply -f $(K8S_RBAC_GCP)
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) DATAPROC_NAMESPACE_E2E=1 \
	  go test -v -tags dataproc_namespace_e2e -run '^TestDataprocReplicateRefsK3d$$' -timeout 30m ./tests/persistent_mode/gcp/dataproc/

# The whole Dataproc-on-GKE demo as one lifecycle (DGD6): Terraform on the host
# -> the submitter image -> Helm -> the Java app inside the cluster -> assertions
# -> helm uninstall -> terraform destroy -> nothing left. The shell work lives in
# demo/dpgke-lifecycle/scripts/e2e-k3d.sh; this target only supplies the k3d
# conventions (prereq, emulator image, namespace) so the gate is readable.
#
# The emulator image is refreshed inside the script, not as a prerequisite: the
# preflight must be able to SKIP (missing terraform/helm/java/k3d, no cluster)
# without first spending minutes rebuilding an image for a run that cannot
# happen. The script calls _refresh-gcp-image once it knows the run is real, and
# honours SKIP_GCP_IMAGE_REBUILD=1 exactly like the other k3d targets.
#
# Deliberately not a PR check: it needs a k3d cluster, a registry the node can
# pull from and a real Spark execution. The dispatch-only job in
# .github/workflows/gcp-terraform.yml is where CI runs it.
test-e2e-dpgke-demo-k3d: _check-dpgke-demo-k3d-prereq ## Full Dataproc-on-GKE demo lifecycle on k3d — Terraform → Helm → in-cluster Java submitter → assertions → uninstall/destroy (SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) \
	  GCP_REGISTRY=$(GCP_REGISTRY) \
	  DPGKE_GCP_IMAGE=$(GCP_IMAGE) \
	  SKIP_GCP_IMAGE_REBUILD=$(SKIP_GCP_IMAGE_REBUILD) \
	  DPGKE_IMAGE_MODE=$(DPGKE_IMAGE_MODE) \
	  DPGKE_K3D_CLUSTER=$(DPGKE_K3D_CLUSTER) \
	  DPGKE_IMAGE_REPO=$(DPGKE_IMAGE_REPO) \
	  DPGKE_IMAGE_TAG=$(DPGKE_IMAGE_TAG) \
	  DPGKE_SPARK_IMAGE=$(DPGKE_SPARK_IMAGE) \
	  ./demo/dpgke-lifecycle/scripts/e2e-k3d.sh

test-managedkafka-broker-k8s: _check-managedkafka-broker-k8s-prereq _refresh-gcp-image ## Real-K8s Managed Kafka broker lifecycle smoke on k3d (tag: managedkafka_broker_e2e; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator). Applies $(K8S_RBAC_SHARED) + $(K8S_RBAC_GCP) because per-cluster namespace create/delete needs the jaiscloud-namespace-admin-gcp ClusterRoleBinding.
	go clean -testcache
	kubectl apply -f $(K8S_RBAC_SHARED)
	kubectl apply -f $(K8S_RBAC_GCP)
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) \
	  go test -v -tags managedkafka_broker_e2e -timeout 20m ./tests/persistent_mode/gcp/managedkafka-broker/

test-managedkafka-broker-docker: _check-docker-prereq build-gcp ## Local-Docker Managed Kafka broker lifecycle + data-plane smoke — tests/persistent_mode/gcp/managedkafka-broker/ (tag: managedkafka_broker_e2e; needs the local Docker daemon and the docker group on the invoking shell)
	go clean -testcache
	@docker --context default pull "$${JAISCLOUD_KAFKA_BROKER_IMAGE:-docker.redpanda.com/redpandadata/redpanda:v24.2.7}"
	@set -e; \
	  JAISCLOUD_KAFKA_BROKER_MODE=docker \
	    ./jaiscloud-gcp start --port 8080 --ephemeral > /tmp/jaiscloud-gcp-managedkafka-docker.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { kill "$$pid" 2>/dev/null || true; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 60 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-managedkafka-docker.log; exit 1; fi; sleep 1; \
	  done; \
	  MANAGEDKAFKA_DOCKER_E2E=1 JAISCLOUD_HOST=http://localhost:8080 \
	    go test -v -tags managedkafka_broker_e2e -run '^TestManagedKafkaBrokerDocker$$' -timeout 20m ./tests/persistent_mode/gcp/managedkafka-broker/

test-e2e-cloudrun-k8s: _check-gcp-samples-prereq _refresh-gcp-image ## Cloud Run k8s execution e2e on k3d — tests/persistent_mode/gcp/cloudrun/ (tag: cloudrun_e2e; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	go clean -testcache
	@kubectl -n $(K8S_NAMESPACE_GCP) set env deployment/jaiscloud-gcp JAISCLOUD_CLOUDRUN_EXECUTOR_MODE=k8s
	@kubectl -n $(K8S_NAMESPACE_GCP) rollout status deployment/jaiscloud-gcp --timeout=180s
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) CLOUDRUN_E2E_K8S=1 \
	  go test -v -tags cloudrun_e2e -timeout 20m ./tests/persistent_mode/gcp/cloudrun/

test-e2e-cloudrun-docker: _check-docker-prereq build-gcp ## Cloud Run container execution under Docker — tests/persistent_mode/gcp/cloudrun/ (tag: cloudrun_e2e; needs the local Docker daemon and the docker group on the invoking shell)
	go clean -testcache
	@docker --context default pull nginx:latest > /dev/null
	@set -e; \
	  JAISCLOUD_CLOUDRUN_EXECUTOR_MODE=docker \
	    ./jaiscloud-gcp start --port 8080 --ephemeral > /tmp/jaiscloud-gcp-cloudrun-docker.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { kill "$$pid" 2>/dev/null || true; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-cloudrun-docker.log; exit 1; fi; sleep 1; \
	  done; \
	  CLOUDRUN_E2E_DOCKER=1 JAISCLOUD_HOST=http://localhost:8080 \
	    go test -v -tags cloudrun_e2e -run TestCloudRunDockerExecution -timeout 10m ./tests/persistent_mode/gcp/cloudrun/

test-e2e-cloudrun-browser: _check-gcp-samples-prereq _refresh-gcp-image ## Cloud Run data-plane browser reachability on k3d (SPK4) — tests/persistent_mode/gcp/cloudrun/ (tag: cloudrun_e2e; synthesizes *.localhost authorities so a browser can reach the data plane; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	go clean -testcache
	@kubectl -n $(K8S_NAMESPACE_GCP) set env deployment/jaiscloud-gcp \
	  JAISCLOUD_CLOUDRUN_EXECUTOR_MODE=k8s \
	  JAISCLOUD_CLOUDRUN_URL_SUFFIX=$(CLOUDRUN_BROWSER_SUFFIX) \
	  JAISCLOUD_CLOUDRUN_URL_PORT=$(CLOUDRUN_BROWSER_PORT)
	@kubectl -n $(K8S_NAMESPACE_GCP) rollout status deployment/jaiscloud-gcp --timeout=180s
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) CLOUDRUN_E2E_BROWSER=1 \
	  CLOUDRUN_BROWSER_SUFFIX=$(CLOUDRUN_BROWSER_SUFFIX) CLOUDRUN_BROWSER_PORT=$(CLOUDRUN_BROWSER_PORT) \
	  go test -v -tags cloudrun_e2e -run TestCloudRunBrowserReachability -timeout 15m ./tests/persistent_mode/gcp/cloudrun/

# SPK7 — LAN capture path. SPK4's *.localhost authority only resolves on the
# emulator host, so a remote recording browser cannot reach the data plane.
# Serve it on the host LAN address under a nip.io wildcard authority
# (run.<lan-ip>.nip.io): the public resolver maps any authority under it to the
# LAN IP, so the browser sends the routing Host with no hosts edit and no proxy.
# The gate dials the authority with no Host override through a 0.0.0.0
# port-forward bound to the same port.
test-e2e-cloudrun-browser-lan: _check-gcp-samples-prereq _refresh-gcp-image ## Cloud Run data-plane LAN (nip.io) browser reachability on k3d (SPK7) — tests/persistent_mode/gcp/cloudrun/ (tag: cloudrun_e2e; implements the recording take's LAN path; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	@test -n "$(CLOUDRUN_BROWSER_LAN_IP)" || (echo "ERROR: could not determine the host LAN IP; pass CLOUDRUN_BROWSER_LAN_IP=<ip>"; exit 1)
	go clean -testcache
	@kubectl -n $(K8S_NAMESPACE_GCP) set env deployment/jaiscloud-gcp \
	  JAISCLOUD_CLOUDRUN_EXECUTOR_MODE=k8s \
	  JAISCLOUD_CLOUDRUN_URL_SUFFIX=run.$(CLOUDRUN_BROWSER_LAN_IP).nip.io \
	  JAISCLOUD_CLOUDRUN_URL_PORT=$(CLOUDRUN_BROWSER_LAN_PORT)
	@kubectl -n $(K8S_NAMESPACE_GCP) rollout status deployment/jaiscloud-gcp --timeout=180s
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) CLOUDRUN_E2E_BROWSER_LAN=1 \
	  CLOUDRUN_BROWSER_LAN_IP=$(CLOUDRUN_BROWSER_LAN_IP) CLOUDRUN_BROWSER_LAN_PORT=$(CLOUDRUN_BROWSER_LAN_PORT) \
	  go test -v -tags cloudrun_e2e -run TestCloudRunBrowserLANReachability -timeout 15m ./tests/persistent_mode/gcp/cloudrun/

demo-browser-lan: ## Serve the Cloud Run data plane on the host LAN address for the recording browser (SPK7) — scripts/demo-browser-lan.sh (keeps the 0.0.0.0 forward up)
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) DEMO_LAN_PORT=$(CLOUDRUN_BROWSER_LAN_PORT) DEMO_LAN_IP=$(CLOUDRUN_BROWSER_LAN_IP) \
	  scripts/demo-browser-lan.sh --check

record-gcp-demo: ## Capture a real-browser demo take from an isolated Xvfb display (SPK7) — scripts/demo-record.sh; DEMO_RECORD_URL=<leaderboard url> and DEMO_RECORD_DURATION=<secs>
	DEMO_RECORD_URL="$(DEMO_RECORD_URL)" scripts/demo-record.sh --duration $(DEMO_RECORD_DURATION)

# ─── Crypto-medallion demo (demo/crypto-medallion) ────────────────────────────
# A demo/build effort, not GCP parity work: the design doc
# plan_docs/gcp-demo-crypto-medallion-design.md is deliberately excluded from the
# ledger, and these targets never touch `make gcp-status*`.
DEMOCTL ?= python3 demo/crypto-medallion/scripts/democtl.py
# Host port forwarded on 0.0.0.0 for the recording's nip.io authority (SPK7).
DEMO_CRYPTO_PORT ?= 18080
# Host port forwarded on 0.0.0.0 for the console in the split-screen take.
DEMO_CRYPTO_CONSOLE_PORT ?= 4567

demo-crypto-jars: ## Fetch the Iceberg + Kafka connector jars the demo stages on GCS (cached)
	demo/crypto-medallion/spark/download-jars.sh

demo-crypto-provision: ## Crypto-medallion: project + Terraform infra subset + data-platform resources (design §5.1)
	$(DEMOCTL) provision

demo-crypto-bridge: ## Crypto-medallion: build+roll the WS->Kafka bridge (design §5.2)
	$(DEMOCTL) bridge --port $(DEMO_CRYPTO_PORT)

demo-crypto-process: ## Crypto-medallion: stage jars + submit the streaming medallion job (design §5.3)
	$(DEMOCTL) process --port $(DEMO_CRYPTO_PORT)

demo-crypto-rollup: ## Crypto-medallion: submit the Spark SQL rollup once (design §5.3/§5.4)
	$(DEMOCTL) rollup --port $(DEMO_CRYPTO_PORT)

demo-crypto-serve: ## Crypto-medallion: Cloud Run publisher + leaderboard, Eventarc, Scheduler (design §5.4)
	$(DEMOCTL) serve --port $(DEMO_CRYPTO_PORT)

demo-crypto-observe: ## Crypto-medallion: custom metric + alert policy + notification channel (design §5.5)
	$(DEMOCTL) observe --port $(DEMO_CRYPTO_PORT)

demo-crypto-automate: ## Crypto-medallion: fire the Cloud Scheduler tick once (design §5.6)
	$(DEMOCTL) automate --port $(DEMO_CRYPTO_PORT)

demo-crypto-up: ## Crypto-medallion: provision + bridge + process + serve + observe (design §5)
	$(DEMOCTL) up --port $(DEMO_CRYPTO_PORT)

demo-crypto-status: ## Crypto-medallion: endpoint, Kafka bootstrap and leaderboard URI
	$(DEMOCTL) status --port $(DEMO_CRYPTO_PORT)

demo-crypto-preflight: ## Crypto-medallion: assert every link is live before a take (design §9)
	$(DEMOCTL) preflight --port $(DEMO_CRYPTO_PORT)

demo-crypto-take: ## Crypto-medallion: LAN authority + Xvfb/Chrome capture + narration + mux -> out/take.mp4 (design §8)
	$(DEMOCTL) record --port $(DEMO_CRYPTO_PORT) --lan-port $(DEMO_CRYPTO_PORT)

demo-crypto-take-split: ## Crypto-medallion: split-screen take — console (left) + leaderboard (right), console driven per beat -> out/take-split.mp4 (design §7/§8)
	$(DEMOCTL) record-split --port $(DEMO_CRYPTO_PORT) --lan-port $(DEMO_CRYPTO_PORT) --console-port $(DEMO_CRYPTO_CONSOLE_PORT)

demo-crypto-reset: ## Crypto-medallion: tear the demo down (PP=1 also terraform destroy, FULL=1 also POST /_jaiscloud/reset)
	$(DEMOCTL) reset --port $(DEMO_CRYPTO_PORT) $(if $(filter 1,$(PP)),--pp) $(if $(filter 1,$(FULL)),--full)


test-e2e-dataproc-docker: _check-docker-prereq _check-dataproc-docker-prereq build-gcp ## Dataproc Spark jobs under Docker — tests/persistent_mode/gcp/dataproc/ (tag: dataproc_docker_e2e; needs the local Docker daemon + the docker group, and the GCS-connector Spark image)
	go clean -testcache
	@set -e; \
	  JAISCLOUD_SPARK_EXECUTOR_MODE=docker \
	    JAISCLOUD_K8S_SPARK_IMAGE=$(SPARK_E2E_ICEBERG_GCP_IMAGE) \
	    JAISCLOUD_K8S_SPARK_SUBMIT_PATH=/opt/spark/bin/spark-submit \
	    JAISCLOUD_K8S_SPARK_SQL_PATH=/opt/spark/bin/spark-sql \
	    STORAGE_EMULATOR_HOST=http://localhost:8080 \
	    ./jaiscloud-gcp start --port 8080 --ephemeral > /tmp/jaiscloud-gcp-dataproc-docker.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { kill "$$pid" 2>/dev/null || true; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://localhost:8080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 30 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-dataproc-docker.log; exit 1; fi; sleep 1; \
	  done; \
	  DATAPROC_DOCKER_E2E=1 JAISCLOUD_HOST=http://localhost:8080 \
	    DATAPROC_E2E_SPARK_IMAGE=$(SPARK_E2E_ICEBERG_GCP_IMAGE) \
	    go test -v -tags dataproc_docker_e2e -run TestDataprocDockerExecution -timeout 20m ./tests/persistent_mode/gcp/dataproc/

test-e2e-eventarc-k8s: _check-gcp-samples-prereq _refresh-gcp-image ## Eventarc delivery e2e on k3d — tests/persistent_mode/gcp/eventarc/ (tag: eventarc_e2e; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	go clean -testcache
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) EVENTARC_E2E_K8S=1 \
	  go test -v -tags eventarc_e2e -timeout 20m ./tests/persistent_mode/gcp/eventarc/

test-e2e-scheduler-k8s: _check-gcp-samples-prereq _refresh-gcp-image ## Cloud Scheduler → Dataproc submit hop e2e on k3d (SPK3) — tests/persistent_mode/gcp/scheduler/ (tag: scheduler_e2e; sets the Spark executor to mock so the gate is about the hop, not a Spark run; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator)
	go clean -testcache
	@kubectl -n $(K8S_NAMESPACE_GCP) set env deployment/jaiscloud-gcp JAISCLOUD_SPARK_EXECUTOR_MODE=mock
	@kubectl -n $(K8S_NAMESPACE_GCP) rollout status deployment/jaiscloud-gcp --timeout=180s
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) SCHEDULER_E2E_K8S=1 \
	  go test -v -tags scheduler_e2e -timeout 15m ./tests/persistent_mode/gcp/scheduler/

# SPK6 — whole-spine verification on the demo's exact combined config. Runs the
# composed gates (Iceberg batch/streaming, lakehouse medallion, Cloud Run
# browser, Eventarc, Scheduler hop, Monitoring) against ONE emulator instance
# configured with the demo's combined config (real k8s Spark + Kafka + Cloud Run
# with the *.localhost authority + synchronous LRO + throttle off). The demo's
# async-LRO pacing cue is opt-in via SPINE_LRO_ASYNC=1 (SPK9 made the Run/Eventarc
# harnesses poll operations.get so both modes pass). See
# scripts/demo-spine-verify.sh for the config and the per-suite order.
test-e2e-demo-spine-k3d: _check-gcp-samples-prereq _refresh-gcp-image ## Whole-spine verification on the demo's combined config (SPK6) — scripts/demo-spine-verify.sh; SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed emulator
	K8S_NAMESPACE=$(K8S_NAMESPACE_GCP) \
	  CLOUDRUN_BROWSER_SUFFIX=$(CLOUDRUN_BROWSER_SUFFIX) \
	  CLOUDRUN_BROWSER_PORT=$(CLOUDRUN_BROWSER_PORT) \
	  scripts/demo-spine-verify.sh

test-istio-smoke: ## Istio front-door gate: GKE-not-Kafka, GCS, gRPC over h2c and STS through the gateway (needs deploy/k8s/istio installed)
	./scripts/istio-smoke.sh

gen-integration-contract: ## Regenerate docs/gcp/integration/contract.yaml from the manifests + playbook
	go run ./tools/integrationcontract

check-integration-contract: ## Fail when the committed integration contract is stale
	go run ./tools/integrationcontract -check

integration-preflight: ## READ-ONLY cluster inspection for agents (PREFLIGHT_FLAGS="--json --strict")
	scripts/integration-preflight.sh $(PREFLIGHT_FLAGS)

test-integration-preflight: ## Offline preflight harness (fake kubectl: leaks, legacy, env/envFrom, store workloads + tri-state DB, effective RBAC, VAP match, DNS targets, CA issuer labels; no cluster, no GNU timeout)
	scripts/integration-preflight-test.sh

test-custom-names-render: ## Offline proof that NS_*/SA_* install a custom layout via rendered overlays, and defaults still render to the shipped names
	scripts/custom-names-render-test.sh

check-deploy-images: ## Fail if a substrate image or the Spark image points at a private/local registry
	@if grep -nE '^[[:space:]]+image:[[:space:]]+(10\.|192\.168\.|172\.(1[6-9]|2[0-9]|3[01])\.|localhost)' \
	    deploy/k8s/jaiscloud.yaml deploy/k8s/jaiscloud-gcp.yaml; then \
	  echo "ERROR: a substrate image points at a private/local registry — the manifests must install from a public tag"; \
	  exit 1; \
	fi
	@spark_image=$$(awk '/name: JAISCLOUD_K8S_SPARK_IMAGE/ {getline; sub(/^[[:space:]]*value:[[:space:]]*/, ""); print; exit}' deploy/k8s/jaiscloud-gcp.yaml); \
	if printf '%s' "$$spark_image" | grep -qE '^(10\.|192\.168\.|172\.(1[6-9]|2[0-9]|3[01])\.|localhost)'; then \
	  echo "ERROR: JAISCLOUD_K8S_SPARK_IMAGE='$$spark_image' points at a private/local registry — Dataproc driver Pods would ImagePullBackOff on a cluster that cannot reach it"; \
	  exit 1; \
	fi
	@echo "ok: substrate images use public tags; JAISCLOUD_K8S_SPARK_IMAGE defaults to a public image"

test-dual-substrate-k8s: ## Dual-substrate isolation gate — writes GCP state, runs `deploy.sh --reset`, asserts the GCP object, `jaiscloud_gcp` and the GCP PVCs survived (destructive: needs ALLOW_RESET=1)
	NS_AWS=$(K8S_NAMESPACE_AWS) NS_GCP=$(K8S_NAMESPACE_GCP) NS_DATA=$(K8S_NAMESPACE_DATA) \
	  GATE_ALLOW_RESET=$(ALLOW_RESET) \
	  scripts/dual-substrate-gate.sh

test-rbac-isolation-k8s: ## Admission gate — proves each substrate ServiceAccount can delete only its own labelled namespaces (needs ALLOW_RBAC=1, K8s >= 1.30, the policy applied)
	GATE_ALLOW_RBAC=$(ALLOW_RBAC) \
	  scripts/rbac-isolation-gate.sh

test-lifecycle-k8s: ## Park/resume/switch gate — seeds an S3 and a GCS object, then proves park keeps data and namespaces and resume/switch keep both instances' state (compute-destructive: needs GATE_ALLOW_LIFECYCLE=1; both substrates installed from this branch)
	GATE_ALLOW_LIFECYCLE=$(GATE_ALLOW_LIFECYCLE) \
	  NS_AWS=$(K8S_NAMESPACE_AWS) NS_GCP=$(K8S_NAMESPACE_GCP) NS_DATA=$(K8S_NAMESPACE_DATA) \
	  scripts/lifecycle-gate.sh

test-e2e-cloudrun-java: _check-gcp-samples-prereq _refresh-gcp-image ## OPTIONAL Java interop smoke (not a compliance gate) against the k3d emulator with Cloud Run k8s execution, through the in-cluster portmux (asserts CloudRunTest 7/7; JAVA_HOME/mvn on PATH — see AGENTS.md)
	@test -d $(COMPAT_DIR)/sdk-test-java || (echo "ERROR: $(COMPAT_DIR)/sdk-test-java not found — set COMPAT_DIR"; exit 1)
	@command -v mvn >/dev/null 2>&1 || (echo "ERROR: mvn not on PATH — export JAVA_HOME and /tmp/opencode/toolchain/maven/bin (see AGENTS.md)"; exit 1)
	@kubectl -n $(K8S_NAMESPACE_GCP) set env deployment/jaiscloud-gcp \
	  JAISCLOUD_CLOUDRUN_EXECUTOR_MODE=k8s \
	  JAISCLOUD_CLOUDRUN_URL_SUFFIX=$(CLOUDRUN_URL_SUFFIX) \
	  JAISCLOUD_CLOUDRUN_URL_PORT=$(CLOUDRUN_URL_PORT)
	@kubectl -n $(K8S_NAMESPACE_GCP) rollout status deployment/jaiscloud-gcp --timeout=180s
	@set -e; \
	  kubectl -n $(K8S_NAMESPACE_GCP) port-forward svc/portmux $(CLOUDRUN_URL_PORT):$(CLOUDRUN_URL_PORT) >/tmp/cloudrun-portmux.log 2>&1 & \
	  pf=$$!; \
	  trap 'kill $$pf 2>/dev/null || true' EXIT INT TERM; \
	  n=0; until curl -sf http://127.0.0.1:$(CLOUDRUN_URL_PORT)/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 60 ]; then echo "ERROR: portmux not healthy on :$(CLOUDRUN_URL_PORT)"; cat /tmp/cloudrun-portmux.log; exit 1; fi; sleep 1; \
	  done; \
	  cd $(COMPAT_DIR)/sdk-test-java; \
	  INTEROP_GCP_ENDPOINT="http://127.0.0.1:$(CLOUDRUN_URL_PORT)" \
	  INTEROP_GCP_HOST="127.0.0.1:$(CLOUDRUN_URL_PORT)" \
	  INTEROP_GCP_PROJECT="test-project" \
	  GOOGLE_CLOUD_PROJECT="test-project" \
	  GOOGLE_OAUTH_ACCESS_TOKEN="fake-token-interop" \
	  PUBSUB_EMULATOR_HOST="127.0.0.1:$(CLOUDRUN_URL_PORT)" \
	  FIRESTORE_EMULATOR_HOST="127.0.0.1:$(CLOUDRUN_URL_PORT)" \
	  DATASTORE_EMULATOR_HOST="127.0.0.1:$(CLOUDRUN_URL_PORT)" \
	  SECRET_MANAGER_EMULATOR_HOST="127.0.0.1:$(CLOUDRUN_URL_PORT)" \
	  STORAGE_EMULATOR_HOST="http://127.0.0.1:$(CLOUDRUN_URL_PORT)" \
	  STORAGE_EMULATOR_HOST_GRPC="127.0.0.1:$(CLOUDRUN_URL_PORT)" \
	  INTEROP_GCP_CLOUDRUN_EXECUTION_ENABLED=true \
	  timeout $(CLOUDRUN_JAVA_TIMEOUT) mvn test -q || true; \
	  res=$$(sed -n 's/.*tests="\([0-9]*\)" errors="\([0-9]*\)" skipped="\([0-9]*\)" failures="\([0-9]*\)".*/\1 \2 \3 \4/p' target/surefire-reports/TEST-*CloudRunTest.xml | head -1); \
	  echo "CloudRunTest surefire (tests errors skipped failures): $$res"; \
	  case "$$res" in \
	    "7 0 0 0") echo "CloudRunTest 7/7 with execution enabled";; \
	    *) echo "ERROR: CloudRunTest did not pass 7/7 (got '$$res'); see target/surefire-reports"; exit 1;; \
	  esac

# Rebuild the emulator image from the working tree and roll the deployment so the
# pipeline always runs against the code under test, not whatever happens to be in
# the cluster. A stale image silently broke this suite once already.
# Set SKIP_GCP_IMAGE_REBUILD=1 to reuse the deployed image.
_refresh-gcp-image:
	@if [ "$(SKIP_GCP_IMAGE_REBUILD)" = "1" ]; then \
	  echo "SKIP_GCP_IMAGE_REBUILD=1 — reusing deployed $(GCP_IMAGE)"; \
	else \
	  echo "Rebuilding $(GCP_IMAGE) from $$(git rev-parse --short HEAD) ..."; \
	  docker build --build-arg CLOUD=gcp -t $(GCP_IMAGE) -f Dockerfile . && \
	  docker push $(GCP_PUSH_FLAGS) $(GCP_IMAGE) && \
	  $(MAKE) --no-print-directory _use-gcp-image; \
	fi

# Point the deployed emulator at the image this checkout built. Needed because
# the manifest defaults to the published image (so first-time users can install
# without a private registry) while the e2e targets must run the local build.
_use-gcp-image:
	@kubectl -n $(K8S_NAMESPACE_GCP) set image deployment/jaiscloud-gcp jaiscloud-gcp=$(GCP_IMAGE)
	@kubectl -n $(K8S_NAMESPACE_GCP) patch deployment/jaiscloud-gcp --type=json \
	  -p '[{"op":"replace","path":"/spec/template/spec/containers/0/imagePullPolicy","value":"IfNotPresent"}]' >/dev/null
	@kubectl -n $(K8S_NAMESPACE_GCP) rollout status deployment/jaiscloud-gcp --timeout=180s

##@ Aggregate test targets

test-e2e-docker-all: test-e2e-emr-docker test-e2e-dpc-docker test-e2e-lambda-docker test-e2e-eventbridge ## All Docker-based e2e suites

test-e2e-k8s-all: test-e2e-emrcontainers-k8s test-e2e-dpc-k8s test-e2e-lambda-k8s ## All K8s-based e2e suites

test-e2e: test-e2e-docker-all test-e2e-k8s-all test-e2e-persistence test-e2e-iceberg ## All e2e suites (Docker + K8s + Persistence + Iceberg)

test-all: test test-integration test-e2e ## Unit tests + integration tests + all e2e suites

test-all-gcp: ga-check test-gcp test-integration-gcp test-e2e-gcp-persistence gcp-status-behavioral-gate gcp-status-depth-gate test-gcp-coverage ## GCP aggregate: unit + integration + conformance (ga-check) + persistence + behavioral-coverage + depth + coverage-ratchet gates

# ─── Internal helpers (not shown in help) ────────────────────────────────────

_build-for-e2e:
	go build -o jaiscloud-aws ./cmd/jaiscloud-aws/

_wait-postgres:
	@echo "Waiting for Postgres on port $(PG_PORT)..."
	@n=0; until docker exec $(PG_CONTAINER) pg_isready -U $(PG_USER) -q 2>/dev/null; do \
	  n=$$((n+1)); \
	  if [ $$n -ge 30 ]; then \
	    echo "ERROR: Postgres did not become ready within 30s — check: docker logs $(PG_CONTAINER)"; \
	    exit 1; \
	  fi; \
	  sleep 1; \
	done; \
	echo "Postgres ready  →  $(JAISCLOUD_DSN)"

_wait-docker:
	@echo "Waiting for jaiscloud on $(JAISCLOUD_HOST)..."
	@n=0; until curl -sf $(JAISCLOUD_HOST)/_jaiscloud/health > /dev/null 2>&1; do \
	  n=$$((n+1)); \
	  if [ $$n -ge 60 ]; then \
	    echo "ERROR: jaiscloud did not become healthy within 60s"; \
	    exit 1; \
	  fi; \
	  sleep 1; \
	done; \
	echo "jaiscloud ready"

_start-k8s: _check-k8s-prereq up-k8s

_stop-k8s: down-k8s

_restart-server-memory: _build-for-e2e
	@pkill -f "jaiscloud-aws start" 2>/dev/null || true
	@sleep 1
	@JAISCLOUD_PORT=$(JAISCLOUD_PORT) \
	  ./jaiscloud-aws start \
	  > /tmp/jaiscloud-e2e.log 2>&1 &
	@echo "Waiting for jaiscloud-aws on $(JAISCLOUD_HOST)..."
	@n=0; until curl -sf $(JAISCLOUD_HOST)/_jaiscloud/health > /dev/null 2>&1; do \
	  n=$$((n+1)); \
	  if [ $$n -ge 30 ]; then \
	    echo "ERROR: jaiscloud-aws did not become healthy — check /tmp/jaiscloud-e2e.log"; \
	    exit 1; \
	  fi; \
	  sleep 1; \
	done; \
	echo "jaiscloud-aws ready (log: /tmp/jaiscloud-e2e.log)"

_check-docker-prereq:
	@docker info > /dev/null 2>&1 || \
	  (echo "ERROR: Docker daemon is not running"; exit 1)

_check-k8s-prereq:
	@kubectl cluster-info > /dev/null 2>&1 || \
	  (echo "ERROR: Kubernetes is not reachable from the current kubectl context — point kubectl at your cluster (docker-desktop, k3d, kind)"; exit 1)

_check-iceberg-prereq:
	@docker image inspect $(SPARK_E2E_ICEBERG_IMAGE) > /dev/null 2>&1 || \
	  (echo "ERROR: image '$(SPARK_E2E_ICEBERG_IMAGE)' not found — build or pull it first"; exit 1)

_check-iceberg-gcp-prereq:
	@docker image inspect $(SPARK_E2E_ICEBERG_GCP_IMAGE) > /dev/null 2>&1 || \
	  (echo "ERROR: image '$(SPARK_E2E_ICEBERG_GCP_IMAGE)' not found — build or pull it first"; exit 1)

# The Dataproc docker e2e runs the emulator and its driver containers on the
# local daemon (/var/run/docker.sock, via `docker --context default`), which can
# differ from the CLI's active context (e.g. a remote build host).
_check-dataproc-docker-prereq:
	@docker --context default image inspect $(SPARK_E2E_ICEBERG_GCP_IMAGE) > /dev/null 2>&1 || \
	  (echo "ERROR: image '$(SPARK_E2E_ICEBERG_GCP_IMAGE)' not found on the local Docker daemon (/var/run/docker.sock, the emulator's Docker executor daemon) — build or pull it first, then load it: docker save $(SPARK_E2E_ICEBERG_GCP_IMAGE):latest | docker --context default load"; exit 1)

_check-lakehouse-k3d-prereq:
	@command -v kubectl > /dev/null 2>&1 || (echo "ERROR: kubectl not found — install kubectl and start a k3d cluster"; exit 1)
	@kubectl get namespace $(K8S_NAMESPACE_GCP) > /dev/null 2>&1 || \
	  (echo "ERROR: namespace '$(K8S_NAMESPACE_GCP)' not found — start the cluster and deploy the emulator"; exit 1)
	@kubectl -n $(K8S_NAMESPACE_GCP) get svc jaiscloud-gcp > /dev/null 2>&1 || \
	  (echo "ERROR: svc/jaiscloud-gcp not found — kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml"; exit 1)

_check-iceberg-k3d-prereq:
	@command -v kubectl > /dev/null 2>&1 || (echo "ERROR: kubectl not found — install kubectl and start a k3d cluster"; exit 1)
	@kubectl get namespace $(K8S_NAMESPACE_GCP) > /dev/null 2>&1 || \
	  (echo "ERROR: namespace '$(K8S_NAMESPACE_GCP)' not found — start the cluster and deploy the emulator"; exit 1)
	@kubectl -n $(K8S_NAMESPACE_GCP) get svc jaiscloud-gcp > /dev/null 2>&1 || \
	  (echo "ERROR: svc/jaiscloud-gcp not found — kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml"; exit 1)

_check-gcp-samples-prereq:
	@command -v kubectl > /dev/null 2>&1 || (echo "ERROR: kubectl not found — install kubectl and start a k3d cluster"; exit 1)
	@kubectl get namespace $(K8S_NAMESPACE_GCP) > /dev/null 2>&1 || \
	  (echo "ERROR: namespace '$(K8S_NAMESPACE_GCP)' not found — start the cluster and deploy the emulator"; exit 1)
	@kubectl -n $(K8S_NAMESPACE_GCP) get svc jaiscloud-gcp > /dev/null 2>&1 || \
	  (echo "ERROR: svc/jaiscloud-gcp not found — kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml"; exit 1)

_check-dataproc-streaming-k8s-prereq:
	@command -v kubectl > /dev/null 2>&1 || (echo "ERROR: kubectl not found — install kubectl and start a k3d cluster"; exit 1)
	@kubectl get namespace $(K8S_NAMESPACE_GCP) > /dev/null 2>&1 || \
	  (echo "ERROR: namespace '$(K8S_NAMESPACE_GCP)' not found — start the cluster and deploy the emulator"; exit 1)
	@kubectl -n $(K8S_NAMESPACE_GCP) get svc jaiscloud-gcp > /dev/null 2>&1 || \
	  (echo "ERROR: svc/jaiscloud-gcp not found — kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml"; exit 1)

_check-dataproc-namespace-k8s-prereq:
	@command -v kubectl > /dev/null 2>&1 || (echo "ERROR: kubectl not found — install kubectl and start a k3d cluster"; exit 1)
	@kubectl get namespace $(K8S_NAMESPACE_GCP) > /dev/null 2>&1 || \
	  (echo "ERROR: namespace '$(K8S_NAMESPACE_GCP)' not found — start the cluster and deploy the emulator"; exit 1)
	@kubectl -n $(K8S_NAMESPACE_GCP) get svc jaiscloud-gcp > /dev/null 2>&1 || \
	  (echo "ERROR: svc/jaiscloud-gcp not found — kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml"; exit 1)

# DGD6's prereq is deliberately soft: a missing tool or cluster is a SKIP (the
# `make test-gcp-terraform` precedent), not a red gate. The script repeats the
# check and is the authority for terraform/helm/java/docker too, so a direct
# invocation behaves identically. A run that gets past this and then fails an
# assertion is still a failure.
_check-dpgke-demo-k3d-prereq:
	@if ! command -v kubectl > /dev/null 2>&1; then \
	  echo "SKIP: kubectl not found — install kubectl and start a k3d cluster"; \
	elif ! kubectl get namespace $(K8S_NAMESPACE_GCP) > /dev/null 2>&1; then \
	  echo "SKIP: namespace '$(K8S_NAMESPACE_GCP)' not found — start the k3d cluster and deploy the emulator"; \
	elif ! kubectl -n $(K8S_NAMESPACE_GCP) get svc jaiscloud-gcp > /dev/null 2>&1; then \
	  echo "SKIP: svc/jaiscloud-gcp not found — kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml"; \
	fi

_check-managedkafka-broker-k8s-prereq:
	@command -v kubectl > /dev/null 2>&1 || (echo "ERROR: kubectl not found — install kubectl and start a k3d cluster"; exit 1)
	@kubectl get namespace $(K8S_NAMESPACE_GCP) > /dev/null 2>&1 || \
	  (echo "ERROR: namespace '$(K8S_NAMESPACE_GCP)' not found — start the cluster and deploy the emulator"; exit 1)
	@kubectl -n $(K8S_NAMESPACE_GCP) get svc jaiscloud-gcp > /dev/null 2>&1 || \
	  (echo "ERROR: svc/jaiscloud-gcp not found — kubectl apply -f deploy/k8s/jaiscloud-gcp.yaml"; exit 1)

test-e2e-alloydb-docker: ## AlloyDB shared SQL data-plane Docker integration (real container/snapshot/restore; needs local Docker socket via JAISCLOUD_ALLOYDB_DOCKER_SOCKET)
	JAISCLOUD_ALLOYDB_DOCKER_SOCKET=$${JAISCLOUD_ALLOYDB_DOCKER_SOCKET:-/var/run/docker.sock} go test -v -run TestSharedDataPlaneDockerIntegration -timeout 10m ./internal/gcp/provider/alloydb/

test-e2e-alloydb-k8s: ## AlloyDB shared SQL data-plane Kubernetes integration (real Pod/PVC/exec snapshot; needs current kubeconfig context)
	JAISCLOUD_ALLOYDB_K8S_TEST=1 go test -v -run TestSharedDataPlaneK8s -timeout 10m ./internal/gcp/provider/alloydb/

test-e2e-alloydb-binary: build-gcp ## AlloyDB shared data-plane binary-level HTTP/DB/export-import/snapshot e2e (needs Docker)
	@set -e; \
	  rm -rf /tmp/jaiscloud-gcp-alloydb-e2e; mkdir -p /tmp/jaiscloud-gcp-alloydb-e2e; \
	  JAISCLOUD_SQL_DATA_PLANE=shared JAISCLOUD_ALLOYDB_EXECUTOR_MODE=docker \
	  JAISCLOUD_DOCKER_SOCKET=$(or $(JAISCLOUD_DOCKER_SOCKET),/var/run/docker.sock) \
	  JAISCLOUD_ALLOYDB_PORT=$(or $(ALLOYDB_E2E_PGPORT),55434) \
	    ./jaiscloud-gcp start --port 18080 --grpc-port 18081 --data-dir /tmp/jaiscloud-gcp-alloydb-e2e > /tmp/jaiscloud-gcp-alloydb-e2e.log 2>&1 & \
	  pid=$$!; \
	  cleanup() { kill "$$pid" 2>/dev/null || true; wait "$$pid" 2>/dev/null || true; }; \
	  trap cleanup EXIT INT TERM; \
	  n=0; until curl -sf http://127.0.0.1:18080/_jaiscloud/health >/dev/null 2>&1; do \
	    n=$$((n+1)); if [ $$n -ge 60 ]; then echo "ERROR: jaiscloud-gcp not healthy"; cat /tmp/jaiscloud-gcp-alloydb-e2e.log; exit 1; fi; sleep 1; \
	  done; \
	  JAISCLOUD_GCP_ENDPOINT=http://127.0.0.1:18080 ALLOYDB_E2E_PORT=$(or $(ALLOYDB_E2E_PGPORT),55434) ALLOYDB_E2E_HOST=127.0.0.1 \
	    go test -v -count=1 -tags alloydb_dataplane_e2e -run TestAlloyDBDataPlaneE2E -timeout 10m ./tests/integration/gcp/
