# JaisCloud

<p align="center">
  <img src="docs/images/jaiscloud-hero.png" alt="JaisCloud — AI Agent to multi-cloud (AWS, Azure, GCP) emulation" width="100%"/>
</p>

> **Early Development Notice**
> JaisCloud is under active development. While core services are functional and tested, some operations may have incomplete implementations, behavioural differences from the real cloud APIs, or known bugs. If you encounter an issue, please [open a GitHub issue](https://github.com/jaisrajms/jaiscloud/issues) with a minimal reproduction — your report directly shapes what gets fixed next.

**JaisCloud — free, open-source cloud emulators for developers and CI. One self-contained binary per cloud. Runs anywhere: laptop, CI, or Kubernetes.**

JaisCloud emulates real cloud APIs so you can test cloud applications locally without touching real cloud infrastructure. It implements the exact wire protocols — no SDK shims, no proxy rewrites — so your existing code works against JaisCloud unmodified. AWS is the reference implementation, an open-source AWS emulator with zero runtime dependencies; GCP ships from `v0.1.1` (REST and gRPC, official Google clients); Azure is in the pipeline.

**One binary per cloud.** Each binary is fully self-contained. There is no `--cloud` flag. This page covers the AWS binary — the GCP binary has its own guide, [README-GCP.md](README-GCP.md).

| Cloud | Binary | Status |
|---|---|---|
| AWS | `jaiscloud-aws` | Released — 18 full, 17 metadata-only and 2 limited services (see [Supported AWS Services](#supported-aws-services)) |
| Azure | `jaiscloud-azure` | In pipeline |
| GCP | `jaiscloud-gcp` | Released from `v0.1.1` — 28 services over REST and gRPC, see the [GCP guide](README-GCP.md#supported-gcp-services) |

---

## Why JaisCloud

Every feature below is in the free, Apache-2.0 build of each binary. There is no paid tier, license key or usage limit.

| Feature | AWS (`jaiscloud-aws`) | GCP (`jaiscloud-gcp`) | Where it lives |
|---|---|---|---|
| Real wire protocols, unmodified official SDKs | Query/XML, JSON/Target, REST/XML, REST/JSON | REST/JSON and native gRPC | `internal/aws/adapter`, `internal/gcp/adapter`, `internal/gcp/transport` |
| Persistence | Memory + `state.json` every 30s, PostgreSQL (`--dsn`), or `--ephemeral` | Same | `internal/config/config.go`, `internal/persistence` |
| Export / import and named snapshots | Yes | Yes | `export`, `import`, `snapshot` commands; `/_jaiscloud/export`, `/_jaiscloud/snapshot*` |
| Time control | `/_jaiscloud/clock` (fixed, offset, real); `--deterministic` start; opt-in [virtual time](#virtual-time-opt-in) from an external source | Same | `internal/clock`, `internal/admin`, `internal/virtualtime` |
| Run time-based work on demand | DynamoDB TTL sweep, EventBridge schedules, CloudWatch alarm evaluation, Firehose flush | Cloud Scheduler, Cloud Tasks, Cloud Monitoring alert policies | [Time control](#time-control-and-deterministic-tests) |
| Fault injection | Through a plugin `before` hook (no built-in injector) | Built-in throttle/fault injector (`JAISCLOUD_GCP_THROTTLE`, `/_jaiscloud/throttle`) plus plugins | [Fault injection](#fault-injection) |
| Plugins | Override, rewrite or audit any action; add new actions to an existing service | Same, over REST and gRPC; add whole new REST services | [docs/PLUGINS.md](docs/PLUGINS.md) |
| Real containers | Lambda, EMR and EMR on EKS Spark (Docker or Kubernetes executor) | Cloud Functions, Cloud Run, Dataproc Spark (Docker or Kubernetes executor) | `internal/executor`, `JAISCLOUD_EXECUTOR_MODE` |
| Multi-tenant state | Per-account and per-region isolation | Per-project isolation | [Multi-Account Support](#multi-account-support) |
| Built-in web console | Browse and manage 28 AWS services, switch accounts, CloudWatch views (`--ui`) | Pages for Storage, Pub/Sub, Firestore, BigQuery, IAM, KMS, Secret Manager and more (`--ui`) | `ui/`, embedded in release binaries and images |
| Console admin page | Clock control, reset, export / import and named snapshots from the browser | Same | `ui/src/admin/AdminPanel.tsx` |
| Prometheus metrics | `--metrics` | `--metrics` | `/metrics` |
| Kubernetes deployment | Yes | Yes | `deploy/`, [DEVELOPER_GUIDE.md](DEVELOPER_GUIDE.md#setup-3--jaiscloud-on-kubernetes) |

Limits are documented, not hidden: metadata-only services store and return resources but run nothing, and each cloud's guide lists its known deviations ([AWS service tiers](DEVELOPER_GUIDE.md#implementation-tiers), [GCP known limitations](README-GCP.md#known-limitations)).

---

## Key Features

### Portable State Snapshots

JaisCloud can export its complete state to a single gzip tarball and restore it on any other instance — a colleague's laptop, a CI runner, a staging environment. Every account, every region, every resource type in one file.

**For development teams:**
- Capture a production-like baseline once and share the tarball across the team — no per-developer setup scripts
- Reproduce a bug exactly: export the state right before the failure, attach the file to the ticket, and anyone can reproduce it with one command
- Seed fresh environments from a known-good snapshot instead of running fixture scripts from scratch

**For CI/CD pipelines:**
- Import a pre-seeded snapshot at pipeline start instead of rebuilding state on every run
- Use named snapshots to revert to a clean baseline between test suites without restarting the emulator
- Snapshot files travel with your repo or as CI artifacts — no shared state server required

```bash
# Capture full emulator state
jaiscloud-aws export -o baseline.tar.gz

# Restore on any machine in any environment
jaiscloud-aws import -i baseline.tar.gz

# Named snapshots for fine-grained test control
jaiscloud-aws snapshot create --name before-migration
# ... run tests that mutate state ...
jaiscloud-aws snapshot revert before-migration
```

The snapshot format is an open versioned JSON envelope inside a standard gzip tarball — no proprietary format, no lock-in. Works in every mode: memory, file-backed, and PostgreSQL. **No subscription, no license key, no usage limit.**

---

### Real Spark / EMR Execution

In Docker or Kubernetes executor mode, JaisCloud runs the Spark job for real instead of returning an instant "job completed" (the default mock executor completes steps instantly).

In Kubernetes or Docker executor mode, submitting an EMR job causes JaisCloud to:

1. Build the Spark driver and executor spec using the same topology as AWS EMR on EKS
2. Submit a real `batch/v1 Job` to your local Kubernetes cluster (Docker Desktop, Minikube, or any cluster), or a Docker container in Docker mode
3. Stream logs and propagate real state transitions — `PENDING → RUNNING → COMPLETED / FAILED` — at the same granularity as AWS

**What this unlocks:**
- Run the exact PySpark or Scala job you'd submit to AWS EMR against a local cluster — catch serialization bugs, memory pressure, and dependency conflicts before they reach CI
- Write Functional Integration Tests that exercise the full Spark execution path, not a mock, and run them in any environment with a container runtime
- The JaisCloud endpoint is injected into the Spark driver pod at submission time, so jobs that read from S3 or write to DynamoDB work against the local emulator with zero code changes

```bash
# Start with Kubernetes executor
JAISCLOUD_EXECUTOR_MODE=k8s jaiscloud-aws start

# Submit an EMR on EKS job — JaisCloud submits a real K8s Job
aws emr-containers start-job-run \
  --virtual-cluster-id my-cluster \
  --execution-role-arn arn:aws:iam::000000000000:role/emr-role \
  --release-label emr-6.10.0-latest \
  --job-driver '{"sparkSubmitJobDriver":{"entryPoint":"s3://my-bucket/job.py","entryPointArguments":["--input","s3://my-bucket/data"]}}'

# Start with Docker executor (no Kubernetes required)
JAISCLOUD_EXECUTOR_MODE=docker jaiscloud-aws start
```

---

### Time Control and Deterministic Tests

Freeze or shift the emulator clock, then trigger time-based work synchronously instead of waiting for it.
See [Time control and deterministic tests](#time-control-and-deterministic-tests).

### Built-in Web Console

Each binary embeds a browser console, so you can see and change emulated resources without a CLI or a
separate tool: `jaiscloud-aws start --ui` (or `jaiscloud-gcp start --ui`) and open `http://localhost:4567/ui/`.
Its admin page sets the clock, resets state, exports and imports it, and manages named snapshots. Release
binaries and Docker images include it. See [UI Console](#ui-console).

### Plugins and Fault Injection

Change how a running emulator answers calls, add actions it does not have yet, or make chosen calls fail
on purpose to test retries. See [Plugins](#plugins) and [Fault injection](#fault-injection).

---

## Supported AWS Services

These are the AWS surfaces. The GCP services and their per-transport tiers are in [README-GCP.md](README-GCP.md#supported-gcp-services).

### Full implementations

These services implement real business logic and pass the AWS SDK integration test suite.

| Service |
|---------|
| Amazon S3 |
| Amazon SQS |
| Amazon DynamoDB + Streams |
| Amazon SNS |
| Amazon EventBridge |
| AWS IAM + STS |
| AWS Lambda |
| AWS Glue Data Catalog |
| Amazon Kinesis |
| Amazon EMR (on EC2) |
| Amazon EMR on EKS |
| AWS KMS |
| AWS Secrets Manager |
| AWS SSM Parameter Store |
| AWS API Gateway (REST) |
| AWS CloudFormation |
| Amazon CloudWatch + Logs |
| AWS Step Functions |

### Metadata-only

These services implement the full wire protocol and resource CRUD but have no execution engine.

EC2 · Route 53 · RDS · ElastiCache · ECS · EKS · ELBv2 · ECR · ACM · Kinesis Firehose · AWS Config · Resource Groups · Resource Groups Tagging API · CloudFront · Redshift · Athena · AWS Backup

ECR has one exception: with `--dsn` and `JAISCLOUD_EXECUTOR_MODE=k8s` it starts a real `registry:2` in the cluster and proxies image push and pull to it (`internal/aws/provider/ecr/registry_proxy.go`); otherwise it is metadata-only.

AWS Backup is control-plane only: vaults, plans, selections, access policies, notifications, lock configuration and tags are stored and returned, but no recovery points are created and no backup jobs run.

### Limited

SES · Cognito (User Pools + Identity Pools) — a subset of operations

For per-operation coverage details see the [Developer Guide](DEVELOPER_GUIDE.md).

---

## Quick Start

Three steps: install, start, connect.

### 1. Install

```bash
# macOS
brew tap jaisrajms/homebrew-tap && brew install --cask jaiscloud-aws

# Docker (any platform)
docker pull jaisraj/jaiscloud-aws:latest

# Or download a pre-built binary from the Releases page (no Go required)
```

Full installation options are in the [Install](#install) section below.

### 2. Start

```bash
jaiscloud-aws start
# Listening on http://localhost:4566
```

### 3. Connect

```bash
# Set once — every AWS CLI call routes to JaisCloud automatically
export AWS_ENDPOINT_URL=http://localhost:4566
export AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test

aws s3 mb s3://my-bucket
aws sqs create-queue --queue-name my-queue
aws dynamodb list-tables
```

---

## Install

### Homebrew (macOS)

```bash
brew tap jaisrajms/homebrew-tap
brew install --cask jaiscloud-aws
jaiscloud-aws start
```

### Scoop (Windows)

```powershell
scoop bucket add jaiscloud https://github.com/jaisrajms/scoop-jaiscloud
scoop install jaiscloud-aws
jaiscloud-aws start
```

### Download binary (all platforms — no Go required)

Pre-built binaries are published on the [GitHub Releases page](https://github.com/jaisrajms/jaiscloud/releases).

| Platform | Download |
|----------|----------|
| macOS arm64 (Apple Silicon) | `jaiscloud-aws_<version>_darwin_arm64.tar.gz` |
| macOS amd64 (Intel) | `jaiscloud-aws_<version>_darwin_amd64.tar.gz` |
| Linux amd64 | `jaiscloud-aws_<version>_linux_amd64.tar.gz` · `.deb` · `.rpm` |
| Linux arm64 | `jaiscloud-aws_<version>_linux_arm64.tar.gz` · `.deb` · `.rpm` |
| Windows amd64 | `jaiscloud-aws_<version>_windows_amd64.zip` |
| Windows arm64 | `jaiscloud-aws_<version>_windows_arm64.zip` |

```bash
# Replace VERSION with the release version (e.g. 0.1.0) from the Releases page above.

# macOS arm64 (Apple Silicon)
curl -LO https://github.com/jaisrajms/jaiscloud/releases/download/vVERSION/jaiscloud-aws_VERSION_darwin_arm64.tar.gz
tar -xzf jaiscloud-aws_VERSION_darwin_arm64.tar.gz
sudo mv jaiscloud-aws /usr/local/bin/
jaiscloud-aws start

# Linux amd64 (Debian/Ubuntu)
curl -LO https://github.com/jaisrajms/jaiscloud/releases/download/vVERSION/jaiscloud-aws_VERSION_linux_amd64.deb
sudo dpkg -i jaiscloud-aws_VERSION_linux_amd64.deb
jaiscloud-aws start
```

A `checksums.txt` is published alongside every release for verification.

### Docker

```bash
docker run -p 4566:4566 jaisraj/jaiscloud-aws:latest
```

### Docker Compose (with Postgres persistence)

```bash
make up-docker    # starts Postgres + JaisCloud
make down-docker
```

### Kubernetes (AWS and GCP substrates)

Both emulators can run as separate substrates in one cluster, each in its own
namespace so deleting or resetting one never destroys the other's state:

| namespace | contents |
|---|---|
| `jaiscloud` | AWS emulator (`:4566`), its blob + state PVCs and DSN secret |
| `jaiscloud-gcp` | GCP emulator (REST `:8080`, gRPC `:8081`, Hive Metastore `:9083`…), its blob + state PVCs and DSN secret |
| `jaiscloud-data` | one PostgreSQL server, `postgres-pvc`, databases `jaiscloud` (AWS) and `jaiscloud_gcp` (GCP) |

```bash
make up-k8s          # AWS: namespace-data + postgres + namespace-aws + rbac-shared + rbac-aws + jaiscloud.yaml
make up-k8s-gcp       # GCP: jaiscloud-gcp.yaml (+ creates the jaiscloud_gcp database)

./deploy/deploy.sh --reset      # AWS only: drops the `jaiscloud` database + AWS namespace/PVC
./deploy/deploy.sh --gcp-reset  # GCP only: drops `jaiscloud_gcp` + the GCP blobs PVC
```

Driving this with an LLM agent or a script? Start with
[`docs/gcp/integration/AGENTS.md`](docs/gcp/integration/AGENTS.md) and
`./deploy/deploy.sh --check --json` (read-only state + next safe step); the
binaries carry the same guide (`jaiscloud-gcp agent-guide`, `--json`,
`--emit DIR`), and `llms.txt` points at the canonical docs.

Both resets are **database-scoped**: `jaiscloud-data`, `postgres-pvc` and the
other substrate always survive. Upgrading a single-namespace install in place
needs a one-time `./deploy/deploy.sh --migrate-store` (the Postgres PVC is
namespace-scoped, so it is not reused implicitly). Full namespace/identity
details are in the
[Developer Guide](DEVELOPER_GUIDE.md#setup-3--jaiscloud-on-kubernetes); the
optional Istio front door that routes the real cloud hostnames into the two
substrates is documented in [README-GCP.md](README-GCP.md#kubernetes-and-the-istio-front-door).

The standalone-binary and Docker paths above are unchanged: no cluster, no mesh
and no Postgres are required, and every executor defaults to `mock`.

### Build from source (requires Go 1.27+)

```bash
go build -o jaiscloud-aws ./cmd/jaiscloud-aws/
./jaiscloud-aws start
```

### Other clouds (GCP)

Every release from `v0.1.1` publishes `jaiscloud-gcp` from the same tag, as archives, `.deb`/`.rpm`, a Homebrew cask, a Scoop manifest and a container image. It listens on **8080** (REST/admin), **8081** (gRPC) and **4567** (console with `--ui`).

```bash
# macOS
brew tap jaisrajms/homebrew-tap && brew install --cask jaiscloud-gcp

# Windows
scoop bucket add jaiscloud https://github.com/jaisrajms/scoop-jaiscloud
scoop install jaiscloud-gcp

# Docker (REST + gRPC)
docker run --rm -p 8080:8080 -p 8081:8081 jaisraj/jaiscloud-gcp:latest
```

Full download table, client setup and known limitations: [README-GCP.md](README-GCP.md#install).

---

## Connect your AWS SDK

Point any SDK at `http://localhost:4566` with dummy credentials — no code changes required.

### AWS CLI

The simplest approach is to set `AWS_ENDPOINT_URL` in your environment. Every AWS CLI and SDK call then routes to JaisCloud automatically with no per-call flags.

```bash
export AWS_ENDPOINT_URL=http://localhost:4566
export AWS_REGION=us-east-1
export AWS_ACCESS_KEY_ID=test
export AWS_SECRET_ACCESS_KEY=test

aws s3 mb s3://my-bucket
aws sqs create-queue --queue-name my-queue
aws dynamodb list-tables
```

Or pass `--endpoint-url` per call:

```bash
aws --endpoint-url http://localhost:4566 s3 mb s3://my-bucket
```

### Go (aws-sdk-go-v2)

```go
cfg, _ := config.LoadDefaultConfig(ctx,
    config.WithRegion("us-east-1"),
    config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")),
)
s3Client := s3.NewFromConfig(cfg, func(o *s3.Options) {
    o.BaseEndpoint = aws.String("http://localhost:4566")
    o.UsePathStyle = true
})
```

### Python (boto3)

```python
import boto3
client = boto3.client(
    "s3",
    endpoint_url="http://localhost:4566",
    region_name="us-east-1",
    aws_access_key_id="test",
    aws_secret_access_key="test",
)
```

### Node.js (aws-sdk v3)

```javascript
import { S3Client } from "@aws-sdk/client-s3";
const client = new S3Client({
  endpoint: "http://localhost:4566",
  region: "us-east-1",
  credentials: { accessKeyId: "test", secretAccessKey: "test" },
  forcePathStyle: true,
});
```

---

## Running in CI/CD

### GitHub Actions

Use the JaisCloud Docker image as a service container. The health check endpoint (`/_jaiscloud/health`) lets you wait for the emulator to be ready before running tests.

```yaml
jobs:
  test:
    runs-on: ubuntu-latest
    services:
      jaiscloud:
        image: jaisraj/jaiscloud-aws:latest
        ports:
          - 4566:4566
        env:
          JAISCLOUD_EPHEMERAL: "true"

    steps:
      - uses: actions/checkout@v4

      - name: Wait for JaisCloud
        run: |
          until curl -sf http://localhost:4566/_jaiscloud/health; do
            echo "waiting for JaisCloud..."; sleep 1
          done

      - name: Run tests
        env:
          AWS_ENDPOINT_URL: http://localhost:4566
          AWS_REGION: us-east-1
          AWS_ACCESS_KEY_ID: test
          AWS_SECRET_ACCESS_KEY: test
        run: go test ./...
```

### Docker Compose

Add JaisCloud as a dependency in your `docker-compose.yml`:

```yaml
services:
  jaiscloud:
    image: jaisraj/jaiscloud-aws:latest
    ports:
      - "4566:4566"
    environment:
      JAISCLOUD_EPHEMERAL: "true"
    healthcheck:
      test: ["CMD", "curl", "-sf", "http://localhost:4566/_jaiscloud/health"]
      interval: 2s
      timeout: 5s
      retries: 15

  your-app:
    build: .
    depends_on:
      jaiscloud:
        condition: service_healthy
    environment:
      AWS_ENDPOINT_URL: http://jaiscloud:4566
      AWS_REGION: us-east-1
      AWS_ACCESS_KEY_ID: test
      AWS_SECRET_ACCESS_KEY: test
```

### Reset state between tests

Call the reset endpoint between test runs to start with a clean slate:

```bash
curl -X POST http://localhost:4566/_jaiscloud/reset
```

In Go:
```go
func resetState(t *testing.T) {
    t.Helper()
    resp, err := http.Post("http://localhost:4566/_jaiscloud/reset", "", nil)
    require.NoError(t, err)
    require.Equal(t, http.StatusOK, resp.StatusCode)
}
```

The GCP binary drops into the same service-container pattern: image `jaisraj/jaiscloud-gcp` (or `ghcr.io/jaisrajms/jaiscloud-gcp`), ports `8080` REST/`8081` gRPC, health at `http://localhost:8080/_jaiscloud/health`, and the usual `*_EMULATOR_HOST` variables for the official Google clients — see [README-GCP.md](README-GCP.md).

---

## Configuration

The most common flags — all have an equivalent `JAISCLOUD_*` env var. The names are shared by both binaries; defaults differ per cloud (the GCP binary listens on `8080`/`8081` and keys state by project instead of account/region — see [README-GCP.md](README-GCP.md#configuration)).

| Flag | Env var | Default | Description |
|---|---|---|---|
| `--port` | `JAISCLOUD_PORT` | `4566` | Listen port |
| `--https-port` | `JAISCLOUD_HTTPS_PORT` | `443` | TLS listener port; `0` disables the HTTPS listener (for example when a TLS-terminating sidecar owns `:443`) |
| `--dsn` | `JAISCLOUD_DSN` | — | PostgreSQL DSN; when set all state is stored in PostgreSQL |
| `--ephemeral` | `JAISCLOUD_EPHEMERAL` | `false` | Disable all persistence — state is lost on exit (CI / unit tests) |
| `--data-dir` | `JAISCLOUD_DATA_DIR` | `~/.jaiscloud/jaiscloud-aws` | Directory for state.json saves and named snapshots |
| — | `JAISCLOUD_REGION` | `us-east-1` | AWS region reported in responses (env var only) |
| — | `JAISCLOUD_ACCOUNT_ID` | `000000000000` | Default AWS account ID in ARNs (env var only) |
| `--log-level` | `JAISCLOUD_LOG_LEVEL` | `info` | `debug` / `info` / `warn` / `error` |
| `--metrics` | `JAISCLOUD_METRICS` | `false` | Expose Prometheus metrics at `/metrics` |
| `--executor-mode` | `JAISCLOUD_EXECUTOR_MODE` | — | `mock` / `docker` / `k8s` for Lambda and EMR |
| `--spark-job-ttl` | `JAISCLOUD_SPARK_JOB_TTL` | `1h` | Retention for finished Spark k8s Jobs and driver pods (`0` disables) |
| `--fresh-start` | `JAISCLOUD_FRESH_START` | `false` | Skip loading `state.json` on startup |
| `--deterministic` | `JAISCLOUD_DETERMINISTIC` | `false` | Seeded random source and a fixed starting time (with `--seed`, `--time`, `--time-mode frozen\|offset`) |
| `--plugin` | `JAISCLOUD_PLUGINS` | — | Load a plugin (repeatable); see [docs/PLUGINS.md](docs/PLUGINS.md#configuration) |
| `--aws-validate-signatures` | `JAISCLOUD_AWS_VALIDATE_SIGNATURES` | `false` | Verify AWS SigV4 request signatures (authentication only) |
| `--aws-iam-enforcement` | `JAISCLOUD_AWS_IAM_ENFORCEMENT` | `false` | Evaluate IAM policies and deny unauthorized AWS requests |
| `--aws-iam-soft-mode` | `JAISCLOUD_AWS_IAM_SOFT_MODE` | `false` | With enforcement enabled, log would-be denials without denying requests |
| `--aws-iam-seed-deployer` | `JAISCLOUD_AWS_IAM_SEED_DEPLOYER` | `false` | Seed the documented local `jaiscloud-deployer` user/key with AdministratorAccess at startup |
| `--ui` | — | `false` | Serve the console on `--ui-port` (default `4567`) |

**AWS auth flags** — all four flags above default to `false`; enabling enforcement alone does not verify signatures, and soft mode requires enforcement. See [docs/aws/iam-enforcement.md](docs/aws/iam-enforcement.md) for precedence, supported policies/conditions, error envelopes, deployer seed credentials, limitations, and how to run the enforcement acceptance suite.

**Default (no flags)** — state lives in memory and is saved to `state.json` in `--data-dir` every 30 seconds (`JAISCLOUD_SNAPSHOT_INTERVAL`). Survives restarts. No external dependencies.

**`--dsn`** — all state is stored in PostgreSQL. Required for multi-instance or production deployments. `--data-dir` is still used for named snapshots.

**`--ephemeral`** — purely in-memory with no disk writes. State is lost on exit. Intended for CI pipelines, unit tests, and throw-away runs. Mutually exclusive with `--dsn`.

```bash
# Default: state saved to ~/.jaiscloud/jaiscloud-aws/state.json, survives restarts
jaiscloud-aws start

# Explicit data directory for state.json saves and named snapshots
jaiscloud-aws start --data-dir /var/lib/jaiscloud

# Postgres-backed: all state in PostgreSQL
jaiscloud-aws start --dsn "postgres://user:pass@localhost:5433/jaiscloud"

# Ephemeral: no persistence, clean slate on every start (CI / tests)
jaiscloud-aws start --ephemeral
```

For the full configuration reference including Kubernetes, Spark, and platform options see the [Developer Guide](DEVELOPER_GUIDE.md).

---

## CLI Reference

The same verbs exist on `jaiscloud-gcp`, with GCP-specific flags (`--grpc-port`, `--transports`, `--hms-port`, `--gcp-metadata`) and a `projects` command; see [README-GCP.md](README-GCP.md#cli-reference).

```bash
jaiscloud-aws start                             # start the emulator
jaiscloud-aws version                           # print version, commit, build date
jaiscloud-aws env                               # print effective config as env vars
jaiscloud-aws doctor                            # verify the emulator is reachable
jaiscloud-aws reset                             # wipe all state
jaiscloud-aws reset --service sqs               # wipe one service's state
jaiscloud-aws reset --services sqs,sns           # wipe several services
jaiscloud-aws export -o snapshot.tar.gz        # save full state to a snapshot tarball
jaiscloud-aws import -i snapshot.tar.gz        # restore state from a snapshot tarball
jaiscloud-aws snapshot create --name <name>    # create a named on-disk snapshot
jaiscloud-aws snapshot list                    # list all named snapshots
jaiscloud-aws snapshot revert <name>           # revert to a named snapshot
jaiscloud-aws snapshot delete <name> --yes     # delete a named snapshot
jaiscloud-aws snapshot inspect <name>          # show snapshot metadata
jaiscloud-aws agent-guide                       # integration brief for an LLM agent (--json, --emit DIR)
```

---

## Plugins

Change how a running emulator answers calls without forking it: audit or rewrite requests, replace one
action or a whole service, and keep plugin state in JaisCloud's own stores so `reset`, `export` / `import`,
snapshots and the frozen clock cover it. A plugin is either a small HTTP/JSON process (any language, works
with every release) or Go code loaded into the emulator itself (**in-process**, for wrapping the built-in
and answering with streams). The Go SDK is in [sdk/README.md](sdk/README.md).

```bash
(cd sdk && go run ./examples/audit) &              # a plugin listening on 127.0.0.1:9100
jaiscloud-aws start --plugin http://127.0.0.1:9100
```

An in-process plugin needs an emulator built with cgo (linux or darwin) and a plugin built to match it:

```bash
make build-plugins-aws                        # jaiscloud-aws-plugins (or build-plugins-gcp)
make plugin-example OUT=inprocess.so          # sdk/examples/inprocess, built to match
./jaiscloud-aws-plugins start --plugin so:$PWD/inprocess.so
```

The same `.so` serves AWS and GCP; the example wraps SQS `SendMessage` and Pub/Sub publish with `Next`,
answers an S3 read with a stream, and keeps state in memory that `reset` and `export` / `import` cover.
`docker build -f Dockerfile.plugins .` builds the matching container image.

If a plugin overrides a key, every caller uses it: client requests, one service calling another
(SNS to SQS, pollers, executors), Step Functions, CloudFormation, the console and, on GCP, gRPC. With no
plugin configured nothing changes.

**Limitations.**

- Plugins are loaded at startup only (no hot reload). The SDK is experimental (ABI 1).
- A plugin can add **new actions** to an existing service on both clouds (a `replace` route on `*`). Adding a
  **whole new service** with its own paths works on GCP over REST only; the AWS binary refuses a plugin that
  declares a service.
- An out-of-process plugin sees everything as JSON, so it can observe but not replace a binary stream (for
  example a wire S3 `GetObject` body), and requests and responses over 32 MiB are refused. An in-process
  plugin has neither limit.
- An in-process plugin needs a cgo build of the emulator (linux or darwin; the release archives and images
  are static and cannot load one), must be built with the same Go release, `-trimpath` and SDK source, and
  shares the emulator's process: a panic in a goroutine it starts stops the emulator. No release artifact
  for the cgo build is published yet.
- A failing out-of-process plugin is never bypassed: its keys answer `503 PluginUnavailable` until it is back.
- Out-of-process plugin requests disable keep-alive reuse, and after a plugin restart only proven pre-delivery
  failures (dial errors or Go's exact `server closed idle connection` rejection) are retried. Generic EOF,
  unexpected EOF, connection reset, broken pipe, non-2xx responses, and protocol errors are not retried because
  the plugin may already have applied the request—surfacing an error instead of duplicating a mutating effect.
  This is covered by `internal/pluginhost/retry_test.go`.
- A plugin that replaces a service also owns that service's background behaviour (expiry, schedules,
  alarms); the test-hook endpoints send it a `tick:<service>` event.
- GCP gRPC: RPCs with no REST twin (Cloud Storage v2, Pub/Sub `StreamingPull`, Firestore `Listen`/`Write`
  and others) cannot be intercepted, and streaming RPCs are checked once, at stream open.
- GCP console: with a plugin in the path the console shows the REST rendering of a resource.

Full guide, diagrams and the complete limitation list: [docs/PLUGINS.md](docs/PLUGINS.md).

**What teams use plugins for**

- **Override an API** — answer one action (or a whole service) with your own logic, or patch requests and
  responses in flight.
- **Try an API before the emulator has it** — add an action (both clouds) or a REST service (GCP) so a client
  team can build against it early. `sdk/examples/audit` adds an `AcmeAuditCount` action to SQS;
  `sdk/examples/gcp-widgets` adds a `widgets` service to the GCP binary.
- **Inject faults** — a `before` hook can refuse chosen calls with an error, which is how you test retries on
  AWS. See [Fault injection](#fault-injection).

---

## Time control and deterministic tests

Business timestamps (creation times, expiry, schedules) come from the emulator clock, which a test can set
over HTTP. Both binaries serve the same endpoint (`internal/admin`, `internal/clock`):

```bash
# Freeze time
curl -X POST localhost:4566/_jaiscloud/clock -d '{"mode":"fixed","time":"2030-01-01T00:00:00Z"}'
# Run from a chosen start time, advancing in real time
curl -X POST localhost:4566/_jaiscloud/clock -d '{"mode":"offset","time":"2030-01-01T00:00:00Z"}'
# Back to the wall clock
curl -X POST localhost:4566/_jaiscloud/clock -d '{"mode":"real"}'
curl localhost:4566/_jaiscloud/clock          # {"mode":"...","time":"..."}
```

To start that way, use `start --deterministic --time 2030-01-01T00:00:00Z --time-mode frozen --seed 42`
(`--seed` also seeds the emulator's random source).

Background engines run on real timers, so moving the clock does not wake them. These endpoints run one
pass synchronously against the current emulator time:

| Endpoint | Binary | What it runs |
|---|---|---|
| `POST /_jaiscloud/ttl-sweep` | AWS | DynamoDB TTL expiry |
| `POST /_jaiscloud/eb-tick` | AWS | EventBridge scheduled rules |
| `POST /_jaiscloud/cw-evaluate` | AWS | CloudWatch alarm evaluation |
| `POST /_jaiscloud/firehose/flush` | AWS | Firehose buffer flush |
| `POST /_jaiscloud/scheduler-tick` | GCP | Cloud Scheduler due jobs |
| `POST /_jaiscloud/tasks-tick` | GCP | Cloud Tasks due tasks |
| `POST /_jaiscloud/monitoring-tick` | GCP | Cloud Monitoring alert policies |

A plugin that replaces a service receives a `tick:<service>` event from these endpoints, so it can run the
same background work.

---

## Virtual time (opt-in)

Virtual time is **off by default** and requires explicit configuration. Without opt-in, JaisCloud uses real
time exactly as before, makes no outbound connection to a time source, and does not expose
`/_jaiscloud/ready` or virtual fields in `/_jaiscloud/health`/`/_jaiscloud/doctor`. Repository tests cover
default zero-outbound behavior and golden default diagnostics (`internal/config/virtualtime_test.go`,
`internal/gateway/virtualtime_process_test.go`). Both binaries share the opt-in contract.

When opted in, JaisCloud consumes an external virtual-time source (protocol `1.0.0`,
[`docs/virtual-time-protocol.md`](docs/virtual-time-protocol.md)) and runs emulator-owned scheduled/time-triggered
work through the slot/ack/quiescence lifecycle. See
[`docs/virtual-time-integration.md`](docs/virtual-time-integration.md) for roles, workflow, and evidence
boundaries, and [`docs/virtual-time-coverage.md`](docs/virtual-time-coverage.md) for the audited timer/clock
inventory and no-bypass manifest.

**Opt-in configuration.** Explicit virtual-time values are conflict-fatal across CLI / env / config-file layers
(differing values fail startup with `VirtualTimeConfigConflict`; agreeing values are accepted). Non-virtual
settings keep normal precedence.

| Setting | CLI / env | Virtual mode |
|---|---|---|
| Time mode | `--time-mode virtual` / `JAISCLOUD_TIME_MODE=virtual` | explicit opt-in; unknown modes fail startup; fixed/offset time and `--deterministic` are invalid with virtual mode |
| Source URL | `--time-source-url` / `JAISCLOUD_TIME_SOURCE_URL` | required absolute `http`/`https` URL, host present, no userinfo/fragment/secret query; URL presence alone never activates virtual mode |
| Auth | `JAISCLOUD_TIME_SOURCE_TOKEN` or `..._TOKEN_FILE`; mTLS `..._CA_FILE`, `..._CLIENT_CERT_FILE`, `..._CLIENT_KEY_FILE` | token/file mutually exclusive and files readable; non-loopback requires verified HTTPS; loopback HTTP only with `JAISCLOUD_TIME_ALLOW_INSECURE_LOOPBACK=true` |
| World / participant | `JAISCLOUD_TIME_WORLD`, `JAISCLOUD_TIME_PARTICIPANT_ID` | world required explicitly; participant is a stable persisted UUID or explicit (explicit required with `--ephemeral`); must match source auth principal |
| Protocol / handshake | `JAISCLOUD_TIME_PROTOCOL_VERSION` (default `1.0.0`), `--time-connect-timeout` / `JAISCLOUD_TIME_CONNECT_TIMEOUT` (default `10s`) | unsupported protocol/auth/world/participant/limits fail startup; bounded connect timeout exits non-zero |
| Reconnect | `JAISCLOUD_TIME_RECONNECT_{BASE,MULTIPLIER,CAP,MAX_ATTEMPTS,JITTER}` | defaults 500ms base, ×2, 30s cap, 8 attempts, 0–20% jitter; bounded real-time backoff with injectable RNG in tests |

Startup in virtual mode serves only a temporary status/control listener while `connecting` (no business
traffic) and exits non-zero if attach cannot become healthy (`VirtualTimeConnectFailed`). There is **no fallback
to real time**.

**Failure and status semantics.**

- States are `connecting`, `healthy_idle`, `healthy_active` (slot/advance), `degraded/reconnecting`, `lost`
  (unrecoverable), and `incomplete` (aborted slot/quiescence failure). `GET /_jaiscloud/ready` exists only in
  virtual mode: `200` only at healthy idle, otherwise a typed `503` envelope.
- During a slot/advance, all cloud API business routes (including reads and lazy checks) return typed `503`
  errors (`VirtualTimeAdvanceInProgress`/`VirtualTimeBarrierActive`/`VirtualTimeUnavailable`/`VirtualTimeIncomplete`).
  Only `GET /_jaiscloud/health`, `/_jaiscloud/ready`, `/_jaiscloud/doctor`, and `/_jaiscloud/clock` remain
  status-only allowlisted.
- Clock writes (`POST /_jaiscloud/clock`), per-engine tick endpoints, and plugin clock writers are rejected in
  virtual mode (`409 VirtualTimeManaged`; plugin `TrySetGlobalClock` gets `ErrVirtualTimeManaged`, legacy
  `SetGlobalClock` is a no-op). `GET /_jaiscloud/clock` returns status only.
- Lifecycle operations are participant-scoped and barrier-protected at healthy idle/quiescence: `reset`
  (rejects scoped `?account/region/service(s)` resets, gets a new incarnation, preserves epoch/committed time/mode),
  `import`/snapshot revert (validates sanitized `virtual-time.json` metadata, rejects past-due timers, restores
  atomically and rolls back on failure), `export`/named snapshot create (read-only, sanitized metadata), startup
  `state.json` metadata preflight and gated snapshot loop, and durable execution journal/session identity for
  restart. Exported metadata never contains auth tokens, TLS material, or lease tokens.
- `GET /_jaiscloud/doctor` adds a sanitized `virtual_time` section when virtual mode is configured:
  `m4_status` (`diagnostics-implemented`), mode, protocol version, source origin, world/participant/epoch/
  incarnation, state/health, slot phase, held/committed/visible/current time, attached, snapshot/last-applied
  sequence, pending timers with by-owner/by-kind counts, strictness, reconnect state, redacted failure/recovery,
  `clock_writers` (`virtual-time-managed`), `coverage_manifest_status` (`validated_projection`),
  `coverage_status` (`gaps_remain`), the manifest-derived `coverage_manifest` (`manifest_id`,
  `manifest_version`, counts, virtualized components, real-time exceptions, exclusions, `residual_gaps` for
  G-03/G-04/G-05/G-13/G-15/G-18 with `residual_gap_count: 6`, `unclassified_paths_status: "none"`,
  `unclassified_path_count: 0`) and `real_time_exceptions`, quiescence diagnostics (`ready_for_export` matches
  `ValidateExport` exactly and adds `export_blocked_code`/`export_blocked_reason` when blocked; boundary/tracker
  state, fenced/quiescent, pending tasks, poisoned/untracked), plus `warnings`, `errors`, and
  `recovery_instructions`. Repository/file paths are excluded from doctor JSON (`manifest_path`, per-entry
  `path`, and `unclassified_paths` are omitted; status/count is reported instead). Default-mode doctor output
  is golden-tested unchanged; M4 doctor state-matrix/default-golden/residual-gap tests are in
  `internal/admin/virtualtime_m4_test.go`, and the projection is pinned to
  `docs/virtual-time-guard-manifest.json` by `internal/config/virtualtime_coverage_test.go`.

**Coverage and limitations.**

- M2/M3 emulator timer conversion and lifecycle/security/performance work is implemented and tested for both
  binaries; `docs/virtual-time-guard-manifest.json` currently has **30 guarded packages**, **201 virtualized
  files**, **90 exceptions** (59 guard-mutation + 31 raw-time), and **4 allowed real-time files**, with **0
  unclassified** scheduling paths. `tools/virtualtimecheck` and its 7 tests pass.
- **Not implemented in JaisCloud / not claimed:** the external time source, production runtime adapter (e.g. a
  JVM/Quartz agent), and deployment wiring are companion-owned and will be built after analyzing the `jaiswork`
  implementation. Only the external Quartz microservice exists today; test-only contract doubles live under
  [`tests/virtualtime/`](tests/virtualtime/README.md) (mock authority, mock JVM agent, harness). The generic deployment
  contract and test-only Kubernetes validation kit are in
  [`docs/virtual-time-deployment-validation.md`](docs/virtual-time-deployment-validation.md) and
  [`tests/virtualtime/k8s/`](tests/virtualtime/k8s/README.md). No production companion/adapter compatibility is claimed.
- **Out of scope:** external database/server clocks (`NOW()`, server TTL), native/JNI or unwrapped clock reads,
  untracked async work, clustered/multi-instance Quartz behavior, and real network/compute/container waits
  (these remain real time, bounded, or report `incomplete`—never fast-forwarded or silently replaced by a
  real-clock fallback). Arbitrary non-idempotent external side effects are outside the at-least-once wake +
  idempotent-ack guarantee.
- **Pending M4 validation (not claimed):** the independent pre-existing Quartz service matrix (JDK/Quartz/JDBC,
  DST/timezone cron, misfires, sync/async completion, crash/restart persistence, real-time controls),
  Kubernetes/k3d deployment validation, emulator lifecycle/final acceptance measurements, and final
  conformance/adversarial PASS were not run here (no `QUARTZ_DIR`/`QUARTZ_CMD` supplied; k8s validation
  pending). See `tests/virtualtime/README.md` and `docs/virtual-time-coverage.md` §9.7.

---

## Fault injection

Use these to check that your code retries, backs off and stays idempotent. They are testing aids, not a
model of real cloud quotas.

**GCP — built-in throttle.** Set `JAISCLOUD_GCP_THROTTLE=rate|fault|both`, or arm it at runtime with
`POST /_jaiscloud/throttle` (read it back with `GET`). Matching REST and gRPC requests are refused before
dispatch with `429 RESOURCE_EXHAUSTED` (or `503 UNAVAILABLE`), a `Retry-After` header and a
`google.rpc.RetryInfo` detail. Modes: a per-project token bucket, or counters that fail the first N, every
Mth, or K consecutive matching requests. Code: `internal/gcp/throttle`. Settings:
[README-GCP.md](README-GCP.md#configuration).

**AWS — through a plugin.** The AWS binary has no built-in injector (`/_jaiscloud/throttle` answers `501`).
A plugin `before` hook can return an error for chosen calls instead:

```go
m := sdk.NewMux("acme-faults", "0.1.0")
var n atomic.Int64
m.Before("aws", "sqs", "SendMessage", func(ctx context.Context, c *sdk.Call) (sdk.Result, error) {
    if n.Add(1)%3 == 0 { // every third call fails
        return sdk.Result{Err: &sdk.Error{Code: "ThrottlingException", Message: "injected by acme-faults", Status: 400}}, nil
    }
    return sdk.Result{}, nil // the rest reach the built-in
})
```

The same pattern works on GCP for errors the throttle does not cover. More in
[docs/PLUGINS.md](docs/PLUGINS.md#fault-injection-recipe).

---

## Admin API

All endpoints are available at the emulator's base URL (default `http://localhost:4566`; `http://localhost:8080` for the GCP binary).

| Endpoint | Method | Description |
|---|---|---|
| `/_jaiscloud/health` | GET | `{"status":"ok"}` — liveness check |
| `/_jaiscloud/doctor` | GET | Emulator diagnostics (version, mode, instance ID, uptime; virtual mode adds a sanitized `virtual_time` section) |
| `/_jaiscloud/ready` | GET | Virtual-mode only: `200` at healthy idle, otherwise typed `503` |
| `/_jaiscloud/reset` | POST | Wipe all state |
| `/_jaiscloud/reset?account=X` | POST | Wipe all regions for account X |
| `/_jaiscloud/reset?account=X&region=Y` | POST | Wipe one (account, region) scope |
| `/_jaiscloud/reset?service=sqs` | POST | Wipe one service's state (control plane and data plane) |
| `/_jaiscloud/reset?services=sqs,sns` | POST | Wipe several services' state |
| `/_jaiscloud/export` | GET | Export full state as a gzip tarball (`Content-Type: application/gzip`) |
| `/_jaiscloud/import` | POST | Restore from a gzip tarball (`Content-Type: application/gzip`); `?dry_run=true` validates only |
| `/_jaiscloud/snapshot` | POST | Create a named snapshot (`{"name":"<n>","description":"<d>"}`) |
| `/_jaiscloud/snapshots` | GET | List all named snapshots |
| `/_jaiscloud/snapshot/{name}` | GET | Inspect snapshot metadata |
| `/_jaiscloud/snapshot/{name}/revert` | POST | Revert to a named snapshot |
| `/_jaiscloud/snapshot/{name}` | DELETE | Delete a named snapshot (`?yes=true` required) |
| `/_jaiscloud/clock` | GET | Return current clock state `{"mode","time"}` |
| `/_jaiscloud/clock` | POST | Set clock: `{"mode":"fixed","time":"..."}` / `{"mode":"offset","time":"..."}` / `{"mode":"real"}` |
| `/_jaiscloud/ttl-sweep` | POST | Run one DynamoDB TTL sweep now (AWS) |
| `/_jaiscloud/eb-tick` | POST | Evaluate EventBridge scheduled rules now (AWS) |
| `/_jaiscloud/cw-evaluate` | POST | Evaluate CloudWatch alarms now (AWS) |
| `/_jaiscloud/firehose/flush` | POST | Flush Firehose buffers now (AWS) |
| `/_jaiscloud/scheduler-tick` | POST | Run due Cloud Scheduler jobs now (GCP) |
| `/_jaiscloud/tasks-tick` | POST | Dispatch due Cloud Tasks now (GCP) |
| `/_jaiscloud/monitoring-tick` | POST | Evaluate Cloud Monitoring alert policies now (GCP) |
| `/_jaiscloud/throttle` | GET / POST | Read or set the fault injector (GCP; `501` on AWS) |
| `/_jaiscloud/park` | POST | Quiesce background engines before a planned scale-down; data is kept |
| `/_jaiscloud/resume` | POST | Recreate engine compute after `park` |
| `/_jaiscloud/projects` | GET | Known GCP projects (GCP; `501` on AWS) |
| `/metrics` | GET | Prometheus metrics (requires `--metrics`) |

---

## UI Console

The JaisCloud UI Console is a browser-based interface laid out like the management console of the cloud it serves, for the emulated resources. It ships inside each binary: no separate server, no external service, no subscription.

```bash
jaiscloud-aws start --ui               # console on http://localhost:4567/ui/
jaiscloud-aws start --ui --ui-open     # also open a browser
```

Release artifacts are built with the UI embedded (`-tags ui`), so the published binary and Docker image serve it as-is.

- **Resource browser** — list, inspect, create, update, and delete emulated resources (queues, tables, buckets, Lambda functions, secrets, parameters, and more) across all accounts and regions from a single view
- **Multi-account switcher** — toggle between emulated AWS accounts and see per-account ARN scopes
- **State management** — trigger reset, export, import, and named snapshot operations from the UI instead of the CLI; share snapshots directly from the browser
- **CloudWatch dashboard** — visualise metric data, alarm states, and log groups without configuring a separate Prometheus or Grafana instance

> The AWS binary renders a console built with **Cloudscape**, AWS's open-source design system. The GCP binary renders its own **Material Design** console — see the [GCP guide](README-GCP.md#ui-console).

---

## Multi-Account Support

JaisCloud supports isolated state per AWS account. Each account gets its own queues, tables, buckets, keys, and secrets — no cross-contamination.

Account identity is derived from the **access key** you pass to the SDK. To use multiple accounts simultaneously, pass a 12-digit account ID as the access key:

```go
// Account A — access key is the literal account ID
cfgA, _ := config.LoadDefaultConfig(ctx,
    config.WithRegion("us-east-1"),
    config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("111111111111", "test", "")),
)

// Account B
cfgB, _ := config.LoadDefaultConfig(ctx,
    config.WithRegion("us-east-1"),
    config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("222222222222", "test", "")),
)

sqsA := sqs.NewFromConfig(cfgA, func(o *sqs.Options) { o.BaseEndpoint = aws.String("http://localhost:4566") })
sqsB := sqs.NewFromConfig(cfgB, func(o *sqs.Options) { o.BaseEndpoint = aws.String("http://localhost:4566") })

// Each account sees only its own resources
sqsA.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("my-queue")})
sqsB.CreateQueue(ctx, &sqs.CreateQueueInput{QueueName: aws.String("my-queue")})
```

Any other access key (e.g. `"test"`, `"AKIAIOSFODNN7EXAMPLE"`) resolves to the server default account (`JAISCLOUD_ACCOUNT_ID`, default `000000000000`).

For cross-account ARN routing, STS AssumeRole, and LSIA encoding details see the [Developer Guide](DEVELOPER_GUIDE.md).

---

## Star the Repo

If JaisCloud saves you time, please consider **[starring the repository](https://github.com/jaisrajms/jaiscloud)**. Stars help other developers discover the project and show the community it's worth maintaining.

[![GitHub Stars](https://img.shields.io/github/stars/jaisrajms/jaiscloud?style=social)](https://github.com/jaisrajms/jaiscloud)

---

## Contributing

Contributions welcome. Please open an issue before starting large changes.

See [DEVELOPER_GUIDE.md](DEVELOPER_GUIDE.md) for build setup, test matrix, and architecture details.

---

## Author

[Raj Jaiswal](https://www.linkedin.com/in/jaisraj/)

---

## License

Apache 2.0 — see [LICENSE](LICENSE).

## Trademarks

Amazon Web Services, AWS and related marks are trademarks of Amazon.com, Inc. or its affiliates. Google
Cloud and related marks are trademarks of Google LLC. Other names are the property of their respective
owners and are used only to identify the APIs JaisCloud emulates. JaisCloud is an independent project and is
not affiliated with, sponsored by or endorsed by Amazon, Google or any other cloud provider or emulator
project.
