# Terraform-state seed export

Build a reusable JaisCloud seed snapshot from an existing emulator export and Terraform state. The seed keeps control-plane definitions and Terraform-managed payloads while removing unmanaged runtime data.

## Prerequisites

- A full JaisCloud export tarball (`envelope.json` + blobs).
- A directory containing Terraform state v4 files (`*.tfstate`).
- For `seed verify`: the Terraform CLI and an initialized Terraform configuration directory (`.tf` files, `.terraform.lock.hcl`, and `.terraform/` providers).

## Usage

### 1. Build a seed

```bash
jaiscloud-aws seed export \
  --snapshot full-state.tar.gz \
  --tfstate-dir ./tfstates \
  --out seed-state.tar.gz \
  --manifest seed-manifest.json
```

Optional flags:

- `--include-tfstates` — copy the state files into the seed tarball under `tfstates/`.
- `--clock-mode fixed|offset|real` and `--clock-time RFC3339` — record deterministic clock metadata for later import/verification.

### 2. Verify with Terraform

```bash
jaiscloud-aws seed verify \
  --seed seed-state.tar.gz \
  --tfstate-dir ./tfstates \
  --manifest seed-manifest.json \
  --terraform-dir ./terraform-config \
  --report verify-report.json
```

`seed verify` starts a disposable emulator, imports the seed strictly, applies the manifest clock, copies each state/config workspace, and runs `terraform plan -detailed-exitcode`. It exits nonzero if any workspace drifts (`exit 2`) or fails.

Useful flags:

- `--var key=value` — Terraform variable (repeatable; `{endpoint}` and `{port}` expand to the disposable emulator).
- `--var-file path` — Terraform variable file (repeatable).
- `--terraform-bin path` — Terraform binary (defaults to `TF_BIN` or `terraform` on `PATH`).
- `--terraform-init` — run `terraform init` in each copied workspace.
- `--kms-master-key HEX` — KEK for snapshots containing KMS key material.
- `--port N` — pin the disposable emulator port (default: free port).

### 3. Import into a running emulator

```bash
jaiscloud-aws seed import \
  --seed seed-state.tar.gz \
  --manifest seed-manifest.json \
  --host http://localhost:4566
```

Uses strict import mode (`?strict=true`), rejects unknown stores, and applies the manifest clock after import. Use `--reset-first` to clear existing state.

### 4. Import before serving requests

```bash
jaiscloud-aws start --seed-snapshot seed-state.tar.gz
```

Equivalent to setting `JAISCLOUD_SEED_SNAPSHOT=seed-state.tar.gz`. The seed is validated and imported before the gateway starts serving requests, and the manifest clock is applied.

### 5. Package as an OCI layout

```bash
jaiscloud-aws seed bundle \
  --seed seed-state.tar.gz \
  --manifest seed-manifest.json \
  --tfstate-dir ./tfstates \
  --out ./seed-oci-layout \
  --tag latest
```

The output is a deterministic local OCI image layout containing `seed.tar.gz`, `seed-manifest.json`, and `tfstates/...`.
