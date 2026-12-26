package config

import (
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/virtualtime"

	"github.com/spf13/viper"
)

type Config struct {
	Port int
	// HTTPSPort is the gateway's TLS listener port. 0 disables the listener.
	// Set via --https-port / JAISCLOUD_HTTPS_PORT (default 443).
	HTTPSPort int
	// HTTPSPortConfigured is true when the operator supplied https_port
	// explicitly. An explicit port makes HTTPS startup failures fatal; the
	// implicit 443 default keeps the log-and-continue fallback.
	HTTPSPortConfigured bool
	// UI Portal
	UIEnabled   bool   // --ui / JAISCLOUD_UI
	UIPort      int    // --ui-port / JAISCLOUD_UI_PORT (default 4567)
	UIOpen      bool   // --ui-open / JAISCLOUD_UI_OPEN
	UIDevMode   bool   // JAISCLOUD_UI_DEV (dev mode: relaxed CORS, verbose errors)
	DevUIOrigin string // JAISCLOUD_DEV_UI_ORIGIN (default "http://localhost:5173")
	// Ephemeral disables all state persistence. State is lost on process exit.
	// Mutually exclusive with DSN. Intended for CI, unit tests, and throw-away runs.
	Ephemeral     bool
	Cloud         model.Cloud // Cloud provider to emulate: aws (default), azure, gcp
	LogLevel      string
	Region        string
	AccountID     string
	ExtraAccounts []string // additional account IDs available in the UI; JAISCLOUD_EXTRA_ACCOUNTS=111111111111,222222222222
	DSN           string   // PostgreSQL DSN; when set all state is stored in PostgreSQL
	// BlobDir is deprecated; use DataDir instead. Kept for backward compatibility.
	BlobDir string // Deprecated: use DataDir
	DataDir string // Root data directory for state.json saves and named snapshots (default: ~/.jaiscloud/<binary>)
	// FreshStart wipes existing state on startup before initializing stores.
	FreshStart bool
	// SnapshotInterval controls how often the file-backend snapshot loop saves state (default: 30s).
	SnapshotInterval time.Duration
	// ExportSoftLimit is the size threshold (bytes) above which export logs a warning (default: 2 GiB).
	ExportSoftLimit int64

	// ExecutorMode selects the container orchestrator for all executors (Spark + Lambda).
	// Values: "" (default, mock/instant) | "mock" | "docker" | "k8s".
	// Set via --executor-mode / JAISCLOUD_EXECUTOR_MODE.
	ExecutorMode string

	// KMS
	KMSMasterKey string // 32-byte hex KEK; if unset DEK is stored plaintext (dev only)

	// Lambda executor
	LambdaImage         string // override default runtime image
	LambdaNetwork       string // Docker network for Lambda containers (default: "jaiscloud-net")
	LambdaKeepaliveSecs int    // Docker warm container idle timeout in seconds (default: 300)

	// AWS emulator wiring for Spark drivers. When set, Spark driver pods route
	// S3/IMDS/creds calls at this HTTP(S) endpoint instead of real AWS. Works
	// against any K8s cluster and any S3-compatible endpoint; s3a SSL is
	// derived from the URL scheme.
	AWSEmulatorEndpoint string
	// S3VirtualHostBases are host suffixes the S3 codec treats as virtual-hosted
	// bases (in addition to amazonaws.com). Comma-separated env var.
	S3VirtualHostBases []string

	// RDS endpoint host templates. Empty keeps the default synthetic hosts:
	// <id>.<region>.rds.localhost for instances, <id>.<region>.rds.localhost
	// for cluster writers, and <id>.cluster-ro.<region>.rds.localhost for
	// cluster readers. Templates support {id}/{identifier}, {region}, and
	// {role} (instance, writer, reader).
	RDSEndpointHostTemplate              string
	RDSInstanceEndpointHostTemplate      string
	RDSClusterEndpointHostTemplate       string
	RDSClusterReaderEndpointHostTemplate string

	// SQSAllowBareQueueName accepts a bare queue name where AWS requires a
	// queue URL. Off by default for wire parity.
	SQSAllowBareQueueName bool

	// AWS request authentication and IAM policy enforcement (opt-in; all false
	// by default so dummy-credential workflows keep wire parity).
	AWSValidateSignatures bool
	AWSIAMEnforcement     bool
	AWSIAMSoftMode        bool
	AWSIAMSeedDeployer    bool

	// IMDSEnabled turns on the AWS instance-metadata emulator endpoints at the
	// gateway. Requires Cloud == "aws". Independent of executor mode so the
	// same flag works for bare-metal SDK consumers pointing their metadata
	// service endpoint at JaisCloud.
	IMDSEnabled bool

	// GCP identity configuration (used by jaiscloud-gcp).
	// ProjectID is the GCP project used when a request carries no project in
	// its URL path or bearer token (the analogue of AWS AccountID).
	ProjectID string
	// GCPServiceAccount is the default service-account identity returned when
	// the bearer token carries no recognisable email/sub.
	GCPServiceAccount string
	// GCPMetadataEnabled turns on the GCP metadata-server emulator at the
	// gateway (analogue of AWS IMDS). Requires Cloud == "gcp".
	GCPMetadataEnabled bool
	// GCPTransports selects the enabled GCP wire transports globally
	// ("rest,grpc" default; also "rest", "grpc", "both", "none").
	GCPTransports string
	// GCPTransportOverrides refines GCPTransports per service, e.g.
	// "storage=grpc,pubsub=rest,memorystore=none".
	GCPTransportOverrides string
	// GCP request authentication and IAM policy enforcement (opt-in; all false
	// by default so unauthenticated and dummy-credential workflows keep wire
	// parity). GCPIAMSoftMode requires GCPIAMEnforcement.
	GCPValidateCredentials bool
	GCPIAMEnforcement      bool
	GCPIAMSoftMode         bool
	GCPIAMSeedAdmin        bool

	// SQL data plane (shared across managed relational engines; AlloyDB now,
	// RDS/Aurora later). Values: off (default) | shared | isolated.
	SQLDataPlane        string
	AlloyDBExecutorMode string
	DockerSocket        string
	SQLPostgresVersion  int
	AlloyDBImage        string
	AlloyDBHost         string
	AlloyDBPort         int
	AlloyDBReadyTimeout time.Duration
	AlloyDBPgdata       string

	// OIDCIssuers maps OIDC issuer URLs to their JWKS endpoint URLs.
	// Used by AssumeRoleWithWebIdentity to verify JWT signatures.
	// Env var: JAISCLOUD_OIDC_ISSUERS=issuer1=jwks_url1,issuer2=jwks_url2
	// If empty, JWT verification is skipped (back-compat for tests).
	OIDCIssuers map[string]string

	// SAMLProviders maps IAM SAML provider ARNs to their trust material used by
	// AssumeRoleWithSAML under trust enforcement. Each value is IdP metadata XML
	// (raw or base64) or "<issuer>|<certificate>" (PEM/base64 PEM/base64 DER).
	// Env var: JAISCLOUD_SAML_PROVIDERS=providerArn=metadata,providerArn2=issuer|cert
	// If empty, SAML assertions fail closed when trust enforcement is enabled.
	SAMLProviders map[string]string

	// K8s/Spark image configuration
	K8sNamespace     string
	K8sSparkImage    string
	K8sSparkSA       string
	SparkEMRImage    string
	SparkEMREKSImage string
	// SparkJobTTL is how long finished Spark k8s Jobs (and their driver pods)
	// are retained before Kubernetes garbage-collects them. Zero disables the
	// TTL. Set via --spark-job-ttl / JAISCLOUD_SPARK_JOB_TTL (default 1h).
	SparkJobTTL time.Duration
	// K8sSparkSubmitPath overrides the spark-submit binary path inside the
	// Spark driver image (default "spark-submit"; the official apache/spark
	// image keeps it at /opt/spark/bin/spark-submit, off PATH).
	K8sSparkSubmitPath string
	// K8sSparkSqlPath overrides the spark-sql binary path used for Dataproc
	// sparkSqlJob driver pods (default: a sibling of K8sSparkSubmitPath).
	K8sSparkSqlPath string

	// Observability (opt-in)
	Metrics bool // expose /metrics endpoint
	Tracing bool // emit OTel traces to stdout

	// Deterministic mode
	Deterministic bool
	Seed          int64
	TimeStart     time.Time
	TimeMode      string // "real", "fixed", "offset", or "virtual"

	// VirtualTime is non-nil only when time_mode=virtual was explicitly
	// configured and validated. Default mode leaves it nil.
	VirtualTime *virtualtime.Config

	// Resolved at startup
	Clock      clock.Clock
	RandSource rand.Source
}

func firstNonEmptyString(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// splitCSV splits a comma-separated string into trimmed, non-empty tokens.
func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	var out []string
	for _, part := range strings.Split(s, ",") {
		if p := strings.TrimSpace(part); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// ExecutorMode returns the effective executor mode for a subsystem.
// Resolution: JAISCLOUD_{SUBSYSTEM}_EXECUTOR_MODE → JAISCLOUD_EXECUTOR_MODE → defaultMode.
func ExecutorMode(subsystem, defaultMode string) (mode, source string) {
	key := "JAISCLOUD_" + strings.ToUpper(subsystem) + "_EXECUTOR_MODE"
	if v := os.Getenv(key); v != "" {
		return v, key
	}
	if v := os.Getenv("JAISCLOUD_EXECUTOR_MODE"); v != "" {
		return v, "JAISCLOUD_EXECUTOR_MODE"
	}
	return defaultMode, "default"
}

func Load(cloud model.Cloud) (*Config, error) {
	// ── Common defaults (cloud-neutral) ─────────────────────────────────────
	viper.SetDefault("port", 4566)
	viper.SetDefault("ui", false)
	viper.SetDefault("ui_port", 4567)
	viper.SetDefault("ui_open", false)
	viper.SetDefault("ui_dev", false)
	viper.SetDefault("dev_ui_origin", "http://localhost:5173")
	viper.SetDefault("ephemeral", false)
	viper.SetDefault("log_level", "info")
	viper.SetDefault("region", "us-east-1")
	viper.SetDefault("account_id", "000000000000")
	viper.SetDefault("extra_accounts", "")
	viper.SetDefault("dsn", "")
	if home, err := os.UserHomeDir(); err == nil {
		viper.SetDefault("blob_dir", filepath.Join(home, ".jaiscloud", "blobs"))
		viper.SetDefault("data_dir", "")
	} else {
		viper.SetDefault("blob_dir", ".jaiscloud/blobs")
		viper.SetDefault("data_dir", "")
	}
	viper.SetDefault("fresh_start", false)
	viper.SetDefault("snapshot_interval", "30s")
	viper.SetDefault("export_soft_limit", int64(2*1024*1024*1024))
	viper.SetDefault("executor_mode", "")
	viper.SetDefault("sql_data_plane", "off")
	viper.SetDefault("sql_postgres_version", 18)
	viper.SetDefault("alloydb_image", "")
	viper.SetDefault("alloydb_host", "127.0.0.1")
	viper.SetDefault("alloydb_port", 5432)
	viper.SetDefault("alloydb_ready_timeout", "30s")
	viper.SetDefault("alloydb_executor_mode", "")
	viper.SetDefault("docker_socket", "")
	viper.SetDefault("alloydb_pgdata", "/var/lib/postgresql/data")
	viper.SetDefault("metrics", false)
	viper.SetDefault("tracing", false)
	viper.SetDefault("deterministic", false)
	viper.SetDefault("seed", 0)
	viper.SetDefault("time_mode", "offset")

	// ── Shared Kubernetes/Spark executor config ──────────────────────────────
	// EMR and Dataproc both run Spark on Kubernetes; these keys are cloud-neutral
	// and read regardless of the active cloud.
	viper.SetDefault("k8s_namespace", "jaiscloud")
	viper.SetDefault("k8s_spark_image", "")
	viper.SetDefault("k8s_spark_sa", "")
	viper.SetDefault("k8s_spark_submit_path", "")
	viper.SetDefault("k8s_spark_sql_path", "")
	viper.SetDefault("spark_job_ttl", "1h")

	// ── Cloud-specific defaults ─────────────────────────────────────────────
	// Only the active cloud's keys are registered; the other cloud's
	// configuration is not supported.
	switch cloud {
	case model.CloudAWS:
		viper.SetDefault("kms_master_key", "")
		viper.SetDefault("spark_emr_image", "")
		viper.SetDefault("spark_emreks_image", "")
		viper.SetDefault("aws_emulator_endpoint", "")
		viper.SetDefault("s3_virtual_host_bases", "")
		viper.SetDefault("rds_endpoint_host_template", "")
		viper.SetDefault("rds_instance_endpoint_host_template", "")
		viper.SetDefault("rds_cluster_endpoint_host_template", "")
		viper.SetDefault("rds_cluster_reader_endpoint_host_template", "")
		viper.SetDefault("imds_enabled", false)
		viper.SetDefault("aws_validate_signatures", false)
		viper.SetDefault("aws_iam_enforcement", false)
		viper.SetDefault("aws_iam_soft_mode", false)
		viper.SetDefault("aws_iam_seed_deployer", false)
		viper.SetDefault("lambda_image", "")
		viper.SetDefault("lambda_network", "jaiscloud-net")
		viper.SetDefault("lambda_keepalive_secs", 300)
		viper.SetDefault("oidc_issuers", "")
		viper.SetDefault("saml_providers", "")
	case model.CloudGCP:
		viper.SetDefault("kms_master_key", "")
		viper.SetDefault("gcp_project_id", "jaiscloud-project")
		viper.SetDefault("gcp_service_account", "jaiscloud@example.iam.gserviceaccount.com")
		viper.SetDefault("gcp_metadata_enabled", false)
		viper.SetDefault("transports", "rest,grpc")
		viper.SetDefault("transport_overrides", "")
		viper.SetDefault("gcp_validate_credentials", false)
		viper.SetDefault("gcp_iam_enforcement", false)
		viper.SetDefault("gcp_iam_soft_mode", false)
		viper.SetDefault("gcp_iam_seed_admin", false)
	}

	viper.SetEnvPrefix("JAISCLOUD")
	viper.SetEnvKeyReplacer(strings.NewReplacer("-", "_"))
	viper.AutomaticEnv()

	// Parse snapshot interval.
	snapshotInterval := 30 * time.Second
	if s := viper.GetString("snapshot_interval"); s != "" {
		if d, err := time.ParseDuration(s); err == nil {
			snapshotInterval = d
		}
	}

	// HTTPS listener: default 443, explicit 0 disables it. Do not register a
	// viper default for https_port: IsSet is how Load distinguishes the implicit
	// 443 (bind failures fall back to HTTP-only) from an explicit value (bind
	// failures fail startup). Viper ignores empty env values, so check the raw
	// environment for an explicit empty JAISCLOUD_HTTPS_PORT=.
	httpsPort := 443
	httpsPortConfigured := false
	if viper.IsSet("https_port") {
		httpsPort = viper.GetInt("https_port")
		httpsPortConfigured = true
	} else if v, ok := os.LookupEnv("JAISCLOUD_HTTPS_PORT"); ok && strings.TrimSpace(v) == "" {
		httpsPort = 0
		httpsPortConfigured = true
	}
	if httpsPort < 0 {
		return nil, fmt.Errorf("invalid https_port %d: must be 0 (disabled) or a positive port", httpsPort)
	}

	// Spark Job TTL: 0 disables; positive values must be at least 1s.
	sparkJobTTL := time.Hour
	if s := viper.GetString("spark_job_ttl"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			return nil, fmt.Errorf("invalid spark_job_ttl %q: %w", s, err)
		}
		if d < 0 {
			return nil, fmt.Errorf("invalid spark_job_ttl %q: must be 0 (disabled) or positive", s)
		}
		if d > 0 && d < time.Second {
			return nil, fmt.Errorf("invalid spark_job_ttl %q: must be at least 1s or 0 to disable", s)
		}
		sparkJobTTL = d
	}

	cfg := &Config{
		Cloud:               cloud,
		Port:                viper.GetInt("port"),
		HTTPSPort:           httpsPort,
		HTTPSPortConfigured: httpsPortConfigured,
		UIEnabled:           viper.GetBool("ui"),
		UIPort:              viper.GetInt("ui_port"),
		UIOpen:              viper.GetBool("ui_open"),
		UIDevMode:           viper.GetBool("ui_dev"),
		DevUIOrigin:         viper.GetString("dev_ui_origin"),
		Ephemeral:           viper.GetBool("ephemeral"),
		LogLevel:            viper.GetString("log_level"),
		Region:              viper.GetString("region"),
		AccountID:           viper.GetString("account_id"),
		ExtraAccounts:       splitCSV(viper.GetString("extra_accounts")),
		DSN:                 viper.GetString("dsn"),
		BlobDir:             viper.GetString("blob_dir"),
		DataDir:             viper.GetString("data_dir"),
		FreshStart:          viper.GetBool("fresh_start"),
		SnapshotInterval:    snapshotInterval,
		ExportSoftLimit:     viper.GetInt64("export_soft_limit"),
		ExecutorMode:        viper.GetString("executor_mode"),
		SQLDataPlane:        strings.ToLower(strings.TrimSpace(viper.GetString("sql_data_plane"))),
		AlloyDBExecutorMode: firstNonEmptyString(viper.GetString("alloydb_executor_mode"), viper.GetString("executor_mode")),
		DockerSocket:        viper.GetString("docker_socket"),
		SQLPostgresVersion:  viper.GetInt("sql_postgres_version"),
		AlloyDBImage:        viper.GetString("alloydb_image"),
		AlloyDBHost:         viper.GetString("alloydb_host"),
		AlloyDBPort:         viper.GetInt("alloydb_port"),
		AlloyDBPgdata:       viper.GetString("alloydb_pgdata"),
		Metrics:             viper.GetBool("metrics"),
		Tracing:             viper.GetBool("tracing"),
		Deterministic:       viper.GetBool("deterministic"),
		Seed:                viper.GetInt64("seed"),
		TimeMode:            viper.GetString("time_mode"),
		K8sNamespace:        viper.GetString("k8s_namespace"),
		K8sSparkImage:       viper.GetString("k8s_spark_image"),
		K8sSparkSA:          viper.GetString("k8s_spark_sa"),
		K8sSparkSubmitPath:  viper.GetString("k8s_spark_submit_path"),
		K8sSparkSqlPath:     viper.GetString("k8s_spark_sql_path"),
		SparkJobTTL:         sparkJobTTL,
	}
	if err := applyTimeModeConfig(cfg); err != nil {
		return nil, err
	}

	// KMS envelope-encryption master key is supported by both clouds.
	cfg.KMSMasterKey = viper.GetString("kms_master_key")

	// Cloud-specific fields — only the active cloud's keys are read.
	switch cloud {
	case model.CloudAWS:
		cfg.SparkEMRImage = viper.GetString("spark_emr_image")
		cfg.SparkEMREKSImage = viper.GetString("spark_emreks_image")
		cfg.AWSEmulatorEndpoint = viper.GetString("aws_emulator_endpoint")
		cfg.S3VirtualHostBases = splitCSV(viper.GetString("s3_virtual_host_bases"))
		cfg.RDSEndpointHostTemplate = firstNonEmptyString(
			viper.GetString("rds_endpoint_host_template"),
			os.Getenv("JAISCLOUD_RDS_HOST_TEMPLATE"),
			os.Getenv("JAISCLOUD_RDS_ENDPOINT_TEMPLATE"),
			os.Getenv("JAISCLOUD_RDS_ENDPOINT_HOST"),
		)
		cfg.RDSInstanceEndpointHostTemplate = firstNonEmptyString(
			viper.GetString("rds_instance_endpoint_host_template"),
			os.Getenv("JAISCLOUD_RDS_INSTANCE_HOST_TEMPLATE"),
			os.Getenv("JAISCLOUD_RDS_INSTANCE_ENDPOINT_TEMPLATE"),
		)
		cfg.RDSClusterEndpointHostTemplate = firstNonEmptyString(
			viper.GetString("rds_cluster_endpoint_host_template"),
			os.Getenv("JAISCLOUD_RDS_CLUSTER_HOST_TEMPLATE"),
			os.Getenv("JAISCLOUD_RDS_CLUSTER_WRITER_ENDPOINT_HOST_TEMPLATE"),
			os.Getenv("JAISCLOUD_RDS_CLUSTER_ENDPOINT_TEMPLATE"),
		)
		cfg.RDSClusterReaderEndpointHostTemplate = firstNonEmptyString(
			viper.GetString("rds_cluster_reader_endpoint_host_template"),
			os.Getenv("JAISCLOUD_RDS_CLUSTER_READER_HOST_TEMPLATE"),
			os.Getenv("JAISCLOUD_RDS_READER_ENDPOINT_HOST_TEMPLATE"),
			os.Getenv("JAISCLOUD_RDS_CLUSTER_READER_ENDPOINT_TEMPLATE"),
		)
		cfg.SQSAllowBareQueueName = viper.GetBool("sqs_allow_bare_queue_name")
		cfg.IMDSEnabled = viper.GetBool("imds_enabled")
		cfg.AWSValidateSignatures = viper.GetBool("aws_validate_signatures")
		cfg.AWSIAMEnforcement = viper.GetBool("aws_iam_enforcement")
		cfg.AWSIAMSoftMode = viper.GetBool("aws_iam_soft_mode")
		cfg.AWSIAMSeedDeployer = viper.GetBool("aws_iam_seed_deployer")
		cfg.LambdaImage = viper.GetString("lambda_image")
		cfg.LambdaNetwork = viper.GetString("lambda_network")
		cfg.LambdaKeepaliveSecs = viper.GetInt("lambda_keepalive_secs")
		if raw := viper.GetString("oidc_issuers"); raw != "" {
			cfg.OIDCIssuers = make(map[string]string)
			for _, pair := range strings.Split(raw, ",") {
				pair = strings.TrimSpace(pair)
				if k, v, ok := strings.Cut(pair, "="); ok {
					cfg.OIDCIssuers[strings.TrimSpace(k)] = strings.TrimSpace(v)
				}
			}
		}
		if raw := viper.GetString("saml_providers"); raw != "" {
			providers, err := parseSAMLProviderEntries(raw)
			if err != nil {
				return nil, fmt.Errorf("invalid saml_providers configuration: %w", err)
			}
			cfg.SAMLProviders = providers
		}
	case model.CloudGCP:
		cfg.ProjectID = viper.GetString("gcp_project_id")
		cfg.GCPServiceAccount = viper.GetString("gcp_service_account")
		cfg.GCPMetadataEnabled = viper.GetBool("gcp_metadata_enabled")
		cfg.GCPTransports = viper.GetString("transports")
		cfg.GCPTransportOverrides = viper.GetString("transport_overrides")
		cfg.GCPValidateCredentials = viper.GetBool("gcp_validate_credentials")
		cfg.GCPIAMEnforcement = viper.GetBool("gcp_iam_enforcement")
		cfg.GCPIAMSoftMode = viper.GetBool("gcp_iam_soft_mode")
		cfg.GCPIAMSeedAdmin = viper.GetBool("gcp_iam_seed_admin")
	}

	// SQL Postgres version and data-plane flags validation.
	if cfg.SQLDataPlane == "" {
		cfg.SQLDataPlane = "off"
	}
	switch cfg.SQLDataPlane {
	case "off", "shared", "isolated":
	default:
		return nil, fmt.Errorf("invalid sql_data_plane %q: allowed values are off, shared, isolated", cfg.SQLDataPlane)
	}
	if cfg.SQLPostgresVersion < 13 || cfg.SQLPostgresVersion > 18 {
		return nil, fmt.Errorf("invalid sql_postgres_version %d: supported values are 13..18", cfg.SQLPostgresVersion)
	}
	if ready := viper.GetString("alloydb_ready_timeout"); ready != "" {
		d, err := time.ParseDuration(ready)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("invalid alloydb_ready_timeout %q: must be a positive duration", ready)
		}
		cfg.AlloyDBReadyTimeout = d
	}
	if cfg.AlloyDBReadyTimeout == 0 {
		cfg.AlloyDBReadyTimeout = 30 * time.Second
	}
	if cfg.AlloyDBPort <= 0 || cfg.AlloyDBPort > 65535 {
		return nil, fmt.Errorf("invalid alloydb_port %d: must be 1..65535", cfg.AlloyDBPort)
	}
	if cfg.AlloyDBHost == "" {
		cfg.AlloyDBHost = "127.0.0.1"
	}
	if cfg.AlloyDBPgdata == "" {
		cfg.AlloyDBPgdata = "/var/lib/postgresql/data"
	}
	if cfg.SQLDataPlane != "off" {
		if cfg.Ephemeral {
			return nil, fmt.Errorf("JAISCLOUD_SQL_DATA_PLANE=%s requires persistent mode: --ephemeral stores state only in memory; remove --ephemeral or set JAISCLOUD_SQL_DATA_PLANE=off", cfg.SQLDataPlane)
		}
		if cfg.AlloyDBExecutorMode != "docker" && cfg.AlloyDBExecutorMode != "k8s" {
			return nil, fmt.Errorf("JAISCLOUD_SQL_DATA_PLANE=%s requires executor mode docker or k8s (set JAISCLOUD_ALLOYDB_EXECUTOR_MODE or JAISCLOUD_EXECUTOR_MODE / --executor-mode); current mode is %q", cfg.SQLDataPlane, cfg.AlloyDBExecutorMode)
		}
		if cfg.SQLDataPlane == "isolated" {
			return nil, fmt.Errorf("JAISCLOUD_SQL_DATA_PLANE=isolated is not implemented in this build")
		}
	}
	if cfg.Ephemeral && cfg.DSN != "" {
		return nil, fmt.Errorf("--ephemeral and --dsn are mutually exclusive: ephemeral mode runs with no persistence, a DSN implies PostgreSQL storage")
	}
	if cfg.AWSIAMSoftMode && !cfg.AWSIAMEnforcement {
		return nil, fmt.Errorf("aws_iam_soft_mode requires aws_iam_enforcement")
	}
	if cfg.GCPIAMSoftMode && !cfg.GCPIAMEnforcement {
		return nil, fmt.Errorf("gcp_iam_soft_mode requires gcp_iam_enforcement")
	}

	// Parse base time for deterministic mode. Virtual mode never derives a
	// real/fixed/offset base time.
	if ts := viper.GetString("time"); ts != "" {
		t, err := time.Parse(time.RFC3339, ts)
		if err != nil {
			return nil, fmt.Errorf("invalid --time %q: %w", ts, err)
		}
		cfg.TimeStart = t
	} else if cfg.VirtualTime == nil {
		cfg.TimeStart = clock.RealNow()
	}

	// Resolve clock. Virtual mode installs its guarded VirtualClock through
	// config.StartVirtualTime before serving traffic; it never resolves a
	// real/fixed/offset clock here.
	if cfg.VirtualTime != nil {
		cfg.Clock = nil
	} else if cfg.Deterministic {
		cfg.RandSource = rand.NewSource(cfg.Seed)
		switch cfg.TimeMode {
		case "fixed", "frozen":
			cfg.Clock = clock.FixedClock{T: cfg.TimeStart}
		case "real":
			cfg.Clock = clock.RealClock{}
		default:
			cfg.Clock = clock.NewOffsetClock(cfg.TimeStart)
		}
	} else {
		cfg.Clock = clock.RealClock{}
	}

	return cfg, nil
}
