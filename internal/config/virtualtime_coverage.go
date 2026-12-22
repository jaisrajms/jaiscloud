package config

// This file is a runtime projection of docs/virtual-time-guard-manifest.json.
// TestVirtualTimeCoverageMatchesManifest in this package validates every field
// against the checked-in manifest so doctor coverage diagnostics cannot drift.

// VirtualTimeM4DiagnosticsStatus identifies the finalized M4 doctor diagnostics surface.
const VirtualTimeM4DiagnosticsStatus = "diagnostics-implemented"

// VirtualTimeCoverage status constants. The guard-manifest projection is
// validated against docs/virtual-time-guard-manifest.json by tests, but
// documented residual gaps still exist, so overall coverage status is not
// advertised as complete.
const (
	VirtualTimeManifestStatusValidated  = "validated_projection"
	VirtualTimeCoverageStatusGapsRemain = "gaps_remain"
	VirtualTimeUnclassifiedStatusNone   = "none"
	VirtualTimeUnclassifiedStatusPaths  = "unclassified"
)

// VirtualTimeResidualGap is a documented residual gap or explicit exclusion
// from docs/virtual-time-coverage.md that remains after M3/M4 diagnostics.
type VirtualTimeResidualGap struct {
	ID      string `json:"id"`
	Status  string `json:"status"`
	Summary string `json:"summary"`
}

// VirtualTimeCoverageComponent describes one virtualized coverage component from the guard manifest.
// Path is retained for manifest validation but is omitted from doctor JSON.
type VirtualTimeCoverageComponent struct {
	Path        string   `json:"-"`
	Kind        string   `json:"kind"`
	CoverageIDs []string `json:"coverage_ids"`
}

// VirtualTimeCoverageException describes a reviewed raw-time or excluded component.
// Path is retained for manifest validation but is omitted from doctor JSON.
type VirtualTimeCoverageException struct {
	Path        string   `json:"-"`
	Symbol      string   `json:"symbol,omitempty"`
	Rule        string   `json:"rule,omitempty"`
	Reason      string   `json:"reason"`
	CoverageIDs []string `json:"coverage_ids"`
}

// VirtualTimeCoverage is the sanitized coverage/exception manifest exposed by doctor.
// ManifestPath and UnclassifiedPaths are kept for config validation/tests and
// stripped from doctor output (no repository file paths on the diagnostic wire).
type VirtualTimeCoverage struct {
	ManifestPath            string                         `json:"-"`
	ManifestID              string                         `json:"manifest_id"`
	ManifestVersion         int                            `json:"manifest_version"`
	ManifestStatus          string                         `json:"manifest_status"`
	M4Status                string                         `json:"m4_status"`
	Status                  string                         `json:"status"`
	GuardedPackages         int                            `json:"guarded_packages"`
	VirtualizedFiles        int                            `json:"virtualized_files"`
	Exceptions              int                            `json:"exceptions"`
	GuardMutationExceptions int                            `json:"guard_mutation_exceptions"`
	RawTimeExceptions       int                            `json:"raw_time_exceptions"`
	AllowedRealTimeFiles    int                            `json:"allowed_real_time_files"`
	VirtualizedCoverageIDs  []string                       `json:"virtualized_coverage_ids"`
	Virtualized             []VirtualTimeCoverageComponent `json:"virtualized"`
	RealTimeExceptions      []VirtualTimeCoverageException `json:"real_time_exceptions"`
	Excluded                []VirtualTimeCoverageException `json:"excluded"`
	ResidualGaps            []VirtualTimeResidualGap       `json:"residual_gaps"`
	ResidualGapCount        int                            `json:"residual_gap_count"`
	UnclassifiedPathsStatus string                         `json:"unclassified_paths_status"`
	UnclassifiedPathCount   int                            `json:"unclassified_path_count"`
	UnclassifiedPaths       []string                       `json:"-"`
}

// VirtualTimeCoverageSnapshot returns the runtime coverage manifest projection.
func VirtualTimeCoverageSnapshot() VirtualTimeCoverage {
	return VirtualTimeCoverage{
		ManifestPath:            "docs/virtual-time-guard-manifest.json",
		ManifestID:              "virtual-time-guard-manifest",
		ManifestVersion:         1,
		ManifestStatus:          VirtualTimeManifestStatusValidated,
		M4Status:                VirtualTimeM4DiagnosticsStatus,
		Status:                  VirtualTimeCoverageStatusGapsRemain,
		GuardedPackages:         30,
		VirtualizedFiles:        201,
		Exceptions:              90,
		GuardMutationExceptions: 59,
		RawTimeExceptions:       31,
		AllowedRealTimeFiles:    4,
		VirtualizedCoverageIDs:  []string{"G-01", "G-02", "G-09", "G-16", "RL-01", "RL-02", "RL-06", "RL-07", "RL-09", "RL-10", "RL-11", "RL-12", "RT-03", "RT-04", "RT-10", "RT-20", "RT-23", "RT-25", "VT-01", "VT-02", "VT-03", "VT-04", "VT-05", "VT-06", "VT-07", "VT-08", "VT-09", "VT-10", "VT-11", "VT-12", "VT-13", "VT-14", "VT-15", "VT-16", "VT-17", "VT-18", "VT-19", "VT-20", "VT-21", "VT-22", "VT-23", "VT-24", "VT-25", "VT-26"},
		Virtualized: []VirtualTimeCoverageComponent{
			{Path: "internal/admin/virtualtime.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/admin/virtualtime_lifecycle.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/aws/key", Kind: "guarded_package", CoverageIDs: []string{"RL-06", "VT-26"}},
			{Path: "internal/aws/provider/catalog", Kind: "guarded_package", CoverageIDs: []string{"G-16", "VT-13"}},
			{Path: "internal/aws/provider/cloudwatch", Kind: "guarded_package", CoverageIDs: []string{"VT-05"}},
			{Path: "internal/aws/provider/compute", Kind: "guarded_package", CoverageIDs: []string{"G-16", "VT-14"}},
			{Path: "internal/aws/provider/events/scheduler", Kind: "guarded_package", CoverageIDs: []string{"VT-02"}},
			{Path: "internal/aws/provider/firehose", Kind: "guarded_package", CoverageIDs: []string{"VT-06"}},
			{Path: "internal/aws/provider/lambda/async_queue.go", Kind: "virtualized_file", CoverageIDs: []string{"G-02", "VT-11"}},
			{Path: "internal/aws/provider/lambda/async_virtual.go", Kind: "virtualized_file", CoverageIDs: []string{"G-02", "VT-11"}},
			{Path: "internal/aws/provider/lambda/esm", Kind: "guarded_package", CoverageIDs: []string{"VT-12"}},
			{Path: "internal/aws/provider/queue", Kind: "guarded_package", CoverageIDs: []string{"RL-01", "VT-10"}},
			{Path: "internal/aws/provider/stepfunctions", Kind: "guarded_package", CoverageIDs: []string{"VT-15", "VT-16", "VT-17", "VT-18"}},
			{Path: "internal/aws/provider/stepfunctions/engine", Kind: "guarded_package", CoverageIDs: []string{"VT-15", "VT-16", "VT-17", "VT-18"}},
			{Path: "internal/aws/provider/table", Kind: "guarded_package", CoverageIDs: []string{"VT-07"}},
			{Path: "internal/aws/secret", Kind: "guarded_package", CoverageIDs: []string{"RL-07", "VT-25"}},
			{Path: "internal/aws/store/sqs", Kind: "guarded_package", CoverageIDs: []string{"G-01", "RL-01", "RL-02", "VT-08", "VT-09"}},
			{Path: "internal/config/virtualtime.go", Kind: "virtualized_file", CoverageIDs: []string{"RT-25"}},
			{Path: "internal/config/virtualtime_persist.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/gateway/virtualtime_control.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/gateway/virtualtime_grpc.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/gcp/grpc/pubsub", Kind: "guarded_package", CoverageIDs: []string{"RL-10", "RT-03", "RT-04"}},
			{Path: "internal/gcp/grpc/secretmanager", Kind: "guarded_package", CoverageIDs: []string{"RL-12", "VT-19"}},
			{Path: "internal/gcp/provider/pubsub", Kind: "guarded_package", CoverageIDs: []string{"RL-09", "RL-10"}},
			{Path: "internal/gcp/provider/secretmanager", Kind: "guarded_package", CoverageIDs: []string{"RL-12", "VT-19"}},
			{Path: "internal/gcp/service/eventarc", Kind: "guarded_package", CoverageIDs: []string{"VT-21"}},
			{Path: "internal/gcp/service/functions/delivery.go", Kind: "virtualized_file", CoverageIDs: []string{"RT-20", "VT-20"}},
			{Path: "internal/gcp/service/functions/virtual_timer.go", Kind: "virtualized_file", CoverageIDs: []string{"RT-20", "VT-20"}},
			{Path: "internal/gcp/service/kms", Kind: "guarded_package", CoverageIDs: []string{"RL-11"}},
			{Path: "internal/gcp/service/pubsub", Kind: "guarded_package", CoverageIDs: []string{"RL-10"}},
			{Path: "internal/gcp/service/scheduler", Kind: "guarded_package", CoverageIDs: []string{"VT-01", "VT-24"}},
			{Path: "internal/gcp/service/secretmanager", Kind: "guarded_package", CoverageIDs: []string{"RL-12", "VT-19"}},
			{Path: "internal/gcp/service/tasks", Kind: "guarded_package", CoverageIDs: []string{"VT-03", "VT-23"}},
			{Path: "internal/gcp/service/workflowexecutions", Kind: "guarded_package", CoverageIDs: []string{"VT-22"}},
			{Path: "internal/gcp/store/kms", Kind: "guarded_package", CoverageIDs: []string{"RL-11"}},
			{Path: "internal/gcp/store/pubsub", Kind: "guarded_package", CoverageIDs: []string{"RL-09", "RL-10"}},
			{Path: "internal/gcp/store/scheduler", Kind: "guarded_package", CoverageIDs: []string{"VT-01"}},
			{Path: "internal/gcp/store/tasks", Kind: "guarded_package", CoverageIDs: []string{"VT-03", "VT-23"}},
			{Path: "internal/gcp/transport/grpc/monitoring", Kind: "guarded_package", CoverageIDs: []string{"VT-04"}},
			{Path: "internal/gcp/workflows/engine", Kind: "guarded_package", CoverageIDs: []string{"VT-22"}},
			{Path: "internal/persistence/snapshot/loop.go", Kind: "virtualized_file", CoverageIDs: []string{"RT-10"}},
			{Path: "internal/virtualtime/backoff.go", Kind: "virtualized_file", CoverageIDs: []string{"RT-23"}},
			{Path: "internal/virtualtime/bounds.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/virtualtime/client.go", Kind: "virtualized_file", CoverageIDs: []string{"RT-23"}},
			{Path: "internal/virtualtime/config.go", Kind: "virtualized_file", CoverageIDs: []string{"RT-23"}},
			{Path: "internal/virtualtime/journal.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/virtualtime/lifecycle.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/virtualtime/protocol.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/virtualtime/sequence.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/virtualtime/state.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/virtualtime/tracker.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
			{Path: "internal/virtualtime/watermark.go", Kind: "virtualized_file", CoverageIDs: []string{"G-09"}},
		},
		RealTimeExceptions: []VirtualTimeCoverageException{
			{Path: "internal/aws/provider/catalog/crawlers.go", Symbol: "runCrawlAsync", Rule: "raw-time", Reason: "Default wall-mode crawler completion sleep; virtual mode schedules crawler completion via authority timers.", CoverageIDs: []string{"G-16", "VT-13"}},
			{Path: "internal/aws/provider/cloudwatch/alarm_evaluator.go", Symbol: "Run", Rule: "raw-time", Reason: "Default wall-clock 30s ticker; virtual mode returns before creating it.", CoverageIDs: []string{"VT-05"}},
			{Path: "internal/aws/provider/compute/virtual_timer.go", Symbol: "scheduleWallInstanceTransition", Rule: "raw-time", Reason: "Default wall-mode EC2 synthetic transition AfterFunc; virtual mode schedules deterministic instance transition timers.", CoverageIDs: []string{"G-16", "VT-14"}},
			{Path: "internal/aws/provider/events/scheduler/scheduler.go", Symbol: "Run", Rule: "raw-time", Reason: "Default wall-mode timer branch only; virtual mode returns before creating any wall timer.", CoverageIDs: []string{"VT-02"}},
			{Path: "internal/aws/provider/firehose/firehose.go", Symbol: "Start", Rule: "raw-time", Reason: "Default wall-mode 60s flush ticker; virtual mode returns before creating it and uses authority dispatch timers.", CoverageIDs: []string{"VT-06"}},
			{Path: "internal/aws/provider/lambda/async_queue.go", Symbol: "processJob", Rule: "raw-time", Reason: "Default wall-mode async retry backoff timer/goroutine; virtual mode schedules retries via authority timers.", CoverageIDs: []string{"G-02", "VT-11"}},
			{Path: "internal/aws/provider/lambda/esm/esm.go", Symbol: "sleepCtx", Rule: "raw-time", Reason: "Default wall-mode poller backoff/poll sleep; virtual mode drives delivery/outage waits via authority timers.", CoverageIDs: []string{"VT-12"}},
			{Path: "internal/aws/provider/queue/message_move.go", Symbol: "runMoveTask", Rule: "raw-time", Reason: "Default wall-mode rate-paced move ticker; virtual mode schedules deterministic move timers.", CoverageIDs: []string{"RL-01", "VT-10"}},
			{Path: "internal/aws/provider/queue/waiters.go", Symbol: "WaitForMessages", Rule: "raw-time", Reason: "Long-poll request wait timer is intentionally real-time (RT-01); deadline uses committed clock and timer must fire on real elapsed time.", CoverageIDs: []string{"RL-01", "VT-10"}},
			{Path: "internal/aws/provider/stepfunctions/engine/retry.go", Symbol: "executeWithRetry", Rule: "raw-time", Reason: "Default wall-mode retry timer; virtual mode rejects wall retry timers and schedules retry timers via the engine.", CoverageIDs: []string{"VT-16"}},
			{Path: "internal/aws/provider/stepfunctions/engine/task_state.go", Symbol: "waitForTaskCallback", Rule: "raw-time", Reason: "Default wall-mode task callback timeout wait; virtual mode uses authority timeout timers/tokens.", CoverageIDs: []string{"VT-17"}},
			{Path: "internal/aws/provider/stepfunctions/engine/wait_state.go", Symbol: "evalWait", Rule: "raw-time", Reason: "Default wall-mode Wait-state timer; virtual mode uses authority wait timers.", CoverageIDs: []string{"VT-15"}},
			{Path: "internal/aws/provider/table/ttl_worker.go", Symbol: "startTickerLocked", Rule: "raw-time", Reason: "Default wall-mode TTL scan ticker; virtual mode uses authority TTL expiry timers.", CoverageIDs: []string{"VT-07"}},
			{Path: "internal/aws/store/sqs/memory.go", Symbol: "retentionWorker", Rule: "raw-time", Reason: "Default wall-mode 10s retention cleanup ticker; virtual mode uses authority retention timers.", CoverageIDs: []string{"G-01", "RL-01", "RL-02", "VT-08", "VT-09"}},
			{Path: "internal/aws/store/sqs/postgres.go", Symbol: "retentionWorker", Rule: "raw-time", Reason: "Default wall-mode 10s retention cleanup ticker; virtual mode uses authority retention timers.", CoverageIDs: []string{"G-01", "RL-01", "RL-02", "VT-08", "VT-09"}},
			{Path: "internal/config/virtualtime.go", Symbol: "RunAtHealthyIdle", Rule: "raw-time", Reason: "Bounded real-time polling waits for healthy idle with no slot fence before running guarded engine wiring/reconcile; it mutates no emulated state itself.", CoverageIDs: []string{"RT-25"}},
			{Path: "internal/config/virtualtime.go", Symbol: "RunIdleMutationWithRetry", Rule: "raw-time", Reason: "Bounded real-time backoff only gates when a guarded healthy-idle engine wiring/reconcile callback runs; callback executes under EffectBoundary.Idle and never during an active slot.", CoverageIDs: []string{"RT-25"}},
			{Path: "internal/gcp/grpc/pubsub/acktrack.go", Symbol: "loop", Rule: "raw-time", Reason: "Default-mode wall ticker only; ackRegistry.acquire does not start the ticker in virtual mode; virtual reconciliation is deterministic guarded poll/trigger based.", CoverageIDs: []string{"RT-04"}},
			{Path: "internal/gcp/grpc/pubsub/service.go", Symbol: "StreamingPull", Rule: "raw-time", Reason: "StreamingPull send-loop wait polling interval is real-time request-stream infrastructure; virtual mode fences/aborts the stream at slot barrier without mutation.", CoverageIDs: []string{"RL-10", "RT-03"}},
			{Path: "internal/gcp/grpc/pubsub/service.go", Symbol: "longPoll", Rule: "raw-time", Reason: "Default wall-mode gRPC unary long-poll loop bounded by real deadline; materialized/request lazy checks stay business clock.", CoverageIDs: []string{"RL-10", "RT-03"}},
			{Path: "internal/gcp/grpc/secretmanager/service.go", Symbol: "Start", Rule: "raw-time", Reason: "Default wall-mode 1s lifecycle sweep ticker; virtual mode uses authority lifecycle timers.", CoverageIDs: []string{"RL-12", "VT-19"}},
			{Path: "internal/gcp/provider/pubsub/pubsub.go", Symbol: "longPoll", Rule: "raw-time", Reason: "Default wall-mode REST long-poll loop bounded by real deadline; virtual/request handling keeps the business clock committed while long-poll wall wait remains real-time (RT-02).", CoverageIDs: []string{"RT-02"}},
			{Path: "internal/gcp/provider/secretmanager/secret.go", Symbol: "Start", Rule: "raw-time", Reason: "Default wall-mode 1s lifecycle sweep ticker; virtual mode uses authority lifecycle timers.", CoverageIDs: []string{"RL-12", "VT-19"}},
			{Path: "internal/gcp/service/eventarc/delivery.go", Symbol: "waitRetry", Rule: "raw-time", Reason: "Default wall-mode Eventarc retry sleep; virtual mode schedules delivery retry timers via the authority.", CoverageIDs: []string{"RT-20", "VT-21"}},
			{Path: "internal/gcp/service/functions/delivery.go", Symbol: "sleepCtx", Rule: "raw-time", Reason: "Default wall-mode Cloud Functions delivery sleep/backoff; virtual mode schedules delivery/throttle timers via the authority.", CoverageIDs: []string{"RT-20", "VT-20"}},
			{Path: "internal/gcp/service/scheduler/engine.go", Symbol: "Run", Rule: "raw-time", Reason: "Default wall-clock 1s ticker; virtual mode returns before creating it and executes only authority-dispatched wakes.", CoverageIDs: []string{"VT-01"}},
			{Path: "internal/gcp/service/tasks/engine.go", Symbol: "Run", Rule: "raw-time", Reason: "Default wall-clock 1s ticker; virtual mode returns before creating it and executes only authority-dispatched wakes.", CoverageIDs: []string{"VT-03"}},
			{Path: "internal/gcp/transport/grpc/monitoring/evaluator.go", Symbol: "Run", Rule: "raw-time", Reason: "Default wall-clock ticker only; virtual mode returns before creating it.", CoverageIDs: []string{"VT-04"}},
			{Path: "internal/gcp/workflows/engine/engine.go", Symbol: "defaultSleep", Rule: "raw-time", Reason: "Default wall-mode Workflow sys.sleep/retry backoff sleep; virtual mode schedules execution timers via the authority.", CoverageIDs: []string{"VT-22"}},
			{Path: "internal/persistence/snapshot/loop.go", Symbol: "Start", Rule: "raw-time", Reason: "Periodic persistence ticker is real-time infrastructure; virtual mode wraps each save in the virtual-time idle snapshot policy (healthy-idle/quiescent gate, slot-safe reservation, sanitized metadata) and skips ticks outside healthy idle.", CoverageIDs: []string{"RT-10"}},
			{Path: "internal/virtualtime/backoff.go", Symbol: "defaultSleep", Rule: "raw-time", Reason: "Protocol reconnect/initial-connect backoff is intentional bounded real-time wait with injectable sleep; never fast-forwarded or used for business time.", CoverageIDs: []string{"RT-23"}},
		},
		Excluded: []VirtualTimeCoverageException{
			{Path: "cmd/jaiscloud-gcp/projects.go", Rule: "excluded", Reason: "CLI projects display/filter uses local wall clock; not a server scheduling or state-mutation path.", CoverageIDs: []string{"OOS-02"}},
			{Path: "internal/aws/provider/dns/dns.go", Rule: "excluded", Reason: "Compile-time unused time-import sentinel only; no timer, call, or mutating behavior.", CoverageIDs: []string{"OOS-03"}},
			{Path: "internal/clock/clock.go", Rule: "excluded", Reason: "Clock backend implementation; RealClock and OffsetClock intentionally use wall time (out of scope for virtual-time conversion).", CoverageIDs: []string{"OOS-01"}},
			{Path: "internal/gateway/server.go", Rule: "excluded", Reason: "HTTP/TLS listener lifecycle and cert validity windows are intentional infrastructure real time.", CoverageIDs: []string{"OOS-05"}},
		},
		ResidualGaps: []VirtualTimeResidualGap{
			{ID: "G-03", Status: "open", Summary: "AWS OIDC JWKS cache uses raw time discipline instead of clock.RealNow; behavior is intentionally real-time."},
			{ID: "G-04", Status: "partial", Summary: "S3 lifecycle is header-only and GCS lifecycle is listing-only; CloudWatch Logs retention remains metadata-only excluded."},
			{ID: "G-05", Status: "partial", Summary: "AWS EventBridge target fan-out, S3 notification fan-out, SNS async delivery, CloudWatch Logs subscription dispatch, and GCP Dataproc executor goroutines remain untracked."},
			{ID: "G-13", Status: "open", Summary: "GCP Firestore TTL and backup schedule metadata/read-mutation policy remains."},
			{ID: "G-15", Status: "excluded", Summary: "GCP projects CLI display uses wall time outside server scheduling paths."},
			{ID: "G-18", Status: "open", Summary: "AWS Lambda log stream/event timestamp real-time exception documentation remains."},
		},
		ResidualGapCount:        6,
		UnclassifiedPathsStatus: VirtualTimeUnclassifiedStatusNone,
		UnclassifiedPathCount:   0,
		UnclassifiedPaths:       []string{},
	}
}
