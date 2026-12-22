package eventarc

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/gcp/eventing"
	eventarcstore "jaiscloud/internal/gcp/store/eventarc"
	workflowsstore "jaiscloud/internal/gcp/store/workflows"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

func TestEventarcNameHelpersAndParseName(t *testing.T) {
	if got := TriggerName("p", "us", "t"); got != "projects/p/locations/us/triggers/t" {
		t.Fatalf("TriggerName = %q", got)
	}
	if got := ChannelName("p", "us", "c"); got != "projects/p/locations/us/channels/c" {
		t.Fatalf("ChannelName = %q", got)
	}
	if got := ProviderName("p", "us", "pr"); got != "projects/p/locations/us/providers/pr" {
		t.Fatalf("ProviderName = %q", got)
	}
	if got := OperationName("p", "us", "op"); got != "projects/p/locations/us/operations/op" {
		t.Fatalf("OperationName = %q", got)
	}
	if got := MessageBusName("p", "us", "mb"); got != "projects/p/locations/us/messageBuses/mb" {
		t.Fatalf("MessageBusName = %q", got)
	}
	if got := EnrollmentName("p", "us", "e"); got != "projects/p/locations/us/enrollments/e" {
		t.Fatalf("EnrollmentName = %q", got)
	}
	if got := PipelineName("p", "us", "pl"); got != "projects/p/locations/us/pipelines/pl" {
		t.Fatalf("PipelineName = %q", got)
	}
	if got := GoogleApiSourceName("p", "us", "gas"); got != "projects/p/locations/us/googleApiSources/gas" {
		t.Fatalf("GoogleApiSourceName = %q", got)
	}
	if got := ChannelConnectionName("p", "us", "cc"); got != "projects/p/locations/us/channelConnections/cc" {
		t.Fatalf("ChannelConnectionName = %q", got)
	}
	if got := GoogleChannelConfigName("p", "us"); got != "projects/p/locations/us/googleChannelConfig" {
		t.Fatalf("GoogleChannelConfigName = %q", got)
	}

	name := "projects/p/locations/us/triggers/t/channels/c/providers/pr/operations/op/messageBuses/mb/enrollments/e/pipelines/pl/googleApiSources/gas/channelConnections/cc/googleChannelConfig/unknown/skipped"
	rn := ParseName(name)
	if rn.Project != "p" || rn.Location != "us" || rn.Trigger != "t" || rn.Channel != "c" ||
		rn.Provider != "pr" || rn.Operation != "op" || rn.MessageBus != "mb" || rn.Enrollment != "e" ||
		rn.Pipeline != "pl" || rn.GoogleApiSource != "gas" || rn.ChannelConnection != "cc" ||
		!rn.GoogleChannelConfig {
		t.Fatalf("ParseName = %+v", rn)
	}
	// Collection keywords without an id segment are ignored.
	for _, lone := range []string{"projects", "locations", "triggers", "channels", "providers", "operations",
		"messageBuses", "enrollments", "pipelines", "googleApiSources", "channelConnections"} {
		rn := ParseName(lone)
		if rn.Project != "" || rn.Location != "" || rn.Trigger != "" || rn.Channel != "" || rn.Provider != "" ||
			rn.Operation != "" || rn.MessageBus != "" || rn.Enrollment != "" || rn.Pipeline != "" ||
			rn.GoogleApiSource != "" || rn.ChannelConnection != "" {
			t.Errorf("ParseName(%q) = %+v, want empty", lone, rn)
		}
	}
	if ProjectFromName("projects/p/triggers/t") != "p" || ProjectFromName("triggers/t") != "" {
		t.Error("ProjectFromName mismatch")
	}
	if NameID("projects/p/locations/l/triggers/t") != "t" || NameID("/") != "" {
		t.Error("NameID mismatch")
	}
	if locationOf("projects/p/locations/us/triggers/t") != "us" ||
		locationOf("projects/p/triggers/t") != "" ||
		locationOf("projects/p/locations") != "" {
		t.Error("locationOf mismatch")
	}

	valid, invalid := "projects/p/locations/us/operations/op", []string{
		"", "projects/p/locations/us/operations", "projects/p/locations/us/operations/",
		"projects//locations/us/operations/op", "projects/p/locations//operations/op",
		"projects/p/location/us/operations/op", "projects/p/locations/us/operation/op",
	}
	if p, l, id, ok := SplitOperationName(valid); !ok || p != "p" || l != "us" || id != "op" {
		t.Fatalf("SplitOperationName(valid) = %q %q %q %v", p, l, id, ok)
	}
	for _, bad := range invalid {
		if _, _, _, ok := SplitOperationName(bad); ok {
			t.Errorf("SplitOperationName(%q) accepted invalid name", bad)
		}
	}

	cases := []struct {
		input string
		kind  Kind
		id    string
	}{
		{"projects/p/locations/us/messageBuses/mb", MessageBusKind, "mb"},
		{"projects/p/locations/us/enrollments/e", EnrollmentKind, "e"},
		{"projects/p/locations/us/pipelines/pl", PipelineKind, "pl"},
		{"projects/p/locations/us/googleApiSources/gas", GoogleApiSourceKind, "gas"},
		{"projects/p/locations/us/channelConnections/cc", ChannelConnectionKind, "cc"},
	}
	for _, tc := range cases {
		k, id, ok := AdvancedKindForName(tc.input)
		if !ok || k != tc.kind || id != tc.id {
			t.Errorf("AdvancedKindForName(%q) = %+v %q %v, want %+v %s", tc.input, k, id, ok, tc.kind, tc.id)
		}
	}
	for _, input := range []string{"projects/p/locations/us/googleChannelConfig", "projects/p/locations/us/triggers/t", ""} {
		if _, _, ok := AdvancedKindForName(input); ok {
			t.Errorf("AdvancedKindForName(%q) unexpectedly resolved", input)
		}
	}

	if !MessageBusKind.HasListParams() || ChannelConnectionKind.HasListParams() {
		t.Error("HasListParams mismatch")
	}
	if got := MessageBusKind.policyType(); got != MessageBusKind.StoreType+"_policy" {
		t.Errorf("policyType = %q", got)
	}
	if got := MessageBusKind.TypeURL(); !strings.Contains(got, "MessageBus") {
		t.Errorf("TypeURL = %q", got)
	}
	if got := GoogleChannelConfigKind.Name("p", "us", ""); got != "projects/p/locations/us/googleChannelConfig" {
		t.Errorf("singleton Name = %q", got)
	}
	if got := GoogleChannelConfigKind.key("us", ""); got != "us" {
		t.Errorf("singleton key = %q", got)
	}
	if got := MessageBusKind.key("us", "mb"); got != "us/mb" {
		t.Errorf("collection key = %q", got)
	}
}

func TestEventarcRenderOperationHelpers(t *testing.T) {
	now := time.Date(2026, 3, 4, 5, 6, 7, 123000000, time.UTC)
	op := Operation{
		Location: "us-central1", ID: "op1", Verb: "create", Target: "triggers/t", CreateTime: now,
		ProjectID: "p",
	}
	j := OperationJSON(op, "p", nil)
	if j["name"] != "projects/p/locations/us-central1/operations/op1" || j["done"] != true {
		t.Fatalf("OperationJSON = %v", j)
	}
	md := j["metadata"].(map[string]any)
	if md["@type"] != OperationMetadataType || md["verb"] != "create" || md["target"] != "triggers/t" ||
		md["apiVersion"] != "v1" || md["requestedCancellation"] != false {
		t.Fatalf("metadata = %v", md)
	}
	resp := j["response"].(map[string]any)
	if len(resp) != 0 {
		t.Fatalf("nil response = %v, want empty", resp)
	}

	body := map[string]any{"name": "x", "labels": map[string]any{"k": "v"}}
	typed := OperationResponse(TriggerTypeURL, body)
	if typed["@type"] != TriggerTypeURL || typed["name"] != "x" || len(body) != 2 {
		t.Fatalf("OperationResponse = %v body mutated=%v", typed, body)
	}

	op.Response = []byte(`{"name":"x","uid":"u1"}`)
	stored := StoredOperationJSON(op, "p")
	if sr := stored["response"].(map[string]any); sr["uid"] != "u1" {
		t.Fatalf("StoredOperationJSON response = %v", stored["response"])
	}
	op.Response = []byte(`not-json`)
	stored = StoredOperationJSON(op, "p")
	if sr := stored["response"].(map[string]any); len(sr) != 0 {
		t.Fatalf("StoredOperationJSON malformed response = %v, want empty", sr)
	}

	prow := ProviderJSON("p", "us", Provider{
		ID: "pubsub.googleapis.com", DisplayName: "Cloud Pub/Sub",
		EventTypes: []EventType{{Type: "t", Description: "d"}},
	})
	if prow["name"] != "projects/p/locations/us/providers/pubsub.googleapis.com" ||
		prow["displayName"] != "Cloud Pub/Sub" || len(prow["eventTypes"].([]any)) != 1 {
		t.Fatalf("ProviderJSON = %v", prow)
	}
	if got := BodyEtag(map[string]any{"etag": "abc"}); got != "abc" {
		t.Fatalf("BodyEtag = %q", got)
	}
	if got := BodyEtag(nil); got != "" {
		t.Fatalf("BodyEtag(nil) = %q", got)
	}
	if ps := pageParams(10, "tok"); ps["pageSize"] != 10 || ps["pageToken"] != "tok" {
		t.Fatalf("pageParams = %v", ps)
	}
	if ps := pageParams(0, ""); len(ps) != 0 {
		t.Fatalf("empty pageParams = %v", ps)
	}
	if err := InvalidIAMResource(); err == nil {
		t.Fatal("InvalidIAMResource returned nil")
	}
	if err := invalidMaskPath("bad.path"); err == nil || !strings.Contains(err.Error(), "bad.path") {
		t.Fatalf("invalidMaskPath = %v", err)
	}
	if got := randomHex(12); len(got) != 12 {
		t.Fatalf("randomHex(12) = %q", got)
	}
	if got := eventarcRetryPolicy(nil); got.attempts == 0 {
		t.Fatal("zero-value retry policy should default attempts")
	}
}

func TestEventarcOperationEdgeCasesAndAdvancedIAM(t *testing.T) {
	ctx := context.Background()
	svc := NewService(eventarcstore.NewMemoryStore(), store.NewMemoryResourceStore(), workflowsstore.NewMemoryStore())
	if _, err := svc.GetOperation(ctx, "p", "", "op"); err == nil {
		t.Fatal("GetOperation missing location succeeded")
	}
	if _, err := svc.GetOperation(ctx, "p", "us", "missing"); err == nil {
		t.Fatal("GetOperation missing operation succeeded")
	}
	if _, _, err := svc.ListOperations(ctx, "p", "", 0, ""); err == nil {
		t.Fatal("ListOperations missing location succeeded")
	}
	if _, err := svc.CancelOperation(ctx, "p", "us", "missing"); err == nil {
		t.Fatal("CancelOperation missing operation succeeded")
	}
	if err := svc.DeleteOperation(ctx, "p", "", "op"); err == nil {
		t.Fatal("DeleteOperation missing location succeeded")
	}
	if err := svc.DeleteOperation(ctx, "p", "us", "missing"); err == nil {
		t.Fatal("DeleteOperation missing operation succeeded")
	}
	if err := mapErr(eventarcstore.ErrNoSuchTrigger); err == nil ||
		!strings.Contains(err.Error(), "trigger not found") {
		t.Fatalf("mapErr trigger = %v", err)
	}
	if err := mapErr(eventarcstore.ErrNoSuchChannel); err == nil ||
		!strings.Contains(err.Error(), "channel not found") {
		t.Fatalf("mapErr channel = %v", err)
	}
	if err := mapErr(eventarcstore.ErrAlreadyExists); err == nil ||
		!strings.Contains(err.Error(), "already exists") {
		t.Fatalf("mapErr exists = %v", err)
	}
	other := errors.New("other")
	if got := mapErr(other); !errors.Is(got, other) {
		t.Fatalf("mapErr other = %v", got)
	}

	// Advanced IAM requires an existing record; create one then exercise IAM.
	if err := svc.requireAdvanced(ctx, "p", MessageBusKind, "", "mb"); err == nil {
		t.Fatal("requireAdvanced missing location succeeded")
	}
	if _, err := svc.AdvancedGetIamPolicy(ctx, "p", MessageBusKind, "us", "missing"); err == nil {
		t.Fatal("AdvancedGetIamPolicy missing record succeeded")
	}
	if _, _, err := svc.ListMessageBusEnrollments(ctx, "p", "", "mb", 0, ""); err == nil {
		t.Fatal("ListMessageBusEnrollments missing location succeeded")
	}
	if _, _, err := svc.ListMessageBusEnrollments(ctx, "p", "us", "missing", 0, ""); err == nil {
		t.Fatal("ListMessageBusEnrollments missing bus succeeded")
	}
	if _, _, err := svc.CreateAdvanced(ctx, "p", MessageBusKind, "us", "", []byte(`{}`), false); err == nil {
		t.Fatal("CreateAdvanced missing id succeeded")
	}
	// Message bus with no configured enrollments lists empty.
	if _, _, err := svc.CreateAdvanced(ctx, "p", MessageBusKind, "us", "mb", []byte(`{"displayName":"bus"}`), false); err != nil {
		t.Fatalf("CreateAdvanced message bus: %v", err)
	}
	if names, _, err := svc.ListMessageBusEnrollments(ctx, "p", "us", "mb", 0, ""); err != nil || len(names) != 0 {
		t.Fatalf("ListMessageBusEnrollments empty = %v, %v", names, err)
	}
	pol, err := svc.AdvancedGetIamPolicy(ctx, "p", MessageBusKind, "us", "mb")
	if err != nil {
		t.Fatalf("AdvancedGetIamPolicy: %v", err)
	}
	_ = pol
	if _, err := svc.AdvancedSetIamPolicy(ctx, "p", MessageBusKind, "us", "mb", map[string]any{
		"bindings": []any{map[string]any{
			"role":    "roles/eventarc.admin",
			"members": []any{"user:test@example.com"},
		}},
	}); err != nil {
		t.Fatalf("AdvancedSetIamPolicy: %v", err)
	}
	perms, err := svc.AdvancedTestIamPermissions(ctx, "p", MessageBusKind, "us", "mb", []string{"eventarc.messageBuses.get"})
	if err != nil || len(perms) != 1 {
		t.Fatalf("AdvancedTestIamPermissions = %v, %v", perms, err)
	}
	// Channel connection has no update/delete paths; create/get roundtrip.
	if _, err := svc.GetAdvanced(ctx, "p", MessageBusKind, "us", "missing"); err == nil {
		t.Fatal("GetAdvanced missing succeeded")
	}
	if _, _, err := svc.UpdateAdvanced(ctx, "p", MessageBusKind, "us", "mb", []byte(`{}`), "noSuchField", "", false); err == nil {
		t.Fatal("UpdateAdvanced invalid mask succeeded")
	}
	if _, _, err := svc.UpdateAdvanced(ctx, "p", MessageBusKind, "us", "missing", []byte(`{}`), "displayName", "", false); err == nil {
		t.Fatal("UpdateAdvanced missing succeeded")
	}
	if _, _, err := svc.DeleteAdvanced(ctx, "p", MessageBusKind, "us", "missing", "", false); err == nil {
		t.Fatal("DeleteAdvanced missing succeeded")
	}
	if rec, _, err := svc.DeleteAdvanced(ctx, "p", MessageBusKind, "us", "mb", "", false); err != nil || rec.ID != "mb" {
		t.Fatalf("DeleteAdvanced mb = %+v, %v", rec, err)
	}
}

func TestEventarcVirtualHelperBranches(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	svc := NewService(eventarcstore.NewMemoryStore(), store.NewMemoryResourceStore(), workflowsstore.NewMemoryStore())

	// No guard / no client defaults.
	if eventarcAttachTrackerFrom(nil) != nil || eventarcAttachTrackerFrom(ctx) != nil {
		t.Fatal("eventarcAttachTrackerFrom without value must be nil")
	}
	tr := &eventarcAttachTracker{}
	tr.mu.Lock()
	tr.mu.Unlock()
	if (*eventarcAttachTracker)(nil).list() != nil {
		t.Fatal("nil tracker list must be nil")
	}
	var nilTracker *eventarcAttachTracker
	trackEventarcAttachTimer(ctx, eventarcTimerState{})
	_ = nilTracker
	tctx := context.WithValue(ctx, eventarcAttachTrackerKey{}, tr)
	trackEventarcAttachTimer(tctx, eventarcTimerState{timerID: "x"})
	if got := tr.list(); len(got) != 1 || got[0].timerID != "x" {
		t.Fatalf("tracker list = %+v", got)
	}
	if got := sanitizeEventarcSegment(""); got != "unknown" {
		t.Fatalf("sanitize empty = %q", got)
	}
	if got := sanitizeEventarcSegment("---"); got != "unknown" {
		t.Fatalf("sanitize punctuation = %q", got)
	}
	if got := sanitizeEventarcSegment("a/b:c"); got != "a-b-c" {
		t.Fatalf("sanitize = %q", got)
	}
	if got := eventarcEventKey(eventing.Event{}); got == "" {
		t.Fatalf("eventarcEventKey empty = %q", got)
	}
	longPrefix := strings.Repeat("a", 80)
	if got := eventarcEventKey(eventing.Event{Resource: longPrefix}); !strings.HasPrefix(got, strings.Repeat("a", 48)+"-") {
		t.Fatalf("eventarcEventKey long prefix = %q", got)
	}
	if got := eventarcEventKey(eventing.Event{Resource: "r", EventType: "t"}); !strings.HasPrefix(got, "r-") {
		t.Fatalf("eventarcEventKey resource prefix = %q", got)
	}
	if got := eventarcEventKey(eventing.Event{EventType: "t"}); !strings.HasPrefix(got, "t-") {
		t.Fatalf("eventarcEventKey type prefix = %q", got)
	}
	if got := eventarcWakeKey(virtualtime.WakeEvent{SlotID: "S", WakeID: "W", TimerID: "T", LeaseToken: "L"}); got != "S|W|T|L" {
		t.Fatalf("eventarcWakeKey = %q", got)
	}
	if got := eventarcWakeKey(virtualtime.WakeEvent{SlotID: "S", TimerID: "T", LeaseToken: "L", DueTime: virtualtime.NewTimestamp(now)}); !strings.Contains(got, now.UTC().Format(time.RFC3339Nano)) {
		t.Fatalf("eventarcWakeKey no wake id = %q", got)
	}
	if got := ackTimeoutDeliveryBound(0); got != 0 {
		t.Fatalf("ackTimeoutDeliveryBound(0) = %v", got)
	}
	if got := ackTimeoutDeliveryBound(10 * time.Millisecond); got <= 0 || got >= 10*time.Millisecond {
		t.Fatalf("ackTimeoutDeliveryBound(10ms) = %v", got)
	}
	if got := ackTimeoutDeliveryBound(time.Hour); got != time.Hour-time.Second {
		t.Fatalf("ackTimeoutDeliveryBound(1h) = %v", got)
	}
	if got := svc.virtualAckTimeout(); got <= 0 {
		t.Fatalf("virtualAckTimeout = %v", got)
	}
	if got := boundedDeliveryResult(ctx, "n", context.DeadlineExceeded); got == nil {
		t.Fatal("boundedDeliveryResult deadline = nil")
	}
	if got := boundedDeliveryResult(ctx, "n", context.Canceled); got == nil {
		t.Fatal("boundedDeliveryResult canceled = nil")
	}
	if got := boundedDeliveryResult(ctx, "n", errors.New("plain")); got == nil || got.Error() != "plain" {
		t.Fatalf("boundedDeliveryResult plain = %v", got)
	}
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if got := boundedDeliveryResult(canceledCtx, "n", nil); got == nil {
		t.Fatal("boundedDeliveryResult canceled ctx = nil")
	}

	// Guardless service wrappers: mutate/effect/withIdle/runBoundedDeliveryEffect.
	if err := svc.mutate(nil, "no-guard", func() error { return nil }); err != nil {
		t.Fatalf("mutate no guard = %v", err)
	}
	if err := svc.effect(nil, "no-guard", func() error { return nil }); err != nil {
		t.Fatalf("effect no guard = %v", err)
	}
	if err := svc.withIdleOrGuard(nil, "no-guard", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("withIdleOrGuard no guard = %v", err)
	}
	if err := svc.withIdleOrTracked(nil, "no-guard", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("withIdleOrTracked no guard = %v", err)
	}
	if err := svc.runBoundedDeliveryEffect(nil, "nil-fn", nil); err != nil {
		t.Fatalf("runBoundedDeliveryEffect nil fn = %v", err)
	}
	if err := svc.runBoundedDeliveryEffect(ctx, "ok", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("runBoundedDeliveryEffect ok = %v", err)
	}
	if err := svc.fenceContextAllowed(ctx, nil, "test"); err != nil {
		t.Fatalf("fenceContextAllowed nil boundary = %v", err)
	}
	unfenced := virtualtime.NewEffectBoundary()
	if err := svc.fenceContextAllowed(ctx, unfenced, "test"); err != nil {
		t.Fatalf("fenceContextAllowed unfenced = %v", err)
	}
	fenced := virtualtime.NewEffectBoundary()
	ftr := virtualtime.NewVirtualTaskTracker("S-fence", now)
	fenced.BindSlot(ftr)
	if err := svc.fenceContextAllowed(ctx, fenced, "test"); err == nil {
		t.Fatal("fenceContextAllowed fenced untracked succeeded")
	}

	// Virtual client attached: withIdleOrGuard uses boundary.Idle, timers can
	// register and restore, and dispatch helpers handle empty/simple triggers.
	fake := newEventarcFakeVT()
	fake.setBoundary(unfenced)
	svc.setVirtualTimerClient(fake)
	if !svc.isVirtualMode() || svc.currentBoundary() == nil {
		t.Fatal("virtual mode/client not attached")
	}
	if err := svc.withIdleOrGuard(nil, "idle", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("withIdleOrGuard boundary idle = %v", err)
	}
	if err := svc.withIdleOrTracked(nil, "idle", func(context.Context) error { return nil }); err != nil {
		t.Fatalf("withIdleOrTracked boundary idle = %v", err)
	}
	spec := deliverySpec{Key: "k-1", Project: "p", Destination: "http", URI: "http://example.test", Attempt: 1, MaxAttempts: 1}
	due := now.Add(time.Minute)
	if err := svc.registerDeliveryTimer(ctx, spec, due); err != nil {
		t.Fatalf("registerDeliveryTimer: %v", err)
	}
	if len(fake.PendingTimers()) != 1 {
		t.Fatalf("registered timers = %d, want 1", len(fake.PendingTimers()))
	}
	old := eventarcTimerState{
		timerID: "manual-timer", idempotencyKey: "idem", due: due,
		leaseToken: "old-lease", spec: spec,
	}
	fake.mu.Lock()
	fake.timers = map[string]virtualtime.Timer{}
	fake.mu.Unlock()
	if err := svc.restoreCanceledTimer(ctx, old); err != nil {
		t.Fatalf("restoreCanceledTimer: %v", err)
	}
	if svc.isRetiredTimer("not-retired") {
		t.Fatal("untracked timer reported retired")
	}
	svc.timerMu.Lock()
	svc.timers["retired-test"] = eventarcTimerState{timerID: "retired-test", spec: spec, due: due}
	svc.timerMu.Unlock()
	res := svc.staleWake(ctx, "stale-key", "retired-test")
	if res.Result != virtualtime.AckOK {
		t.Fatalf("staleWake = %+v", res)
	}
	// dispatchEventVirtual on an empty trigger list and a non-deliverable trigger.
	svc.dispatchEventVirtual(ctx, eventing.Event{Project: "p"}, nil)
	svc.dispatchEventVirtualErr(ctx, pubsubEvent(), []eventarcstore.Trigger{
		{Name: "no-dest", Location: "us", Config: []byte(`{}`)},
	})
	fenced.ClearSlot(ftr)
	ftr.Close()
}
