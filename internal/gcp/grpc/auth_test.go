package grpc

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"

	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/gcp/iamauth"
	"jaiscloud/internal/gcp/policy"
	"jaiscloud/internal/store"

	iampb "cloud.google.com/go/iam/apiv1/iampb"
	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func newAuthTest(t *testing.T, mode iamauth.Mode) (*iamauth.GRPCAuthorizer, *store.MemoryResourceStore) {
	t.Helper()
	return newAuthTestWithLogger(t, mode, nil)
}

func newAuthTestWithLogger(t *testing.T, mode iamauth.Mode, logger *slog.Logger) (*iamauth.GRPCAuthorizer, *store.MemoryResourceStore) {
	t.Helper()
	res := store.NewMemoryResourceStore()
	reg := iamauth.NewRegistry()
	resolveTopic := func(_ context.Context, _ *iamauth.AdapterEnv, req any) ([]iamauth.Check, error) {
		r, _ := req.(*pubsubpb.PublishRequest)
		topic := r.GetTopic()
		if topic == "" {
			return nil, &iamauth.EvalError{Reason: "topic is required"}
		}
		// topic is projects/{p}/topics/{t}
		var project, id string
		parts := splitName(topic)
		if len(parts) == 4 {
			project, id = parts[1], parts[3]
		}
		rr := iamauth.PolicyResource("pubsub", "topic", topic, project, iamauth.PolicyTypeTopic, id)
		return []iamauth.Check{{Permission: "pubsub.topics.publish", Resource: rr}}, nil
	}
	adapter := iamauth.NewTableAdapter("pubsub", nil).WithGRPC(map[string]iamauth.GRPCSpec{
		"/google.pubsub.v1.Publisher/Publish": {
			Operation: iamauth.Operation{Service: "pubsub", Permissions: []string{"pubsub.topics.publish"}, ResourceType: "topic"},
			Resolve:   resolveTopic,
		},
		"/example.v1.Bidi/Exchange": {
			Operation: iamauth.Operation{Service: "pubsub", Permissions: []string{"pubsub.topics.publish"}, ResourceType: "topic"},
			Resolve:   resolveTopic,
		},
		"/example.v1.Bidi/FollowUp": {
			Operation:                     iamauth.Operation{Service: "pubsub", Permissions: []string{"pubsub.topics.publish"}, ResourceType: "topic"},
			Resolve:                       resolveTopic,
			StreamFollowUpTargetsResource: func(req any) bool { return req.(*pubsubpb.PublishRequest).GetTopic() != "" },
		},
		"/google.pubsub.v1.Subscriber/StreamingPull": {
			Operation: iamauth.Operation{Service: "pubsub", Permissions: []string{"pubsub.subscriptions.consume"}, ResourceType: "subscription"},
			Resolve: func(_ context.Context, _ *iamauth.AdapterEnv, req any) ([]iamauth.Check, error) {
				r, _ := req.(*pubsubpb.StreamingPullRequest)
				name := r.GetSubscription()
				parts := splitName(name)
				var project, id string
				if len(parts) == 4 {
					project, id = parts[1], parts[3]
				}
				rr := iamauth.PolicyResource("pubsub", "subscription", name, project, iamauth.PolicyTypeSubscription, id)
				return []iamauth.Check{{Permission: "pubsub.subscriptions.consume", Resource: rr}}, nil
			},
		},
	})
	reg.Register(adapter)
	svc := iamauth.NewAuthorizationService(mode, res, reg, logger)
	v := gcauth.NewVerifier(res, "proj", "sa@proj.iam.gserviceaccount.com")
	return iamauth.NewGRPCAuthorizer(svc, reg, v, mode, &iamauth.AdapterEnv{Resources: res, DefaultProject: "proj"}), res
}

func splitName(s string) []string {
	var out []string
	cur := ""
	for _, r := range s {
		if r == '/' {
			out = append(out, cur)
			cur = ""
		} else {
			cur += string(r)
		}
	}
	out = append(out, cur)
	return out
}

func seedPolicy(t *testing.T, res *store.MemoryResourceStore, typ, id string, bindings []any) {
	t.Helper()
	raw, _ := json.Marshal(policy.Policy{Version: 1, Etag: "e", Bindings: bindings})
	if err := res.Upsert(context.Background(), "proj", store.GlobalRegion, store.ResourceEntry{Type: typ, ID: id, Data: raw}); err != nil {
		t.Fatal(err)
	}
}

func authedCtx(token string) context.Context {
	return metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "Bearer "+token))
}

func TestGRPCAuthUnaryAllowDenyAuthAndDefaultOff(t *testing.T) {
	mode := iamauth.Mode{ValidateCredentials: true, Enforcement: true}
	auth, res := newAuthTest(t, mode)
	seedPolicy(t, res, iamauth.PolicyTypeTopic, "t", []any{map[string]any{
		"role": "roles/pubsub.publisher", "members": []any{"serviceAccount:sa@proj.iam.gserviceaccount.com"},
	}})
	token := gcauth.MintAccessToken("sa@proj.iam.gserviceaccount.com", "proj")
	req := &pubsubpb.PublishRequest{Topic: "projects/proj/topics/t"}
	info := &grpc.UnaryServerInfo{FullMethod: "/google.pubsub.v1.Publisher/Publish"}
	// direct interceptor
	interceptor := authUnaryInterceptor(auth)
	resp, err := interceptor(authedCtx(token), req, info, func(ctx context.Context, req any) (any, error) {
		if iamauth.PrincipalFrom(ctx).Email != "sa@proj.iam.gserviceaccount.com" {
			t.Fatal("principal missing from handler context")
		}
		return &pubsubpb.PublishResponse{}, nil
	})
	if err != nil || resp == nil {
		t.Fatalf("allowed RPC failed: %v", err)
	}
	// anonymous deny -> PermissionDenied
	_, err = interceptor(context.Background(), req, info, func(context.Context, any) (any, error) { return &pubsubpb.PublishResponse{}, nil })
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("anonymous publish code = %v, want PermissionDenied", status.Code(err))
	}
	// malformed token -> Unauthenticated
	_, err = interceptor(authedCtx("bad"), req, info, func(context.Context, any) (any, error) { return &pubsubpb.PublishResponse{}, nil })
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("bad token code = %v, want Unauthenticated", status.Code(err))
	}
	// unknown method -> fail closed (FailedPrecondition)
	_, err = interceptor(authedCtx(token), req, &grpc.UnaryServerInfo{FullMethod: "/unknown.Service/Thing"}, func(context.Context, any) (any, error) { return nil, nil })
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("unknown method code = %v, want FailedPrecondition", status.Code(err))
	}
	// default off pass-through
	offAuth, _ := newAuthTest(t, iamauth.Mode{})
	offInt := authUnaryInterceptor(offAuth)
	_, err = offInt(context.Background(), req, info, func(context.Context, any) (any, error) { return &pubsubpb.PublishResponse{}, nil })
	if err != nil {
		t.Fatalf("default-off denied: %v", err)
	}
}

func TestGRPCAuthIAMPolicyTestPermissionsFiltering(t *testing.T) {
	mode := iamauth.Mode{Enforcement: true}
	auth, res := newAuthTest(t, mode)
	seedPolicy(t, res, iamauth.PolicyTypeTopic, "t", []any{map[string]any{
		"role": "roles/pubsub.viewer", "members": []any{"serviceAccount:sa@proj.iam.gserviceaccount.com"},
	}})
	token := gcauth.MintAccessToken("sa@proj.iam.gserviceaccount.com", "proj")
	req := &iampb.TestIamPermissionsRequest{
		Resource:    "projects/proj/topics/t",
		Permissions: []string{"pubsub.topics.get", "pubsub.topics.delete", "pubsub.topics.list"},
	}
	info := &grpc.UnaryServerInfo{FullMethod: "/google.iam.v1.IAMPolicy/TestIamPermissions"}
	interceptor := authUnaryInterceptor(auth)
	resp, err := interceptor(authedCtx(token), req, info, func(context.Context, any) (any, error) {
		return &iampb.TestIamPermissionsResponse{Permissions: append([]string(nil), req.Permissions...)}, nil
	})
	if err != nil {
		t.Fatalf("TestIamPermissions failed: %v", err)
	}
	got := resp.(*iampb.TestIamPermissionsResponse).GetPermissions()
	if len(got) != 2 || got[0] != "pubsub.topics.get" || got[1] != "pubsub.topics.list" {
		t.Fatalf("filtered permissions = %v", got)
	}
	// GetIamPolicy on mapped resource requires getIamPolicy permission (viewer slice lacks it here).
	_, err = interceptor(authedCtx(token), &iampb.GetIamPolicyRequest{Resource: "projects/proj/topics/t"},
		&grpc.UnaryServerInfo{FullMethod: "/google.iam.v1.IAMPolicy/GetIamPolicy"},
		func(context.Context, any) (any, error) { return &iampb.Policy{}, nil })
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("GetIamPolicy code = %v, want PermissionDenied", status.Code(err))
	}
}

type fakeStream struct {
	grpc.ServerStream
	ctx    context.Context
	recvs  []any
	recvIx int
	sends  []any
}

func (f *fakeStream) Context() context.Context { return f.ctx }
func (f *fakeStream) RecvMsg(m any) error {
	if f.recvIx >= len(f.recvs) {
		return io.EOF
	}
	f.recvIx++
	switch dst := m.(type) {
	case *pubsubpb.StreamingPullRequest:
		if src, ok := f.recvs[f.recvIx-1].(*pubsubpb.StreamingPullRequest); ok {
			proto.Merge(dst, src)
			return nil
		}
	case *pubsubpb.PublishRequest:
		if src, ok := f.recvs[f.recvIx-1].(*pubsubpb.PublishRequest); ok {
			proto.Merge(dst, src)
			return nil
		}
	}
	return io.EOF
}
func (f *fakeStream) SendMsg(m any) error          { f.sends = append(f.sends, m); return nil }
func (f *fakeStream) SetHeader(metadata.MD) error  { return nil }
func (f *fakeStream) SendHeader(metadata.MD) error { return nil }
func (f *fakeStream) SetTrailer(metadata.MD)       {}

func TestGRPCAuthStreamingPull(t *testing.T) {
	mode := iamauth.Mode{ValidateCredentials: true, Enforcement: true}
	auth, res := newAuthTest(t, mode)
	seedPolicy(t, res, iamauth.PolicyTypeSubscription, "sub", []any{map[string]any{
		"role": "roles/pubsub.subscriber", "members": []any{"serviceAccount:sa@proj.iam.gserviceaccount.com"},
	}})
	token := gcauth.MintAccessToken("sa@proj.iam.gserviceaccount.com", "proj")
	interceptor := authStreamInterceptor(auth)
	info := &grpc.StreamServerInfo{FullMethod: "/google.pubsub.v1.Subscriber/StreamingPull", IsServerStream: true, IsClientStream: true}

	fs := &fakeStream{ctx: authedCtx(token), recvs: []any{
		&pubsubpb.StreamingPullRequest{Subscription: "projects/proj/subscriptions/sub"},
		&pubsubpb.StreamingPullRequest{AckIds: []string{"a1"}},
	}}
	err := interceptor(nil, fs, info, func(_ any, ss grpc.ServerStream) error {
		req := &pubsubpb.StreamingPullRequest{}
		if err := ss.RecvMsg(req); err != nil {
			return err
		}
		if err := ss.SendMsg(&pubsubpb.StreamingPullResponse{}); err != nil {
			return err
		}
		req2 := &pubsubpb.StreamingPullRequest{}
		if err := ss.RecvMsg(req2); err != nil {
			return err
		}
		return ss.SendMsg(&pubsubpb.StreamingPullResponse{})
	})
	if err != nil {
		t.Fatalf("authorized streaming pull failed: %v", err)
	}
	if len(fs.sends) != 2 {
		t.Fatalf("sent %d messages, want 2", len(fs.sends))
	}

	// Repeated subscription on a later request is rejected.
	fs2 := &fakeStream{ctx: authedCtx(token), recvs: []any{
		&pubsubpb.StreamingPullRequest{Subscription: "projects/proj/subscriptions/sub"},
		&pubsubpb.StreamingPullRequest{Subscription: "projects/proj/subscriptions/other"},
	}}
	err = interceptor(nil, fs2, info, func(_ any, ss grpc.ServerStream) error {
		req := &pubsubpb.StreamingPullRequest{}
		if err := ss.RecvMsg(req); err != nil {
			return err
		}
		req2 := &pubsubpb.StreamingPullRequest{}
		return ss.RecvMsg(req2)
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("repeated subscription code = %v, want InvalidArgument", status.Code(err))
	}

	// Unauthorized first message is denied and cannot send.
	fs3 := &fakeStream{ctx: authedCtx(token), recvs: []any{
		&pubsubpb.StreamingPullRequest{Subscription: "projects/proj/subscriptions/nope"},
	}}
	err = interceptor(nil, fs3, info, func(_ any, ss grpc.ServerStream) error {
		req := &pubsubpb.StreamingPullRequest{}
		return ss.RecvMsg(req)
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("unauthorized stream code = %v, want PermissionDenied", status.Code(err))
	}
}

func TestGRPCAuthStreamPerMessageAuthorization(t *testing.T) {
	mode := iamauth.Mode{ValidateCredentials: true, Enforcement: true}
	auth, res := newAuthTest(t, mode)
	seedPolicy(t, res, iamauth.PolicyTypeTopic, "allowed", []any{map[string]any{
		"role": "roles/pubsub.publisher", "members": []any{"serviceAccount:sa@proj.iam.gserviceaccount.com"},
	}})
	seedPolicy(t, res, iamauth.PolicyTypeTopic, "allowed2", []any{map[string]any{
		"role": "roles/pubsub.publisher", "members": []any{"serviceAccount:sa@proj.iam.gserviceaccount.com"},
	}})
	token := gcauth.MintAccessToken("sa@proj.iam.gserviceaccount.com", "proj")
	interceptor := authStreamInterceptor(auth)
	info := &grpc.StreamServerInfo{FullMethod: "/example.v1.Bidi/Exchange", IsServerStream: true, IsClientStream: true}

	// A later request targeting a different, authorized resource succeeds.
	fs := &fakeStream{ctx: authedCtx(token), recvs: []any{
		&pubsubpb.PublishRequest{Topic: "projects/proj/topics/allowed"},
		&pubsubpb.PublishRequest{Topic: "projects/proj/topics/allowed2"},
	}}
	err := interceptor(nil, fs, info, func(_ any, ss grpc.ServerStream) error {
		first := &pubsubpb.PublishRequest{}
		if err := ss.RecvMsg(first); err != nil {
			return err
		}
		if err := ss.SendMsg(&pubsubpb.PublishResponse{}); err != nil {
			return err
		}
		second := &pubsubpb.PublishRequest{}
		if err := ss.RecvMsg(second); err != nil {
			return err
		}
		return ss.SendMsg(&pubsubpb.PublishResponse{})
	})
	if err != nil {
		t.Fatalf("multi-message authorized stream failed: %v", err)
	}
	if len(fs.sends) != 2 {
		t.Fatalf("sent %d responses, want 2", len(fs.sends))
	}

	// A later request targeting a resource the policy denies is rejected.
	fs2 := &fakeStream{ctx: authedCtx(token), recvs: []any{
		&pubsubpb.PublishRequest{Topic: "projects/proj/topics/allowed"},
		&pubsubpb.PublishRequest{Topic: "projects/proj/topics/denied"},
	}}
	err = interceptor(nil, fs2, info, func(_ any, ss grpc.ServerStream) error {
		first := &pubsubpb.PublishRequest{}
		if err := ss.RecvMsg(first); err != nil {
			return err
		}
		if err := ss.SendMsg(&pubsubpb.PublishResponse{}); err != nil {
			return err
		}
		second := &pubsubpb.PublishRequest{}
		if err := ss.RecvMsg(second); err != nil {
			if sendErr := ss.SendMsg(&pubsubpb.PublishResponse{}); status.Code(sendErr) != codes.PermissionDenied {
				t.Fatalf("send after denial code = %v, want PermissionDenied", status.Code(sendErr))
			}
			return err
		}
		t.Fatal("second denied request unexpectedly authorized")
		return nil
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("second-message denial code = %v, want PermissionDenied", status.Code(err))
	}
}

func TestGRPCAuthStreamFollowUpWithoutTargetReusesResolution(t *testing.T) {
	mode := iamauth.Mode{ValidateCredentials: true, Enforcement: true}
	auth, res := newAuthTest(t, mode)
	seedPolicy(t, res, iamauth.PolicyTypeTopic, "allowed", []any{map[string]any{
		"role": "roles/pubsub.publisher", "members": []any{"serviceAccount:sa@proj.iam.gserviceaccount.com"},
	}})
	token := gcauth.MintAccessToken("sa@proj.iam.gserviceaccount.com", "proj")
	interceptor := authStreamInterceptor(auth)
	info := &grpc.StreamServerInfo{FullMethod: "/example.v1.Bidi/FollowUp", IsServerStream: true, IsClientStream: true}
	fs := &fakeStream{ctx: authedCtx(token), recvs: []any{
		&pubsubpb.PublishRequest{Topic: "projects/proj/topics/allowed"},
		&pubsubpb.PublishRequest{},
	}}
	err := interceptor(nil, fs, info, func(_ any, ss grpc.ServerStream) error {
		first := &pubsubpb.PublishRequest{}
		if err := ss.RecvMsg(first); err != nil {
			return err
		}
		second := &pubsubpb.PublishRequest{}
		if err := ss.RecvMsg(second); err != nil {
			return err
		}
		return ss.SendMsg(&pubsubpb.PublishResponse{})
	})
	if err != nil {
		t.Fatalf("follow-up without target should reuse prior authorization: %v", err)
	}
}

func TestGRPCAuthStreamDefaultOffPassThrough(t *testing.T) {
	auth, _ := newAuthTest(t, iamauth.Mode{})
	interceptor := authStreamInterceptor(auth)
	info := &grpc.StreamServerInfo{FullMethod: "/example.v1.Bidi/Exchange", IsServerStream: true, IsClientStream: true}
	fs := &fakeStream{ctx: context.Background(), recvs: []any{
		&pubsubpb.PublishRequest{Topic: "projects/proj/topics/one"},
		&pubsubpb.PublishRequest{Topic: "projects/proj/topics/two"},
	}}
	err := interceptor(nil, fs, info, func(_ any, ss grpc.ServerStream) error {
		for i := 0; i < 2; i++ {
			req := &pubsubpb.PublishRequest{}
			if err := ss.RecvMsg(req); err != nil {
				return err
			}
			if err := ss.SendMsg(&pubsubpb.PublishResponse{}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("default-off stream denied: %v", err)
	}
	if len(fs.sends) != 2 {
		t.Fatalf("sent %d responses, want 2", len(fs.sends))
	}
}

func TestGRPCAuthStreamSoftDenialDoesNotDuplicateLogs(t *testing.T) {
	mode := iamauth.Mode{ValidateCredentials: true, Enforcement: true, SoftMode: true}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	auth, _ := newAuthTestWithLogger(t, mode, logger)
	token := gcauth.MintAccessToken("sa@proj.iam.gserviceaccount.com", "proj")
	interceptor := authStreamInterceptor(auth)
	info := &grpc.StreamServerInfo{FullMethod: "/example.v1.Bidi/Exchange", IsServerStream: true, IsClientStream: true}
	fs := &fakeStream{ctx: authedCtx(token), recvs: []any{
		&pubsubpb.PublishRequest{Topic: "projects/proj/topics/denied"},
	}}
	err := interceptor(nil, fs, info, func(_ any, ss grpc.ServerStream) error {
		req := &pubsubpb.PublishRequest{}
		if err := ss.RecvMsg(req); err != nil {
			return err
		}
		// Two responses on the same soft-denied message must not log twice.
		if err := ss.SendMsg(&pubsubpb.PublishResponse{}); err != nil {
			return err
		}
		return ss.SendMsg(&pubsubpb.PublishResponse{})
	})
	if err != nil {
		t.Fatalf("soft-mode stream failed: %v", err)
	}
	if n := strings.Count(logs.String(), "gcp iam policy denial allowed in soft mode"); n != 1 {
		t.Fatalf("soft denial logged %d times, want 1: %s", n, logs.String())
	}
}
