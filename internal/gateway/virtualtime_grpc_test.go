package gateway

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/virtualtime"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func grpcOwnerInState(t *testing.T, state virtualtime.State) *virtualtime.Owner {
	t.Helper()
	return gatewayOwnerInState(t, state)
}

func TestVirtualGRPCInterceptorsAllStates(t *testing.T) {
	states := []struct {
		state virtualtime.State
		code  virtualtime.Code
	}{
		{virtualtime.StateConnecting, virtualtime.CodeUnavailable},
		{virtualtime.StateHealthyIdle, ""},
		{virtualtime.StateHealthyActive, virtualtime.CodeAdvanceInProgress},
		{virtualtime.StateDegraded, virtualtime.CodeUnavailable},
		{virtualtime.StateLost, virtualtime.CodeUnavailable},
		{virtualtime.StateIncomplete, virtualtime.CodeIncomplete},
	}
	for _, tc := range states {
		t.Run(string(tc.state), func(t *testing.T) {
			owner := grpcOwnerInState(t, tc.state)
			unary := VirtualTimeUnaryInterceptor(owner)
			stream := VirtualTimeStreamInterceptor(owner)

			// Cloud business unary method.
			called := false
			_, err := unary(context.Background(), "req", &grpc.UnaryServerInfo{FullMethod: "/jaiscloud.test.Business/Get"}, func(context.Context, any) (any, error) {
				called = true
				return "ok", nil
			})
			if tc.code == "" {
				if err != nil || !called {
					t.Fatalf("healthy idle unary = err %v called=%v, want pass-through", err, called)
				}
			} else {
				if called {
					t.Fatal("business unary handler called while denied")
				}
				if status.Code(err) != codes.Unavailable {
					t.Fatalf("unary err = %v, want Unavailable", err)
				}
				if got := status.Convert(err).Message(); !strings.Contains(got, string(tc.code)) {
					t.Fatalf("unary message = %q, want %s", got, tc.code)
				}
			}

			// Cloud business stream method.
			streamCalled := false
			err = stream(nil, nil, &grpc.StreamServerInfo{FullMethod: "/jaiscloud.test.Business/Watch"}, func(any, grpc.ServerStream) error {
				streamCalled = true
				return nil
			})
			if tc.code == "" {
				if err != nil || !streamCalled {
					t.Fatalf("healthy idle stream = err %v called=%v, want pass-through", err, streamCalled)
				}
			} else {
				if streamCalled {
					t.Fatal("business stream handler called while denied")
				}
				if status.Code(err) != codes.Unavailable {
					t.Fatalf("stream err = %v, want Unavailable", err)
				}
				if got := status.Convert(err).Message(); !strings.Contains(got, string(tc.code)) {
					t.Fatalf("stream message = %q, want %s", got, tc.code)
				}
			}

			// Health and reflection allowlist remain available in every state.
			for _, method := range []string{
				"/grpc.health.v1.Health/Check",
				"/grpc.health.v1.Health/Watch",
				"/grpc.reflection.v1alpha.ServerReflection/ServerReflectionInfo",
				"/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
			} {
				hc := false
				_, herr := unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) {
					hc = true
					return "ok", nil
				})
				if herr != nil || !hc {
					t.Fatalf("allowlisted unary %s = err %v called=%v", method, herr, hc)
				}
				sc := false
				serr := stream(nil, nil, &grpc.StreamServerInfo{FullMethod: method}, func(any, grpc.ServerStream) error {
					sc = true
					return nil
				})
				if serr != nil || !sc {
					t.Fatalf("allowlisted stream %s = err %v called=%v", method, serr, sc)
				}
			}
		})
	}
}

func TestVirtualTimeGRPCOptionsInstallsInterceptors(t *testing.T) {
	opts := VirtualTimeGRPCOptions(gatewayOwnerInState(t, virtualtime.StateHealthyIdle))
	if len(opts) != 2 {
		t.Fatalf("VirtualTimeGRPCOptions returned %d options, want 2", len(opts))
	}
	// Must be accepted by a real grpc.Server constructor.
	srv := grpc.NewServer(opts...)
	srv.Stop()
}
