package grpc

import (
	"context"
	"sync"

	"jaiscloud/internal/gcp/iamauth"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// AuthServerOptions returns the gRPC unary/stream authentication and
// authorization interceptors for the GCP server. It returns nil when auth is
// not configured (flags off), leaving the default pass-through server intact.
func AuthServerOptions(auth *iamauth.GRPCAuthorizer) []grpc.ServerOption {
	if auth == nil || !auth.Mode.Active() {
		return nil
	}
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(authUnaryInterceptor(auth)),
		grpc.ChainStreamInterceptor(authStreamInterceptor(auth)),
	}
}

func authUnaryInterceptor(auth *iamauth.GRPCAuthorizer) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		ctx, resolution, pe := auth.AuthorizeUnary(ctx, info.FullMethod, req)
		if pe != nil {
			return nil, GRPCStatus(pe)
		}
		resp, err := handler(ctx, req)
		if err != nil {
			return resp, err
		}
		if resolution.Operation.FilterPermissions {
			filterTestIamPermissionsResponse(ctx, req, resp, auth, resolution)
		}
		return resp, nil
	}
}

// filterTestIamPermissionsResponse replaces the response's "permissions"
// repeated string field with the subset the authenticated principal is allowed
// on the target resource.
func filterTestIamPermissionsResponse(ctx context.Context, req, resp any, auth *iamauth.GRPCAuthorizer, resolution iamauth.Resolution) {
	requested := protoStringSlice(req, "permissions")
	if len(requested) == 0 {
		return
	}
	principal := iamauth.PrincipalFrom(ctx)
	allowed := auth.FilterPermissionsForResolution(ctx, principal, resolution, requested)
	setProtoStringSlice(resp, "permissions", allowed)
}

func protoMessage(v any) (protoreflect.Message, bool) {
	pm, ok := v.(proto.Message)
	if !ok || pm == nil {
		return nil, false
	}
	return pm.ProtoReflect(), true
}

func protoStringSlice(v any, field string) []string {
	m, ok := protoMessage(v)
	if !ok {
		return nil
	}
	fd := m.Descriptor().Fields().ByName(protoreflect.Name(field))
	if fd == nil || !fd.IsList() || fd.Kind() != protoreflect.StringKind {
		return nil
	}
	list := m.Get(fd).List()
	out := make([]string, 0, list.Len())
	for i := 0; i < list.Len(); i++ {
		out = append(out, list.Get(i).String())
	}
	return out
}

func setProtoStringSlice(v any, field string, values []string) {
	m, ok := protoMessage(v)
	if !ok {
		return
	}
	fd := m.Descriptor().Fields().ByName(protoreflect.Name(field))
	if fd == nil || !fd.IsList() || fd.Kind() != protoreflect.StringKind {
		return
	}
	list := m.Mutable(fd).List()
	list.Truncate(0)
	for _, s := range values {
		list.Append(protoreflect.ValueOfString(s))
	}
}

func protoStringField(v any, field string) string {
	m, ok := protoMessage(v)
	if !ok {
		return ""
	}
	fd := m.Descriptor().Fields().ByName(protoreflect.Name(field))
	if fd == nil || fd.Kind() != protoreflect.StringKind {
		return ""
	}
	return m.Get(fd).String()
}

func authStreamInterceptor(auth *iamauth.GRPCAuthorizer) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		wrapped := &authServerStream{
			ServerStream: ss,
			auth:         auth,
			fullMethod:   info.FullMethod,
		}
		return handler(srv, wrapped)
	}
}

// authServerStream authorizes the first request message read from a streaming
// RPC, rejects conflicting StreamingPull subscription fields on later
// messages, re-resolves and authorizes later messages on other streams when
// they target a resource, and re-evaluates the stream's checks on response
// delivery. State is guarded by mu because gRPC handlers may receive and send
// concurrently.
type authServerStream struct {
	grpc.ServerStream
	auth       *iamauth.GRPCAuthorizer
	fullMethod string

	mu           sync.Mutex
	ctx          context.Context
	authorized   bool
	principal    iamauth.Principal
	resolution   iamauth.Resolution
	policyDenied bool
	terminalErr  error
}

func (s *authServerStream) Context() context.Context {
	s.mu.Lock()
	ctx := s.ctx
	s.mu.Unlock()
	if ctx != nil {
		return ctx
	}
	return s.ServerStream.Context()
}

func (s *authServerStream) RecvMsg(m any) error {
	s.mu.Lock()
	terminal := s.terminalErr
	s.mu.Unlock()
	if terminal != nil {
		return terminal
	}
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.auth == nil || !s.auth.Mode.Active() {
		return nil
	}
	if s.authorized {
		if isStreamingPullMethod(s.fullMethod) {
			// A later StreamingPull request must not carry a conflicting or
			// repeated subscription field; the subscription itself is immutable
			// for the stream, so the first-message resolution stays in force.
			if protoStringField(m, "subscription") != "" {
				return status.Error(codes.InvalidArgument, "subscription may only be set on the first StreamingPull request")
			}
			return nil
		}
		if !s.auth.Mode.Enforcement || !s.auth.StreamFollowUpTargetsResource(s.fullMethod, m) {
			return nil
		}
		resolution, softDenied, pe := s.auth.AuthorizeStreamMessage(s.ctx, s.fullMethod, m)
		if pe != nil {
			s.terminalErr = GRPCStatus(pe)
			return s.terminalErr
		}
		s.resolution = resolution
		s.policyDenied = softDenied
		return nil
	}
	ctx, resolution, pe := s.auth.AuthorizeUnary(s.ServerStream.Context(), s.fullMethod, m)
	if pe != nil {
		return GRPCStatus(pe)
	}
	s.ctx = ctx
	s.principal = iamauth.PrincipalFrom(ctx)
	s.resolution = resolution
	if ac, ok := iamauth.AuthContextFrom(ctx); ok && ac != nil {
		s.policyDenied = ac.PolicyDenied
	}
	s.authorized = true
	return nil
}

func (s *authServerStream) SendMsg(m any) error {
	if s.auth == nil || !s.auth.Mode.Active() {
		return s.ServerStream.SendMsg(m)
	}
	s.mu.Lock()
	authorized := s.authorized
	ctx := s.ctx
	principal := s.principal
	resolution := s.resolution
	policyDenied := s.policyDenied
	terminalErr := s.terminalErr
	s.mu.Unlock()
	if terminalErr != nil {
		return terminalErr
	}
	if !authorized {
		// Never send a response on an unauthorized/empty stream.
		return status.Error(codes.Unauthenticated, "stream was not authenticated")
	}
	if ctx == nil {
		ctx = s.ServerStream.Context()
	}
	if s.auth.Service != nil && s.auth.Mode.Enforcement && !resolution.Operation.NoAuth && !resolution.Operation.FilterPermissions {
		if !policyDenied {
			result := s.auth.Service.Authorize(ctx, principal, resolution, "grpc")
			if result.SoftDenied {
				s.mu.Lock()
				s.policyDenied = true
				s.mu.Unlock()
			} else if !result.Allowed {
				err := status.Error(codes.PermissionDenied, "permission denied")
				if result.Error != nil {
					err = GRPCStatus(result.Error)
				}
				s.mu.Lock()
				s.terminalErr = err
				s.mu.Unlock()
				return err
			}
		}
	}
	return s.ServerStream.SendMsg(m)
}

func isStreamingPullMethod(fullMethod string) bool {
	return fullMethod == "/google.pubsub.v1.Subscriber/StreamingPull"
}
