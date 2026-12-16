package grpc

import (
	"context"
	"errors"
	"io"

	"jaiscloud/internal/gcp/iamauth"
	"jaiscloud/internal/model"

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
// messages, and re-evaluates the stream's checks on every response delivery.
type authServerStream struct {
	grpc.ServerStream
	auth       *iamauth.GRPCAuthorizer
	fullMethod string
	ctx        context.Context
	authorized bool
	principal  iamauth.Principal
	resolution iamauth.Resolution
	recvCount  int
}

func (s *authServerStream) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return s.ServerStream.Context()
}

func (s *authServerStream) RecvMsg(m any) error {
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	s.recvCount++
	if s.authorized {
		// A later StreamingPull request must not carry a conflicting or
		// repeated subscription field.
		if isStreamingPullMethod(s.fullMethod) && protoStringField(m, "subscription") != "" {
			return status.Error(codes.InvalidArgument, "subscription may only be set on the first StreamingPull request")
		}
		return nil
	}
	ctx, resolution, pe := s.auth.AuthorizeUnary(s.ServerStream.Context(), s.fullMethod, m)
	if pe != nil {
		return GRPCStatus(pe)
	}
	s.ctx = ctx
	s.principal = iamauth.PrincipalFrom(ctx)
	s.resolution = resolution
	s.authorized = true
	return nil
}

func (s *authServerStream) SendMsg(m any) error {
	if !s.authorized {
		// Never send a response on an unauthorized/empty stream.
		return status.Error(codes.Unauthenticated, "stream was not authenticated")
	}
	if s.auth.Service != nil && s.auth.Mode.Enforcement && !s.resolution.Operation.NoAuth && !s.resolution.Operation.FilterPermissions {
		result := s.auth.Service.Authorize(s.Context(), s.principal, s.resolution, "grpc")
		if !result.Allowed {
			if result.Error != nil {
				return GRPCStatus(result.Error)
			}
			return status.Error(codes.PermissionDenied, "permission denied")
		}
	}
	return s.ServerStream.SendMsg(m)
}

func isStreamingPullMethod(fullMethod string) bool {
	return fullMethod == "/google.pubsub.v1.Subscriber/StreamingPull"
}

// AsGRPCStatus converts a provider error to a gRPC status using the shared
// error mapping (exported helper used by the auth interceptor and tests).
func AsGRPCStatus(pe *model.ProviderError) error {
	if pe == nil {
		return nil
	}
	var err error = pe
	if errors.Is(err, io.EOF) {
		return status.Error(codes.Unknown, pe.Message)
	}
	return GRPCStatus(err)
}
