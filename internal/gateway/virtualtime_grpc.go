package gateway

import (
	"context"
	"errors"
	"strings"

	"jaiscloud/internal/virtualtime"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// VirtualGRPCMethodAllowed reports the virtual-time rejection for a gRPC method
// in the current mode state. Status/health/reflection methods remain allowed;
// all cloud business methods require healthy idle.
func VirtualGRPCMethodAllowed(owner *virtualtime.Owner, fullMethod string) error {
	if owner == nil {
		return nil
	}
	if strings.HasPrefix(fullMethod, "/grpc.health.v1.Health/") ||
		strings.HasPrefix(fullMethod, "/grpc.reflection.") {
		return nil
	}
	err := owner.CheckBusiness()
	if err == nil {
		return nil
	}
	var ve *virtualtime.Error
	if errors.As(err, &ve) && ve != nil {
		return status.Error(codes.Unavailable, string(ve.Code)+": "+ve.Message)
	}
	return status.Error(codes.Unavailable, err.Error())
}

// VirtualTimeUnaryInterceptor denies gRPC unary cloud business calls unless
// virtual time is healthy idle (or virtual time is not configured).
func VirtualTimeUnaryInterceptor(owner *virtualtime.Owner) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := VirtualGRPCMethodAllowed(owner, info.FullMethod); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
}

// VirtualTimeStreamInterceptor denies gRPC streaming cloud business calls
// unless virtual time is healthy idle (or virtual time is not configured).
func VirtualTimeStreamInterceptor(owner *virtualtime.Owner) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := VirtualGRPCMethodAllowed(owner, info.FullMethod); err != nil {
			return err
		}
		return handler(srv, ss)
	}
}

// VirtualTimeGRPCOptions returns the gRPC server options that apply the
// virtual-time unary/stream business guards.
func VirtualTimeGRPCOptions(owner *virtualtime.Owner) []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.ChainUnaryInterceptor(VirtualTimeUnaryInterceptor(owner)),
		grpc.ChainStreamInterceptor(VirtualTimeStreamInterceptor(owner)),
	}
}
