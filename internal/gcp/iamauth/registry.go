package iamauth

import (
	"context"
	"sync"
)

// OperationKey identifies one served operation on one transport.
type OperationKey struct {
	// Transport is "rest" or "grpc".
	Transport string
	// Service is the wire service name.
	Service string
	// Action is the REST action or fully-qualified gRPC method.
	Action string
}

// Adapter is implemented by service-owned IAM authorization adapters. An
// adapter declares the complete operation table for its service and resolves
// concrete request checks from decoded request fields.
type Adapter interface {
	// Service returns the wire service name this adapter owns.
	Service() string
	// Operations returns every mapped/unmapped operation owned by the service.
	Operations() []Operation
}

// Registry holds service adapters and operation mappings shared by REST and
// gRPC transports. Registration happens at startup before serving begins.
type Registry struct {
	mu       sync.RWMutex
	adapters map[string]Adapter
	ops      map[OperationKey]Operation
	grpc     map[string]grpcEntry
	// noAuth holds explicit no-auth surfaces and operation exemptions.
	noAuth *NoAuthRegistry
}

type grpcEntry struct {
	adapter Adapter
	spec    GRPCSpec
}

// NewRegistry returns an empty adapter registry with the default no-auth
// allowlist installed.
func NewRegistry() *Registry {
	return &Registry{
		adapters: make(map[string]Adapter),
		ops:      make(map[OperationKey]Operation),
		grpc:     make(map[string]grpcEntry),
		noAuth:   NewNoAuthRegistry(),
	}
}

// Register installs an adapter and all its declared operations.
func (r *Registry) Register(a Adapter) {
	if r == nil || a == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	svc := a.Service()
	r.adapters[svc] = a
	for _, op := range a.Operations() {
		if op.Service == "" {
			op.Service = svc
		}
		if op.ID == "" && op.Action != "" {
			op.ID = svc + "." + op.Action
		}
		r.ops[OperationKey{Transport: "rest", Service: op.Service, Action: op.Action}] = op
	}
	if gp, ok := a.(GRPCMethodSource); ok {
		for method, spec := range gp.GRPCMethods() {
			op := spec.Operation
			if op.Service == "" {
				op.Service = svc
			}
			if op.Action == "" {
				op.Action = method
			}
			if op.ID == "" {
				op.ID = svc + "." + method
			}
			if spec.Operation.ID == "" {
				spec.Operation = op
			}
			r.grpc[method] = grpcEntry{adapter: a, spec: spec}
			r.ops[OperationKey{Transport: "grpc", Service: op.Service, Action: method}] = op
		}
	}
}

// GRPCMethodSource is implemented by adapters that declare gRPC method maps.
type GRPCMethodSource interface {
	GRPCMethods() map[string]GRPCSpec
}

// ResolveGRPC resolves a fully-qualified gRPC method against registered
// adapters. Unknown methods return an unmapped Resolution (fail closed).
func (r *Registry) ResolveGRPC(ctx context.Context, env *AdapterEnv, fullMethod string, req any) (Resolution, error) {
	if r == nil {
		return Resolution{Operation: Operation{ID: fullMethod, Action: fullMethod}, Unmapped: true}, nil
	}
	r.mu.RLock()
	entry, ok := r.grpc[fullMethod]
	r.mu.RUnlock()
	if !ok {
		return Resolution{Operation: Operation{ID: fullMethod, Action: fullMethod}, Unmapped: true}, nil
	}
	if a, ok := entry.adapter.(*TableAdapter); ok {
		return a.ResolveGRPC(ctx, env, fullMethod, req)
	}
	if resolver, ok := entry.adapter.(GRPCResolver); ok {
		return resolver.ResolveGRPC(ctx, env, fullMethod, req)
	}
	// Adapter provided only a GRPCSpec via GRPCMethodSource.
	op := entry.spec.Operation
	if op.Service == "" {
		op.Service = entry.adapter.Service()
	}
	if op.Action == "" {
		op.Action = fullMethod
	}
	if op.ID == "" {
		op.ID = op.Service + "." + fullMethod
	}
	res := Resolution{Operation: op}
	if op.NoAuth || op.KnownUnmapped {
		return res, nil
	}
	if entry.spec.Resolve == nil {
		if op.FilterPermissions {
			return res, nil
		}
		return res, evalErr("gRPC operation has no check resolver", nil)
	}
	checks, err := entry.spec.Resolve(ctx, env, req)
	if err != nil {
		return res, err
	}
	res.Checks = checks
	return res, nil
}

// RegisterOperation adds or replaces one operation mapping.
func (r *Registry) RegisterOperation(key OperationKey, op Operation) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ops[key] = op
}

// Operation returns the mapping for one transport operation.
func (r *Registry) Operation(transport, service, action string) (Operation, bool) {
	if r == nil {
		return Operation{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	op, ok := r.ops[OperationKey{Transport: transport, Service: service, Action: action}]
	return op, ok
}

// Adapter returns the adapter for service.
func (r *Registry) Adapter(service string) (Adapter, bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	a, ok := r.adapters[service]
	return a, ok
}

// Operations returns all registered operation mappings for coverage and
// inventory checks.
func (r *Registry) Operations() []Operation {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Operation, 0, len(r.ops))
	seen := make(map[string]bool, len(r.ops))
	for _, op := range r.ops {
		if seen[op.ID] {
			continue
		}
		seen[op.ID] = true
		out = append(out, op)
	}
	return out
}

// NoAuth returns the no-auth surface registry.
func (r *Registry) NoAuth() *NoAuthRegistry {
	if r == nil {
		return nil
	}
	return r.noAuth
}

// RegisterNoAuthSurface adds an explicit unauthenticated HTTP surface.
func (r *Registry) RegisterNoAuthSurface(s NoAuthSurface) {
	if r == nil || r.noAuth == nil {
		return
	}
	r.noAuth.Register(s)
}
