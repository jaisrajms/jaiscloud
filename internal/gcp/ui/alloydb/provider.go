package alloydbui

import (
	"context"

	"jaiscloud/internal/model"
)

// ProviderInterface is the subset of *alloydb.Provider used by the AlloyDB
// console handlers. It keeps the UI decoupled from the provider package while
// preserving the provider's wire action names so routed.go can forward each
// call through the service registry when a plugin overrides AlloyDB.
type ProviderInterface interface {
	CreateCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	GetCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	ListClusters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	UpdateCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	DeleteCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)

	CreateInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	GetInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	ListInstances(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	UpdateInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	DeleteInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)

	CreateUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	GetUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	ListUsers(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	UpdateUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	DeleteUser(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)

	ListOperations(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	DataPlaneInfo() map[string]any
	ListLocations(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
}
