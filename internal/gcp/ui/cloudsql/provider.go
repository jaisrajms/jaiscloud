package cloudsqlui

import (
	"context"

	"jaiscloud/internal/model"
)

// ProviderInterface is the subset of *cloudsql.Provider used by the Cloud SQL
// console handlers. It keeps the UI decoupled from the provider package while
// preserving the provider's wire action names so routed.go can forward each
// call through the service registry when a plugin overrides Cloud SQL.
type ProviderInterface interface {
	InstancesList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	InstancesGet(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	InstancesInsert(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	InstancesPatch(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	InstancesDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	InstancesRestart(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)

	DatabasesList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	DatabasesInsert(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	DatabasesPatch(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	DatabasesDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)

	UsersList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	UsersInsert(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	UsersUpdate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	UsersDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)

	SslCertsList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	SslCertsInsert(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	SslCertsDelete(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)

	OperationsList(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
	ListTiers(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error)
}
