package ecr

import (
	"bytes"
	"context"
	"errors"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

const rtECRState = "ecr_state"

// ecrReadOnly lists actions that only read state; they restore the persisted
// snapshot but never write one back.
var ecrReadOnly = map[string]bool{
	"ECR.DescribeRepositories":               true,
	"ECR.BatchGetImage":                      true,
	"ECR.ListImages":                         true,
	"ECR.DescribeImages":                     true,
	"ECR.BatchCheckLayerAvailability":        true,
	"ECR.GetAuthorizationToken":              true,
	"ECR.GetLifecyclePolicy":                 true,
	"ECR.GetLifecyclePolicyPreview":          true,
	"ECR.GetRepositoryPolicy":                true,
	"ECR.ListTagsForResource":                true,
	"ECR.DescribeImageScanFindings":          true,
	"ECR.DescribePullThroughCacheRules":      true,
	"ECR.GetRegistryPolicy":                  true,
	"ECR.DescribeRegistry":                   true,
	"ECR.DescribeRepositoriesForReplication": true,
}

// ensureLoaded restores the persisted repository snapshot on the first request.
// The ECR store keeps all accounts and regions in one snapshot (as its
// Snapshot/Restore already do), so one blob is stored per account under the
// global region, matching the Logs provider.
func (p *Provider) ensureLoaded(ctx context.Context, nr *model.NormalizedRequest) {
	_ = p.ensureLoadedRequired(ctx, nr)
}

// ensureLoadedRequired is ensureLoaded with store errors propagated so
// authorization lookups fail closed when the snapshot cannot be read.
func (p *Provider) ensureLoadedRequired(ctx context.Context, nr *model.NormalizedRequest) error {
	if p.resources == nil {
		return nil
	}
	p.loadMu.Lock()
	defer p.loadMu.Unlock()
	if p.loaded {
		return nil
	}
	// An admin import restores the store directly; do not overwrite it with a
	// staler ResourceStore snapshot.
	if empty, err := p.store.IsEmpty(ctx); err == nil && !empty {
		p.loaded = true
		return nil
	}
	e, err := p.resources.Get(ctx, nr.AccountID, store.GlobalRegion, rtECRState, "state")
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			p.loaded = true
			return nil
		}
		return err
	}
	if err := p.store.RestoreWithScope(ctx, bytes.NewReader(e.Data), nr.AccountID, nr.Region); err != nil {
		return err
	}
	p.loaded = true
	return nil
}

// persist writes the current repository metadata snapshot through the
// ResourceStore. Image manifests/layers are not stored here; lite mode has no
// blob plane.
func (p *Provider) persist(ctx context.Context, nr *model.NormalizedRequest) {
	if p.resources == nil {
		return
	}
	var buf bytes.Buffer
	if err := p.store.Snapshot(ctx, &buf); err != nil {
		return
	}
	_ = p.resources.Upsert(ctx, nr.AccountID, store.GlobalRegion, store.ResourceEntry{
		Type: rtECRState,
		ID:   "state",
		Data: buf.Bytes(),
	})
}

// Name identifies the post-restore hook.
func (p *Provider) Name() string { return "ecr" }

// OnRestore makes the next request read the imported state: the store's own
// document is empty if the source had not loaded it when it was exported.
func (p *Provider) OnRestore(context.Context) error {
	p.loadMu.Lock()
	defer p.loadMu.Unlock()
	p.loaded = false
	return nil
}
