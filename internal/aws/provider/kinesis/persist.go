package kinesis

import (
	"bytes"
	"context"
	"errors"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

const rtKinesisState = "kinesis_state"

// kinesisReadOnly lists actions that only read state; they restore the
// persisted snapshot but do not write one back.
var kinesisReadOnly = map[string]bool{
	"Kinesis.DescribeStream":         true,
	"Kinesis.DescribeStreamSummary":  true,
	"Kinesis.ListStreams":            true,
	"Kinesis.DescribeLimits":         true,
	"Kinesis.GetRecords":             true,
	"Kinesis.ListShards":             true,
	"Kinesis.ListStreamConsumers":    true,
	"Kinesis.DescribeStreamConsumer": true,
	"Kinesis.ListTagsForStream":      true,
	"Kinesis.GetResourcePolicy":      true,
}

func scopeKeyFor(nr *model.NormalizedRequest) string {
	return nr.AccountID + "|" + nr.Region
}

// ensureLoaded merges the persisted stream snapshot for this account/region
// into the in-memory store on the first request in that scope.
func (p *Provider) ensureLoaded(ctx context.Context, nr *model.NormalizedRequest) error {
	if p.resources == nil {
		return nil
	}
	key := scopeKeyFor(nr)
	p.loadMu.Lock()
	defer p.loadMu.Unlock()
	if p.loadedScopes[key] {
		return nil
	}
	// An admin import restores the store directly; do not overwrite it with a
	// staler ResourceStore snapshot.
	if p.store.HasStreamsInScope(nr.AccountID, nr.Region) {
		p.loadedScopes[key] = true
		return nil
	}
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtKinesisState, key)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			p.loadedScopes[key] = true
			return nil
		}
		return err
	}
	if err := p.store.RestoreMerge(ctx, bytes.NewReader(e.Data)); err != nil {
		return err
	}
	p.loadedScopes[key] = true
	return nil
}

// persist writes the account/region subset of the in-memory store through the
// ResourceStore. Streams, shards, records, iterators and metadata all ride in
// the same snapshot.
func (p *Provider) persist(ctx context.Context, nr *model.NormalizedRequest) {
	if p.resources == nil {
		return
	}
	var buf bytes.Buffer
	if err := p.store.SnapshotScope(ctx, nr.AccountID, nr.Region, &buf); err != nil {
		return
	}
	key := scopeKeyFor(nr)
	_ = p.resources.Upsert(ctx, nr.AccountID, nr.Region, store.ResourceEntry{
		Type: rtKinesisState,
		ID:   key,
		Data: buf.Bytes(),
	})
}

// Name identifies the post-restore hook.
func (p *Provider) Name() string { return "kinesis" }

// OnRestore makes the next request read the imported state: the store's own
// document is empty if the source had not loaded it when it was exported.
func (p *Provider) OnRestore(context.Context) error {
	p.loadMu.Lock()
	defer p.loadMu.Unlock()
	if p.loadedScopes != nil {
		p.loadedScopes = make(map[string]bool)
	}
	return nil
}
