// Package firehose implements the Kinesis Firehose delivery stream provider.
package firehose

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"jaiscloud/internal/aws/store/object"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

const rtDeliveryStream = "firehose_delivery_stream"

// maxBufferBytes is the per-stream buffer size threshold that triggers an early flush.
const maxBufferBytes = 5 * 1024 * 1024

// flushInterval is how often the background goroutine flushes all buffers.
const flushInterval = 60 * time.Second

// BucketChecker can check whether an S3 bucket exists.
type BucketChecker interface {
	GetBucket(ctx context.Context, bucket string) (map[string]any, error)
}

// S3Writer can write objects directly to S3.
type S3Writer interface {
	InternalPutObject(ctx context.Context, bucket, key, contentType string, data []byte) error
}

type Provider struct {
	resources store.ResourceStore
	s3meta    BucketChecker
	s3writer  S3Writer

	mu      sync.Mutex
	buffers map[string][]string // streamName → buffered records (base64-decoded)

	// Virtual-time state. All fields are zero/nil in default wall mode.
	vtMu         sync.Mutex
	vt           *virtualtime.Client
	guard        *virtualtime.EffectBoundary
	timers       map[string]firehoseTimerState
	streamTimers map[string]string
	handled      map[string]virtualtime.WakeResult
	handledSeq   []string
	timerGen     uint64
	wakeMu       sync.Mutex

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func New(resources store.ResourceStore) *Provider {
	p := &Provider{
		resources:    resources,
		buffers:      make(map[string][]string),
		timers:       make(map[string]firehoseTimerState),
		streamTimers: make(map[string]string),
		handled:      make(map[string]virtualtime.WakeResult),
	}
	return p
}

// Start launches the background flush goroutine. In virtual mode no wall
// ticker is created; flushes are driven exclusively by authority-dispatched
// per-stream virtual timer wakes.
func (p *Provider) Start() {
	if p.virtualClient() != nil || clock.IsVirtualClockInstalled() {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		// Real wall time: background flush ticker fires on real elapsed time.
		// Firehose buffering is a delivery-infrastructure concern, not a business
		// timestamp — it must run on actual wall time so buffers are flushed even
		// when the emulated clock is frozen. In virtual mode Start returns before
		// creating this ticker (see above).
		ticker := time.NewTicker(flushInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				if p.virtualClient() != nil || clock.IsVirtualClockInstalled() {
					return
				}
				p.FlushAll(ctx)
			case <-ctx.Done():
				return
			}
		}
	}()
}

// Shutdown stops the background flusher.
func (p *Provider) Shutdown(ctx context.Context) error {
	if p.cancel != nil {
		p.cancel()
	}
	done := make(chan struct{})
	go func() {
		p.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WithS3Meta wires an S3 object-metadata store so CreateDeliveryStream can
// validate that the target bucket exists.
func (p *Provider) WithS3Meta(s3 BucketChecker) *Provider {
	p.s3meta = s3
	return p
}

// WithS3Writer wires an S3 writer for delivery stream flushing.
func (p *Provider) WithS3Writer(w S3Writer) *Provider {
	p.s3writer = w
	return p
}

// bucketNameFromARN extracts the bucket name from an S3 ARN like
// arn:aws:s3:::bucket-name
func bucketNameFromARN(arn string) string {
	// arn:aws:s3:::bucket-name  — last colon-segment is the bucket
	parts := strings.Split(arn, ":")
	if len(parts) > 0 {
		return parts[len(parts)-1]
	}
	return ""
}

// ensure the interface is satisfied at compile time
var _ BucketChecker = (objectstore.ObjectMetaStore)(nil)

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Firehose.CreateDeliveryStream":          p.CreateDeliveryStream,
		"Firehose.DeleteDeliveryStream":          p.DeleteDeliveryStream,
		"Firehose.DescribeDeliveryStream":        p.DescribeDeliveryStream,
		"Firehose.ListDeliveryStreams":           p.ListDeliveryStreams,
		"Firehose.UpdateDestination":             p.UpdateDestination,
		"Firehose.PutRecord":                     p.PutRecord,
		"Firehose.PutRecordBatch":                p.PutRecordBatch,
		"Firehose.StartDeliveryStreamEncryption": p.StartDeliveryStreamEncryption,
		"Firehose.StopDeliveryStreamEncryption":  p.StopDeliveryStreamEncryption,
		"Firehose.TagDeliveryStream":             p.TagDeliveryStream,
		"Firehose.UntagDeliveryStream":           p.UntagDeliveryStream,
		"Firehose.ListTagsForDeliveryStream":     p.ListTagsForDeliveryStream,
	}
}

type deliveryStream struct {
	Name            string            `json:"DeliveryStreamName"`
	ARN             string            `json:"DeliveryStreamARN"`
	Status          string            `json:"DeliveryStreamStatus"`
	Type            string            `json:"DeliveryStreamType"`
	VersionID       string            `json:"VersionId"`
	Tags            map[string]string `json:"Tags"`
	Encrypted       bool              `json:"Encrypted"`
	CreateTimestamp time.Time         `json:"CreateTimestamp"`
	Destinations    []map[string]any  `json:"Destinations"`
	RecordCount     int               `json:"RecordCount"`
	S3Bucket        string            `json:"S3Bucket,omitempty"`
	S3Prefix        string            `json:"S3Prefix,omitempty"`
}

func randHex(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func str(params map[string]any, key string) string {
	v, _ := params[key].(string)
	return v
}

func fhErr(code, msg string, status int) error {
	return model.NewProviderError(code, msg, status)
}

func streamToWire(s deliveryStream) map[string]any {
	return map[string]any{
		"DeliveryStreamName":   s.Name,
		"DeliveryStreamARN":    s.ARN,
		"DeliveryStreamStatus": s.Status,
		"DeliveryStreamType":   s.Type,
		"VersionId":            s.VersionID,
		"HasMoreDestinations":  false,
		"Destinations":         s.Destinations,
		"CreateTimestamp":      s.CreateTimestamp.Unix(),
		"LastUpdateTimestamp":  s.CreateTimestamp.Unix(),
		"DeliveryStreamEncryptionConfiguration": map[string]any{
			"Status": func() string {
				if s.Encrypted {
					return "ENABLED"
				}
				return "DISABLED"
			}(),
		},
	}
}

func (p *Provider) loadStream(ctx context.Context, account, region, name string) (deliveryStream, error) {
	e, err := p.resources.Get(ctx, account, region, rtDeliveryStream, name)
	if err != nil {
		return deliveryStream{}, fhErr("ResourceNotFoundException", "Delivery stream not found: "+name, http.StatusBadRequest)
	}
	var s deliveryStream
	_ = json.Unmarshal(e.Data, &s)
	return s, nil
}

func (p *Provider) saveStream(ctx context.Context, account, region string, s deliveryStream) error {
	data, _ := json.Marshal(s)
	entry := store.ResourceEntry{Type: rtDeliveryStream, ID: s.Name, Data: data}
	return p.mutate(ctx, "firehose.Provider.saveStream", func() error {
		return p.resources.Upsert(ctx, account, region, entry)
	})
}

func extractDestinations(params map[string]any) []map[string]any {
	var dests []map[string]any
	for _, key := range []string{"S3DestinationConfiguration", "ExtendedS3DestinationConfiguration", "RedshiftDestinationConfiguration", "HttpEndpointDestinationConfiguration"} {
		if v, ok := params[key]; ok {
			dests = append(dests, map[string]any{
				"DestinationId": randHex(4),
				key:             v,
			})
		}
	}
	if len(dests) == 0 {
		dests = []map[string]any{{"DestinationId": randHex(4)}}
	}
	return dests
}

func extractS3Config(params map[string]any) (bucket, prefix string) {
	for _, key := range []string{"S3DestinationConfiguration", "ExtendedS3DestinationConfiguration"} {
		if cfg, ok := params[key].(map[string]any); ok {
			bucketARN, _ := cfg["BucketARN"].(string)
			bucket = bucketNameFromARN(bucketARN)
			prefix, _ = cfg["Prefix"].(string)
			return
		}
	}
	return "", ""
}

func (p *Provider) CreateDeliveryStream(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdleOrGuard(ctx, "firehose.Provider.CreateDeliveryStream", func(idleCtx context.Context) error {
		var rerr error
		resp, rerr = p.createDeliveryStreamTx(idleCtx, nr)
		return rerr
	})
	return resp, err
}

func (p *Provider) createDeliveryStreamTx(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "firehose.Provider.CreateDeliveryStream"); err != nil {
		return nil, err
	}
	name := str(nr.Params, "DeliveryStreamName")
	if name == "" {
		return nil, fhErr("InvalidArgumentException", "DeliveryStreamName is required", http.StatusBadRequest)
	}
	if len(name) > 64 {
		return nil, fhErr("InvalidArgumentException", "DeliveryStreamName must be <= 64 chars", http.StatusBadRequest)
	}

	if _, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDeliveryStream, name); err == nil {
		return nil, fhErr("ResourceInUseException", "Delivery stream "+name+" already exists", http.StatusBadRequest)
	}

	// Check 50-stream limit
	if entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtDeliveryStream, ""); len(entries) >= 50 {
		return nil, fhErr("LimitExceededException", "Maximum number of delivery streams reached (50)", http.StatusBadRequest)
	}

	// Validate S3 destination bucket if configured
	if s3Cfg, ok := nr.Params["S3DestinationConfiguration"].(map[string]any); ok {
		if bucketARN, _ := s3Cfg["BucketARN"].(string); bucketARN != "" {
			bucketName := bucketNameFromARN(bucketARN)
			if p.s3meta != nil && bucketName != "" {
				if _, err := p.s3meta.GetBucket(ctx, bucketName); err != nil {
					return nil, fhErr("InvalidArgumentException", "S3 bucket does not exist: "+bucketName, http.StatusBadRequest)
				}
			}
		}
	}

	streamType := str(nr.Params, "DeliveryStreamType")
	if streamType == "" {
		streamType = "DirectPut"
	}
	bucket, prefix := extractS3Config(nr.Params)
	s := deliveryStream{
		Name:            name,
		ARN:             nr.ResourceID("firehose-stream", name),
		Status:          "ACTIVE",
		Type:            streamType,
		VersionID:       "1",
		Tags:            map[string]string{},
		CreateTimestamp: clock.Now(),
		Destinations:    extractDestinations(nr.Params),
		S3Bucket:        bucket,
		S3Prefix:        prefix,
	}
	if err := p.saveStream(ctx, nr.AccountID, nr.Region, s); err != nil {
		return nil, fmt.Errorf("firehose: create delivery stream: %w", err)
	}
	if vt := p.virtualClient(); vt != nil {
		due := clock.Now().UTC().Add(flushInterval)
		timerID := firehoseOccurrenceTimerID(nr.AccountID, nr.Region, name, due)
		st := firehoseTimerState{
			timerID:        timerID,
			idempotencyKey: fmt.Sprintf("%s/r", timerID),
			due:            due,
			account:        nr.AccountID,
			region:         nr.Region,
			stream:         name,
			streamKey:      streamTimerKey(nr.AccountID, nr.Region, name),
		}
		if _, err := p.registerFirehoseTimer(ctx, vt, st); err != nil {
			if derr := p.mutate(ctx, "firehose.Provider.CreateDeliveryStream.rollback", func() error {
				return p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDeliveryStream, name)
			}); derr != nil {
				return nil, fmt.Errorf("firehose: register flush timer: %v (rollback delete failed: %v)", err, derr)
			}
			return nil, fmt.Errorf("firehose: register flush timer: %w", err)
		}
	}
	return provider.OK(map[string]any{"DeliveryStreamARN": s.ARN}), nil
}

func (p *Provider) DeleteDeliveryStream(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	var resp *model.ProviderResponse
	err := p.withIdleOrGuard(ctx, "firehose.Provider.DeleteDeliveryStream", func(idleCtx context.Context) error {
		var rerr error
		resp, rerr = p.deleteDeliveryStreamTx(idleCtx, nr)
		return rerr
	})
	return resp, err
}

func (p *Provider) deleteDeliveryStreamTx(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := p.ensureGuard(ctx, "firehose.Provider.DeleteDeliveryStream"); err != nil {
		return nil, err
	}
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	rawEntry, rawErr := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDeliveryStream, name)
	key := bufferKey(nr.AccountID, nr.Region, name)
	skey := streamTimerKey(nr.AccountID, nr.Region, name)

	// Delete the control-plane stream first. A store-delete failure must leave
	// the timer (authority and local) untouched so the stream remains flushable.
	if err := p.mutate(ctx, "firehose.Provider.DeleteDeliveryStream", func() error {
		return p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDeliveryStream, name)
	}); err != nil {
		return nil, fmt.Errorf("firehose: delete delivery stream: %w", err)
	}

	if vt := p.virtualClient(); vt != nil {
		if timerID := p.streamTimerIDLocal(skey); timerID != "" {
			if _, err := cancelFirehoseTimer(ctx, vt, timerID, 2); err != nil {
				// Restore the stream if the timer could not be canceled so the
				// stream/timer invariant is never broken.
				rerr := p.mutate(ctx, "firehose.Provider.DeleteDeliveryStream.restore", func() error {
					if rawErr == nil && rawEntry.ID != "" {
						return p.resources.Upsert(ctx, nr.AccountID, nr.Region, rawEntry)
					}
					return p.saveStream(ctx, nr.AccountID, nr.Region, s)
				})
				if rerr != nil {
					return nil, fmt.Errorf("firehose: cancel flush timer: %v (restore stream failed: %v)", err, rerr)
				}
				return nil, fmt.Errorf("firehose: cancel flush timer: %w", err)
			}
		}
	}

	if err := p.mutate(ctx, "firehose.Provider.DeleteDeliveryStream.commit", func() error {
		p.mu.Lock()
		delete(p.buffers, key)
		p.mu.Unlock()
		p.vtMu.Lock()
		if id := p.streamTimers[skey]; id != "" {
			delete(p.timers, id)
			delete(p.streamTimers, skey)
		}
		p.vtMu.Unlock()
		return nil
	}); err != nil {
		return nil, fmt.Errorf("firehose: delete delivery stream local state: %w", err)
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) DescribeDeliveryStream(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DeliveryStreamDescription": streamToWire(s)}), nil
}

func (p *Provider) ListDeliveryStreams(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, _ := p.resources.List(ctx, nr.AccountID, nr.Region, rtDeliveryStream, "")
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		var s deliveryStream
		if json.Unmarshal(e.Data, &s) == nil {
			names = append(names, s.Name)
		}
	}
	return provider.OK(map[string]any{"DeliveryStreamNames": names, "HasMoreDeliveryStreams": false}), nil
}

func (p *Provider) UpdateDestination(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	s.VersionID = randHex(4)
	if err := p.saveStream(ctx, nr.AccountID, nr.Region, s); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

// bufferKey returns the buffers map key encoding account, region, and stream name.
func bufferKey(account, region, name string) string {
	return account + ":" + region + ":" + name
}

// bufferRecord appends a decoded record to the in-memory buffer for a stream.
// If the buffer exceeds maxBufferBytes, it triggers a flush. In default wall
// mode the flush is async; in virtual mode it runs synchronously as the
// accepted request's tracked effect (never as an untracked goroutine).
func (p *Provider) bufferRecord(ctx context.Context, account, region, streamName string, data []byte) error {
	key := bufferKey(account, region, streamName)
	var shouldFlush bool
	if err := p.mutate(ctx, "firehose.Provider.bufferRecord", func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.buffers[key] = append(p.buffers[key], string(data))
		totalBytes := 0
		for _, r := range p.buffers[key] {
			totalBytes += len(r)
		}
		shouldFlush = totalBytes >= maxBufferBytes
		return nil
	}); err != nil {
		return err
	}

	if shouldFlush {
		if p.virtualClient() != nil {
			return p.flushStreamAt(ctx, account, region, streamName, clock.Now().UTC())
		}
		go p.flushStream(context.WithoutCancel(ctx), account, region, streamName)
	}
	return nil
}

// s3KeyForStream builds a time-stamped S3 key with optional prefix using the
// current business clock.
func s3KeyForStream(prefix string) string {
	return s3KeyForStreamAt(prefix, clock.Now())
}

// s3KeyForStreamAt builds a time-stamped S3 key using the supplied instant
// (the virtual slot time for authority-dispatched flushes).
func s3KeyForStreamAt(prefix string, now time.Time) string {
	datePart := fmt.Sprintf("%04d/%02d/%02d/%02d", now.UTC().Year(), now.UTC().Month(), now.UTC().Day(), now.UTC().Hour())
	uuidBytes := make([]byte, 16)
	rand.Read(uuidBytes)
	uuid := fmt.Sprintf("%08x-%04x-%04x-%04x-%012x",
		uuidBytes[0:4], uuidBytes[4:6], uuidBytes[6:8], uuidBytes[8:10], uuidBytes[10:16])
	if prefix == "" {
		return datePart + "/" + uuid
	}
	return strings.TrimRight(prefix, "/") + "/" + datePart + "/" + uuid
}

// flushStream writes buffered records for a stream to S3 using the current
// business clock for the S3 key timestamp.
func (p *Provider) flushStream(ctx context.Context, account, region, streamName string) {
	_ = p.flushStreamAt(ctx, account, region, streamName, clock.Now().UTC())
}

// flushStreamAt drains the buffered records for a stream at the supplied
// instant and writes them to S3 through a guarded, bounded effect. On write
// failure the drained records are restored so a later flush can retry.
func (p *Provider) flushStreamAt(ctx context.Context, account, region, streamName string, now time.Time) error {
	key := bufferKey(account, region, streamName)
	var records []string
	if err := p.mutate(ctx, "firehose.Provider.flushStream.snapshot", func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		records = append([]string(nil), p.buffers[key]...)
		if len(records) > 0 {
			p.buffers[key] = nil
		}
		return nil
	}); err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}

	// Load stream config to find the S3 destination.
	s, err := p.loadStream(ctx, account, region, streamName)
	if err != nil || s.S3Bucket == "" || p.s3writer == nil {
		// Preserve existing behavior: missing stream/destination discards the
		// buffer snapshot (there is nothing to deliver to).
		return nil
	}

	var buf bytes.Buffer
	for _, r := range records {
		buf.WriteString(r)
		buf.WriteByte('\n')
	}

	s3key := s3KeyForStreamAt(s.S3Prefix, now)
	writeCtx, cancelWrite := p.boundedEffectContext(ctx)
	defer cancelWrite()
	werr := p.effect(writeCtx, "firehose.Provider.flushStream.write", func() error {
		return p.s3writer.InternalPutObject(writeCtx, s.S3Bucket, s3key, "application/octet-stream", buf.Bytes())
	})
	if werr == nil && writeCtx.Err() != nil {
		werr = writeCtx.Err()
	}
	if werr != nil {
		rerr := p.mutate(ctx, "firehose.Provider.flushStream.restore", func() error {
			p.mu.Lock()
			defer p.mu.Unlock()
			cur := p.buffers[key]
			restored := make([]string, 0, len(records)+len(cur))
			restored = append(restored, records...)
			restored = append(restored, cur...)
			p.buffers[key] = restored
			return nil
		})
		if rerr != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("firehose: restore buffer after failed flush: %v (write error: %v)", rerr, werr))
		}
		return werr
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		rerr := p.mutate(ctx, "firehose.Provider.flushStream.restore", func() error {
			p.mu.Lock()
			defer p.mu.Unlock()
			cur := p.buffers[key]
			restored := make([]string, 0, len(records)+len(cur))
			restored = append(restored, records...)
			restored = append(restored, cur...)
			p.buffers[key] = restored
			return nil
		})
		if rerr != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("firehose: restore buffer after canceled flush: %v", rerr))
		}
		return ctxErr
	}
	return nil
}

// FlushAll flushes all stream buffers immediately. Used by the admin flush
// endpoint and by the default wall-clock ticker.
func (p *Provider) FlushAll(ctx context.Context) {
	if p.virtualClient() != nil || clock.IsVirtualClockInstalled() {
		// Virtual mode flushes are driven only by authority-dispatched timer
		// wakes; direct admin/test flushes are a no-op here (admin guarded).
		return
	}
	if err := p.ensureGuard(ctx, "firehose.Provider.FlushAll"); err != nil {
		return
	}
	p.mu.Lock()
	keys := make([]string, 0, len(p.buffers))
	for k := range p.buffers {
		keys = append(keys, k)
	}
	p.mu.Unlock()
	for _, k := range keys {
		// key format: "account:region:streamName"
		parts := strings.SplitN(k, ":", 3)
		if len(parts) == 3 {
			_ = p.flushStreamAt(ctx, parts[0], parts[1], parts[2], clock.Now().UTC())
		}
	}
}

func decodeFirehoseRecords(records []any) [][]byte {
	var out [][]byte
	for _, item := range records {
		rec, ok := item.(map[string]any)
		if !ok {
			continue
		}
		dataStr, ok := rec["Data"].(string)
		if !ok {
			continue
		}
		decoded, err := base64.StdEncoding.DecodeString(dataStr)
		if err != nil {
			continue
		}
		out = append(out, decoded)
	}
	return out
}

// appendAndPersistRecords atomically appends records to a stream buffer and
// persists the updated RecordCount. When a synchronous virtual-mode size-trigger
// flush fails, both the buffer and the stream metadata are rolled back.
func (p *Provider) appendAndPersistRecords(ctx context.Context, account, region, streamName string, s deliveryStream, count int, records [][]byte) error {
	key := bufferKey(account, region, streamName)
	oldStream := s
	s.RecordCount += count
	if len(records) == 0 {
		return p.saveStream(ctx, account, region, s)
	}
	var oldBuf []string
	if err := p.mutate(ctx, "firehose.Provider.PutRecord.snapshot", func() error {
		p.mu.Lock()
		oldBuf = append([]string(nil), p.buffers[key]...)
		p.mu.Unlock()
		return nil
	}); err != nil {
		return err
	}
	rollbackBuffer := func(reasonName string) error {
		return p.mutate(ctx, reasonName, func() error {
			p.mu.Lock()
			p.buffers[key] = append([]string(nil), oldBuf...)
			p.mu.Unlock()
			return nil
		})
	}
	var shouldFlush bool
	if err := p.mutate(ctx, "firehose.Provider.PutRecord.buffer", func() error {
		p.mu.Lock()
		defer p.mu.Unlock()
		cur := append([]string(nil), p.buffers[key]...)
		for _, r := range records {
			cur = append(cur, string(r))
		}
		p.buffers[key] = cur
		totalBytes := 0
		for _, r := range cur {
			totalBytes += len(r)
		}
		shouldFlush = totalBytes >= maxBufferBytes
		return nil
	}); err != nil {
		return err
	}
	if err := p.saveStream(ctx, account, region, s); err != nil {
		if rerr := rollbackBuffer("firehose.Provider.PutRecord.rollbackBuffer"); rerr != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				fmt.Sprintf("firehose: persist stream metadata failed: %v (buffer rollback failed: %v)", err, rerr))
		}
		return err
	}
	if !shouldFlush {
		return nil
	}
	if p.virtualClient() != nil {
		flushErr := p.flushStreamAt(ctx, account, region, streamName, clock.Now().UTC())
		if flushErr != nil {
			rbErr := rollbackBuffer("firehose.Provider.PutRecord.rollbackBuffer")
			rsErr := p.saveStream(ctx, account, region, oldStream)
			if rbErr != nil || rsErr != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					fmt.Sprintf("firehose: flush failed: %v (rollback buffer: %v, rollback metadata: %v)", flushErr, rbErr, rsErr))
			}
			return flushErr
		}
		return nil
	}
	go p.flushStream(context.WithoutCancel(ctx), account, region, streamName)
	return nil
}

func (p *Provider) PutRecord(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	var records [][]byte
	if s.S3Bucket != "" {
		if rec, ok := nr.Params["Record"].(map[string]any); ok {
			records = decodeFirehoseRecords([]any{rec})
		}
	}
	if err := p.appendAndPersistRecords(ctx, nr.AccountID, nr.Region, name, s, 1, records); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"RecordId": randHex(16)}), nil
}

func (p *Provider) PutRecordBatch(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	rawRecords, _ := nr.Params["Records"].([]any)
	count := len(rawRecords)
	if count == 0 {
		count = 1
	}
	var records [][]byte
	if s.S3Bucket != "" {
		records = decodeFirehoseRecords(rawRecords)
	}
	if err := p.appendAndPersistRecords(ctx, nr.AccountID, nr.Region, name, s, count, records); err != nil {
		return nil, err
	}

	requestResponses := make([]map[string]any, count)
	for i := range requestResponses {
		requestResponses[i] = map[string]any{"RecordId": randHex(16)}
	}
	return provider.OK(map[string]any{
		"FailedPutCount":   0,
		"RequestResponses": requestResponses,
	}), nil
}

func (p *Provider) StartDeliveryStreamEncryption(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	s.Encrypted = true
	if err := p.saveStream(ctx, nr.AccountID, nr.Region, s); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) StopDeliveryStreamEncryption(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	s.Encrypted = false
	if err := p.saveStream(ctx, nr.AccountID, nr.Region, s); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) TagDeliveryStream(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	if raw, ok := nr.Params["Tags"].([]any); ok {
		for _, item := range raw {
			if m, ok := item.(map[string]any); ok {
				k, _ := m["Key"].(string)
				v, _ := m["Value"].(string)
				if k != "" {
					s.Tags[k] = v
				}
			}
		}
	}
	if err := p.saveStream(ctx, nr.AccountID, nr.Region, s); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) UntagDeliveryStream(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	if raw, ok := nr.Params["TagKeys"].([]any); ok {
		for _, k := range raw {
			if key, ok := k.(string); ok {
				delete(s.Tags, key)
			}
		}
	}
	if err := p.saveStream(ctx, nr.AccountID, nr.Region, s); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) ListTagsForDeliveryStream(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := str(nr.Params, "DeliveryStreamName")
	s, err := p.loadStream(ctx, nr.AccountID, nr.Region, name)
	if err != nil {
		return nil, err
	}
	tags := make([]map[string]any, 0, len(s.Tags))
	for k, v := range s.Tags {
		tags = append(tags, map[string]any{"Key": k, "Value": v})
	}
	return provider.OK(map[string]any{"Tags": tags, "HasMoreTags": false}), nil
}
