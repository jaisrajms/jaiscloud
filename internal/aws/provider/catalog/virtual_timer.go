package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"time"

	"jaiscloud/internal/clock"
	"jaiscloud/internal/virtualtime"
)

// Glue crawler virtual-time timer identity. Crawl completion is a deterministic
// synthetic 100ms delay; in virtual mode it is driven by authority-dispatched
// timers owned by aws-glue instead of a sleeping goroutine.
const (
	crawlerTimerOwnerID = "aws-glue"
	crawlerTimerKind    = "crawler"
	crawlerTimerPrefix  = "aws-glue/crawler/"
	crawlerCrawlDelay   = 100 * time.Millisecond
	maxHandledWakes     = 1024
)

type crawlerTimerState struct {
	timerID        string
	idempotencyKey string
	due            time.Time
	leaseToken     string
	account        string
	region         string
	crawler        string
	key            string
}

type crawlerTimerPayload struct {
	Account string    `json:"account"`
	Region  string    `json:"region"`
	Crawler string    `json:"crawler"`
	DueTime time.Time `json:"dueTime"`
}

func (p *GlueProvider) virtualClient() *virtualtime.Client {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	return p.vt
}

func (p *GlueProvider) currentBoundary() *virtualtime.EffectBoundary {
	if p.guard != nil {
		return p.guard
	}
	if vt := p.virtualClient(); vt != nil {
		return vt.Boundary()
	}
	return nil
}

// mutate routes provider internal timer state and crawler/catalog mutations
// through the optional virtual-time effect boundary. A nil guard preserves
// default behavior.
func (p *GlueProvider) mutate(ctx context.Context, name string, fn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if p.guard == nil {
		if b := p.currentBoundary(); b != nil {
			return b.Mutate(ctx, name, fn)
		}
		return fn()
	}
	return p.guard.Mutate(ctx, name, fn)
}

func (p *GlueProvider) withIdle(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if b := p.currentBoundary(); b != nil {
		return b.Idle(ctx, name, fn)
	}
	return fn(ctx)
}

func (p *GlueProvider) withIdleOrGuard(ctx context.Context, name string, fn func(context.Context) error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		if b := p.currentBoundary(); b != nil && !b.Fenced() {
			return b.Idle(ctx, name, fn)
		}
	}
	return fn(ctx)
}

func (p *GlueProvider) ensureGuard(ctx context.Context, name string) error {
	return p.mutate(ctx, name, func() error { return nil })
}

// virtualAckTimeout returns the authority-negotiated AckTimeout, falling back
// to the protocol default (30s).
func (p *GlueProvider) virtualAckTimeout() time.Duration {
	defaultMS := (virtualtime.Limits{}).WithDefaults().AckTimeoutMS
	ms := defaultMS
	if vt := p.virtualClient(); vt != nil {
		if lim := vt.EffectiveLimits().WithDefaults(); lim.AckTimeoutMS > 0 {
			ms = lim.AckTimeoutMS
		}
	}
	if ms <= 0 {
		ms = 30000
	}
	return time.Duration(ms) * time.Millisecond
}

// s3ReadAckDeliveryBound computes a read bound strictly below ackTimeout with a
// safety margin so a slow S3 object read cannot block a wake acknowledgement
// past the authority window.
func s3ReadAckDeliveryBound(ackTimeout time.Duration) time.Duration {
	if ackTimeout <= 0 {
		return 0
	}
	margin := ackTimeout / 5
	if margin > time.Second {
		margin = time.Second
	}
	if margin < time.Millisecond {
		margin = time.Millisecond
	}
	bound := ackTimeout - margin
	if bound <= 0 {
		bound = ackTimeout / 2
	}
	if bound <= 0 {
		bound = ackTimeout
	}
	return bound
}

func boundedS3ReadResult(deliveryCtx context.Context, name string, err error) error {
	if err != nil {
		wrapped := fmt.Errorf("glue: S3 read %s: %w", name, err)
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) || deliveryCtx.Err() != nil {
			return virtualtime.NewError(virtualtime.CodeIncomplete, wrapped.Error())
		}
		return err
	}
	if ctxErr := deliveryCtx.Err(); ctxErr != nil {
		return virtualtime.NewError(virtualtime.CodeIncomplete,
			fmt.Sprintf("glue: S3 read %s did not settle before deadline: %v", name, ctxErr))
	}
	return nil
}

// runBoundedS3Read executes a virtual-mode Glue S3 object read in a tracked
// effect goroutine bounded strictly below the authority AckTimeout. A read that
// ignores context cancellation returns a typed VirtualTimeIncomplete while its
// tracked task remains pending (quiescence fails) until the goroutine settles.
// Default wall mode keeps the synchronous call path unchanged.
func (p *GlueProvider) runBoundedS3Read(ctx context.Context, name string, fn func(context.Context) error) error {
	if fn == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if p.virtualClient() == nil && !clock.IsVirtualClockInstalled() {
		return fn(ctx)
	}
	ackTimeout := p.virtualAckTimeout()
	bound := s3ReadAckDeliveryBound(ackTimeout)
	if bound <= 0 {
		return fn(ctx)
	}
	// Intentional real-time wait: external S3 object read I/O is bounded below
	// the authority AckTimeout so the wake can still acknowledge in time.
	deliveryCtx, cancelDelivery := context.WithTimeout(ctx, bound)
	defer cancelDelivery()

	var tracked *virtualtime.TrackedTask
	if b := p.currentBoundary(); b != nil {
		if tr := b.CurrentTracker(); tr != nil {
			tt, err := tr.Begin(ctx, virtualtime.TaskEffect, "glue.s3:"+name)
			if err != nil {
				return virtualtime.NewError(virtualtime.CodeIncomplete,
					"glue: track S3 read effect: "+err.Error())
			}
			tracked = tt
		}
	}

	done := make(chan error, 1)
	go func() {
		var err error
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("glue: S3 read %s panic: %v", name, r)
			}
			if tracked != nil {
				tracked.End()
			}
			done <- err
		}()
		err = fn(deliveryCtx)
	}()

	select {
	case err := <-done:
		return boundedS3ReadResult(deliveryCtx, name, err)
	case <-deliveryCtx.Done():
		// Give a reader that honors ctx cancellation a small slice of the
		// safety margin to report its settled error.
		grace := (ackTimeout - bound) / 2
		if grace > 25*time.Millisecond {
			grace = 25 * time.Millisecond
		}
		if grace <= 0 {
			grace = time.Millisecond
		}
		graceCtx, cancelGrace := context.WithTimeout(context.Background(), grace)
		defer cancelGrace()
		select {
		case err := <-done:
			return boundedS3ReadResult(deliveryCtx, name, err)
		case <-graceCtx.Done():
			return virtualtime.NewError(virtualtime.CodeIncomplete,
				"glue: S3 read "+name+" did not settle before ack timeout")
		}
	}
}

func fenceContextAllowed(ctx context.Context, b *virtualtime.EffectBoundary, op string) error {
	if b == nil || !b.Fenced() {
		return nil
	}
	if _, ok := virtualtime.SlotTokenFromContext(ctx); !ok {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"glue: "+op+" rejected while virtual-time slot fence is active without a tracked slot context")
	}
	if virtualtime.WakeTokenFromContext(ctx) == "" && virtualtime.DrainTokenFromContext(ctx) == "" {
		return virtualtime.NewError(virtualtime.CodeAdvanceInProgress,
			"glue: "+op+" rejected while virtual-time slot fence is active without a wake or drain token")
	}
	return nil
}

func (p *GlueProvider) ensureFenceContext(ctx context.Context, op string) error {
	return fenceContextAllowed(ctx, p.currentBoundary(), op)
}

func crawlerTimerKey(account, region, name string) string {
	return account + ":" + region + ":" + name
}

func crawlerOccurrenceTimerID(account, region, name string, due time.Time) string {
	return crawlerTimerPrefix + account + "/" + region + "/" + name + "/" +
		strconv.FormatInt(due.UTC().UnixNano(), 10)
}

func parseCrawlerTimerID(id string) (account, region, name string, due time.Time, ok bool) {
	if !strings.HasPrefix(id, crawlerTimerPrefix) {
		return "", "", "", time.Time{}, false
	}
	rest := strings.TrimPrefix(id, crawlerTimerPrefix)
	parts := strings.Split(rest, "/")
	if len(parts) != 4 {
		return "", "", "", time.Time{}, false
	}
	nanos, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || nanos <= 0 {
		return "", "", "", time.Time{}, false
	}
	return parts[0], parts[1], parts[2], time.Unix(0, nanos).UTC(), true
}

func (p *GlueProvider) buildCrawlerTimerRequest(ctx context.Context, st crawlerTimerState) (virtualtime.TimerRegisterRequest, crawlerTimerState, error) {
	due := st.due.UTC()
	payload, err := json.Marshal(crawlerTimerPayload{
		Account: st.account,
		Region:  st.region,
		Crawler: st.crawler,
		DueTime: due,
	})
	if err != nil {
		return virtualtime.TimerRegisterRequest{}, crawlerTimerState{}, err
	}
	idem := st.idempotencyKey
	if idem == "" {
		var gen uint64
		if gerr := p.mutate(ctx, "catalog.GlueProvider.timerGen", func() error {
			p.vtMu.Lock()
			p.timerGen++
			gen = p.timerGen
			p.vtMu.Unlock()
			return nil
		}); gerr != nil {
			return virtualtime.TimerRegisterRequest{}, crawlerTimerState{}, gerr
		}
		idem = fmt.Sprintf("%s/g%d", st.timerID, gen)
	}
	st.idempotencyKey = idem
	req := virtualtime.TimerRegisterRequest{
		TimerID:        st.timerID,
		IdempotencyKey: idem,
		OwnerID:        crawlerTimerOwnerID,
		DueTime:        virtualtime.NewTimestamp(due),
		Kind:           crawlerTimerKind,
		Payload:        payload,
	}
	return req, st, nil
}

func validateCrawlerTimerResponse(st crawlerTimerState, resp *virtualtime.TimerRegisterResponse) (crawlerTimerState, error) {
	if resp == nil {
		return st, errors.New("glue: virtual timer registration returned no response")
	}
	if resp.Timer.State != "" && resp.Timer.State != "pending" {
		return st, fmt.Errorf("glue: virtual timer %s registered in state %q", st.timerID, resp.Timer.State)
	}
	if resp.Timer.TimerID != "" {
		st.timerID = resp.Timer.TimerID
	}
	if resp.LeaseToken != "" {
		st.leaseToken = resp.LeaseToken
	} else if resp.Timer.LeaseToken != "" {
		st.leaseToken = resp.Timer.LeaseToken
	}
	return st, nil
}

func (p *GlueProvider) registerCrawlerTimerRPC(ctx context.Context, vt *virtualtime.Client, st crawlerTimerState) (crawlerTimerState, error) {
	if vt == nil {
		return st, nil
	}
	if !vt.Attached() {
		return st, errors.New("glue: virtual timer client is not attached")
	}
	// Always use a fresh generation idempotency key for new/restored timers.
	st.idempotencyKey = ""
	req, built, err := p.buildCrawlerTimerRequest(ctx, st)
	if err != nil {
		return st, err
	}
	resp, err := vt.RegisterTimer(ctx, req)
	if err != nil {
		return st, err
	}
	return validateCrawlerTimerResponse(built, resp)
}

func cancelCrawlerTimer(ctx context.Context, vt *virtualtime.Client, timerID string, attempts int) error {
	if vt == nil || timerID == "" {
		return nil
	}
	if attempts < 1 {
		attempts = 1
	}
	var last error
	for i := 0; i < attempts; i++ {
		if _, err := vt.CancelTimer(ctx, timerID); err == nil {
			return nil
		} else {
			last = err
		}
	}
	if last == nil {
		last = fmt.Errorf("glue: cancel virtual timer %q failed", timerID)
	}
	return last
}

func (p *GlueProvider) recordCrawlerTimerLocal(ctx context.Context, st crawlerTimerState, replaceOldID string) error {
	return p.mutate(ctx, "catalog.GlueProvider.virtualTimers.record", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if p.timers == nil {
			p.timers = make(map[string]crawlerTimerState)
		}
		if p.crawlerTimers == nil {
			p.crawlerTimers = make(map[string]string)
		}
		if replaceOldID != "" && replaceOldID != st.timerID {
			delete(p.timers, replaceOldID)
		}
		p.timers[st.timerID] = st
		p.crawlerTimers[st.key] = st.timerID
		return nil
	})
}

func (p *GlueProvider) crawlerTimerSnapshotLocal(key string) (crawlerTimerState, bool) {
	p.vtMu.Lock()
	defer p.vtMu.Unlock()
	id := p.crawlerTimers[key]
	if id == "" {
		return crawlerTimerState{}, false
	}
	st, ok := p.timers[id]
	return st, ok
}

func (p *GlueProvider) removeCrawlerTimerLocal(ctx context.Context, st crawlerTimerState) error {
	return p.mutate(ctx, "catalog.GlueProvider.virtualTimers.remove", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		delete(p.timers, st.timerID)
		if p.crawlerTimers[st.key] == st.timerID || st.timerID == "" {
			delete(p.crawlerTimers, st.key)
		}
		return nil
	})
}

func (p *GlueProvider) restoreCrawlerTimer(ctx context.Context, vt *virtualtime.Client, st crawlerTimerState) error {
	if vt == nil || st.timerID == "" {
		return nil
	}
	st.idempotencyKey = ""
	restored, err := p.registerCrawlerTimerRPC(ctx, vt, st)
	if err != nil {
		return err
	}
	return p.recordCrawlerTimerLocal(ctx, restored, "")
}

func crawlerWakeKey(wake virtualtime.WakeEvent) string {
	if wake.WakeID != "" {
		return wake.SlotID + "|" + wake.WakeID + "|" + wake.TimerID + "|" + wake.LeaseToken
	}
	return wake.SlotID + "|" + wake.TimerID + "|" + wake.LeaseToken + "|" + wake.DueTime.UTC().Format(time.RFC3339Nano)
}

func incompleteCrawlerWake(message string, cause error) virtualtime.WakeResult {
	if cause != nil {
		if message == "" {
			message = cause.Error()
		} else {
			message += ": " + cause.Error()
		}
	}
	return virtualtime.WakeResult{
		Result: virtualtime.AckIncomplete,
		Error:  &virtualtime.AckError{Code: string(virtualtime.CodeIncomplete), Message: message},
	}
}

// SetEffectBoundary attaches or clears the virtual-time guard for provider
// internal crawler timer state and crawler/catalog mutations. A nil boundary
// preserves default behavior.
func (p *GlueProvider) SetEffectBoundary(boundary *virtualtime.EffectBoundary) {
	p.guard = boundary
}

// SetVirtualTimer attaches or clears the virtual-time timer client. A nil
// client restores default wall-clock crawl behavior.
func (p *GlueProvider) SetVirtualTimer(client *virtualtime.Client) {
	if err := p.SetVirtualTimerContext(context.Background(), client); err != nil {
		slog.Warn("glue: configure virtual timer rejected", "err", err)
	}
}

// SetVirtualTimerContext is the context-aware attach/reattach API. Passing nil
// switches back to default wall-clock crawler behavior. It rejects mutation
// during an active slot fence without poisoning the tracker. Detach and client
// swap cancel failures are transactional: the previous client and its timer
// state are preserved (and already-canceled timers restored) on failure.
func (p *GlueProvider) SetVirtualTimerContext(ctx context.Context, client *virtualtime.Client) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()
	if err := p.ensureFenceContext(ctx, "virtual timer attach"); err != nil {
		return err
	}
	if client != nil {
		if err := fenceContextAllowed(ctx, client.Boundary(), "virtual timer attach"); err != nil {
			return err
		}
	}
	reserve := p.currentBoundary()
	if reserve == nil && client != nil {
		reserve = client.Boundary()
	}
	run := func(idleCtx context.Context) error {
		return p.setVirtualTimerTx(idleCtx, client)
	}
	if reserve != nil {
		return reserve.Idle(ctx, "catalog.GlueProvider.SetVirtualTimer", run)
	}
	return run(ctx)
}

func (p *GlueProvider) setVirtualTimerTx(ctx context.Context, client *virtualtime.Client) error {
	if err := p.ensureGuard(ctx, "catalog.GlueProvider.SetVirtualTimer"); err != nil {
		return err
	}
	p.vtMu.Lock()
	old := p.vt
	oldTimers := make(map[string]crawlerTimerState, len(p.timers))
	for id, st := range p.timers {
		oldTimers[id] = st
	}
	oldCrawlerTimers := make(map[string]string, len(p.crawlerTimers))
	for k, v := range p.crawlerTimers {
		oldCrawlerTimers[k] = v
	}
	oldHandled := make(map[string]virtualtime.WakeResult, len(p.handled))
	for k, v := range p.handled {
		oldHandled[k] = v
	}
	oldHandledSeq := append([]string(nil), p.handledSeq...)
	oldGen := p.timerGen
	p.vtMu.Unlock()

	if old == client {
		if client == nil {
			return nil
		}
		return p.reconcileVirtualTimersTx(ctx)
	}
	if old != nil && client != nil && !client.Attached() {
		return virtualtime.NewError(virtualtime.CodeUnavailable,
			"glue: replacement virtual timer client is not attached")
	}

	restoreOldLocal := func() error {
		return p.mutate(ctx, "catalog.GlueProvider.SetVirtualTimer.rollback", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.vt = old
			p.timers = oldTimers
			p.crawlerTimers = oldCrawlerTimers
			p.handled = oldHandled
			p.handledSeq = oldHandledSeq
			if p.timerGen < oldGen {
				p.timerGen = oldGen
			}
			return nil
		})
	}
	restoreCanceledOnOld := func(canceled []crawlerTimerState, recordLocal bool) {
		for i := len(canceled) - 1; i >= 0; i-- {
			st := canceled[i]
			st.idempotencyKey = ""
			restored, rerr := p.registerCrawlerTimerRPC(ctx, old, st)
			if rerr != nil {
				continue
			}
			if oldTimers != nil {
				oldTimers[restored.timerID] = restored
			}
			if recordLocal {
				_ = p.recordCrawlerTimerLocal(ctx, restored, "")
			}
		}
	}
	sortedIDs := func() []string {
		ids := make([]string, 0, len(oldTimers))
		for id := range oldTimers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		return ids
	}
	resetToClient := func(vt *virtualtime.Client) error {
		return p.mutate(ctx, "catalog.GlueProvider.SetVirtualTimer", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.vt = vt
			p.timers = make(map[string]crawlerTimerState)
			p.crawlerTimers = make(map[string]string)
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
			p.timerGen = 0
			return nil
		})
	}
	cancelNewTimersBestEffort := func(vt *virtualtime.Client) {
		if vt == nil {
			return
		}
		p.vtMu.Lock()
		ids := make([]string, 0, len(p.timers))
		for id := range p.timers {
			ids = append(ids, id)
		}
		p.vtMu.Unlock()
		for _, id := range ids {
			_ = cancelCrawlerTimer(ctx, vt, id, 2)
		}
	}

	// Detach to wall-clock mode: cancelling every tracked timer is
	// transactional, so a cancel failure leaves the old client/timers intact.
	if old != nil && client == nil {
		var canceled []crawlerTimerState
		for _, id := range sortedIDs() {
			if err := cancelCrawlerTimer(ctx, old, id, 2); err != nil {
				restoreCanceledOnOld(canceled, true)
				return fmt.Errorf("glue: cancel virtual timer %s: %w", id, err)
			}
			canceled = append(canceled, oldTimers[id])
		}
		if err := resetToClient(nil); err != nil {
			restoreCanceledOnOld(canceled, true)
			return err
		}
		return nil
	}

	// Switch between two virtual clients: reconcile against the replacement and
	// cancel old-owned timers transactionally, compensating on failure.
	if old != nil && client != nil {
		if err := resetToClient(client); err != nil {
			return err
		}
		if err := p.reconcileVirtualTimersTx(ctx); err != nil {
			cancelNewTimersBestEffort(client)
			_ = restoreOldLocal()
			return err
		}
		var canceled []crawlerTimerState
		for _, id := range sortedIDs() {
			if err := cancelCrawlerTimer(ctx, old, id, 2); err != nil {
				restoreCanceledOnOld(canceled, false)
				cancelNewTimersBestEffort(client)
				_ = restoreOldLocal()
				return fmt.Errorf("glue: cancel old virtual timer %s: %w", id, err)
			}
			canceled = append(canceled, oldTimers[id])
		}
		return nil
	}

	// First virtual attach. Install the client first (virtual mode stays
	// fail-closed), then reconcile existing crawlers. A reconcile failure leaves
	// the client installed so a later ReconcileVirtualTimers can retry.
	if err := resetToClient(client); err != nil {
		return err
	}
	if client != nil {
		return p.reconcileVirtualTimersTx(ctx)
	}
	return nil
}

func (p *GlueProvider) findPendingCrawlerTimer(vt *virtualtime.Client, key string) (crawlerTimerState, bool) {
	var best crawlerTimerState
	found := false
	for _, t := range vt.PendingTimers() {
		if t.OwnerID != crawlerTimerOwnerID {
			continue
		}
		if t.Kind != "" && t.Kind != crawlerTimerKind {
			continue
		}
		if !strings.HasPrefix(t.TimerID, crawlerTimerPrefix) {
			continue
		}
		if t.State != "" && t.State != "pending" {
			continue
		}
		acct, reg, name, due, ok := parseCrawlerTimerID(t.TimerID)
		if !ok {
			continue
		}
		if len(t.Payload) > 0 {
			var pl crawlerTimerPayload
			if json.Unmarshal(t.Payload, &pl) == nil && pl.Crawler != "" {
				acct, reg, name = pl.Account, pl.Region, pl.Crawler
				if !pl.DueTime.IsZero() {
					due = pl.DueTime.UTC()
				}
			}
		}
		if crawlerTimerKey(acct, reg, name) != key {
			continue
		}
		st := crawlerTimerState{
			timerID:        t.TimerID,
			idempotencyKey: t.IdempotencyKey,
			due:            due,
			leaseToken:     t.LeaseToken,
			account:        acct,
			region:         reg,
			crawler:        name,
			key:            key,
		}
		if !found || due.Before(best.due) {
			best = st
			found = true
		}
	}
	return best, found
}

// ReconcileVirtualTimers registers a crawl-completion timer for every running
// or stopping crawler that has no tracked timer and adopts existing pending
// owner timers after reconnect.
func (p *GlueProvider) ReconcileVirtualTimers(ctx context.Context) error {
	if p.virtualClient() == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()
	if err := p.ensureFenceContext(ctx, "virtual timer reconcile"); err != nil {
		return err
	}
	return p.withIdle(ctx, "catalog.GlueProvider.ReconcileVirtualTimers", func(idleCtx context.Context) error {
		return p.reconcileVirtualTimersTx(idleCtx)
	})
}

func (p *GlueProvider) reconcileVirtualTimersTx(ctx context.Context) error {
	vt := p.virtualClient()
	if vt == nil {
		return nil
	}
	if err := p.ensureGuard(ctx, "catalog.GlueProvider.ReconcileVirtualTimers"); err != nil {
		return err
	}
	entries, err := p.resources.List(ctx, "", "", rtCrawler, "crawler/")
	if err != nil {
		return fmt.Errorf("glue: reconcile list crawlers: %w", err)
	}
	now := clock.Now().UTC()
	for _, entry := range entries {
		var c crawlerEntry
		if err := json.Unmarshal(entry.Data, &c); err != nil || c.Name == "" {
			continue
		}
		if c.State != "RUNNING" && c.State != "STOPPING" {
			continue
		}
		account, region := entry.Account, entry.Region
		if account == "" {
			account = "000000000000"
		}
		if region == "" {
			region = "us-east-1"
		}
		key := crawlerTimerKey(account, region, c.Name)
		if _, ok := p.crawlerTimerSnapshotLocal(key); ok {
			continue
		}
		if cand, ok := p.findPendingCrawlerTimer(vt, key); ok {
			if err := p.recordCrawlerTimerLocal(ctx, cand, ""); err != nil {
				return err
			}
			continue
		}
		due := c.CrawlDue.UTC()
		if c.CrawlDue.IsZero() {
			due = now.Add(crawlerCrawlDelay)
			if err := p.mutate(ctx, "catalog.GlueProvider.ReconcileVirtualTimers.updateCrawlDue", func() error {
				cur, lerr := p.loadCrawler(ctx, account, region, c.Name)
				if lerr != nil {
					return nil
				}
				if cur.State != "RUNNING" && cur.State != "STOPPING" {
					return nil
				}
				if cur.CrawlDue.IsZero() {
					cur.CrawlDue = due
					return p.saveCrawler(ctx, account, region, cur)
				}
				due = cur.CrawlDue.UTC()
				return nil
			}); err != nil {
				return err
			}
		}
		if !now.Before(due) {
			if _, err := p.completeCrawl(ctx, account, region, c.Name, func() time.Time { return now.UTC() }); err != nil {
				return err
			}
			continue
		}
		if !vt.Attached() {
			continue
		}
		timerID := crawlerOccurrenceTimerID(account, region, c.Name, due)
		st := crawlerTimerState{
			timerID:        timerID,
			idempotencyKey: fmt.Sprintf("%s/r", timerID),
			due:            due,
			account:        account,
			region:         region,
			crawler:        c.Name,
			key:            key,
		}
		registered, err := p.registerCrawlerTimerRPC(ctx, vt, st)
		if err != nil {
			return fmt.Errorf("glue: reconcile crawl timer for %s: %w", c.Name, err)
		}
		if err := p.recordCrawlerTimerLocal(ctx, registered, ""); err != nil {
			return err
		}
	}
	return nil
}

// HandleVirtualWake completes a due crawl at the authority slot time. Catalog
// and crawler state updates are tracked and guarded; duplicate and stale wakes
// are idempotent no-ops.
func (p *GlueProvider) HandleVirtualWake(ctx context.Context, wake virtualtime.WakeEvent) (virtualtime.WakeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()

	vt := p.virtualClient()
	if vt == nil {
		return incompleteCrawlerWake("glue virtual timer client is not configured", nil), nil
	}
	wkey := crawlerWakeKey(wake)
	p.vtMu.Lock()
	if rec, ok := p.handled[wkey]; ok {
		p.vtMu.Unlock()
		return rec, nil
	}
	st, tracked := p.timers[wake.TimerID]
	p.vtMu.Unlock()

	if err := p.ensureGuard(ctx, "catalog.GlueProvider.HandleVirtualWake"); err != nil {
		return incompleteCrawlerWake("glue wake is not tracked", err), nil
	}

	if !tracked {
		acct, reg, name, due, ok := parseCrawlerTimerID(wake.TimerID)
		if !ok {
			return incompleteCrawlerWake("unknown glue crawler timer id "+wake.TimerID, nil), nil
		}
		key := crawlerTimerKey(acct, reg, name)
		if cur, ok := p.crawlerTimerSnapshotLocal(key); ok && cur.timerID != wake.TimerID {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		st = crawlerTimerState{
			timerID:        wake.TimerID,
			idempotencyKey: fmt.Sprintf("%s/r", wake.TimerID),
			due:            due,
			leaseToken:     wake.LeaseToken,
			account:        acct,
			region:         reg,
			crawler:        name,
			key:            key,
		}
		tracked = true
	}
	if tracked {
		if wake.LeaseToken != "" && st.leaseToken != "" && wake.LeaseToken != st.leaseToken {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
		if !wake.DueTime.Time.IsZero() && !st.due.IsZero() && !wake.DueTime.Time.Equal(st.due) {
			return virtualtime.WakeResult{Result: virtualtime.AckOK}, nil
		}
	}

	slotTime := wake.SlotTime.Time.UTC()
	if slotTime.IsZero() {
		slotTime = st.due.UTC()
	}
	if slotTime.IsZero() {
		slotTime = clock.Now().UTC()
	}
	stamp := func() time.Time { return slotTime }

	if _, err := p.completeCrawl(ctx, st.account, st.region, st.crawler, stamp); err != nil {
		if virtualtime.IsCode(err, virtualtime.CodeIncomplete) || virtualtime.IsCode(err, virtualtime.CodeAdvanceInProgress) {
			res := incompleteCrawlerWake("glue crawl did not settle", err)
			_ = p.recordCrawlerHandled(ctx, wkey, res)
			return res, nil
		}
		res := incompleteCrawlerWake("glue crawl completion failed", err)
		_ = p.recordCrawlerHandled(ctx, wkey, res)
		return res, nil
	}

	res := virtualtime.WakeResult{Result: virtualtime.AckOK}
	if err := p.commitCrawlerWake(ctx, st, wkey, res); err != nil {
		return incompleteCrawlerWake("glue commit crawl wake", err), nil
	}
	return res, nil
}

func (p *GlueProvider) recordCrawlerHandled(ctx context.Context, key string, res virtualtime.WakeResult) error {
	return p.mutate(ctx, "catalog.GlueProvider.virtualWakes.record", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := p.handled[key]; ok {
			return nil
		}
		p.handled[key] = res
		p.handledSeq = append(p.handledSeq, key)
		for len(p.handledSeq) > maxHandledWakes {
			oldest := p.handledSeq[0]
			p.handledSeq = p.handledSeq[1:]
			delete(p.handled, oldest)
		}
		return nil
	})
}

func (p *GlueProvider) commitCrawlerWake(ctx context.Context, st crawlerTimerState, wkey string, res virtualtime.WakeResult) error {
	return p.mutate(ctx, "catalog.GlueProvider.HandleVirtualWake.commit", func() error {
		p.vtMu.Lock()
		defer p.vtMu.Unlock()
		delete(p.timers, st.timerID)
		if p.crawlerTimers[st.key] == st.timerID {
			delete(p.crawlerTimers, st.key)
		}
		if p.handled == nil {
			p.handled = make(map[string]virtualtime.WakeResult)
		}
		if _, ok := p.handled[wkey]; !ok {
			p.handled[wkey] = res
			p.handledSeq = append(p.handledSeq, wkey)
			for len(p.handledSeq) > maxHandledWakes {
				oldest := p.handledSeq[0]
				p.handledSeq = p.handledSeq[1:]
				delete(p.handled, oldest)
			}
		}
		return nil
	})
}

// ResetVirtualState cancels all authority-dispatched Glue crawler completion
// timers and clears local timer, handled-wake, and generation state.
// Cancellation is transactional: failures restore already-canceled timers and
// leave local state intact, returning the error.
func (p *GlueProvider) ResetVirtualState(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	p.wakeMu.Lock()
	defer p.wakeMu.Unlock()
	return p.withIdleOrGuard(ctx, "catalog.GlueProvider.ResetVirtualState", func(idleCtx context.Context) error {
		if err := p.ensureGuard(idleCtx, "catalog.GlueProvider.ResetVirtualState"); err != nil {
			return err
		}
		vt := p.virtualClient()
		p.vtMu.Lock()
		ids := make([]string, 0, len(p.timers))
		for id := range p.timers {
			ids = append(ids, id)
		}
		sort.Strings(ids)
		states := make([]crawlerTimerState, 0, len(ids))
		for _, id := range ids {
			states = append(states, p.timers[id])
		}
		p.vtMu.Unlock()
		restoreCanceled := func(canceled []crawlerTimerState) error {
			if vt == nil {
				return nil
			}
			var errs []error
			for i := len(canceled) - 1; i >= 0; i-- {
				st := canceled[i]
				st.idempotencyKey = ""
				restored, rerr := p.registerCrawlerTimerRPC(idleCtx, vt, st)
				if rerr != nil {
					errs = append(errs, fmt.Errorf("glue: restore timer %s: %w", st.timerID, rerr))
					continue
				}
				if lerr := p.recordCrawlerTimerLocal(idleCtx, restored, ""); lerr != nil {
					errs = append(errs, fmt.Errorf("glue: restore local timer %s: %w", st.timerID, lerr))
				}
			}
			return errors.Join(errs...)
		}
		var canceled []crawlerTimerState
		for _, st := range states {
			if vt == nil {
				continue
			}
			if err := cancelCrawlerTimer(idleCtx, vt, st.timerID, 2); err != nil {
				return errors.Join(fmt.Errorf("glue: reset cancel virtual timer %s: %w", st.timerID, err), restoreCanceled(canceled))
			}
			canceled = append(canceled, st)
		}
		if err := p.mutate(idleCtx, "catalog.GlueProvider.ResetVirtualState", func() error {
			p.vtMu.Lock()
			defer p.vtMu.Unlock()
			p.timers = make(map[string]crawlerTimerState)
			p.crawlerTimers = make(map[string]string)
			p.handled = make(map[string]virtualtime.WakeResult)
			p.handledSeq = nil
			p.timerGen++
			return nil
		}); err != nil {
			return errors.Join(err, restoreCanceled(canceled))
		}
		return nil
	})
}
