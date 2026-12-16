package recordauthorityproto

// Test-only, in-memory record-authority identity prototype.
//
// This file is NOT a production implementation and is not wired into Surge.
// It defines no HTTP route, capability, persistent store format, filesystem
// operation, deletion API, or deletion authorization. A valid opaque token is
// only an identity diagnostic handle; it never authorizes deletion or file
// cleanup. The model tests below exercise only this state machine, not Surge
// runtime paths, workers, stores, or event delivery.
//
// Limitations modeled by this prototype:
//   - Identity is process-local and manager-scoped. Each new manager gets a
//     fresh empty bounded map and fresh random tokens. Tokens are random
//     manager-scoped mapping handles, not cryptographic bindings to a daemon
//     or boot epoch; an old token is UNKNOWN after restart because it is absent
//     from the new manager's map, not because the epoch is encoded or verified.
//   - Completed is not treated as settled. An outstanding worker reservation
//     blocks re-registration, new reservations, and retirement; waits require a
//     bounded context deadline and return uncertain on timeout rather than
//     falsely claiming settlement. Nil, background, or deadline-less contexts
//     fail closed as uncertain.
//   - Reservations are exclusive and generation-bound, not refcounts. A worker
//     keeps its original immutable generation; an ID cannot be re-registered
//     while an old worker is outstanding or the identity is retired.
//   - Expiry never discards an outstanding owner. An expired outstanding
//     identity is UNKNOWN to diagnostics/reservation, fences same-ID reuse as
//     busy, and remains fenced until the exact owner releases (joins) or the
//     manager shuts down. Unowned expired entries are purged.
//   - Maps and lifetimes are bounded. Capacity exhaustion fails closed instead
//     of growing without bound.
//   - Diagnostic status is explicitly UNKNOWN or TRACKED.
//
// Future real-lifecycle integration would need deterministic instrumentation
// and barriers at accepted-vs-worker-complete, existing ID-only cleanup, and
// per-ID detail-file adoption/reuse boundaries. None of those paths are covered
// or claimed here.

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"
)

const (
	prototypeTokenBytes        = 32
	prototypeDefaultMaxEntries = 256
	prototypeDefaultTTL        = 5 * time.Minute
	prototypeMaxIDLength       = 256
)

type identityStatus string

const (
	identityUnknown identityStatus = "UNKNOWN"
	identityTracked identityStatus = "TRACKED"
)

type settleOutcome string

const (
	settleSettled   settleOutcome = "SETTLED"
	settleUncertain settleOutcome = "UNCERTAIN"
	settleUnknown   settleOutcome = "UNKNOWN"
)

var (
	errIdentityInvalid   = errors.New("record authority: invalid identity")
	errIdentityUnknown   = errors.New("record authority: identity UNKNOWN")
	errIdentityBusy      = errors.New("record authority: identity busy")
	errIdentityRetired   = errors.New("record authority: identity retired")
	errAuthorityShutdown = errors.New("record authority: shut down")
	errAuthorityCapacity = errors.New("record authority: capacity reached")
	errStaleReservation  = errors.New("record authority: stale reservation")
	errWaitBoundRequired = errors.New("record authority: bounded wait context deadline required")
)

type authorityConfig struct {
	maxEntries int
	ttl        time.Duration
	now        func() time.Time
	waitHook   func()
	// preLockHook is a test-only seam invoked without holding the authority
	// mutex immediately before attempting to acquire it in WaitSettled. It is
	// set once via config and never mutated, so WaitSettled may call it
	// without holding the mutex. It lets a deterministic test prove the
	// waiter is blocked on the mutex without relying on sleep.
	preLockHook func()
}

type authorityView struct {
	Status      identityStatus
	Generation  uint64
	Outstanding bool
	Retired     bool
}

type identityEntry struct {
	id          string
	generation  uint64
	token       string
	expiresAt   time.Time
	expired     bool
	outstanding bool
	reservation *reservation
	retired     bool
	changed     chan struct{}
}

type reservation struct {
	id         string
	generation uint64
	token      string
}

// OriginalGeneration returns the immutable generation supplied to the worker
// when it reserved this identity. Re-registration never relabels it.
func (r *reservation) OriginalGeneration() uint64 {
	if r == nil {
		return 0
	}
	return r.generation
}

type recordAuthority struct {
	mu             sync.Mutex
	managerID      string // random manager-instance marker; not embedded in or validated against tokens
	entries        map[string]*identityEntry
	nextGeneration uint64
	maxEntries     int
	ttl            time.Duration
	now            func() time.Time
	waitHook       func()
	preLockHook    func()
	closed         bool
	shutdownCh     chan struct{}
}

func newRecordAuthority(cfg authorityConfig) (*recordAuthority, error) {
	managerID, err := randomHex(prototypeTokenBytes)
	if err != nil {
		return nil, fmt.Errorf("generate manager id: %w", err)
	}
	if cfg.maxEntries <= 0 {
		cfg.maxEntries = prototypeDefaultMaxEntries
	}
	if cfg.ttl <= 0 {
		cfg.ttl = prototypeDefaultTTL
	}
	if cfg.now == nil {
		cfg.now = time.Now
	}
	return &recordAuthority{
		managerID:  managerID,
		entries:    make(map[string]*identityEntry),
		maxEntries: cfg.maxEntries,
		ttl:        cfg.ttl,
		now:        cfg.now,
		waitHook:   cfg.waitHook,
		preLockHook: cfg.preLockHook,
		shutdownCh: make(chan struct{}),
	}, nil
}

func randomHex(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func tokensEqual(a, b string) bool {
	return len(a) == len(b) && subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func (a *recordAuthority) purgeExpiredLocked() {
	now := a.now()
	for id, entry := range a.entries {
		if entry.expiresAt.After(now) {
			continue
		}
		if entry.outstanding {
			if !entry.expired {
				entry.expired = true
				notifyIdentityLocked(entry)
			}
			continue
		}
		close(entry.changed)
		delete(a.entries, id)
	}
}

func notifyIdentityLocked(entry *identityEntry) {
	close(entry.changed)
	entry.changed = make(chan struct{})
}

// Register creates a new opaque token and generation for an ID incarnation.
// Re-registering an idle, non-retired existing ID replaces the incarnation and
// makes old tokens stale. Re-registration is rejected while any old worker is
// outstanding or while the identity is retired; an expired outstanding owner
// continues to fence same-ID reuse as busy until joined by release.
func (a *recordAuthority) Register(id string) (string, uint64, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return "", 0, errAuthorityShutdown
	}
	if id == "" || len(id) > prototypeMaxIDLength {
		return "", 0, errIdentityInvalid
	}
	a.purgeExpiredLocked()
	old, exists := a.entries[id]
	if exists {
		if old.outstanding {
			return "", 0, errIdentityBusy
		}
		if old.retired {
			return "", 0, errIdentityRetired
		}
	}
	if !exists && len(a.entries) >= a.maxEntries {
		return "", 0, errAuthorityCapacity
	}
	token, err := randomHex(prototypeTokenBytes)
	if err != nil {
		return "", 0, fmt.Errorf("generate identity token: %w", err)
	}
	if exists {
		close(old.changed)
	}
	a.nextGeneration++
	generation := a.nextGeneration
	a.entries[id] = &identityEntry{
		id:         id,
		generation: generation,
		token:      token,
		expiresAt:  a.now().Add(a.ttl),
		changed:    make(chan struct{}),
	}
	return token, generation, nil
}

// Diagnose reports TRACKED only for the current, non-expired incarnation token.
// Missing, expired, replaced, or shut-down tokens are UNKNOWN; a retired
// incarnation remains TRACKED with Retired set while refusing reservations.
func (a *recordAuthority) Diagnose(id, token string) authorityView {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return authorityView{Status: identityUnknown}
	}
	a.purgeExpiredLocked()
	entry, ok := a.entries[id]
	if !ok || entry.expired || !tokensEqual(entry.token, token) {
		return authorityView{Status: identityUnknown}
	}
	return authorityView{
		Status:      identityTracked,
		Generation:  entry.generation,
		Outstanding: entry.outstanding,
		Retired:     entry.retired,
	}
}

// Reserve atomically takes the single exclusive reservation for the current
// incarnation. It fails busy while a worker is outstanding and retired after
// retirement. No deletion or file authority is attached to the reservation.
func (a *recordAuthority) Reserve(id, token string) (*reservation, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return nil, errAuthorityShutdown
	}
	a.purgeExpiredLocked()
	entry, ok := a.entries[id]
	if !ok || entry.expired || !tokensEqual(entry.token, token) {
		return nil, errIdentityUnknown
	}
	if entry.retired {
		return nil, errIdentityRetired
	}
	if entry.outstanding {
		return nil, errIdentityBusy
	}
	res := &reservation{id: id, generation: entry.generation, token: token}
	entry.outstanding = true
	entry.reservation = res
	return res, nil
}

// Release settles and clears only the exact generation-bound reservation that
// is still current. A late release after TTL is accepted for the exact
// outstanding owner so its fenced ID is joined and can be reused; an old
// worker's release is stale and cannot clear a newer incarnation or
// reservation.
func (a *recordAuthority) Release(res *reservation) error {
	if res == nil {
		return errStaleReservation
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return errAuthorityShutdown
	}
	a.purgeExpiredLocked()
	entry, ok := a.entries[res.id]
	if !ok ||
		entry.generation != res.generation ||
		!tokensEqual(entry.token, res.token) ||
		entry.reservation != res ||
		!entry.outstanding {
		return errStaleReservation
	}
	entry.outstanding = false
	entry.reservation = nil
	if entry.expired {
		close(entry.changed)
		delete(a.entries, res.id)
		return nil
	}
	notifyIdentityLocked(entry)
	return nil
}

// Retire atomically prevents future reservations for the current incarnation.
// A worker outstanding blocks retirement and reports busy.
func (a *recordAuthority) Retire(id, token string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return errAuthorityShutdown
	}
	a.purgeExpiredLocked()
	entry, ok := a.entries[id]
	if !ok || entry.expired || !tokensEqual(entry.token, token) {
		return errIdentityUnknown
	}
	if entry.retired {
		return nil
	}
	if entry.outstanding {
		return errIdentityBusy
	}
	entry.retired = true
	notifyIdentityLocked(entry)
	return nil
}

// WaitSettled waits without holding the authority mutex until no worker is
// outstanding for the current incarnation. It requires a bounded context
// deadline: nil, background, or deadline-less contexts fail closed as
// uncertain. A context timeout/shutdown/stale mutation is never reported as
// settled.
func (a *recordAuthority) WaitSettled(ctx context.Context, id, token string) (settleOutcome, error) {
	if ctx == nil {
		return settleUncertain, errWaitBoundRequired
	}
	if _, ok := ctx.Deadline(); !ok {
		return settleUncertain, errWaitBoundRequired
	}
	// Immutable test seam (set once via config). Read once without holding
	// the mutex; never mutated after construction.
	preLockHook := a.preLockHook
	for {
		if err := ctx.Err(); err != nil {
			return settleUncertain, err
		}
		if preLockHook != nil {
			preLockHook()
		}
		a.mu.Lock()
		if a.closed {
			a.mu.Unlock()
			return settleUnknown, errAuthorityShutdown
		}
		a.purgeExpiredLocked()
		entry, ok := a.entries[id]
		if !ok || entry.expired || !tokensEqual(entry.token, token) {
			a.mu.Unlock()
			return settleUnknown, errIdentityUnknown
		}
		if !entry.outstanding {
			// The context may have expired/cancelled while blocked waiting
			// for the mutex. Recheck under the mutex before claiming
			// settlement; never report expired waiters as SETTLED.
			if err := ctx.Err(); err != nil {
				a.mu.Unlock()
				return settleUncertain, err
			}
			a.mu.Unlock()
			return settleSettled, nil
		}
		changed := entry.changed
		shutdownCh := a.shutdownCh
		hook := a.waitHook
		a.mu.Unlock()
		if hook != nil {
			hook()
		}
		select {
		case <-ctx.Done():
			return settleUncertain, ctx.Err()
		case <-changed:
		case <-shutdownCh:
			return settleUnknown, errAuthorityShutdown
		}
	}
}

// Shutdown invalidates every token and wakes all waiters without claiming
// settlement.
func (a *recordAuthority) Shutdown() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	a.closed = true
	close(a.shutdownCh)
	for _, entry := range a.entries {
		close(entry.changed)
	}
	a.entries = make(map[string]*identityEntry)
}

func mustNewAuthority(t *testing.T, cfg authorityConfig) *recordAuthority {
	t.Helper()
	a, err := newRecordAuthority(cfg)
	if err != nil {
		t.Fatalf("newRecordAuthority: %v", err)
	}
	return a
}

func mustRegister(t *testing.T, a *recordAuthority, id string) (string, uint64) {
	t.Helper()
	token, generation, err := a.Register(id)
	if err != nil {
		t.Fatalf("Register(%q): %v", id, err)
	}
	requireOpaqueToken(t, token)
	if generation == 0 {
		t.Fatalf("Register(%q) returned zero generation", id)
	}
	return token, generation
}

func requireOpaqueToken(t *testing.T, token string) {
	t.Helper()
	if len(token) != prototypeTokenBytes*2 {
		t.Fatalf("token length = %d, want %d", len(token), prototypeTokenBytes*2)
	}
	for _, r := range token {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			t.Fatalf("token %q is not lowercase hex", token)
		}
	}
}

func requireUnknown(t *testing.T, a *recordAuthority, id, token string) {
	t.Helper()
	if view := a.Diagnose(id, token); view.Status != identityUnknown {
		t.Fatalf("Diagnose(%q) = %#v, want UNKNOWN", id, view)
	}
}

func TestRecordAuthorityFreshManagerMappingRejectsOldToken(t *testing.T) {
	first := mustNewAuthority(t, authorityConfig{})
	oldToken, _ := mustRegister(t, first, "shared-id")
	if view := first.Diagnose("shared-id", oldToken); view.Status != identityTracked {
		t.Fatalf("first authority Diagnose = %#v, want TRACKED", view)
	}

	// A restarted manager has a fresh manager-scoped token map. Tokens are
	// random opaque mapping handles, not cryptographic epoch bindings, so the
	// old token is UNKNOWN because it is absent from this manager's map.
	restarted := mustNewAuthority(t, authorityConfig{})
	if first.managerID == restarted.managerID {
		t.Fatal("distinct managers received the same manager id")
	}
	requireUnknown(t, restarted, "shared-id", oldToken)
	if res, err := restarted.Reserve("shared-id", oldToken); res != nil || !errors.Is(err, errIdentityUnknown) {
		t.Fatalf("restarted Reserve with old token = (%v, %v), want UNKNOWN", res, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	outcome, err := restarted.WaitSettled(ctx, "shared-id", oldToken)
	if outcome == settleSettled || !errors.Is(err, errIdentityUnknown) {
		t.Fatalf("restarted WaitSettled = (%q, %v), want UNKNOWN not settled", outcome, err)
	}

	newToken, _ := mustRegister(t, restarted, "shared-id")
	if newToken == oldToken {
		t.Fatal("restarted manager reused old token for same ID")
	}
	requireUnknown(t, first, "shared-id", newToken)
}

func TestRecordAuthoritySameIDReRegistrationYieldsNewToken(t *testing.T) {
	a := mustNewAuthority(t, authorityConfig{})
	oldToken, oldGeneration := mustRegister(t, a, "reused-id")
	newToken, newGeneration := mustRegister(t, a, "reused-id")
	if newToken == oldToken {
		t.Fatal("same ID re-registration reused the previous token")
	}
	if newGeneration <= oldGeneration {
		t.Fatalf("re-registration generation = %d, want > %d", newGeneration, oldGeneration)
	}
	requireUnknown(t, a, "reused-id", oldToken)
	if view := a.Diagnose("reused-id", newToken); view.Status != identityTracked || view.Generation != newGeneration {
		t.Fatalf("new token Diagnose = %#v, want TRACKED generation %d", view, newGeneration)
	}
	if res, err := a.Reserve("reused-id", oldToken); res != nil || !errors.Is(err, errIdentityUnknown) {
		t.Fatalf("old token Reserve = (%v, %v), want UNKNOWN", res, err)
	}
	res, err := a.Reserve("reused-id", newToken)
	if err != nil {
		t.Fatalf("new token Reserve: %v", err)
	}
	if err := a.Release(res); err != nil {
		t.Fatalf("new token Release: %v", err)
	}
}

func TestRecordAuthorityWorkerOriginalGenerationCannotBeRelabeled(t *testing.T) {
	a := mustNewAuthority(t, authorityConfig{})
	oldToken, oldGeneration := mustRegister(t, a, "generation-id")
	oldWorker, err := a.Reserve("generation-id", oldToken)
	if err != nil {
		t.Fatalf("reserve original generation: %v", err)
	}
	if oldWorker.OriginalGeneration() != oldGeneration {
		t.Fatalf("worker original generation = %d, want %d", oldWorker.OriginalGeneration(), oldGeneration)
	}

	if token, generation, err := a.Register("generation-id"); token != "" || generation != 0 || !errors.Is(err, errIdentityBusy) {
		t.Fatalf("re-register with outstanding old worker = (%q, %d, %v), want busy", token, generation, err)
	}
	if oldWorker.OriginalGeneration() != oldGeneration {
		t.Fatal("rejected re-registration relabeled the original worker generation")
	}
	if view := a.Diagnose("generation-id", oldToken); view.Status != identityTracked ||
		view.Generation != oldGeneration || !view.Outstanding {
		t.Fatalf("rejected re-registration mutated identity: %#v", view)
	}
	if err := a.Release(oldWorker); err != nil {
		t.Fatalf("release original worker: %v", err)
	}

	newToken, newGeneration := mustRegister(t, a, "generation-id")
	if newGeneration <= oldGeneration {
		t.Fatalf("new generation = %d, want > %d", newGeneration, oldGeneration)
	}
	if oldWorker.OriginalGeneration() != oldGeneration {
		t.Fatal("re-registration relabeled the original worker generation")
	}
	if res, err := a.Reserve("generation-id", oldToken); res != nil || !errors.Is(err, errIdentityUnknown) {
		t.Fatalf("old token Reserve after replacement = (%v, %v), want UNKNOWN", res, err)
	}
	newWorker, err := a.Reserve("generation-id", newToken)
	if err != nil {
		t.Fatalf("reserve replacement generation: %v", err)
	}
	if newWorker.OriginalGeneration() != newGeneration {
		t.Fatalf("new worker generation = %d, want %d", newWorker.OriginalGeneration(), newGeneration)
	}
	if err := a.Release(oldWorker); !errors.Is(err, errStaleReservation) {
		t.Fatalf("old worker Release = %v, want stale reservation", err)
	}
	if view := a.Diagnose("generation-id", newToken); view.Status != identityTracked ||
		view.Generation != newGeneration || !view.Outstanding {
		t.Fatalf("old worker changed replacement identity: %#v", view)
	}
	if err := a.Release(newWorker); err != nil {
		t.Fatalf("release replacement worker: %v", err)
	}
	if view := a.Diagnose("generation-id", newToken); view.Status != identityTracked || view.Outstanding {
		t.Fatalf("replacement identity not released: %#v", view)
	}
}

func TestRecordAuthorityReserveReleaseRetireAtomicGate(t *testing.T) {
	a := mustNewAuthority(t, authorityConfig{})
	token, _ := mustRegister(t, a, "gate-id")
	res, err := a.Reserve("gate-id", token)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if err := a.Release(res); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := a.Retire("gate-id", token); err != nil {
		t.Fatalf("Retire: %v", err)
	}
	if view := a.Diagnose("gate-id", token); view.Status != identityTracked || !view.Retired || view.Outstanding {
		t.Fatalf("retired Diagnose = %#v", view)
	}
	if res, err := a.Reserve("gate-id", token); res != nil || !errors.Is(err, errIdentityRetired) {
		t.Fatalf("Reserve after Retire = (%v, %v), want retired", res, err)
	}
	if newToken, generation, err := a.Register("gate-id"); newToken != "" || generation != 0 || !errors.Is(err, errIdentityRetired) {
		t.Fatalf("Register after Retire = (%q, %d, %v), want retired", newToken, generation, err)
	}

	for i := 0; i < 32; i++ {
		id := fmt.Sprintf("atomic-id-%d", i)
		tok, _ := mustRegister(t, a, id)
		start := make(chan struct{})
		resCh := make(chan *reservation, 1)
		reserveErr := make(chan error, 1)
		retireErr := make(chan error, 1)
		go func() {
			<-start
			res, err := a.Reserve(id, tok)
			resCh <- res
			reserveErr <- err
		}()
		go func() {
			<-start
			retireErr <- a.Retire(id, tok)
		}()
		close(start)
		res, rerr := <-resCh, <-reserveErr
		terr := <-retireErr
		switch {
		case rerr == nil:
			if !errors.Is(terr, errIdentityBusy) {
				t.Fatalf("iteration %d: reserve won but retire = %v, want busy", i, terr)
			}
			if res == nil {
				t.Fatalf("iteration %d: nil reservation on success", i)
			}
			if err := a.Release(res); err != nil {
				t.Fatalf("iteration %d: release winning reservation: %v", i, err)
			}
		case errors.Is(rerr, errIdentityRetired):
			if terr != nil {
				t.Fatalf("iteration %d: retire won but returned %v", i, terr)
			}
			if res != nil {
				t.Fatalf("iteration %d: retired Reserve returned non-nil reservation", i)
			}
		default:
			t.Fatalf("iteration %d: Reserve = (%v, %v), want success or retired", i, res, rerr)
		}
	}
}

func TestRecordAuthorityBlockedWorkerOutstandingReportsBusy(t *testing.T) {
	a := mustNewAuthority(t, authorityConfig{})
	token, _ := mustRegister(t, a, "busy-id")
	res, err := a.Reserve("busy-id", token)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	view := a.Diagnose("busy-id", token)
	if view.Status != identityTracked || !view.Outstanding || view.Retired {
		t.Fatalf("blocked Diagnose = %#v", view)
	}
	if second, err := a.Reserve("busy-id", token); second != nil || !errors.Is(err, errIdentityBusy) {
		t.Fatalf("second Reserve = (%v, %v), want busy", second, err)
	}
	if newToken, generation, err := a.Register("busy-id"); newToken != "" || generation != 0 || !errors.Is(err, errIdentityBusy) {
		t.Fatalf("Register with outstanding worker = (%q, %d, %v), want busy", newToken, generation, err)
	}
	if err := a.Retire("busy-id", token); !errors.Is(err, errIdentityBusy) {
		t.Fatalf("Retire with outstanding worker = %v, want busy", err)
	}
	if view := a.Diagnose("busy-id", token); view.Status != identityTracked || !view.Outstanding || view.Retired {
		t.Fatalf("busy Retire mutated identity: %#v", view)
	}
	if err := a.Release(res); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if view := a.Diagnose("busy-id", token); view.Status != identityTracked || view.Outstanding || view.Retired {
		t.Fatalf("released Diagnose = %#v", view)
	}
	if err := a.Retire("busy-id", token); err != nil {
		t.Fatalf("Retire after release: %v", err)
	}
	if res, err := a.Reserve("busy-id", token); res != nil || !errors.Is(err, errIdentityRetired) {
		t.Fatalf("Reserve after release+retire = (%v, %v), want retired", res, err)
	}
}

func TestRecordAuthorityWaitDoesNotHoldMutex(t *testing.T) {
	a := mustNewAuthority(t, authorityConfig{})
	waitToken, _ := mustRegister(t, a, "wait-id")
	waitRes, err := a.Reserve("wait-id", waitToken)
	if err != nil {
		t.Fatalf("Reserve wait-id: %v", err)
	}
	otherToken, _ := mustRegister(t, a, "other-id")

	hookResult := make(chan authorityView, 1)
	a.mu.Lock()
	a.waitHook = func() {
		hookResult <- a.Diagnose("other-id", otherToken)
	}
	a.mu.Unlock()

	type waitResult struct {
		outcome settleOutcome
		err     error
	}
	resultCh := make(chan waitResult, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	go func() {
		outcome, err := a.WaitSettled(ctx, "wait-id", waitToken)
		resultCh <- waitResult{outcome: outcome, err: err}
	}()

	select {
	case view := <-hookResult:
		if view.Status != identityTracked {
			t.Fatalf("Diagnose inside wait hook = %#v, want TRACKED", view)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitSettled did not reach waiting state without holding authority mutex")
	}

	otherRes, err := a.Reserve("other-id", otherToken)
	if err != nil {
		t.Fatalf("Reserve other-id while wait-id blocked: %v", err)
	}
	if err := a.Release(otherRes); err != nil {
		t.Fatalf("Release other-id while wait-id blocked: %v", err)
	}
	select {
	case result := <-resultCh:
		t.Fatalf("WaitSettled returned while worker outstanding: %#v", result)
	default:
	}

	a.mu.Lock()
	a.waitHook = nil
	a.mu.Unlock()
	if err := a.Release(waitRes); err != nil {
		t.Fatalf("Release wait-id: %v", err)
	}
	select {
	case result := <-resultCh:
		if result.outcome != settleSettled || result.err != nil {
			t.Fatalf("WaitSettled after release = (%q, %v), want settled", result.outcome, result.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitSettled did not wake after release")
	}
}

func TestRecordAuthorityContextTimeoutIsUncertainNotSettled(t *testing.T) {
	a := mustNewAuthority(t, authorityConfig{})
	token, _ := mustRegister(t, a, "timeout-id")
	res, err := a.Reserve("timeout-id", token)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	defer func() {
		if res != nil {
			if err := a.Release(res); err != nil {
				t.Errorf("Release after timeout test: %v", err)
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	outcome, err := a.WaitSettled(ctx, "timeout-id", token)
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Fatalf("timed-out WaitSettled was not bounded: elapsed %v", elapsed)
	}
	if outcome != settleUncertain || outcome == settleSettled {
		t.Fatalf("timed-out WaitSettled outcome = %q, want UNCERTAIN", outcome)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timed-out WaitSettled error = %v, want DeadlineExceeded", err)
	}
	if view := a.Diagnose("timeout-id", token); view.Status != identityTracked || !view.Outstanding {
		t.Fatalf("timeout changed identity state: %#v", view)
	}

	if err := a.Release(res); err != nil {
		t.Fatalf("Release: %v", err)
	}
	res = nil
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	outcome, err = a.WaitSettled(ctx2, "timeout-id", token)
	if outcome != settleSettled || err != nil {
		t.Fatalf("WaitSettled after release = (%q, %v), want settled", outcome, err)
	}
}

func TestRecordAuthorityWaitSettledRechecksContextUnderMutex(t *testing.T) {
	// Deterministic regression for WaitSettled returning SETTLED when the
	// context expired while blocked waiting for the authority mutex. The
	// identity stays idle (settled), so without a recheck under the mutex the
	// waiter would incorrectly claim SETTLED after acquiring the lock.
	attemptingLock := make(chan struct{}, 1)
	a := mustNewAuthority(t, authorityConfig{
		preLockHook: func() {
			select {
			case attemptingLock <- struct{}{}:
			default:
			}
		},
	})
	token, _ := mustRegister(t, a, "recheck-id")

	// Hold the model mutex so the waiter blocks on lock acquisition. The
	// preLockHook barrier proves entry without relying on sleep.
	a.mu.Lock()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	type waitResult struct {
		outcome settleOutcome
		err     error
	}
	resultCh := make(chan waitResult, 1)
	go func() {
		outcome, err := a.WaitSettled(ctx, "recheck-id", token)
		resultCh <- waitResult{outcome: outcome, err: err}
	}()
	select {
	case <-attemptingLock:
	case <-time.After(2 * time.Second):
		a.mu.Unlock()
		cancel()
		t.Fatal("WaitSettled did not attempt authority lock")
	}

	// Expire/cancel the bounded context before unlocking, then let the
	// waiter acquire the mutex. It must report UNCERTAIN, never SETTLED.
	cancel()
	a.mu.Unlock()

	select {
	case result := <-resultCh:
		if result.outcome == settleSettled {
			t.Fatalf("WaitSettled with expired context returned SETTLED: %#v", result)
		}
		if result.outcome != settleUncertain {
			t.Fatalf("WaitSettled with expired context = (%q, %v), want UNCERTAIN", result.outcome, result.err)
		}
		if !errors.Is(result.err, context.Canceled) && !errors.Is(result.err, context.DeadlineExceeded) {
			t.Fatalf("WaitSettled expired-context error = %v, want Canceled or DeadlineExceeded", result.err)
		}
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("WaitSettled did not return after context cancel and mutex release")
	}
}

func TestRecordAuthorityWaitRequiresBoundedContext(t *testing.T) {
	a := mustNewAuthority(t, authorityConfig{})
	token, _ := mustRegister(t, a, "bounded-id")
	res, err := a.Reserve("bounded-id", token)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	defer func() {
		if res != nil {
			if err := a.Release(res); err != nil {
				t.Errorf("Release after bounded-context test: %v", err)
			}
		}
	}()

	cancelCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cases := []struct {
		name string
		ctx  context.Context
	}{
		{name: "nil", ctx: nil},
		{name: "background", ctx: context.Background()},
		{name: "cancel-only-no-deadline", ctx: cancelCtx},
	}
	for _, tc := range cases {
		outcome, err := a.WaitSettled(tc.ctx, "bounded-id", token)
		if outcome != settleUncertain || !errors.Is(err, errWaitBoundRequired) {
			t.Fatalf("%s WaitSettled = (%q, %v), want UNCERTAIN bounded-context error", tc.name, outcome, err)
		}
	}
	if view := a.Diagnose("bounded-id", token); view.Status != identityTracked || !view.Outstanding {
		t.Fatalf("bounded-context rejection mutated identity: %#v", view)
	}
	if err := a.Release(res); err != nil {
		t.Fatalf("Release: %v", err)
	}
	res = nil
}

func TestRecordAuthorityConcurrentIDsIndependent(t *testing.T) {
	a := mustNewAuthority(t, authorityConfig{})
	blockedToken, _ := mustRegister(t, a, "blocked-id")
	blockedRes, err := a.Reserve("blocked-id", blockedToken)
	if err != nil {
		t.Fatalf("Reserve blocked-id: %v", err)
	}

	const workers = 8
	start := make(chan struct{})
	errCh := make(chan error, workers)
	for i := 0; i < workers; i++ {
		id := fmt.Sprintf("concurrent-id-%d", i)
		token, _ := mustRegister(t, a, id)
		go func(id, token string) {
			<-start
			res, err := a.Reserve(id, token)
			if err != nil {
				errCh <- fmt.Errorf("Reserve(%s): %w", id, err)
				return
			}
			if err := a.Release(res); err != nil {
				errCh <- fmt.Errorf("Release(%s): %w", id, err)
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			outcome, err := a.WaitSettled(ctx, id, token)
			if outcome != settleSettled || err != nil {
				errCh <- fmt.Errorf("WaitSettled(%s) = (%s, %v)", id, outcome, err)
				return
			}
			errCh <- nil
		}(id, token)
	}
	close(start)
	for i := 0; i < workers; i++ {
		if err := <-errCh; err != nil {
			t.Fatal(err)
		}
	}
	if view := a.Diagnose("blocked-id", blockedToken); view.Status != identityTracked || !view.Outstanding {
		t.Fatalf("blocked-id changed during independent work: %#v", view)
	}
	if err := a.Release(blockedRes); err != nil {
		t.Fatalf("Release blocked-id: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	outcome, err := a.WaitSettled(ctx, "blocked-id", blockedToken)
	if outcome != settleSettled || err != nil {
		t.Fatalf("blocked-id WaitSettled = (%q, %v), want settled", outcome, err)
	}
}

func TestRecordAuthorityShutdownInvalidatesTokens(t *testing.T) {
	a := mustNewAuthority(t, authorityConfig{})
	token, _ := mustRegister(t, a, "shutdown-id")
	res, err := a.Reserve("shutdown-id", token)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	entered := make(chan struct{}, 1)
	a.mu.Lock()
	a.waitHook = func() {
		entered <- struct{}{}
	}
	a.mu.Unlock()
	type waitResult struct {
		outcome settleOutcome
		err     error
	}
	resultCh := make(chan waitResult, 1)
	waitCtx, cancelWait := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancelWait()
	go func() {
		outcome, err := a.WaitSettled(waitCtx, "shutdown-id", token)
		resultCh <- waitResult{outcome: outcome, err: err}
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("WaitSettled did not wait before shutdown")
	}

	a.mu.Lock()
	a.waitHook = nil
	a.mu.Unlock()
	a.Shutdown()
	a.Shutdown()

	select {
	case result := <-resultCh:
		if result.outcome == settleSettled {
			t.Fatalf("shutdown waiter reported settled: %#v", result)
		}
		if !errors.Is(result.err, errAuthorityShutdown) {
			t.Fatalf("shutdown waiter error = %v, want shutdown", result.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("WaitSettled did not wake on shutdown")
	}
	requireUnknown(t, a, "shutdown-id", token)
	if res, err := a.Reserve("shutdown-id", token); res != nil || !errors.Is(err, errAuthorityShutdown) {
		t.Fatalf("Reserve after shutdown = (%v, %v), want shutdown", res, err)
	}
	if err := a.Retire("shutdown-id", token); !errors.Is(err, errAuthorityShutdown) {
		t.Fatalf("Retire after shutdown = %v, want shutdown", err)
	}
	afterCtx, cancelAfter := context.WithTimeout(context.Background(), time.Second)
	defer cancelAfter()
	outcome, err := a.WaitSettled(afterCtx, "shutdown-id", token)
	if outcome == settleSettled || !errors.Is(err, errAuthorityShutdown) {
		t.Fatalf("WaitSettled after shutdown = (%q, %v), want not settled", outcome, err)
	}
	if err := a.Release(res); !errors.Is(err, errAuthorityShutdown) {
		t.Fatalf("Release after shutdown = %v, want shutdown", err)
	}
	if _, _, err := a.Register("shutdown-id"); !errors.Is(err, errAuthorityShutdown) {
		t.Fatalf("Register after shutdown = %v, want shutdown", err)
	}
}

func TestRecordAuthorityExpiredOutstandingOwnerFencesIDReuse(t *testing.T) {
	now := time.Unix(1700000000, 0)
	a := mustNewAuthority(t, authorityConfig{
		ttl: time.Minute,
		now: func() time.Time { return now },
	})
	oldToken, oldGeneration := mustRegister(t, a, "fenced-id")
	oldRes, err := a.Reserve("fenced-id", oldToken)
	if err != nil {
		t.Fatalf("Reserve original worker: %v", err)
	}
	if oldRes.OriginalGeneration() != oldGeneration {
		t.Fatalf("original worker generation = %d, want %d", oldRes.OriginalGeneration(), oldGeneration)
	}

	if token, generation, err := a.Register("fenced-id"); token != "" || generation != 0 || !errors.Is(err, errIdentityBusy) {
		t.Fatalf("Register while owner outstanding before TTL = (%q, %d, %v), want busy", token, generation, err)
	}

	now = now.Add(time.Minute)
	requireUnknown(t, a, "fenced-id", oldToken)
	if res, err := a.Reserve("fenced-id", oldToken); res != nil || !errors.Is(err, errIdentityUnknown) {
		t.Fatalf("Reserve expired old token = (%v, %v), want UNKNOWN", res, err)
	}
	if err := a.Retire("fenced-id", oldToken); !errors.Is(err, errIdentityUnknown) {
		t.Fatalf("Retire expired old token = %v, want UNKNOWN", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	outcome, err := a.WaitSettled(ctx, "fenced-id", oldToken)
	if outcome == settleSettled || !errors.Is(err, errIdentityUnknown) {
		t.Fatalf("WaitSettled expired old token = (%q, %v), want UNKNOWN not settled", outcome, err)
	}

	// Expiry/fencing: expiry must not discard the outstanding owner or
	// permit same-ID reuse. Re-registration remains busy until the old owner
	// releases (joins), even after TTL expiry.
	if token, generation, err := a.Register("fenced-id"); token != "" || generation != 0 || !errors.Is(err, errIdentityBusy) {
		t.Fatalf("Register while expired owner outstanding after TTL = (%q, %d, %v), want busy", token, generation, err)
	}
	if oldRes.OriginalGeneration() != oldGeneration {
		t.Fatal("expiry relabeled the expired outstanding owner generation")
	}

	// Simulate old worker cleanup/join via late release. Only now can the
	// fenced ID be admitted again.
	if err := a.Release(oldRes); err != nil {
		t.Fatalf("late Release of expired owner: %v", err)
	}
	if err := a.Release(oldRes); !errors.Is(err, errStaleReservation) {
		t.Fatalf("second late Release = %v, want stale reservation", err)
	}
	requireUnknown(t, a, "fenced-id", oldToken)

	newToken, newGeneration, err := a.Register("fenced-id")
	if err != nil {
		t.Fatalf("Register after owner joined: %v", err)
	}
	requireOpaqueToken(t, newToken)
	if newToken == oldToken {
		t.Fatal("Register after join reused expired token")
	}
	if newGeneration <= oldGeneration {
		t.Fatalf("fresh generation after join = %d, want > %d", newGeneration, oldGeneration)
	}
	if res, err := a.Reserve("fenced-id", oldToken); res != nil || !errors.Is(err, errIdentityUnknown) {
		t.Fatalf("expired old token Reserve after join = (%v, %v), want UNKNOWN", res, err)
	}
	newRes, err := a.Reserve("fenced-id", newToken)
	if err != nil {
		t.Fatalf("Reserve new admission after join: %v", err)
	}
	if err := a.Release(newRes); err != nil {
		t.Fatalf("Release new admission after join: %v", err)
	}
}

func TestRecordAuthorityBoundedLifetimeAndCapacity(t *testing.T) {
	now := time.Unix(1700000000, 0)
	a := mustNewAuthority(t, authorityConfig{
		maxEntries: 2,
		ttl:        time.Minute,
		now:        func() time.Time { return now },
	})
	tokenA, generationA := mustRegister(t, a, "life-a")
	mustRegister(t, a, "life-b")
	if token, _, err := a.Register("life-c"); token != "" || !errors.Is(err, errAuthorityCapacity) {
		t.Fatalf("Register over capacity = (%q, %v), want capacity", token, err)
	}

	now = now.Add(time.Minute)
	requireUnknown(t, a, "life-a", tokenA)
	freshToken, freshGeneration, err := a.Register("life-c")
	if err != nil {
		t.Fatalf("Register after expiry: %v", err)
	}
	requireOpaqueToken(t, freshToken)
	if freshGeneration <= generationA {
		t.Fatalf("fresh generation = %d, want > %d", freshGeneration, generationA)
	}
	mustRegister(t, a, "life-d")
	if _, _, err := a.Register("life-e"); !errors.Is(err, errAuthorityCapacity) {
		t.Fatalf("Register with full live map = %v, want capacity", err)
	}
}
