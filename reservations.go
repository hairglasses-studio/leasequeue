// Package leasequeue implements a two-phase reservation (lease) protocol for
// coordinating exclusive work across independent workers: multiple agents,
// workers, or processes racing to claim units of work from a shared queue.
//
// Design: instead of trusting in-memory state as the source of truth for "is
// this held", every hold is an explicit, time-bounded lease backed by an
// append-only ledger file: a *reservation* with a TTL, so a hold from a dead
// process expires and a restarted process can rebuild the live holds by
// replaying the file. The ledger is not fsynced, so a power loss can drop its
// newest lines.
//
// The two-phase contract is:
//
//  1. **Reserve(id, agent, ttl) → token** — hold the item. Other workers see
//     it as "taken" until either the holder Claims, the holder Cancels, or
//     the TTL elapses (whichever comes first).
//  2. **Claim(id, token) → finalize** — convert the reservation into a
//     permanent claim. Only the original token-holder can finalize; a
//     worker that crashes between Reserve and Claim simply lets the TTL
//     drain and another worker can re-Reserve the same item cleanly. The
//     token is the holder secret: presenting the wrong one, or presenting
//     it after expiry, never succeeds. Separately, every Reserve issues a
//     strictly increasing Fence (persisted in the ledger); the *Fenced calls
//     and FenceGuard reject a holder whose fence is older than the newest.
//
// The reaper goroutine (see reservations_reaper.go) periodically calls
// CleanExpired() so dead reservations don't pile up in the active map or on
// disk.
package leasequeue

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/hairglasses-studio/leasequeue/internal/jsonl"
)

// ErrAlreadyReserved is returned when Reserve is called for a tranche that
// already has a live (non-expired, non-claimed, non-cancelled) reservation.
var ErrAlreadyReserved = errors.New("leasequeue: tranche already reserved")

// ErrInvalidToken is returned when Claim is called with a token that does
// not match the active reservation's token.
var ErrInvalidToken = errors.New("leasequeue: reservation token does not match")

// ErrNoReservation is returned when Claim or Cancel is called for a tranche
// that has no active reservation (either never reserved, or expired, or
// already claimed).
var ErrNoReservation = errors.New("leasequeue: no active reservation")

// ErrExpired is returned when Claim is called after the reservation's
// ExpiresAt has already passed.
var ErrExpired = errors.New("leasequeue: reservation expired before claim")

// ErrStaleFence is returned by the fenced mutating calls (ClaimFenced,
// RefreshFenced, CancelFenced) and by CheckFence when the presented fence is
// older than the newest fence issued for that tranche. It means a newer
// holder has taken the tranche since the caller reserved it.
var ErrStaleFence = errors.New("leasequeue: stale fence, a newer holder has taken this tranche")

// reservationStatus is the lifecycle stage written into the JSONL ledger
// for crash recovery and audit.
type reservationStatus string

const (
	statusReserved  reservationStatus = "reserved"
	statusClaimed   reservationStatus = "claimed"
	statusCancelled reservationStatus = "cancelled"
)

// Reservation is one outstanding hold on a tranche. The same struct shape
// is written to the JSONL ledger — every Reserve, Claim, Cancel, and reap
// produces a new line with `Status` set accordingly so the file forms a
// chronological log rather than a mutable view.
type Reservation struct {
	// TrancheID is the queue-wide identity of the unit of work being held.
	TrancheID string `json:"tranche_id"`

	// AgentID identifies the holder. Used for audit and to let an agent
	// see "what do I own right now" via FilterByAgent (future helper).
	AgentID string `json:"agent_id"`

	// Token is a 16-byte hex secret. Reserve returns it to the holder;
	// Claim requires it back. Stops a different agent that observed the
	// tranche_id in logs from racing to claim what isn't theirs.
	Token string `json:"token"`

	// Fence is a strictly increasing integer issued by the Registry on every
	// successful Reserve and written to the ledger. Unlike Token it is not a
	// secret: the holder passes it to downstream resources, which reject any
	// write carrying a smaller fence than one they have already seen. Zero
	// means the line was written by a version without fences.
	Fence uint64 `json:"fence,omitempty"`

	// CreatedAt is when Reserve fired (wall-clock, UTC, RFC3339Nano).
	CreatedAt time.Time `json:"created_at"`

	// ExpiresAt is CreatedAt + ttl. After this point the reservation is
	// dead even if no Cancel/reap has rewritten the file yet.
	ExpiresAt time.Time `json:"expires_at"`

	// Status reflects the most recent transition. The active in-memory
	// map only ever holds Reservations with Status == statusReserved.
	Status reservationStatus `json:"status"`

	// ClaimedAt is set when Status == statusClaimed.
	ClaimedAt *time.Time `json:"claimed_at,omitempty"`

	// CancelledAt is set when Status == statusCancelled.
	CancelledAt *time.Time `json:"cancelled_at,omitempty"`

	// ReapedAt is set when CleanExpired removed the reservation as
	// expired without an explicit Claim or Cancel.
	ReapedAt *time.Time `json:"reaped_at,omitempty"`
}

// Registry is the in-memory + on-disk state machine for tranche
// reservations. Safe for concurrent use; all mutating methods take the
// write lock and persist via internal/jsonl.AppendValidated so the ledger
// never contains a malformed line.
type Registry struct {
	path string

	mu     sync.RWMutex
	active map[string]*Reservation // key: TrancheID

	// lastFence is the newest fence issued by this registry, across every
	// tranche. highest is the newest fence issued per tranche. Both are
	// rebuilt from the whole ledger on startup, terminal lines included.
	lastFence uint64
	highest   map[string]uint64

	// nowFn lets tests inject a deterministic clock; defaults to time.Now.
	nowFn func() time.Time
}

// Option configures NewRegistry. Future-proofing: tests inject a clock.
type Option func(*Registry)

// WithClock overrides the time source used for CreatedAt/ExpiresAt and
// for expiry checks. Tests use this; production callers do not.
func WithClock(now func() time.Time) Option {
	return func(r *Registry) {
		if now != nil {
			r.nowFn = now
		}
	}
}

// NewRegistry creates a Registry backed by `path` (the JSONL ledger). If
// the file already exists, the ledger is replayed: the most recent line
// per tranche_id wins, and any reservation whose final state is "reserved"
// **and** still within ExpiresAt re-populates the active map. All others
// (claimed, cancelled, reaped, or expired) are dropped on the floor —
// they are terminal states.
//
// Returns the Registry plus a count of reservations that were active at
// recovery time (helpful for `slog.Info("reservations: recovered N").
func NewRegistry(path string, opts ...Option) (*Registry, int, error) {
	if path == "" {
		return nil, 0, errors.New("leasequeue: NewRegistry requires non-empty path")
	}
	r := &Registry{
		path:    path,
		active:  make(map[string]*Reservation),
		highest: make(map[string]uint64),
		nowFn:   time.Now,
	}
	for _, opt := range opts {
		opt(r)
	}
	recovered, err := r.replay()
	if err != nil {
		return nil, 0, err
	}
	return r, recovered, nil
}

// replay reads the ledger from disk (if present), keeps only the latest
// record per tranche_id, and seeds the active map with surviving
// reservations.
func (r *Registry) replay() (int, error) {
	f, err := os.Open(r.path)
	if errors.Is(err, os.ErrNotExist) {
		// No ledger yet — nothing to recover.
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("leasequeue: open %s: %w", r.path, err)
	}
	defer f.Close()

	latest := make(map[string]*Reservation)
	br := bufio.NewReader(f)
	for {
		line, readErr := br.ReadBytes('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return 0, fmt.Errorf("leasequeue: read %s: %w", r.path, readErr)
		}
		if len(bytes.TrimSpace(line)) > 0 {
			r.replayLine(line, latest)
		}
		if readErr != nil {
			break
		}
	}

	now := r.nowFn()
	recovered := 0
	for id, rec := range latest {
		if rec.Status != statusReserved {
			continue
		}
		if !rec.ExpiresAt.IsZero() && now.After(rec.ExpiresAt) {
			continue
		}
		r.active[id] = rec
		recovered++
	}
	return recovered, nil
}

// replayLine applies one ledger line to the replay state. A line that is not
// valid JSON is skipped rather than failing recovery: the jsonl.AppendValidated
// writer prevents new ones, but a ledger edited by hand or cut short by a
// crash may still hold one. Each line is decoded on its own because a
// json.Decoder that meets a syntax error returns that same error for every
// later call and never advances.
func (r *Registry) replayLine(line []byte, latest map[string]*Reservation) {
	var rec Reservation
	if err := json.Unmarshal(line, &rec); err != nil {
		return
	}
	if rec.TrancheID == "" {
		return
	}
	if rec.Fence > r.lastFence {
		r.lastFence = rec.Fence
	}
	if rec.Fence > r.highest[rec.TrancheID] {
		r.highest[rec.TrancheID] = rec.Fence
	}
	// Last writer per tranche_id wins.
	latest[rec.TrancheID] = &rec
}

// Reserve places a hold on `trancheID` for `agentID` lasting `ttl`. On
// success it returns the secret token the caller must present to Claim.
// If a live reservation already exists for the tranche, returns
// ErrAlreadyReserved without mutating state.
//
// `ttl` is clamped to a minimum of 1 second so a zero/negative TTL never
// produces an immediately-expired reservation.
func (r *Registry) Reserve(trancheID, agentID string, ttl time.Duration) (string, error) {
	res, err := r.ReserveFenced(trancheID, agentID, ttl)
	if err != nil {
		return "", err
	}
	return res.Token, nil
}

// ReserveFenced is Reserve that also returns the new fence. The returned
// Reservation is a copy carrying Token and Fence; the Fence is strictly
// greater than every fence this registry (and any ledger it replayed) has
// issued before, for any tranche.
func (r *Registry) ReserveFenced(trancheID, agentID string, ttl time.Duration) (*Reservation, error) {
	if trancheID == "" {
		return nil, errors.New("leasequeue: Reserve requires tranche_id")
	}
	if agentID == "" {
		return nil, errors.New("leasequeue: Reserve requires agent_id")
	}
	if ttl < time.Second {
		ttl = time.Second
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.nowFn()
	if existing, ok := r.active[trancheID]; ok {
		// Re-check liveness inside the lock — the reaper may not have
		// run since the entry expired.
		if !existing.ExpiresAt.IsZero() && now.After(existing.ExpiresAt) {
			delete(r.active, trancheID)
		} else {
			return nil, fmt.Errorf("%w: tranche=%s held by agent=%s until %s",
				ErrAlreadyReserved, trancheID, existing.AgentID,
				existing.ExpiresAt.UTC().Format(time.RFC3339))
		}
	}

	token, err := newToken()
	if err != nil {
		return nil, fmt.Errorf("leasequeue: generate token: %w", err)
	}

	res := &Reservation{
		TrancheID: trancheID,
		AgentID:   agentID,
		Token:     token,
		Fence:     r.lastFence + 1,
		CreatedAt: now,
		ExpiresAt: now.Add(ttl),
		Status:    statusReserved,
	}
	if err := jsonl.AppendValidated(r.path, res, "tranche_id", "agent_id", "token", "status"); err != nil {
		return nil, fmt.Errorf("leasequeue: persist reservation: %w", err)
	}
	r.lastFence = res.Fence
	r.highest[trancheID] = res.Fence
	r.active[trancheID] = res
	out := *res
	return &out, nil
}

// checkFenceLocked rejects a fence older than the newest one issued for the
// tranche. The caller holds r.mu.
func (r *Registry) checkFenceLocked(trancheID string, fence uint64) error {
	if fence < r.highest[trancheID] {
		return fmt.Errorf("%w: tranche=%s fence=%d newest=%d",
			ErrStaleFence, trancheID, fence, r.highest[trancheID])
	}
	return nil
}

// CheckFence returns ErrStaleFence when fence is older than the newest fence
// issued for trancheID by this registry. It does not check the token.
func (r *Registry) CheckFence(trancheID string, fence uint64) error {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.checkFenceLocked(trancheID, fence)
}

// ClaimFenced is Claim that first rejects a stale fence with ErrStaleFence,
// so a holder that lost the tranche to a newer one gets a distinct error
// even after the newer holder has claimed, cancelled or expired.
func (r *Registry) ClaimFenced(trancheID, token string, fence uint64) (*Reservation, error) {
	return r.claim(trancheID, token, &fence)
}

// RefreshFenced is Refresh with the same stale-fence rejection as ClaimFenced.
func (r *Registry) RefreshFenced(trancheID, token string, fence uint64, ttl time.Duration) (*Reservation, error) {
	return r.refresh(trancheID, token, ttl, &fence)
}

// CancelFenced is Cancel with the same stale-fence rejection as ClaimFenced.
func (r *Registry) CancelFenced(trancheID, token string, fence uint64) error {
	return r.cancel(trancheID, token, &fence)
}

// FenceGuard is the downstream half of the pattern: a resource that records
// the highest fence it has accepted per resource name and refuses anything
// older. Safe for concurrent use.
type FenceGuard struct {
	mu   sync.Mutex
	seen map[string]uint64
}

// NewFenceGuard returns an empty guard.
func NewFenceGuard() *FenceGuard {
	return &FenceGuard{seen: make(map[string]uint64)}
}

// CheckFence accepts fence and records it when it is at least the highest
// seen for resource, and returns ErrStaleFence when it is older.
func (g *FenceGuard) CheckFence(resource string, fence uint64) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if fence < g.seen[resource] {
		return fmt.Errorf("%w: resource=%s fence=%d highest=%d",
			ErrStaleFence, resource, fence, g.seen[resource])
	}
	g.seen[resource] = fence
	return nil
}

// Claim finalizes a reservation. The caller must present the same token
// that Reserve returned. On success the tranche is removed from the
// active map and a new "claimed" line is appended to the ledger (we do
// not rewrite the original "reserved" line — the file is append-only by
// design so the audit trail stays intact).
func (r *Registry) Claim(trancheID, token string) (*Reservation, error) {
	return r.claim(trancheID, token, nil)
}

func (r *Registry) claim(trancheID, token string, fence *uint64) (*Reservation, error) {
	if trancheID == "" || token == "" {
		return nil, errors.New("leasequeue: Claim requires tranche_id and token")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if fence != nil {
		if err := r.checkFenceLocked(trancheID, *fence); err != nil {
			return nil, err
		}
	}

	res, ok := r.active[trancheID]
	if !ok {
		return nil, ErrNoReservation
	}
	if res.Token != token {
		return nil, ErrInvalidToken
	}
	now := r.nowFn()
	if !res.ExpiresAt.IsZero() && now.After(res.ExpiresAt) {
		// Drop the dead entry so a subsequent Reserve can take it.
		delete(r.active, trancheID)
		return nil, ErrExpired
	}

	claimed := *res // copy so the audit line carries pre-claim metadata
	claimed.Status = statusClaimed
	t := now
	claimed.ClaimedAt = &t
	if err := jsonl.AppendValidated(r.path, &claimed, "tranche_id", "agent_id", "token", "status"); err != nil {
		return nil, fmt.Errorf("leasequeue: persist claim: %w", err)
	}
	delete(r.active, trancheID)
	return &claimed, nil
}

// Cancel releases a reservation without claiming it. Used when the
// holder decides not to do the work (e.g., precondition failed after
// Reserve). Like Claim, only the token-holder can cancel.
func (r *Registry) Cancel(trancheID, token string) error {
	return r.cancel(trancheID, token, nil)
}

func (r *Registry) cancel(trancheID, token string, fence *uint64) error {
	if trancheID == "" || token == "" {
		return errors.New("leasequeue: Cancel requires tranche_id and token")
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if fence != nil {
		if err := r.checkFenceLocked(trancheID, *fence); err != nil {
			return err
		}
	}

	res, ok := r.active[trancheID]
	if !ok {
		return ErrNoReservation
	}
	if res.Token != token {
		return ErrInvalidToken
	}

	cancelled := *res
	cancelled.Status = statusCancelled
	t := r.nowFn()
	cancelled.CancelledAt = &t
	if err := jsonl.AppendValidated(r.path, &cancelled, "tranche_id", "agent_id", "token", "status"); err != nil {
		return fmt.Errorf("leasequeue: persist cancel: %w", err)
	}
	delete(r.active, trancheID)
	return nil
}

// Refresh extends the TTL of an existing live reservation in place. The
// caller must present the same token Reserve returned (same guard as Claim
// and Cancel). On success the reservation's ExpiresAt is pushed out to
// nowFn().Add(ttl) and a fresh "reserved" line is appended to the ledger so
// the append-only audit trail records the renewal. Unlike Claim it does NOT
// remove the tranche from the active map — the hold persists, just longer.
//
// A holder still doing work calls Refresh to avoid the reaper freeing its
// tranche mid-task. `ttl` is clamped to a minimum of 1 second exactly like
// Reserve.
func (r *Registry) Refresh(trancheID, token string, ttl time.Duration) (*Reservation, error) {
	return r.refresh(trancheID, token, ttl, nil)
}

func (r *Registry) refresh(trancheID, token string, ttl time.Duration, fence *uint64) (*Reservation, error) {
	if trancheID == "" || token == "" {
		return nil, errors.New("leasequeue: Refresh requires tranche_id and token")
	}
	if ttl < time.Second {
		ttl = time.Second
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	if fence != nil {
		if err := r.checkFenceLocked(trancheID, *fence); err != nil {
			return nil, err
		}
	}

	res, ok := r.active[trancheID]
	if !ok {
		return nil, ErrNoReservation
	}
	if res.Token != token {
		return nil, ErrInvalidToken
	}
	now := r.nowFn()
	if !res.ExpiresAt.IsZero() && now.After(res.ExpiresAt) {
		// Already dead — drop it so a subsequent Reserve can take it.
		delete(r.active, trancheID)
		return nil, ErrExpired
	}

	refreshed := *res // copy so the audit line carries pre-refresh metadata
	refreshed.ExpiresAt = now.Add(ttl)
	refreshed.Status = statusReserved
	if err := jsonl.AppendValidated(r.path, &refreshed, "tranche_id", "agent_id", "token", "status"); err != nil {
		return nil, fmt.Errorf("leasequeue: persist refresh: %w", err)
	}
	r.active[trancheID] = &refreshed
	return &refreshed, nil
}

// IsActive reports whether `trancheID` currently has a live (non-expired,
// non-claimed, non-cancelled) reservation. Read-only; cheap.
func (r *Registry) IsActive(trancheID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	res, ok := r.active[trancheID]
	if !ok {
		return false
	}
	if !res.ExpiresAt.IsZero() && r.nowFn().After(res.ExpiresAt) {
		return false
	}
	return true
}

// ActiveSnapshot returns a copy of the active reservations for diagnostic
// surfaces. Callers must not mutate the returned slice's elements; they
// are pointers into shared state.
func (r *Registry) ActiveSnapshot() []*Reservation {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]*Reservation, 0, len(r.active))
	for _, res := range r.active {
		copy := *res
		out = append(out, &copy)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].CreatedAt.Before(out[j].CreatedAt)
	})
	return out
}

// CleanExpired walks the active map, removes entries whose ExpiresAt has
// passed, and appends terminal expiry records to the ledger. Returns the count
// of cleaned entries.
//
// The append-only record lets an audit reader reconstruct "agent X let tranche
// Y expire at T" while replay can treat the latest expired line as terminal.
func (r *Registry) CleanExpired() (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.nowFn()
	var expired []*Reservation
	for id, res := range r.active {
		if !res.ExpiresAt.IsZero() && now.After(res.ExpiresAt) {
			reaped := *res
			reaped.Status = statusReserved // pre-state in the audit line
			t := now
			reaped.ReapedAt = &t
			expired = append(expired, &reaped)
			delete(r.active, id)
		}
	}
	if len(expired) == 0 {
		return 0, nil
	}

	// Append a "reaped" terminal record per expired reservation. We
	// reuse the same JSONL path so a downstream reader sees the full
	// timeline. Status stays "reserved" for these lines (the recovery
	// replay treats `ReapedAt != nil` as terminal regardless).
	for _, e := range expired {
		// Re-encode with a synthetic terminal status so replay is
		// unambiguous if a later reader only checks Status.
		terminal := *e
		terminal.Status = "expired"
		if err := jsonl.AppendValidated(r.path, &terminal, "tranche_id", "agent_id", "token", "status"); err != nil {
			return 0, fmt.Errorf("leasequeue: persist expiry: %w", err)
		}
	}
	return len(expired), nil
}

// Path returns the on-disk JSONL ledger path. Useful for tests and for
// the reaper's logging.
func (r *Registry) Path() string { return r.path }

// newToken produces a 16-byte random hex string (32 chars). Errors only
// if the system entropy source is broken — extremely rare.
func newToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// DefaultLedgerPath returns a conventional reservations ledger path rooted
// under `workspace` (e.g. a project or working directory), stored in a
// hidden `.leasequeue/` subdirectory alongside any other application state.
// Pure helper; does not touch the filesystem.
func DefaultLedgerPath(workspace string) string {
	return filepath.Join(workspace, ".leasequeue", "reservations.jsonl")
}
