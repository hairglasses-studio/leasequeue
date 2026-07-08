package leasequeue

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// fakeClock advances only when explicitly told to, so expiry tests are
// deterministic without sleep().
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 5, 10, 12, 0, 0, 0, time.UTC)}
}

func newTestRegistry(t *testing.T, clock *fakeClock) *Registry {
	t.Helper()
	path := filepath.Join(t.TempDir(), "reservations.jsonl")
	r, _, err := NewRegistry(path, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	return r
}

func TestReservation_ReserveAndClaim(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	token, err := r.Reserve("tranche-1", "agent-A", 60*time.Second)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if token == "" {
		t.Fatal("Reserve returned empty token")
	}
	if !r.IsActive("tranche-1") {
		t.Fatal("expected tranche-1 active after Reserve")
	}

	res, err := r.Claim("tranche-1", token)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if res.Status != statusClaimed {
		t.Errorf("res.Status = %q, want claimed", res.Status)
	}
	if res.ClaimedAt == nil {
		t.Error("expected ClaimedAt to be set")
	}
	if r.IsActive("tranche-1") {
		t.Error("expected tranche-1 inactive after Claim")
	}
}

func TestReservation_DoubleReserve_FailsWhenActive(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	if _, err := r.Reserve("tranche-X", "agent-A", 60*time.Second); err != nil {
		t.Fatalf("first Reserve: %v", err)
	}

	_, err := r.Reserve("tranche-X", "agent-B", 60*time.Second)
	if err == nil {
		t.Fatal("expected ErrAlreadyReserved on double Reserve")
	}
	if !errors.Is(err, ErrAlreadyReserved) {
		t.Errorf("err = %v, want errors.Is(ErrAlreadyReserved)", err)
	}
}

func TestReservation_DoubleReserve_OkAfterExpiry(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	if _, err := r.Reserve("tranche-Y", "agent-A", 30*time.Second); err != nil {
		t.Fatalf("first Reserve: %v", err)
	}

	// Advance past the original TTL but don't run the reaper — Reserve
	// itself must notice the expiry under the lock and free the slot.
	clock.Advance(31 * time.Second)

	token, err := r.Reserve("tranche-Y", "agent-B", 30*time.Second)
	if err != nil {
		t.Fatalf("Reserve after expiry: %v", err)
	}
	if token == "" {
		t.Fatal("Reserve after expiry returned empty token")
	}

	// Confirm agent-B can now Claim with the new token.
	res, err := r.Claim("tranche-Y", token)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if res.AgentID != "agent-B" {
		t.Errorf("AgentID = %q, want agent-B", res.AgentID)
	}
}

func TestReservation_Claim_WrongTokenFails(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	if _, err := r.Reserve("tranche-Z", "agent-A", 60*time.Second); err != nil {
		t.Fatalf("Reserve: %v", err)
	}

	_, err := r.Claim("tranche-Z", "deadbeef-not-the-token")
	if err == nil {
		t.Fatal("expected ErrInvalidToken on wrong-token Claim")
	}
	if !errors.Is(err, ErrInvalidToken) {
		t.Errorf("err = %v, want errors.Is(ErrInvalidToken)", err)
	}
	if !r.IsActive("tranche-Z") {
		t.Error("wrong-token Claim must not delete the active reservation")
	}
}

func TestReservation_Claim_ExpiredFails(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	token, err := r.Reserve("tranche-Q", "agent-A", 10*time.Second)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	clock.Advance(11 * time.Second)

	_, err = r.Claim("tranche-Q", token)
	if err == nil {
		t.Fatal("expected ErrExpired on stale Claim")
	}
	if !errors.Is(err, ErrExpired) {
		t.Errorf("err = %v, want errors.Is(ErrExpired)", err)
	}
	if r.IsActive("tranche-Q") {
		t.Error("expired Claim must drop the dead entry")
	}
}

func TestReservation_Cancel_FreesSlot(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	token, err := r.Reserve("tranche-C", "agent-A", 60*time.Second)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if err := r.Cancel("tranche-C", token); err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if r.IsActive("tranche-C") {
		t.Error("expected tranche-C inactive after Cancel")
	}
	// A different agent should be able to grab it immediately.
	if _, err := r.Reserve("tranche-C", "agent-B", 60*time.Second); err != nil {
		t.Fatalf("Reserve after Cancel: %v", err)
	}
}

func TestReservation_Crash_Recovery(t *testing.T) {
	clock := newClock()
	path := filepath.Join(t.TempDir(), "reservations.jsonl")

	// Phase 1: an "agent" Reserves two tranches, then "crashes".
	r1, _, err := NewRegistry(path, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewRegistry r1: %v", err)
	}
	if _, err := r1.Reserve("alive-1", "agent-A", 5*time.Minute); err != nil {
		t.Fatalf("Reserve alive-1: %v", err)
	}
	if _, err := r1.Reserve("dead-1", "agent-A", 30*time.Second); err != nil {
		t.Fatalf("Reserve dead-1: %v", err)
	}
	// Simulate the crash by dropping r1 without Claim/Cancel.
	r1 = nil
	_ = r1

	// Phase 2: time advances enough that dead-1 expires but alive-1
	// is still within TTL.
	clock.Advance(45 * time.Second)

	r2, recovered, err := NewRegistry(path, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewRegistry r2: %v", err)
	}
	if recovered != 1 {
		t.Errorf("recovered = %d, want 1", recovered)
	}
	if !r2.IsActive("alive-1") {
		t.Error("expected alive-1 to survive recovery")
	}
	if r2.IsActive("dead-1") {
		t.Error("expected dead-1 to be dropped on recovery")
	}
}

func TestReservation_Recovery_HonoursClaimedTerminalState(t *testing.T) {
	clock := newClock()
	path := filepath.Join(t.TempDir(), "reservations.jsonl")

	r1, _, err := NewRegistry(path, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewRegistry r1: %v", err)
	}
	token, err := r1.Reserve("tranche-T", "agent-A", 5*time.Minute)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if _, err := r1.Claim("tranche-T", token); err != nil {
		t.Fatalf("Claim: %v", err)
	}

	r2, recovered, err := NewRegistry(path, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewRegistry r2: %v", err)
	}
	if recovered != 0 {
		t.Errorf("recovered = %d, want 0 (claimed entry should not re-activate)", recovered)
	}
	if r2.IsActive("tranche-T") {
		t.Error("claimed tranche must not become active again on recovery")
	}
}

func TestReaper_RemovesExpired(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	if _, err := r.Reserve("reap-1", "agent-A", 5*time.Second); err != nil {
		t.Fatalf("Reserve reap-1: %v", err)
	}
	if _, err := r.Reserve("reap-2", "agent-A", 60*time.Second); err != nil {
		t.Fatalf("Reserve reap-2: %v", err)
	}

	// Push only reap-1 past expiry.
	clock.Advance(10 * time.Second)

	n, err := r.CleanExpired()
	if err != nil {
		t.Fatalf("CleanExpired: %v", err)
	}
	if n != 1 {
		t.Errorf("CleanExpired returned %d, want 1", n)
	}
	if r.IsActive("reap-1") {
		t.Error("reap-1 must be inactive after CleanExpired")
	}
	if !r.IsActive("reap-2") {
		t.Error("reap-2 must still be active (not expired)")
	}
}

func TestReaper_Goroutine_StopsCleanly(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)
	if _, err := r.Reserve("g-1", "agent-A", 1*time.Second); err != nil {
		t.Fatalf("Reserve: %v", err)
	}

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	reaper := StartReaper(context.Background(), r, 5*time.Millisecond, logger)
	defer reaper.Stop()

	// Advance past expiry, then poll briefly for the reaper to fire.
	clock.Advance(2 * time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if !r.IsActive("g-1") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if r.IsActive("g-1") {
		t.Fatal("reaper goroutine did not clean expired reservation in time")
	}

	reaper.Stop()
	// Second Stop must be a no-op.
	reaper.Stop()
}

func TestReserve_RejectsEmptyArgs(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	if _, err := r.Reserve("", "agent-A", 10*time.Second); err == nil {
		t.Error("expected error on empty tranche_id")
	}
	if _, err := r.Reserve("t", "", 10*time.Second); err == nil {
		t.Error("expected error on empty agent_id")
	}
}

func TestReserve_ClampsTinyTTL(t *testing.T) {
	clock := newClock()
	r := newTestRegistry(t, clock)

	// Zero TTL must still produce a usable reservation (clamped to 1s).
	token, err := r.Reserve("tiny", "agent-A", 0)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	res := r.ActiveSnapshot()
	if len(res) != 1 {
		t.Fatalf("ActiveSnapshot len = %d, want 1", len(res))
	}
	if got := res[0].ExpiresAt.Sub(res[0].CreatedAt); got < time.Second {
		t.Errorf("ttl gap = %v, want >= 1s", got)
	}
	// And the token still works inside the clamped window.
	if _, err := r.Claim("tiny", token); err != nil {
		t.Fatalf("Claim: %v", err)
	}
}

func TestDefaultLedgerPath(t *testing.T) {
	got := DefaultLedgerPath("/home/x/ws")
	want := "/home/x/ws/.leasequeue/reservations.jsonl"
	if got != want {
		t.Errorf("DefaultLedgerPath = %q, want %q", got, want)
	}
}
